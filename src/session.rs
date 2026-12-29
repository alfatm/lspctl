#![allow(clippy::result_large_err)]

pub(crate) mod json_rpc_transport;

mod capabilities;
mod owner_protocol;
mod owner_runtime;
mod process_supervision;
mod session_log;

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use atomic_write_file::AtomicWriteFile;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use url::Url;

use crate::{
    cli::ParsedInvocation,
    configuration::{
        AuthorizedServer, LoadedConfiguration, authorize_server, is_routed_elsewhere,
        load_configuration, resolved_user_state_directory, select_configured_server,
        select_named_server, select_server,
    },
    contract::ContractFailure,
    mutation::{
        ExpectedDigests, GuardRequest, refuse_server_edits, require_observed, require_open_limit,
        require_shown, synchronized_documents,
    },
    query::{
        Capabilities, DispatchFailure, DispatchRequest, DispatchResponse, PreviewCreator,
        PreviewProposal, QueryCommand, QueryContext, QueryExecutionFailure, SessionDispatcher,
        compose, depends_on_open_documents, execute, normalize_named_result,
    },
    workspace::{
        DiagnosticCache, DocumentSnapshot, DocumentStore, PositionEncoding, TextSynchronization,
        Workspace, resolve_source_position, select_workspace, validate_document_scope,
        workspace_from_path,
    },
};
use owner_protocol::{
    AuthenticatedOwnerRequest, OWNER_PROTOCOL_VERSION, OwnerEndpoint, OwnerLaunchSettings,
    OwnerRequest, OwnerResponse, encode_owner_message, parse_duration, read_owner_message,
    write_owner_frame,
};
use owner_runtime::{OwnerBootstrap, read_launch_settings, run_owner};

/// How long an Owner may answer nothing before it counts as hung. A live one is slow to answer only
/// while other connections take its handshakes, four at a time: 1 second for those that send nothing,
/// at most 5 for those that send slowly. So the limit outlasts some thirty silent connections.
const OWNER_SILENCE_LIMIT: Duration = Duration::from_secs(10);
const OWNER_PROBE_INTERVAL: Duration = Duration::from_secs(1);
const OWNER_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const OWNER_NOT_RESPONDING: &str = "owner_not_responding";

/// Dispatches session lifecycle commands without starting an Owner during discovery.
pub(crate) fn dispatch_session_command(
    invocation: &ParsedInvocation,
) -> Result<Value, ContractFailure> {
    run_async(async {
        match invocation.command_path().get(1).map(String::as_str) {
            Some("list") => list_sessions(invocation).await,
            Some("status") => {
                let endpoint = select_live_endpoint(invocation).await?;
                let status = send_owner_request(&endpoint, OwnerRequest::Status).await?;
                Ok(success_envelope(invocation.command_path(), status))
            }
            Some("logs") => {
                let endpoint = select_live_endpoint(invocation).await?;
                let tail = invocation
                    .option_string("--tail")
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(100);
                let logs = send_owner_request(&endpoint, OwnerRequest::Logs { tail }).await?;
                Ok(success_envelope(invocation.command_path(), logs))
            }
            Some("stop") => {
                let endpoint = select_live_endpoint(invocation).await?;
                let stopped = send_owner_request(
                    &endpoint,
                    OwnerRequest::Stop {
                        force: invocation.has_option("--force"),
                    },
                )
                .await?;
                Ok(success_envelope(invocation.command_path(), stopped))
            }
            Some("restart") => restart_session(invocation).await,
            _ => unreachable!("the CLI catalog limits Session command paths"),
        }
    })
}

/// Runs every Query through the persistent Owner transport.
pub(crate) fn dispatch_owner_query_command(
    invocation: &ParsedInvocation,
) -> Result<Value, QueryExecutionFailure> {
    run_async(dispatch_owner_query(invocation, None))
}

/// Runs a rename whose Preview may touch only the `expected` file states.
pub(crate) fn dispatch_guarded_rename(
    invocation: &ParsedInvocation,
    expected: &ExpectedDigests,
) -> Result<Value, QueryExecutionFailure> {
    run_async(dispatch_owner_query(invocation, Some(expected)))
}

/// The generation of the Owner alive for this Session Identity. Starts none.
pub(crate) fn live_owner_generation(
    session_identity: &str,
) -> Result<Option<String>, ContractFailure> {
    let paths = OwnerStatePaths::new()?;
    let Some(endpoint) = read_endpoint(&paths.endpoint_path(session_identity)) else {
        return Ok(None);
    };
    let answer = run_async(probe_endpoint(&endpoint, OWNER_SILENCE_LIMIT));
    if answer.is_ok() {
        return Ok(Some(endpoint.owner_generation));
    }
    let gone = owner_lock_is_free(&paths.owner_lock_path(session_identity));
    if gone {
        return Ok(None);
    }
    Err(owner_unavailable(session_identity, OWNER_NOT_RESPONDING))
}

/// Where each place is defined, all from one state of the Documents. A place that cannot be asked
/// about, or that the server refuses, fails alone.
pub(crate) fn dispatch_definitions(
    invocation: &ParsedInvocation,
    places: &[(PathBuf, u32, u32)],
    time: Duration,
) -> Result<BatchAnswers, QueryExecutionFailure> {
    let files: Vec<_> = places.iter().map(|(file, _, _)| file.clone()).collect();
    let params = |connection: &Connection, index: usize, document: &DocumentSnapshot| {
        let (_, line, column) = places[index];
        let encoding = connection.position_encoding;
        let position =
            resolve_source_position(&document.path, &document.text, line, column, encoding)?;
        Ok(json!({"textDocument": {"uri": document.uri}, "position": position.protocol}))
    };
    let command = QueryCommand::Definition;
    let (answers, _) = run_async(query_batch(invocation, command, &files, params, time))?;
    Ok(answers)
}

/// The symbols of each file, and the context of an envelope for all of them.
pub(crate) fn dispatch_symbols_of(
    invocation: &ParsedInvocation,
    files: &[PathBuf],
    time: Duration,
) -> Result<(BatchAnswers, Value), QueryExecutionFailure> {
    let params = |_: &Connection, _: usize, document: &DocumentSnapshot| {
        Ok(json!({"textDocument": {"uri": document.uri}}))
    };
    let command = QueryCommand::DocumentSymbols;
    run_async(query_batch(invocation, command, files, params, time))
}

type BatchAnswers = Vec<Result<Value, QueryExecutionFailure>>;

/// The Owner that answers an invocation, and what it has agreed with its server.
struct Connection {
    configuration: LoadedConfiguration,
    workspace: Workspace,
    authorized: AuthorizedServer,
    endpoint: OwnerEndpoint,
    queue_deadline: Option<QueueDeadline>,
    capabilities: Capabilities,
    position_encoding: PositionEncoding,
    text_synchronization: TextSynchronization,
}

impl Connection {
    async fn open(invocation: &ParsedInvocation) -> Result<Self, ContractFailure> {
        let queue_deadline = invocation
            .option_string("--deadline")
            .map(|value| QueueDeadline::new(parse_duration(&value)));
        let current_directory = std::env::current_dir().map_err(|error| {
            owner_unavailable(
                "sid_0000000000000000000000000000000000000000000000000000000000000000",
                &error.to_string(),
            )
        })?;
        let mut targets = invocation.option_paths("--sync-file");
        if let Some(file) = invocation.option_path("--file") {
            targets.push(file);
        }
        let workspace = select_workspace(
            invocation.option_path("--workspace").as_deref(),
            &targets,
            &current_directory,
        )?;
        let configuration = load_configuration(
            &workspace.root,
            invocation.has_option("--ignore-project-config"),
        )?;
        let server = select_server(&configuration, invocation)?;
        let authorized = authorize_server(&configuration, server)?;
        let trace_protocol = invocation.has_option("--trace-protocol");
        let endpoint =
            connect_or_start_owner(&configuration, &authorized, trace_protocol, queue_deadline)
                .await?;
        let owner_capabilities = send_owner_request_with_queue_deadline(
            &endpoint,
            OwnerRequest::Capabilities,
            queue_deadline,
        )
        .await?;
        let position_encoding = match owner_capabilities["positionEncoding"].as_str() {
            Some("utf-8") => PositionEncoding::Utf8,
            _ => PositionEncoding::Utf16,
        };
        let text_synchronization = match owner_capabilities["textSynchronization"].as_str() {
            Some("open_close") => TextSynchronization::OpenClose,
            _ => TextSynchronization::None,
        };
        Ok(Self {
            capabilities: Capabilities::from_owner_result(&owner_capabilities),
            configuration,
            workspace,
            authorized,
            endpoint,
            queue_deadline,
            position_encoding,
            text_synchronization,
        })
    }

    fn document_store(&self) -> DocumentStore {
        let limits = &self.configuration.synchronization;
        DocumentStore::new(
            limits.max_open_documents,
            limits.max_document_bytes,
            limits.max_total_text_bytes,
        )
    }

    fn request_timeout(&self) -> Duration {
        parse_duration(&self.authorized.server.request_timeout)
    }

    /// Before anything was dispatched.
    fn context(&self) -> QueryContext {
        QueryContext {
            workspace_uri: self.configuration.workspace_uri.clone(),
            server: self.authorized.server.name.clone(),
            session_identity: self.authorized.session_identity.clone(),
            owner_generation: self.endpoint.owner_generation.clone(),
            result_position_encoding: self.position_encoding,
            server_progress: Vec::new(),
            server_status: None,
            synchronization: Value::Null,
            recovery: json!({"required": false}),
        }
    }
}

/// What the Owner itself allows a dispatched request, so that its own answer comes first.
fn answer_time(configuration: &LoadedConfiguration, request_timeout: Duration) -> Duration {
    request_timeout
        .saturating_add(parse_duration(&configuration.session.cancellation_grace))
        .saturating_add(OWNER_SILENCE_LIMIT)
}

/// One request for each of the files, which may repeat, with the `params` for its index.
async fn query_batch(
    invocation: &ParsedInvocation,
    command: QueryCommand,
    files: &[PathBuf],
    params_of: impl Fn(&Connection, usize, &DocumentSnapshot) -> Result<Value, ContractFailure>,
    time: Duration,
) -> Result<(BatchAnswers, Value), QueryExecutionFailure> {
    let connection = Connection::open(invocation).await?;
    let mut store = connection.document_store();
    let mut documents = BTreeMap::new();
    let mut params = Vec::new();
    let mut answers = Vec::new();
    for (index, file) in files.iter().enumerate() {
        let document = documents
            .entry(file)
            .or_insert_with(|| read_document(&connection, invocation, file, &mut store));
        let asked = document
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|document| {
                let capabilities = &connection.capabilities;
                capabilities.require(command, Some(document), invocation)?;
                params_of(&connection, index, document)
            });
        answers.push(match asked {
            Ok(asked) => {
                params.push(asked);
                None
            }
            Err(failure) => Some(Err(failure.into())),
        });
    }
    let mut context = connection.context();
    if params.is_empty() {
        let answers = answers.into_iter().flatten().collect();
        return Ok((answers, context.json(false)));
    }
    let request_timeout = connection.request_timeout().min(time);
    let documents = documents.into_values().flatten();
    let request = OwnerRequest::Dispatch {
        method: command.method().unwrap().to_owned(),
        params: None,
        batch: params,
        documents: documents
            .map(|snapshot| owner_protocol::OwnerDocumentInput {
                path: snapshot.path,
                language_id: snapshot.language_id,
                expected_digest: snapshot.digest,
            })
            .collect(),
        refresh_open_documents: depends_on_open_documents(command),
        raw_request: false,
        request_timeout_ms: request_timeout.as_millis() as u64,
        trace_protocol: false,
        apply_edits: false,
    };
    let response = exchange_owner_request(
        &connection.endpoint,
        request,
        connection.queue_deadline,
        answer_time(&connection.configuration, request_timeout),
    )
    .await?;
    let failed = |error| {
        let failure = dispatch_failure_from_owner(error);
        QueryExecutionFailure {
            server_error: failure.server_error,
            ..failure.failure.into()
        }
    };
    if !response.ok {
        return Err(failed(response.error.unwrap_or_else(|| json!({}))));
    }
    let mut response = response.result.unwrap_or(Value::Null);
    context.synchronization = response["synchronization"].take();
    context.server_progress = response["serverProgress"]
        .as_array_mut()
        .map(std::mem::take)
        .unwrap_or_default();
    context.server_status = response.get_mut("serverStatus").map(Value::take);
    let mut settled = response["result"]
        .as_array_mut()
        .map(std::mem::take)
        .unwrap_or_default()
        .into_iter();
    let mut take = || {
        let mut answer = settled
            .next()
            .ok_or_else(|| owner_unavailable(&connection.endpoint.session_identity, "no_answer"))?;
        if let Some(error) = answer.get_mut("error") {
            return Err(failed(error.take()));
        }
        let result = answer["result"].take();
        Ok(normalize_named_result(command, result)?)
    };
    let answers = answers.into_iter();
    let answers = answers.map(|refused| refused.unwrap_or_else(&mut take));
    Ok((answers.collect(), context.json(false)))
}

fn read_document(
    connection: &Connection,
    invocation: &ParsedInvocation,
    file: &Path,
    store: &mut DocumentStore,
) -> Result<DocumentSnapshot, ContractFailure> {
    let explicit = invocation.has_option("--server");
    let path = validate_document_scope(&connection.workspace, file, explicit, false)?;
    let language_id = document_language_id(
        &connection.configuration,
        &connection.authorized.server.name,
        &path,
        None,
        None,
    )?;
    let outcome = store.refresh(&path, &language_id, connection.text_synchronization)?;
    Ok(outcome.snapshot)
}

async fn dispatch_owner_query(
    invocation: &ParsedInvocation,
    expected: Option<&ExpectedDigests>,
) -> Result<Value, QueryExecutionFailure> {
    let connection = Connection::open(invocation).await?;
    let request_timeout = connection.request_timeout();
    let (mut documents, dispatched) = (connection.document_store(), connection.document_store());
    let mut context = connection.context();
    let Connection {
        configuration,
        workspace,
        authorized,
        endpoint,
        queue_deadline,
        capabilities,
        position_encoding,
        text_synchronization,
    } = connection;

    let mut document = if let Some(path) = invocation.option_path("--file") {
        let path =
            validate_document_scope(&workspace, &path, invocation.has_option("--server"), false)?;
        let language_id = document_language_id(
            &configuration,
            &authorized.server.name,
            &path,
            invocation.option_string("--language-id").as_deref(),
            expected,
        )?;
        Some(
            documents
                .refresh(&path, &language_id, text_synchronization)?
                .snapshot,
        )
    } else {
        None
    };
    if let Some(expected) = expected {
        require_text_synchronization(text_synchronization)?;
        // The position is resolved in these bytes, which are read apart from the dispatched ones.
        require_observed(
            expected,
            document
                .iter()
                .map(|snapshot| (snapshot.path.as_path(), Some(snapshot.digest.as_str()))),
        )?;
    }
    let mut diagnostics = DiagnosticCache::new(
        configuration.synchronization.max_diagnostic_snapshots,
        configuration.synchronization.max_diagnostic_bytes,
    );
    if invocation.command_path().first().is_some_and(|command| {
        matches!(
            command.as_str(),
            "document-diagnostics" | "workspace-diagnostics" | "published-diagnostics"
        )
    }) {
        let synchronized = document
            .as_ref()
            .map(|snapshot| owner_protocol::OwnerDocumentInput {
                path: snapshot.path.clone(),
                language_id: snapshot.language_id.clone(),
                expected_digest: snapshot.digest.clone(),
            })
            .into_iter()
            .collect();
        let first_state = send_owner_request_with_queue_deadline(
            &endpoint,
            OwnerRequest::Diagnostics {
                documents: synchronized,
            },
            queue_deadline,
        )
        .await?;
        let document_versions = first_state["documentVersions"].clone();
        diagnostics.import_state(&first_state["state"]);
        if let Some(document) = &mut document
            && let Some(version) = document_versions[&document.uri].as_i64()
        {
            document.version = version;
        }
        if invocation
            .command_path()
            .first()
            .is_some_and(|command| command == "published-diagnostics")
            && invocation.has_option("--file")
        {
            let document = document.as_ref().unwrap();
            let deadline =
                Instant::now() + parse_duration(&authorized.server.published_diagnostics_wait);
            while !diagnostics
                .published(&document.uri, Some(document.version))
                .complete
                && Instant::now() < deadline
            {
                tokio::time::sleep(
                    deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(25)),
                )
                .await;
                let state = send_owner_request_with_queue_deadline(
                    &endpoint,
                    OwnerRequest::Diagnostics {
                        documents: Vec::new(),
                    },
                    queue_deadline,
                )
                .await?;
                diagnostics.import_state(&state["state"]);
            }
        }
    }
    let mut composed = compose(
        invocation,
        document.as_ref(),
        position_encoding,
        &capabilities,
        Some(&diagnostics),
    )?;
    if let (Some(expected), Some(request)) = (expected, &mut composed.request) {
        request.synchronized_files = expected.keys().cloned().collect();
    }
    context.synchronization = json!({
        "mode": if invocation.command_path().first().is_some_and(|command| command == "workspace-diagnostics") {
            "workspace"
        } else if document.is_some() {
            "document"
        } else {
            "none"
        },
        "bestEffort": false,
        "before": document.as_ref().map(|snapshot| json!({
            "uri": snapshot.uri,
            "digest": snapshot.digest,
            "version": snapshot.version,
            "languageId": snapshot.language_id
        })).into_iter().collect::<Vec<_>>(),
        "failures": [],
        "postResponseChanged": []
    });
    let unopened = expected
        .into_iter()
        .flat_map(ExpectedDigests::keys)
        .filter(|path| is_routed_elsewhere(&configuration, &authorized.server.name, path))
        .cloned()
        .collect::<BTreeSet<_>>();
    let mut dispatcher = OwnerQueryDispatcher {
        endpoint: &endpoint,
        request_timeout,
        queue_deadline,
        configuration: &configuration,
        workspace: &workspace,
        server: &authorized.server.name,
        explicit_language_id: invocation.option_string("--language-id"),
        server_explicitly_selected: invocation.has_option("--server"),
        documents: dispatched,
        text_synchronization,
        expected,
        unopened: &unopened,
    };
    let mut previews = MutationPreviewCreator {
        configuration: &configuration,
        authorized: &authorized,
        position_encoding,
        guard: expected.map(|expected| GuardRequest {
            owner_generation: &endpoint.owner_generation,
            expected,
            unopened: &unopened,
        }),
    };
    execute(
        &mut dispatcher,
        composed,
        context,
        &mut diagnostics,
        &mut previews,
    )
}

/// Without didOpen a server answers from bytes nobody can name.
fn require_text_synchronization(
    text_synchronization: TextSynchronization,
) -> Result<(), ContractFailure> {
    if text_synchronization == TextSynchronization::OpenClose {
        return Ok(());
    }
    Err(ContractFailure {
        exit_code: 3,
        category: "blocked",
        code: "capability_unavailable",
        message: "The selected server does not accept Document contents.".to_owned(),
        stage: "dispatch",
        delivery: "not_sent",
        retry: "after_change",
        data: json!({
            "provider": "textSynchronization",
            "state": "unsupported",
            "capabilityPath": "capabilities.textDocumentSync",
            "problems": []
        }),
    })
}

#[derive(Clone, Copy)]
pub(crate) struct QueueDeadline {
    started: Instant,
    duration: Duration,
}

impl QueueDeadline {
    fn new(duration: Duration) -> Self {
        Self {
            started: Instant::now(),
            duration,
        }
    }

    fn remaining(&self) -> Result<Duration, ContractFailure> {
        self.duration
            .checked_sub(self.started.elapsed())
            .ok_or_else(|| self.exceeded())
    }

    fn exceeded(&self) -> ContractFailure {
        ContractFailure {
            exit_code: 4,
            category: "unavailable",
            code: "queue_deadline_exceeded",
            message: "The invocation deadline expired before the operation was dispatched."
                .to_owned(),
            stage: "queue",
            delivery: "not_sent",
            retry: "safe",
            data: json!({
                "deadline": format_duration(self.duration),
                "waitedMs": self.started.elapsed().as_millis() as u64
            }),
        }
    }
}

fn format_duration(duration: Duration) -> String {
    if duration.subsec_millis() == 0 {
        format!("{}s", duration.as_secs())
    } else {
        format!("{}ms", duration.as_millis())
    }
}

struct OwnerQueryDispatcher<'a> {
    endpoint: &'a OwnerEndpoint,
    request_timeout: Duration,
    queue_deadline: Option<QueueDeadline>,
    configuration: &'a LoadedConfiguration,
    workspace: &'a crate::workspace::Workspace,
    server: &'a str,
    explicit_language_id: Option<String>,
    server_explicitly_selected: bool,
    documents: DocumentStore,
    text_synchronization: TextSynchronization,
    expected: Option<&'a ExpectedDigests>,
    /// Expected files that only another server is shown. A server may read them itself and still
    /// misplace every range once they are opened with it: tsserver does with Svelte components.
    unopened: &'a BTreeSet<PathBuf>,
}

impl SessionDispatcher for OwnerQueryDispatcher<'_> {
    fn dispatch(
        &mut self,
        mut request: DispatchRequest,
    ) -> Result<DispatchResponse, DispatchFailure> {
        if let Some(expected) = self.expected {
            require_open_limit(
                "openDocuments",
                "synchronization.max_open_documents",
                self.configuration.synchronization.max_open_documents,
                expected.len() as u64,
            )
            .map_err(DispatchFailure::from)?;
        }
        let mut synchronized = Vec::new();
        let mut text_bytes = 0_u64;
        for path in &request.synchronized_files {
            let path = validate_document_scope(
                self.workspace,
                path,
                self.server_explicitly_selected,
                false,
            )
            .map_err(DispatchFailure::from)?;
            if self.unopened.contains(&path) {
                // The plan is made on the bytes on disk, and compared with the expected ones then.
                continue;
            }
            let language_id = document_language_id(
                self.configuration,
                self.server,
                &path,
                self.explicit_language_id.as_deref(),
                self.expected,
            )
            .map_err(DispatchFailure::from)?;
            let snapshot = self
                .documents
                .refresh(&path, &language_id, self.text_synchronization)
                .map_err(DispatchFailure::from)?
                .snapshot;
            text_bytes = text_bytes.saturating_add(snapshot.text.len() as u64);
            synchronized.push(owner_protocol::OwnerDocumentInput {
                path: snapshot.path,
                language_id: snapshot.language_id,
                expected_digest: snapshot.digest,
            });
        }
        if let Some(expected) = self.expected {
            require_observed(
                expected,
                synchronized.iter().map(|document| {
                    (
                        document.path.as_path(),
                        Some(document.expected_digest.as_str()),
                    )
                }),
            )
            .map_err(DispatchFailure::from)?;
            require_open_limit(
                "totalTextBytes",
                "synchronization.max_total_text_bytes",
                self.configuration.synchronization.max_total_text_bytes,
                text_bytes,
            )
            .map_err(DispatchFailure::from)?;
        }
        if let Some(params) = request.params.as_mut() {
            if request.partial_results && params.is_object() {
                params["partialResultToken"] = json!(format!(
                    "lspctl-partial-{}",
                    random_hex(16).map_err(DispatchFailure::from)?
                ));
            }
            if request.work_done_progress && params.is_object() {
                params["workDoneToken"] = json!(format!(
                    "lspctl-work-{}",
                    random_hex(16).map_err(DispatchFailure::from)?
                ));
            }
        }
        let answer_time = answer_time(self.configuration, self.request_timeout);
        let response = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(exchange_owner_request(
                self.endpoint,
                OwnerRequest::Dispatch {
                    method: request.method,
                    params: request.params,
                    batch: Vec::new(),
                    documents: synchronized,
                    refresh_open_documents: request.refresh_open_documents,
                    raw_request: request.raw_request,
                    request_timeout_ms: self.request_timeout.as_millis() as u64,
                    trace_protocol: request.trace_protocol,
                    apply_edits: request.apply_edits,
                },
                self.queue_deadline,
                answer_time,
            ))
        })
        .map_err(DispatchFailure::from)?;
        let mut response = if response.ok {
            response.result.unwrap_or(Value::Null)
        } else {
            let mut failure =
                dispatch_failure_from_owner(response.error.unwrap_or_else(|| json!({})));
            if self.expected.is_some() {
                let refusal = refuse_server_edits(&failure.apply_edit_ledger);
                if let Err(refusal) = refusal {
                    failure.failure = refusal;
                }
            }
            return Err(failure);
        };
        let result = response
            .as_object_mut()
            .and_then(|object| object.remove("result"))
            .unwrap_or(Value::Null);
        let trace = response
            .as_object_mut()
            .and_then(|object| object.remove("trace"));
        let partial_results = response
            .as_object_mut()
            .and_then(|object| object.remove("partialResults"))
            .and_then(|value| value.as_array().cloned())
            .unwrap_or_default();
        let apply_edit_ledger = response
            .as_object_mut()
            .and_then(|object| object.remove("applyEditLedger"))
            .and_then(|value| value.as_array().cloned())
            .unwrap_or_default();
        let server_progress = response
            .as_object_mut()
            .and_then(|object| object.remove("serverProgress"))
            .and_then(|value| value.as_array().cloned())
            .unwrap_or_default();
        let server_status = response
            .as_object_mut()
            .and_then(|object| object.remove("serverStatus"));
        let synchronization = response
            .as_object_mut()
            .and_then(|object| object.remove("synchronization"));
        if let Some(expected) = self.expected {
            refuse_server_edits(&apply_edit_ledger).map_err(DispatchFailure::from)?;
            let shown = synchronization
                .as_ref()
                .map(synchronized_documents)
                .unwrap_or_default();
            let opened = expected
                .iter()
                .filter(|(path, _)| !self.unopened.contains(*path));
            require_shown(&result, opened, &shown).map_err(DispatchFailure::from)?;
        }
        Ok(DispatchResponse {
            result,
            partial_results,
            trace,
            apply_edit_ledger,
            server_progress,
            server_status,
            synchronization,
        })
    }
}

/// The language ID of a routed file. A guarded call synchronises files that its caller listed, so
/// its failure names the one without a route.
fn document_language_id(
    configuration: &LoadedConfiguration,
    server: &str,
    path: &Path,
    explicit: Option<&str>,
    expected: Option<&ExpectedDigests>,
) -> Result<String, ContractFailure> {
    crate::configuration::document_language_id(configuration, server, path, explicit).map_err(
        |mut failure| {
            if expected.is_some() {
                failure.data["path"] = json!(path);
            }
            failure
        },
    )
}

struct MutationPreviewCreator<'a> {
    configuration: &'a LoadedConfiguration,
    authorized: &'a AuthorizedServer,
    position_encoding: PositionEncoding,
    guard: Option<GuardRequest<'a>>,
}

impl PreviewCreator for MutationPreviewCreator<'_> {
    fn create_preview(&mut self, proposal: PreviewProposal) -> Result<Value, ContractFailure> {
        crate::mutation::create_query_preview(
            self.configuration,
            self.authorized,
            self.position_encoding,
            proposal,
            self.guard,
        )
    }
}

/// Connects to an authenticated Owner or starts the sole lock-winning generation.
pub(crate) async fn connect_or_start_owner(
    configuration: &LoadedConfiguration,
    authorized: &AuthorizedServer,
    trace_initialization: bool,
    queue_deadline: Option<QueueDeadline>,
) -> Result<OwnerEndpoint, ContractFailure> {
    let paths = OwnerStatePaths::new()?;
    let endpoint_path = paths.endpoint_path(&authorized.session_identity);
    let owner_lock_path = paths.owner_lock_path(&authorized.session_identity);
    let answering = answering_owner(&endpoint_path).await;
    if let Some(endpoint) = answering {
        require_same_build(&endpoint)?;
        return Ok(endpoint);
    }
    reauthorize_project_launch(configuration, authorized)?;
    let limit = Instant::now() + parse_duration(&configuration.session.owner_startup_timeout);
    let limit = queue_deadline
        .and_then(|deadline| deadline.started.checked_add(deadline.duration))
        .map_or(limit, |deadline| deadline.min(limit));
    let expired = |reason: &str| {
        queue_deadline
            .and_then(|deadline| deadline.remaining().err())
            .unwrap_or_else(|| owner_unavailable(&authorized.session_identity, reason))
    };
    let startup_lock_path = paths.startup_lock_path(&authorized.session_identity);
    let startup_lock = open_startup_lock(&startup_lock_path)?;
    let mut may_launch = false;
    let mut launched = false;
    while Instant::now() < limit {
        if !may_launch {
            may_launch = try_startup_lock(&startup_lock)?;
        }
        // Also without the lock: its holder may be stopped while an Owner is there to be used. And
        // after the lock was taken: its last holder may have started one.
        let answering = answering_owner(&endpoint_path).await;
        if let Some(endpoint) = answering {
            require_same_build(&endpoint)?;
            return Ok(endpoint);
        }
        if launched {
            let failure = read_endpoint(&endpoint_path)
                .filter(|endpoint| endpoint.state == "failed")
                .and_then(|endpoint| endpoint.failure);
            if let Some(failure) = failure {
                let _ = fs::remove_file(&endpoint_path);
                return Err(contract_failure_from_owner(failure));
            }
        } else if may_launch {
            // An Owner that holds the lock is alive, however slow: a second one could only exit.
            let gone = remove_dead_endpoint(&endpoint_path, &owner_lock_path);
            if gone {
                launch_owner(configuration, authorized, trace_initialization, &paths)?;
                launched = true;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Err(expired(if launched {
        "startup_deadline_exceeded"
    } else if may_launch {
        OWNER_NOT_RESPONDING
    } else {
        "startup_lock_deadline_exceeded"
    }))
}

async fn answering_owner(endpoint_path: &Path) -> Option<OwnerEndpoint> {
    let endpoint = read_endpoint(endpoint_path).filter(|endpoint| endpoint.state != "failed")?;
    let answer = probe_endpoint(&endpoint, OWNER_PROBE_TIMEOUT).await;
    answer.is_ok().then_some(endpoint)
}

fn launch_owner(
    configuration: &LoadedConfiguration,
    authorized: &AuthorizedServer,
    trace_initialization: bool,
    paths: &OwnerStatePaths,
) -> Result<(), ContractFailure> {
    let generation = format!("gen_{}", random_hex(16)?);
    let token = random_hex(32)?;
    let launch_path = paths.launch_path(&generation);
    let launch = OwnerLaunchSettings {
        session_identity: authorized.session_identity.clone(),
        owner_generation: generation,
        token,
        workspace_uri: configuration.workspace_uri.clone(),
        server: authorized.server.name.clone(),
        declaration_digest: authorized.declaration_digest.clone(),
        server_args: authorized.server.args.value.clone(),
        initialization_options: authorized
            .server
            .initialization_options
            .as_ref()
            .map(|value| value.value.clone()),
        settings: authorized.server.settings.value.clone(),
        initialization_timeout_ms: duration_millis(&configuration.session.initialization_timeout),
        cancellation_grace_ms: duration_millis(&configuration.session.cancellation_grace),
        shutdown_timeout_ms: duration_millis(&configuration.session.shutdown_timeout),
        idle_timeout_ms: duration_millis(&configuration.session.idle_timeout),
        max_message_bytes: configuration.protocol.max_message_bytes as usize,
        max_partial_result_bytes: configuration.protocol.max_partial_result_bytes as usize,
        max_diagnostic_snapshots: configuration.synchronization.max_diagnostic_snapshots,
        max_diagnostic_bytes: configuration.synchronization.max_diagnostic_bytes,
        max_open_documents: configuration.synchronization.max_open_documents,
        max_document_bytes: configuration.synchronization.max_document_bytes,
        max_total_text_bytes: configuration.synchronization.max_total_text_bytes,
        previews: configuration.previews.clone(),
        receipts: configuration.receipts.clone(),
        mutation: configuration.mutation.clone(),
        trace_initialization,
    };
    write_private_json(&launch_path, &launch).map_err(|error| {
        owner_unavailable(
            &authorized.session_identity,
            &format!("launch_state_failed: {error}"),
        )
    })?;
    spawn_detached_owner(
        authorized,
        &configuration.workspace,
        &paths.endpoint_path(&authorized.session_identity),
        &paths.owner_lock_path(&authorized.session_identity),
        &launch_path,
    )
}

/// Builds with one protocol version may still answer differently. The Owner is left running,
/// because another client may be using it.
fn require_same_build(endpoint: &OwnerEndpoint) -> Result<(), ContractFailure> {
    let client_build = env!("LSPCTL_BUILD_COMMIT");
    if endpoint.owner_build.as_deref() == Some(client_build) {
        return Ok(());
    }
    let mut data = json!({
        "clientBuild": client_build,
        "ownerGeneration": endpoint.owner_generation,
        "server": endpoint.server,
        "workspaceUri": endpoint.workspace_uri
    });
    if let Some(owner_build) = &endpoint.owner_build {
        data["ownerBuild"] = json!(owner_build);
    }
    Err(ContractFailure {
        exit_code: 4,
        category: "unavailable",
        code: "owner_build_incompatible",
        message:
            "The live Owner was started by another lspctl build; stop its Session to use this one."
                .to_owned(),
        stage: "discover_owner",
        delivery: "not_sent",
        retry: "after_change",
        data,
    })
}

fn reauthorize_project_launch(
    configuration: &LoadedConfiguration,
    authorized: &AuthorizedServer,
) -> Result<(), ContractFailure> {
    if authorized.declaration_digest.is_none() {
        return Ok(());
    }
    let fresh_configuration = load_configuration(&configuration.workspace, false)?;
    let fresh_server = select_configured_server(&fresh_configuration, &authorized.server.name)?;
    let fresh_authorized = authorize_server(&fresh_configuration, fresh_server)?;
    if fresh_authorized.declaration_digest != authorized.declaration_digest {
        return Err(ContractFailure {
            exit_code: 3,
            category: "blocked",
            code: "project_trust_changed",
            message:
                "Project-controlled language-server configuration changed before Owner startup."
                    .to_owned(),
            stage: "authorize",
            delivery: "not_sent",
            retry: "after_change",
            data: json!({
                "workspaceUri": configuration.workspace_uri,
                "server": authorized.server.name,
                "recordedDigest": authorized.declaration_digest,
                "currentDigest": fresh_authorized.declaration_digest,
                "changedFields": [],
                "requiredCommand": ["trust", "status", "--workspace", configuration.workspace, "--server", authorized.server.name]
            }),
        });
    }
    Ok(())
}

pub(crate) fn run_hidden_owner(arguments: &[OsString]) -> ExitCode {
    if arguments.len() != 7 {
        return ExitCode::from(1);
    }
    let workspace_path = PathBuf::from(&arguments[1]);
    let executable = PathBuf::from(&arguments[2]);
    let endpoint_path = PathBuf::from(&arguments[3]);
    let owner_lock_path = PathBuf::from(&arguments[4]);
    let launch_path = PathBuf::from(&arguments[5]);
    let settings = match read_launch_settings(&launch_path) {
        Ok(settings) => settings,
        Err(_) => return ExitCode::from(1),
    };
    let bootstrap = OwnerBootstrap {
        session_identity: settings.session_identity,
        owner_generation: settings.owner_generation,
        token: settings.token,
        workspace_uri: settings.workspace_uri,
        workspace_path,
        server: settings.server,
        executable,
        endpoint_path,
        owner_lock_path,
        launch_path,
    };
    match run_async(run_owner(bootstrap)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::from(1),
    }
}

async fn list_sessions(invocation: &ParsedInvocation) -> Result<Value, ContractFailure> {
    let workspace_uri = invocation
        .option_path("--workspace")
        .map(|path| workspace_from_path(&path, true).map(|workspace| workspace.uri))
        .transpose()?;
    let server = invocation.option_string("--server");
    let mut sessions = Vec::new();
    for endpoint in live_endpoints().await? {
        if workspace_uri
            .as_ref()
            .is_some_and(|workspace| workspace != &endpoint.workspace_uri)
            || server
                .as_ref()
                .is_some_and(|server| server != &endpoint.server)
        {
            continue;
        }
        if let Ok(status) = send_owner_request(&endpoint, OwnerRequest::Status).await {
            sessions.push(status);
        }
    }
    sessions.sort_by(|left, right| {
        left["ownerGeneration"]
            .as_str()
            .cmp(&right["ownerGeneration"].as_str())
    });
    Ok(success_envelope(
        invocation.command_path(),
        Value::Array(sessions),
    ))
}

async fn restart_session(invocation: &ParsedInvocation) -> Result<Value, ContractFailure> {
    let endpoint = select_live_endpoint(invocation).await?;
    let previous_generation = endpoint.owner_generation.clone();
    let _ = send_owner_request(&endpoint, OwnerRequest::Stop { force: false }).await?;
    let workspace_path = Url::parse(&endpoint.workspace_uri)
        .ok()
        .and_then(|uri| uri.to_file_path().ok())
        .ok_or_else(|| session_selection_failure("The Owner Workspace URI is invalid.", vec![]))?;
    let configuration = load_configuration(&workspace_path, false)?;
    let server = select_named_server(&configuration, &endpoint.server, invocation)?;
    let authorized = authorize_server(&configuration, server)?;
    wait_for_owner_exit(
        &endpoint,
        parse_duration(&configuration.session.owner_startup_timeout),
    )
    .await?;
    let replacement = connect_or_start_owner(&configuration, &authorized, false, None).await?;
    Ok(success_envelope(
        invocation.command_path(),
        json!({
            "previousOwnerGeneration": previous_generation,
            "ownerGeneration": replacement.owner_generation
        }),
    ))
}

async fn wait_for_owner_exit(
    endpoint: &OwnerEndpoint,
    timeout: Duration,
) -> Result<(), ContractFailure> {
    let paths = OwnerStatePaths::new()?;
    let endpoint_path = paths.endpoint_path(&endpoint.session_identity);
    let owner_lock_path = paths.owner_lock_path(&endpoint.session_identity);
    let deadline = Instant::now() + timeout;
    loop {
        match read_endpoint(&endpoint_path) {
            Some(current) if current.owner_generation != endpoint.owner_generation => {
                let answer = probe_endpoint(&current, OWNER_PROBE_TIMEOUT).await;
                if answer.is_ok() {
                    return Ok(());
                }
            }
            None if owner_lock_is_free(&owner_lock_path) => return Ok(()),
            _ => {}
        }
        if Instant::now() >= deadline {
            return Err(owner_unavailable(
                &endpoint.session_identity,
                "restart_shutdown_deadline_exceeded",
            ));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn select_live_endpoint(
    invocation: &ParsedInvocation,
) -> Result<OwnerEndpoint, ContractFailure> {
    let endpoints = live_endpoints().await?;
    let selected = if let Some(generation) = invocation.positional_string(0) {
        endpoints
            .into_iter()
            .filter(|endpoint| endpoint.owner_generation == generation)
            .collect::<Vec<_>>()
    } else {
        let workspace_uri = invocation
            .option_path("--workspace")
            .map(|path| workspace_from_path(&path, true).map(|workspace| workspace.uri))
            .transpose()?;
        let server = invocation.option_string("--server");
        endpoints
            .into_iter()
            .filter(|endpoint| {
                workspace_uri
                    .as_ref()
                    .is_none_or(|workspace| workspace == &endpoint.workspace_uri)
                    && server
                        .as_ref()
                        .is_none_or(|server| server == &endpoint.server)
            })
            .collect::<Vec<_>>()
    };
    if selected.len() != 1 {
        return Err(session_selection_failure(
            if selected.is_empty() {
                "No live Owner matches the selector."
            } else {
                "The selector matches more than one live Owner."
            },
            selected
                .iter()
                .map(|endpoint| endpoint.owner_generation.clone())
                .collect(),
        ));
    }
    Ok(selected.into_iter().next().unwrap())
}

async fn live_endpoints() -> Result<Vec<OwnerEndpoint>, ContractFailure> {
    let paths = OwnerStatePaths::new()?;
    let entries = fs::read_dir(&paths.endpoints).map_err(|error| {
        owner_unavailable(
            "sid_0000000000000000000000000000000000000000000000000000000000000000",
            &error.to_string(),
        )
    })?;
    let mut endpoints = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(identity) = endpoint_identity_from_path(&path) else {
            continue;
        };
        let Some(endpoint) = read_endpoint(&path) else {
            remove_dead_endpoint(&path, &paths.owner_lock_path(identity));
            continue;
        };
        if endpoint.session_identity != identity {
            continue;
        }
        let answer = probe_endpoint(&endpoint, OWNER_PROBE_TIMEOUT).await;
        if answer.is_ok() {
            endpoints.push(endpoint);
        } else {
            remove_dead_endpoint(&path, &paths.owner_lock_path(identity));
        }
    }
    Ok(endpoints)
}

/// Drains live Owners whose authorization may have changed.
pub(crate) fn signal_workspace_owners(
    workspace_uri: &str,
    servers: &[String],
) -> (Vec<String>, Vec<String>) {
    run_async(async {
        let Ok(endpoints) = live_endpoints().await else {
            return (Vec::new(), Vec::new());
        };
        let mut signalled = Vec::new();
        let mut failures = Vec::new();
        for endpoint in endpoints.into_iter().filter(|endpoint| {
            endpoint.workspace_uri == workspace_uri
                && servers.iter().any(|server| server == &endpoint.server)
        }) {
            let generation = endpoint.owner_generation.clone();
            match send_owner_request(&endpoint, OwnerRequest::Stop { force: false }).await {
                Ok(_) => signalled.push(generation),
                Err(_) => failures.push(generation),
            }
        }
        signalled.sort();
        failures.sort();
        (signalled, failures)
    })
}

/// Refreshes open Documents after a committed external Workspace mutation.
pub(crate) fn refresh_workspace_owners(
    workspace_uri: &str,
    server: Option<&str>,
    session_identity: Option<&str>,
    file_operations: &[Value],
) -> (Vec<String>, Vec<String>) {
    run_async(async {
        let Ok(endpoints) = live_endpoints().await else {
            return (Vec::new(), Vec::new());
        };
        let mut refreshed = Vec::new();
        let mut failures = Vec::new();
        for endpoint in endpoints.into_iter().filter(|endpoint| {
            endpoint.workspace_uri == workspace_uri
                && server.is_none_or(|server| server == endpoint.server)
                && session_identity
                    .is_none_or(|session_identity| session_identity == endpoint.session_identity)
        }) {
            let generation = endpoint.owner_generation.clone();
            match send_owner_request(
                &endpoint,
                OwnerRequest::RefreshDocuments {
                    file_operations: file_operations.to_vec(),
                },
            )
            .await
            {
                Ok(result) if result["delivered"].as_bool() == Some(true) => {
                    refreshed.push(generation)
                }
                _ => failures.push(generation),
            }
        }
        refreshed.sort();
        failures.sort();
        (refreshed, failures)
    })
}

async fn probe_endpoint(
    endpoint: &OwnerEndpoint,
    timeout: Duration,
) -> Result<(), ContractFailure> {
    let mut sent = false;
    let status = exchange_frames(endpoint, OwnerRequest::Status, None, &mut sent);
    let status = tokio::time::timeout(timeout, status)
        .await
        .map_err(|_| owner_unavailable(&endpoint.session_identity, "probe_timed_out"))?
        .map_err(|error| owner_unavailable(&endpoint.session_identity, &error.to_string()))?;
    let generation = status
        .result
        .as_ref()
        .map(|status| &status["ownerGeneration"]);
    if generation.is_some_and(|generation| generation == &endpoint.owner_generation) {
        Ok(())
    } else {
        Err(owner_unavailable(
            &endpoint.session_identity,
            "generation_mismatch",
        ))
    }
}

async fn send_owner_request(
    endpoint: &OwnerEndpoint,
    request: OwnerRequest,
) -> Result<Value, ContractFailure> {
    send_owner_request_with_queue_deadline(endpoint, request, None).await
}

async fn send_owner_request_with_queue_deadline(
    endpoint: &OwnerEndpoint,
    request: OwnerRequest,
    queue_deadline: Option<QueueDeadline>,
) -> Result<Value, ContractFailure> {
    let response =
        exchange_owner_request(endpoint, request, queue_deadline, Duration::ZERO).await?;
    if response.ok {
        Ok(response.result.unwrap_or(Value::Null))
    } else {
        Err(contract_failure_from_owner(
            response.error.unwrap_or_else(|| json!({})),
        ))
    }
}

/// Ends with the answer, with an Owner that fell silent, or `answer_time` after the deadline. A
/// request that was sent and may have had an effect then fails with uncertain delivery; nothing is
/// sent twice.
async fn exchange_owner_request(
    endpoint: &OwnerEndpoint,
    request: OwnerRequest,
    queue_deadline: Option<QueueDeadline>,
    answer_time: Duration,
) -> Result<OwnerResponse, ContractFailure> {
    if endpoint.owner_protocol_version != OWNER_PROTOCOL_VERSION {
        return Err(ContractFailure {
            exit_code: 4,
            category: "unavailable",
            code: "owner_protocol_incompatible",
            message: "The Owner protocol version is incompatible with this client.".to_owned(),
            stage: "discover_owner",
            delivery: "not_sent",
            retry: "after_change",
            data: json!({
                "clientVersion": OWNER_PROTOCOL_VERSION,
                "ownerVersion": endpoint.owner_protocol_version,
                "ownerGeneration": endpoint.owner_generation
            }),
        });
    }
    let remaining = queue_deadline
        .map(|deadline| deadline.remaining())
        .transpose()?;
    let has_effect = request.has_effect();
    let mut sent = false;
    let expired = async {
        match remaining {
            Some(remaining) => tokio::time::sleep(remaining.saturating_add(answer_time)).await,
            None => std::future::pending().await,
        }
    };
    let (reason, deadline) = tokio::select! {
        biased;
        response = exchange_frames(endpoint, request, remaining, &mut sent) => match response {
            Ok(response) => return Ok(response),
            Err(error) => (error.to_string(), None),
        },
        () = owner_silence(endpoint) => (OWNER_NOT_RESPONDING.to_owned(), None),
        () = expired => (OWNER_NOT_RESPONDING.to_owned(), queue_deadline),
    };
    let uncertain = sent && has_effect;
    if let Some(deadline) = deadline
        && !uncertain
    {
        return Err(deadline.exceeded());
    }
    Err(owner_exchange_failure(endpoint, &reason, uncertain))
}

/// Sets `sent` once the whole request is on its way: a part of one is never acted on.
async fn exchange_frames(
    endpoint: &OwnerEndpoint,
    request: OwnerRequest,
    queue_deadline: Option<Duration>,
    sent: &mut bool,
) -> io::Result<OwnerResponse> {
    let authenticated = AuthenticatedOwnerRequest {
        owner_protocol_version: OWNER_PROTOCOL_VERSION,
        session_identity: endpoint.session_identity.clone(),
        owner_generation: endpoint.owner_generation.clone(),
        token: endpoint.token.clone(),
        queue_deadline_ms: queue_deadline.map(|deadline| deadline.as_millis() as u64),
        request,
    };
    // Before it connects: the Owner drops a connection that sends nothing, and this may take long.
    let message = encode_owner_message(&authenticated)?;
    let mut stream = TcpStream::connect(&endpoint.address).await?;
    write_owner_frame(&mut stream, &message).await?;
    *sent = true;
    let response: OwnerResponse = read_owner_message(&mut stream).await?;
    if response.owner_protocol_version != OWNER_PROTOCOL_VERSION
        || response.owner_generation != endpoint.owner_generation
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "response_identity_mismatch",
        ));
    }
    Ok(response)
}

/// Completes when the Owner has answered no status request for `OWNER_SILENCE_LIMIT`. A live Owner
/// answers one at any time, also while a long request runs, so no request needs a time limit of its
/// own.
async fn owner_silence(endpoint: &OwnerEndpoint) {
    let mut answered = Instant::now();
    while answered.elapsed() < OWNER_SILENCE_LIMIT {
        tokio::time::sleep(OWNER_PROBE_INTERVAL).await;
        let patience = OWNER_SILENCE_LIMIT.saturating_sub(answered.elapsed());
        let answer = probe_endpoint(endpoint, patience).await;
        if answer.is_ok() {
            answered = Instant::now();
        }
    }
}

/// Whether this executable answers the hidden `__owner` argument.
pub(crate) static OWNER_ENTRYPOINT_REGISTERED: AtomicBool = AtomicBool::new(false);

fn spawn_detached_owner(
    authorized: &AuthorizedServer,
    workspace: &Path,
    endpoint_path: &Path,
    owner_lock_path: &Path,
    launch_path: &Path,
) -> Result<(), ContractFailure> {
    // `current_exe()` of a program that does not answer `__owner` would run that program again.
    if !OWNER_ENTRYPOINT_REGISTERED.load(Ordering::Relaxed) {
        return Err(ContractFailure {
            exit_code: 8,
            category: "internal",
            code: "owner_entrypoint_missing",
            message: "The embedding program does not call lspctl::owner_entrypoint first in main."
                .to_owned(),
            stage: "start_server",
            delivery: "not_sent",
            retry: "never",
            data: json!({"server": authorized.server.name}),
        });
    }
    let executable = std::env::current_exe().map_err(|error| {
        owner_unavailable(
            &authorized.session_identity,
            &format!("current_executable: {error}"),
        )
    })?;
    let mut command = Command::new(executable);
    command
        .arg("__owner")
        .arg(workspace)
        .arg(&authorized.executable)
        .arg(endpoint_path)
        .arg(owner_lock_path)
        .arg(launch_path)
        .arg("1")
        .current_dir(&authorized.cwd)
        .env_clear()
        .envs(authorized.child_environment.iter().cloned())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    detach_command(&mut command);
    #[cfg(windows)]
    disable_standard_stream_inheritance().map_err(|error| {
        owner_unavailable(
            &authorized.session_identity,
            &format!("standard_stream_detachment_failed: {error}"),
        )
    })?;
    command
        .spawn()
        .map(|_| ())
        .map_err(|error| ContractFailure {
            exit_code: 5,
            category: "query",
            code: "server_start_failed",
            message: "The background Owner process could not start.".to_owned(),
            stage: "start_server",
            delivery: "not_sent",
            retry: "after_change",
            data: json!({
                "server": authorized.server.name,
                "executable": authorized.executable,
                "osCode": error.raw_os_error()
            }),
        })
}

#[cfg(unix)]
fn detach_command(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
}

#[cfg(windows)]
fn detach_command(command: &mut Command) {
    use std::os::windows::process::CommandExt;
    const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
    const DETACHED_PROCESS: u32 = 0x0000_0008;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    command.creation_flags(CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS | CREATE_NO_WINDOW);
}

#[cfg(windows)]
fn disable_standard_stream_inheritance() -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{
        HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation,
    };

    for handle in [
        std::io::stdin().as_raw_handle(),
        std::io::stdout().as_raw_handle(),
        std::io::stderr().as_raw_handle(),
    ] {
        let handle = handle.cast::<std::ffi::c_void>() as HANDLE;
        if !handle.is_null()
            && handle != INVALID_HANDLE_VALUE
            && unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) } == 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn detach_command(_command: &mut Command) {}

struct OwnerStatePaths {
    endpoints: PathBuf,
    locks: PathBuf,
    launches: PathBuf,
}

impl OwnerStatePaths {
    fn new() -> Result<Self, ContractFailure> {
        let root = resolved_user_state_directory()
            .ok_or_else(|| {
                owner_unavailable(
                    "sid_0000000000000000000000000000000000000000000000000000000000000000",
                    "user_state_directory_unavailable",
                )
            })?
            .join("owners");
        let paths = Self {
            endpoints: root.join("endpoints"),
            locks: root.join("locks"),
            launches: root.join("launches"),
        };
        for path in [&paths.endpoints, &paths.locks, &paths.launches] {
            fs::create_dir_all(path).map_err(|error| {
                owner_unavailable(
                    "sid_0000000000000000000000000000000000000000000000000000000000000000",
                    &error.to_string(),
                )
            })?;
            crate::state_permissions::restrict_directory(path).map_err(|error| {
                owner_unavailable(
                    "sid_0000000000000000000000000000000000000000000000000000000000000000",
                    &error.to_string(),
                )
            })?;
        }
        Ok(paths)
    }

    fn endpoint_path(&self, identity: &str) -> PathBuf {
        self.endpoints.join(format!("{identity}.json"))
    }
    fn owner_lock_path(&self, identity: &str) -> PathBuf {
        self.locks.join(format!("{identity}.lock"))
    }
    fn startup_lock_path(&self, identity: &str) -> PathBuf {
        self.locks.join(format!("{identity}.startup.lock"))
    }
    fn launch_path(&self, generation: &str) -> PathBuf {
        self.launches.join(format!("{generation}.json"))
    }
}

fn open_startup_lock(path: &Path) -> Result<std::fs::File, ContractFailure> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| {
            owner_unavailable(
                "sid_0000000000000000000000000000000000000000000000000000000000000000",
                &error.to_string(),
            )
        })?;
    crate::state_permissions::restrict_file(path).map_err(|error| {
        owner_unavailable(
            "sid_0000000000000000000000000000000000000000000000000000000000000000",
            &format!("startup_lock_permissions_failed: {error}"),
        )
    })?;
    Ok(file)
}

fn try_startup_lock(file: &std::fs::File) -> Result<bool, ContractFailure> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(std::fs::TryLockError::WouldBlock) => Ok(false),
        Err(error) => Err(owner_unavailable(
            "sid_0000000000000000000000000000000000000000000000000000000000000000",
            &error.to_string(),
        )),
    }
}

fn owner_lock_is_free(path: &Path) -> bool {
    take_free_owner_lock(path).is_some()
}

fn take_free_owner_lock(path: &Path) -> Option<std::fs::File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .ok()?;
    crate::state_permissions::restrict_file(path).ok()?;
    file.try_lock().ok()?;
    Some(file)
}

/// Holds the lock while it deletes: an Owner that started in between would lose its endpoint, and
/// nobody could reach it or start another.
///
/// Returns whether no Owner lives.
fn remove_dead_endpoint(endpoint_path: &Path, owner_lock_path: &Path) -> bool {
    let owner_lock = take_free_owner_lock(owner_lock_path);
    if owner_lock.is_some() {
        let _ = fs::remove_file(endpoint_path);
    }
    owner_lock.is_some()
}

fn write_private_json(path: &Path, value: &impl serde::Serialize) -> io::Result<()> {
    let mut file = AtomicWriteFile::options().open(path)?;
    serde_json::to_writer(&mut file, value).map_err(io::Error::other)?;
    file.flush()?;
    file.commit()?;
    crate::state_permissions::restrict_file(path)
}

fn read_endpoint(path: &Path) -> Option<OwnerEndpoint> {
    let bytes = fs::read(path).ok()?;
    let endpoint: OwnerEndpoint = serde_json::from_slice(&bytes).ok()?;
    (endpoint.format_version == 1).then_some(endpoint)
}

fn endpoint_identity_from_path(path: &Path) -> Option<&str> {
    let identity = path.file_stem()?.to_str()?;
    (identity.len() == 68
        && identity.starts_with("sid_")
        && identity[4..].bytes().all(|byte| byte.is_ascii_hexdigit()))
    .then_some(identity)
}

fn random_hex(bytes: usize) -> Result<String, ContractFailure> {
    let mut random = vec![0; bytes];
    getrandom::fill(&mut random).map_err(|error| {
        owner_unavailable(
            "sid_0000000000000000000000000000000000000000000000000000000000000000",
            &format!("secure_random_failed: {error}"),
        )
    })?;
    Ok(hex::encode(random))
}

fn duration_millis(value: &str) -> u64 {
    parse_duration(value).as_millis() as u64
}

fn success_envelope(command: &[String], result: Value) -> Value {
    json!({"schemaVersion": 1, "ok": true, "command": command, "result": result})
}

fn contract_failure_from_owner(error: Value) -> ContractFailure {
    let code = error
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or("owner_unavailable");
    ContractFailure {
        exit_code: match error.get("category").and_then(Value::as_str) {
            Some("blocked") => 3,
            Some("unavailable") => 4,
            Some("query") => 5,
            _ => 70,
        },
        category: leak_contract_string(
            error
                .get("category")
                .and_then(Value::as_str)
                .unwrap_or("internal"),
        ),
        code: leak_contract_string(code),
        message: error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("The Owner request failed.")
            .to_owned(),
        stage: leak_contract_string(
            error
                .get("stage")
                .and_then(Value::as_str)
                .unwrap_or("discover_owner"),
        ),
        delivery: leak_contract_string(
            error
                .get("delivery")
                .and_then(Value::as_str)
                .unwrap_or("not_sent"),
        ),
        retry: leak_contract_string(error.get("retry").and_then(Value::as_str).unwrap_or("safe")),
        data: error.get("data").cloned().unwrap_or_else(|| json!({})),
    }
}

fn dispatch_failure_from_owner(mut error: Value) -> DispatchFailure {
    let server_error = error
        .as_object_mut()
        .and_then(|error| error.remove("serverError"));
    let trace = error
        .as_object_mut()
        .and_then(|error| error.remove("trace"));
    let apply_edit_ledger = error
        .as_object_mut()
        .and_then(|error| error.remove("applyEditLedger"))
        .and_then(|ledger| ledger.as_array().cloned())
        .unwrap_or_default();
    let partial_results = error
        .as_object_mut()
        .and_then(|error| error.remove("partialResult"))
        .and_then(|partial| partial.get("items").and_then(Value::as_array).cloned())
        .unwrap_or_default();
    DispatchFailure {
        failure: contract_failure_from_owner(error),
        server_error,
        partial_results,
        trace,
        apply_edit_ledger,
    }
}

fn leak_contract_string(value: &str) -> &'static str {
    Box::leak(value.to_owned().into_boxed_str())
}

fn owner_unavailable(identity: &str, reason: &str) -> ContractFailure {
    ContractFailure {
        exit_code: 4,
        category: "unavailable",
        code: "owner_unavailable",
        message: "The background Owner is unavailable.".to_owned(),
        stage: "discover_owner",
        delivery: "not_sent",
        retry: "safe",
        data: json!({"sessionIdentity": identity, "reason": reason}),
    }
}

fn owner_exchange_failure(
    endpoint: &OwnerEndpoint,
    reason: &str,
    uncertain: bool,
) -> ContractFailure {
    OwnerStatePaths::new()
        .ok()
        .and_then(|paths| read_endpoint(&paths.endpoint_path(&endpoint.session_identity)))
        .filter(|current| {
            current.session_identity == endpoint.session_identity
                && current.owner_generation == endpoint.owner_generation
                && current.token == endpoint.token
                && current.state == "failed"
        })
        .and_then(|current| current.failure)
        .map(contract_failure_from_owner)
        .unwrap_or_else(|| {
            if !uncertain {
                return owner_unavailable(&endpoint.session_identity, reason);
            }
            ContractFailure {
                exit_code: 5,
                category: "query",
                code: "transport_failed",
                message:
                    "The background Owner gave no valid answer to a request it may have received."
                        .to_owned(),
                stage: "await_response",
                delivery: "uncertain",
                retry: "unsafe",
                data: json!({"reason": reason}),
            }
        })
}

fn session_selection_failure(reason: &str, candidates: Vec<String>) -> ContractFailure {
    ContractFailure {
        exit_code: 4,
        category: "unavailable",
        code: "session_selection_failed",
        message: "The Session selector did not resolve one live Owner.".to_owned(),
        stage: "discover_owner",
        delivery: "not_applicable",
        retry: "after_change",
        data: json!({"reason": reason, "candidates": candidates}),
    }
}

fn run_async<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Tokio runtime construction is infallible on supported platforms")
        .block_on(future)
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn owner_that_starts_beside_a_client_keeps_its_endpoint() {
        let root = tempfile::TempDir::new().unwrap();
        let [endpoint, lock] = ["endpoint", "lock"].map(|name| root.path().join(name));
        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    remove_dead_endpoint(&endpoint, &lock);
                }
            });
            let mut lost = 0;
            for _ in 0..500 {
                let mut owner_lock = None;
                while owner_lock.is_none() {
                    owner_lock = take_free_owner_lock(&lock);
                }
                fs::write(&endpoint, "").unwrap();
                thread::sleep(Duration::from_micros(100));
                lost += usize::from(!endpoint.exists());
            }
            done.store(true, Ordering::Relaxed);
            assert_eq!(lost, 0);
        });
    }
}
