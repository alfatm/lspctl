#![allow(clippy::result_large_err)]

use std::{
    collections::BTreeMap,
    ffi::OsString,
    fmt,
    ops::Range,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    cli::{ParsedInvocation, is_prefixed_hex},
    configuration::{
        authorize_server, load_configuration, resolved_user_config_path, select_configured_server,
    },
    contract::{ContractFailure, INPUT_ERROR_EXIT_CODE, INTERNAL_ERROR_EXIT_CODE},
    mutation::{
        ExpectedDigests, create_guarded_preview, dispatch_mutation_command, missing_targets,
        require_own_record,
    },
    query::QueryExecutionFailure,
    session::{
        dispatch_definitions, dispatch_guarded_rename, dispatch_owner_query_command,
        dispatch_session_command, dispatch_symbols_of,
    },
    workspace::workspace_from_path,
};
pub use crate::{mutation::ExpectedTarget, workspace::PositionEncoding};

/// A classified failure, with the same fields as the `error` object of the command line.
#[derive(Debug, Clone)]
pub struct Failure {
    pub exit_code: u8,
    pub category: String,
    pub code: String,
    pub message: String,
    pub stage: String,
    pub delivery: String,
    pub retry: String,
    pub data: Value,
    pub server_error: Option<Value>,
    pub partial_result: Option<Value>,
}

impl fmt::Display for Failure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for Failure {}

impl From<ContractFailure> for Failure {
    fn from(failure: ContractFailure) -> Self {
        Self {
            exit_code: failure.exit_code,
            category: failure.category.to_owned(),
            code: failure.code.to_owned(),
            message: failure.message,
            stage: failure.stage.to_owned(),
            delivery: failure.delivery.to_owned(),
            retry: failure.retry.to_owned(),
            data: failure.data,
            server_error: None,
            partial_result: None,
        }
    }
}

impl From<QueryExecutionFailure> for Failure {
    fn from(failure: QueryExecutionFailure) -> Self {
        Self {
            server_error: failure.server_error,
            partial_result: failure.partial_result,
            ..failure.failure.into()
        }
    }
}

/// Zero-based line and Unicode-scalar column, as the lspctl command line takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourcePosition {
    pub line: u32,
    pub column: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentEvidence {
    pub uri: String,
    pub digest: String,
    pub version: i64,
}

/// Which live session answered, and which file bytes it had been shown.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ServerStatus {
    /// `ok`, `warning` or `error`. With `error` it may know nothing of the Workspace, and still answer
    /// every query with success.
    pub health: String,
    /// Whether it has loaded and indexed all it is going to.
    pub quiescent: bool,
    pub message: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Evidence {
    pub workspace_uri: String,
    pub server: String,
    pub session_identity: String,
    pub owner_generation: String,
    /// The encoding of every position inside the result.
    pub position_encoding: PositionEncoding,
    pub documents: Vec<DocumentEvidence>,
    /// Work the server reported as running when it answered: an empty result may then be
    /// incomplete.
    pub progress: Vec<Value>,
    /// What the server last said of itself; `None` for one that never does.
    pub server_status: Option<ServerStatus>,
    /// Open Documents that could not be read again, so the server no longer holds them.
    pub refresh_failures: Vec<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Page {
    pub offset: usize,
    pub returned: usize,
    pub complete: bool,
}

#[derive(Debug, Clone)]
pub struct DiagnosticState {
    pub source: String,
    pub fresh: bool,
    pub complete: bool,
    pub workspace_complete: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    /// The LSP-shaped result, as in the command line's `result`.
    pub result: Value,
    pub evidence: Evidence,
    pub page: Option<Page>,
    pub diagnostics: Option<DiagnosticState>,
}

/// Where the configuration comes from, and whether each server it declares could be started.
#[derive(Debug, Clone)]
pub struct Setup {
    /// Need not exist.
    pub user_config: PathBuf,
    /// Need not exist.
    pub project_config: PathBuf,
    pub servers: Vec<ServerSetup>,
}

#[derive(Debug, Clone)]
pub struct ServerSetup {
    pub name: String,
    /// Answers the queries that name neither a server nor a file.
    pub default: bool,
    /// Extensions of the files it answers for.
    pub extensions: Vec<String>,
    /// The executable a query would start, or the refusal it would give: a missing executable or
    /// Trust.
    pub executable: Result<PathBuf, Failure>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildInfo {
    pub version: &'static str,
    pub commit: &'static str,
    pub owner_protocol_version: u32,
    pub capability_profile_version: u32,
}

/// The build facts `lspctl version` reports.
pub fn build_info() -> BuildInfo {
    BuildInfo {
        version: env!("CARGO_PKG_VERSION"),
        commit: env!("LSPCTL_BUILD_COMMIT"),
        owner_protocol_version: 1,
        capability_profile_version: 1,
    }
}

/// The most places of one `Backend::definitions`. Their requests are written before an answer is read,
/// so together they must fit the buffer of a pipe.
pub const MAX_PLACES: usize = 64;

/// One Workspace and server selection. Calls block, and panic inside an async runtime.
#[derive(Debug, Clone)]
pub struct Backend {
    workspace: PathBuf,
    workspace_uri: String,
    server: Option<String>,
    deadline: Option<String>,
}

impl Backend {
    /// `deadline` bounds the wait before dispatch, like `--deadline`. `docs/library.md` states when a
    /// call ends after that.
    pub fn open(
        workspace: &Path,
        server: Option<&str>,
        deadline: Option<Duration>,
    ) -> Result<Self, Failure> {
        let deadline = deadline.map(deadline_option).transpose()?;
        let workspace = workspace_from_path(workspace, true)?;
        Ok(Self {
            workspace: workspace.root,
            workspace_uri: workspace.uri,
            server: server.map(str::to_owned),
            deadline,
        })
    }

    pub fn workspace(&self) -> &Path {
        &self.workspace
    }

    pub fn workspace_uri(&self) -> &str {
        &self.workspace_uri
    }

    pub fn capabilities(&self) -> Result<QueryResult, Failure> {
        self.query("capabilities", vec![("--raw", OsString::new())])
    }

    pub fn document_symbols(&self, file: &Path) -> Result<QueryResult, Failure> {
        self.query("document-symbols", vec![self.file_option(file)])
    }

    /// `document_symbols` of up to `MAX_PLACES` files at once, in their order: for a server that takes
    /// its time for each, as the Svelte one waits a second. `time` and the failures are those of
    /// `definitions`. The evidence of each answer names all the files that are still open after them.
    pub fn symbols_of(
        &self,
        files: &[&Path],
        time: Duration,
    ) -> Result<Vec<Result<QueryResult, Failure>>, Failure> {
        if files.len() > MAX_PLACES {
            return Err(input_failure(&format!(
                "At most {MAX_PLACES} files can be asked about at once."
            )));
        }
        let Some(first) = files.first() else {
            return Ok(Vec::new());
        };
        let options = vec![self.file_option(first)];
        let invocation = self.invocation(&["document-symbols"], options, None);
        let files: Vec<_> = files.iter().map(|file| self.workspace.join(file)).collect();
        let (answers, context) = dispatch_symbols_of(&invocation, &files, time)?;
        let answered = answers.iter().any(Result::is_ok);
        let evidence = answered.then(|| evidence(&json!({"context": context})));
        let evidence = evidence.transpose()?;
        let answers = answers.into_iter().map(|answer| {
            let evidence = evidence.clone().ok_or_else(|| malformed("/context"));
            Ok(QueryResult {
                result: answer?,
                evidence: evidence?,
                page: None,
                diagnostics: None,
            })
        });
        Ok(answers.collect())
    }

    pub fn workspace_symbols(&self, query: &str, limit: usize) -> Result<QueryResult, Failure> {
        self.query(
            "workspace-symbols",
            vec![("--query", query.into()), limit_option(limit)],
        )
    }

    pub fn definition(&self, file: &Path, at: SourcePosition) -> Result<QueryResult, Failure> {
        self.query("definition", self.position_options(file, at))
    }

    /// `definition` for up to `MAX_PLACES` places at once, in their order. One round trip, one refresh
    /// of the open Documents and one check after the last answer serve all of them, so many places
    /// cost little more than one. What is wrong with a single place fails that alone, and so does a
    /// place without an answer after `time`, or after the configured `request_timeout` if that is
    /// shorter. Where no server was named, the file of the first place selects it.
    pub fn definitions(
        &self,
        places: &[(&Path, SourcePosition)],
        time: Duration,
    ) -> Result<Vec<Result<Value, Failure>>, Failure> {
        if places.len() > MAX_PLACES {
            return Err(input_failure(&format!(
                "At most {MAX_PLACES} places can be asked about at once."
            )));
        }
        let Some((first, _)) = places.first() else {
            return Ok(Vec::new());
        };
        let invocation = self.invocation(&["definition"], vec![self.file_option(first)], None);
        let places = places.iter().map(|(file, at)| {
            let file = self.workspace.join(file);
            (file, at.line, at.column)
        });
        let answers = dispatch_definitions(&invocation, &places.collect::<Vec<_>>(), time)?;
        let answers = answers.into_iter();
        Ok(answers
            .map(|answer| answer.map_err(Failure::from))
            .collect())
    }

    pub fn declaration(&self, file: &Path, at: SourcePosition) -> Result<QueryResult, Failure> {
        self.query("declaration", self.position_options(file, at))
    }

    pub fn type_definition(&self, file: &Path, at: SourcePosition) -> Result<QueryResult, Failure> {
        self.query("type-definition", self.position_options(file, at))
    }

    pub fn implementation(&self, file: &Path, at: SourcePosition) -> Result<QueryResult, Failure> {
        self.query("implementation", self.position_options(file, at))
    }

    pub fn prepare_rename(&self, file: &Path, at: SourcePosition) -> Result<QueryResult, Failure> {
        self.query("prepare-rename", self.position_options(file, at))
    }

    pub fn hover(&self, file: &Path, at: SourcePosition) -> Result<QueryResult, Failure> {
        self.query("hover", self.position_options(file, at))
    }

    pub fn references(
        &self,
        file: &Path,
        at: SourcePosition,
        include_declaration: bool,
        limit: usize,
    ) -> Result<QueryResult, Failure> {
        let mut options = self.position_options(file, at);
        options.push((
            "--include-declaration",
            include_declaration.to_string().into(),
        ));
        options.push(limit_option(limit));
        self.query("references", options)
    }

    /// The `CallHierarchyItem`s of the name at a place; none where no function stands.
    pub fn call_hierarchy(&self, file: &Path, at: SourcePosition) -> Result<QueryResult, Failure> {
        self.query("prepare-call-hierarchy", self.position_options(file, at))
    }

    /// Who calls `item`, which is one of an earlier answer, unchanged. `file` is the one it is in.
    pub fn incoming_calls(&self, file: &Path, item: &Value) -> Result<QueryResult, Failure> {
        self.query("incoming-calls", self.item_options(file, item))
    }

    /// What `item` calls; see `incoming_calls`.
    pub fn outgoing_calls(&self, file: &Path, item: &Value) -> Result<QueryResult, Failure> {
        self.query("outgoing-calls", self.item_options(file, item))
    }

    /// The `CodeAction`s and `Command`s for a range, whose end is not before its start. `context` is a
    /// `CodeActionContext`.
    pub fn code_actions(
        &self,
        file: &Path,
        range: Range<SourcePosition>,
        context: &Value,
        limit: usize,
    ) -> Result<QueryResult, Failure> {
        let number = |number: u32| OsString::from(number.to_string());
        self.query(
            "code-actions",
            vec![
                self.file_option(file),
                ("--start-line", number(range.start.line)),
                ("--start-column", number(range.start.column)),
                ("--end-line", number(range.end.line)),
                ("--end-column", number(range.end.column)),
                ("--context-json", context.to_string().into()),
                limit_option(limit),
            ],
        )
    }

    /// `action`, which is one of an earlier answer about `file`, unchanged, with the edit the server
    /// had left out. Makes no Preview: `preview_edit` takes the edit.
    pub fn resolve_code_action(&self, file: &Path, action: &Value) -> Result<QueryResult, Failure> {
        self.query(
            "resolved-code-action",
            vec![
                self.file_option(file),
                ("--action-json", action.to_string().into()),
            ],
        )
    }

    /// Runs a command that the server offers. Edits that it sends back are refused, but nobody knows what
    /// it does itself: only for a command that is known to change no file.
    pub fn execute_command(
        &self,
        command: &str,
        arguments: &[Value],
    ) -> Result<QueryResult, Failure> {
        let arguments = Value::from(arguments).to_string();
        self.query(
            "execute-command",
            vec![
                ("--command", command.into()),
                ("--arguments-json", arguments.into()),
            ],
        )
    }

    pub fn document_diagnostics(&self, file: &Path) -> Result<QueryResult, Failure> {
        self.query("document-diagnostics", vec![self.file_option(file)])
    }

    pub fn workspace_diagnostics(&self, limit: usize) -> Result<QueryResult, Failure> {
        self.query("workspace-diagnostics", vec![limit_option(limit)])
    }

    pub fn published_diagnostics(&self, file: &Path, limit: usize) -> Result<QueryResult, Failure> {
        self.query(
            "published-diagnostics",
            vec![self.file_option(file), limit_option(limit)],
        )
    }

    /// Judges every declared server as a query would, and starts none.
    pub fn setup(&self) -> Result<Setup, Failure> {
        let configuration = load_configuration(&self.workspace, false)?;
        let servers = configuration
            .servers
            .keys()
            .map(|name| ServerSetup {
                name: name.clone(),
                default: configuration.default_server.as_ref() == Some(name),
                extensions: configuration
                    .routes
                    .iter()
                    .filter(|route| route.server == *name)
                    .flat_map(|route| route.extensions.clone())
                    .collect(),
                executable: select_configured_server(&configuration, name)
                    .and_then(|server| authorize_server(&configuration, server))
                    .map(|authorized| authorized.executable)
                    .map_err(Failure::from),
            })
            .collect();
        Ok(Setup {
            user_config: resolved_user_config_path()?,
            project_config: configuration.project_path,
            servers,
        })
    }

    /// Live Owners of this Workspace, and of the selected server when one was given.
    pub fn sessions(&self) -> Result<Value, Failure> {
        let invocation = self.invocation(&["session", "list"], vec![], None);
        let envelope = dispatch_session_command(&invocation)?;
        take_result(envelope)
    }

    pub fn preview_show(&self, id: &str) -> Result<Value, Failure> {
        let envelope = self.mutation(&["preview", "show"], Some((id, &["prv_"])))?;
        take_result(envelope)
    }

    pub fn preview_discard(&self, id: &str) -> Result<Value, Failure> {
        let envelope = self.mutation(&["preview", "discard"], Some((id, &["prv_"])))?;
        take_result(envelope)
    }

    /// Returns the whole envelope, because its `warnings` stand beside the `result`.
    pub fn apply(&self, id: &str) -> Result<Value, Failure> {
        self.mutation(&["apply"], Some((id, &["prv_"])))
    }

    pub fn receipt_show(&self, id: &str) -> Result<Value, Failure> {
        let envelope = self.mutation(&["receipt", "show"], Some((id, &["prv_", "rcp_"])))?;
        take_result(envelope)
    }

    pub fn recovery_status(&self) -> Result<Value, Failure> {
        let envelope = self.mutation(&["recovery", "status"], None)?;
        take_result(envelope)
    }

    fn file_option(&self, file: &Path) -> (&'static str, OsString) {
        ("--file", self.workspace.join(file).into_os_string())
    }

    fn position_options(&self, file: &Path, at: SourcePosition) -> Vec<(&'static str, OsString)> {
        vec![
            self.file_option(file),
            ("--line", at.line.to_string().into()),
            ("--column", at.column.to_string().into()),
        ]
    }

    fn item_options(&self, file: &Path, item: &Value) -> Vec<(&'static str, OsString)> {
        vec![
            self.file_option(file),
            ("--item-json", item.to_string().into()),
        ]
    }

    fn query(
        &self,
        command: &str,
        options: Vec<(&'static str, OsString)>,
    ) -> Result<QueryResult, Failure> {
        let invocation = self.invocation(&[command], options, None);
        let envelope = dispatch_owner_query_command(&invocation)?;
        query_result(envelope)
    }

    fn mutation(&self, command: &[&str], id: Option<(&str, &[&str])>) -> Result<Value, Failure> {
        if let Some((id, prefixes)) = id
            && !prefixes
                .iter()
                .any(|prefix| is_prefixed_hex(id, prefix, 32))
        {
            return Err(input_failure(&format!(
                "The identifier must be {} followed by 32 lowercase hex digits.",
                prefixes.join(" or ")
            )));
        }
        if let Some((id, _)) = id {
            require_own_record(command, id, &self.workspace_uri)?;
        }
        let invocation = self.invocation(command, vec![], id.map(|(id, _)| id));
        let envelope = dispatch_mutation_command(&invocation)?;
        Ok(envelope)
    }

    fn invocation(
        &self,
        command: &[&str],
        options: Vec<(&'static str, OsString)>,
        positional: Option<&str>,
    ) -> ParsedInvocation {
        let selection = [
            Some(("--workspace", self.workspace.clone().into_os_string())),
            self.server
                .as_ref()
                .map(|server| ("--server", server.into())),
            self.deadline
                .as_ref()
                .map(|deadline| ("--deadline", deadline.into())),
        ];
        ParsedInvocation {
            command: command.iter().map(|part| (*part).to_owned()).collect(),
            options: selection
                .into_iter()
                .flatten()
                .chain(options)
                .map(|(name, value)| (name.to_owned(), vec![value]))
                .collect::<BTreeMap<_, _>>(),
            positionals: positional.into_iter().map(OsString::from).collect(),
        }
    }

    /// Plans a caller-built WorkspaceEdit. `evidence` is that of the query the edit's ranges come
    /// from. `None`: the edit changes nothing.
    pub fn preview_edit(
        &self,
        edit: &Value,
        evidence: &Evidence,
        expected: &[ExpectedTarget],
    ) -> Result<Option<Value>, Failure> {
        let expected = self.expected_digests(expected)?;
        let invocation = self.invocation(&["preview", "create"], vec![], None);
        let preview = create_guarded_preview(&invocation, edit, evidence, &expected)?;
        Ok((!preview.is_null()).then_some(preview))
    }

    /// `textDocument/rename`, with every expected target synchronised before the request.
    pub fn rename(
        &self,
        file: &Path,
        at: SourcePosition,
        new_name: &str,
        expected: &[ExpectedTarget],
    ) -> Result<Option<Value>, Failure> {
        let expected = self.expected_digests(expected)?;
        let target = dunce::canonicalize(self.workspace.join(file));
        if !target.is_ok_and(|target| expected.contains_key(&target)) {
            return Err(input_failure(
                "The file of the rename must be one of the expected targets.",
            ));
        }
        let mut options = self.position_options(file, at);
        options.push(("--new-name", new_name.into()));
        let invocation = self.invocation(&["rename"], options, None);
        let envelope = dispatch_guarded_rename(&invocation, &expected)?;
        let preview = take_result(envelope)?;
        Ok((!preview.is_null()).then_some(preview))
    }

    fn expected_digests(&self, targets: &[ExpectedTarget]) -> Result<ExpectedDigests, Failure> {
        if targets.is_empty() {
            return Err(input_failure("At least one expected target is required."));
        }
        let mut expected = ExpectedDigests::new();
        let mut missing = Vec::new();
        for target in targets {
            if !is_prefixed_hex(&target.digest, "sha256:", 64) {
                return Err(input_failure(
                    "An expected digest must be sha256: followed by 64 lowercase hex digits.",
                ));
            }
            let Ok(path) = dunce::canonicalize(self.workspace.join(&target.path)) else {
                missing.push(target);
                continue;
            };
            if path.to_str().is_none() {
                return Err(input_failure("An expected path must be valid UTF-8."));
            }
            let earlier = expected.insert(path, target.digest.clone());
            if earlier.is_some_and(|earlier| earlier != target.digest) {
                return Err(input_failure(
                    "One expected path is given with two different digests.",
                ));
            }
        }
        if !missing.is_empty() {
            return Err(missing_targets(&missing).into());
        }
        Ok(expected)
    }
}

fn limit_option(limit: usize) -> (&'static str, OsString) {
    ("--limit", limit.to_string().into())
}

fn deadline_option(deadline: Duration) -> Result<String, Failure> {
    let milliseconds = deadline.as_millis();
    if milliseconds == 0 || milliseconds > u128::from(u64::MAX) {
        return Err(input_failure(
            "The deadline must be at least one millisecond and fit 64 bits of milliseconds.",
        ));
    }
    Ok(format!("{milliseconds}ms"))
}

fn query_result(envelope: Value) -> Result<QueryResult, Failure> {
    let evidence = evidence(&envelope)?;
    let page = envelope.get("page").map(page).transpose()?;
    let diagnostics = envelope
        .get("diagnostics")
        .map(diagnostic_state)
        .transpose()?;
    Ok(QueryResult {
        result: take_result(envelope)?,
        evidence,
        page,
        diagnostics,
    })
}

fn evidence(envelope: &Value) -> Result<Evidence, Failure> {
    let position_encoding = match string_at(envelope, "/context/resultPositionEncoding")?.as_str() {
        "utf-8" => PositionEncoding::Utf8,
        "utf-16" => PositionEncoding::Utf16,
        _ => return Err(malformed("/context/resultPositionEncoding")),
    };
    let documents = field(envelope, "/context/synchronization/before", Value::as_array)?
        .iter()
        .map(|document| {
            Ok(DocumentEvidence {
                uri: string_at(document, "/uri")?,
                digest: string_at(document, "/digest")?,
                version: field(document, "/version", Value::as_i64)?,
            })
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    let progress = envelope
        .pointer("/context/serverProgress")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let server_status = envelope
        .pointer("/context/serverStatus")
        .map(ServerStatus::deserialize)
        .transpose()
        .map_err(|_| malformed("/context/serverStatus"))?;
    let refresh_failures = field(
        envelope,
        "/context/synchronization/failures",
        Value::as_array,
    )?
    .clone();
    Ok(Evidence {
        workspace_uri: string_at(envelope, "/context/workspaceUri")?,
        server: string_at(envelope, "/context/server")?,
        session_identity: string_at(envelope, "/context/sessionIdentity")?,
        owner_generation: string_at(envelope, "/context/ownerGeneration")?,
        position_encoding,
        documents,
        progress,
        server_status,
        refresh_failures,
    })
}

fn page(page: &Value) -> Result<Page, Failure> {
    let size = |value: &Value| value.as_u64().and_then(|size| usize::try_from(size).ok());
    Ok(Page {
        offset: field(page, "/offset", size)?,
        returned: field(page, "/returned", size)?,
        complete: field(page, "/complete", Value::as_bool)?,
    })
}

fn diagnostic_state(state: &Value) -> Result<DiagnosticState, Failure> {
    Ok(DiagnosticState {
        source: string_at(state, "/source")?,
        fresh: field(state, "/fresh", Value::as_bool)?,
        complete: field(state, "/complete", Value::as_bool)?,
        workspace_complete: field(state, "/workspaceComplete", |value| {
            if value.is_null() {
                Some(None)
            } else {
                value.as_bool().map(Some)
            }
        })?,
    })
}

fn take_result(mut envelope: Value) -> Result<Value, Failure> {
    envelope
        .get_mut("result")
        .map(Value::take)
        .ok_or_else(|| malformed("/result"))
}

fn string_at(value: &Value, pointer: &str) -> Result<String, Failure> {
    field(value, pointer, Value::as_str).map(str::to_owned)
}

fn field<'a, T>(
    value: &'a Value,
    pointer: &str,
    read: impl FnOnce(&'a Value) -> Option<T>,
) -> Result<T, Failure> {
    value
        .pointer(pointer)
        .and_then(read)
        .ok_or_else(|| malformed(pointer))
}

fn malformed(pointer: &str) -> Failure {
    ContractFailure {
        exit_code: INTERNAL_ERROR_EXIT_CODE,
        category: "internal",
        code: "internal_error",
        message: format!("The lspctl envelope has no valid {pointer} field."),
        stage: "validate_result",
        delivery: "uncertain",
        retry: "never",
        data: json!({"incidentId": "malformed_envelope", "field": pointer}),
    }
    .into()
}

fn input_failure(message: &str) -> Failure {
    ContractFailure {
        exit_code: INPUT_ERROR_EXIT_CODE,
        category: "input",
        code: "invalid_arguments",
        message: message.to_owned(),
        stage: "parse_cli",
        delivery: "not_applicable",
        retry: "never",
        data: json!({"problems": [{"code": "invalid_value", "message": message}]}),
    }
    .into()
}
