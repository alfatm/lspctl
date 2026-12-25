#![cfg(all(feature = "fake-server", target_os = "linux"))]

use std::{
    collections::BTreeSet,
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const CLIENTS: usize = 8;
/// What a client allows an Owner that answers nothing, and what the machine may add to it.
const SILENCE: Duration = Duration::from_secs(10);
const SLACK: Duration = Duration::from_secs(3);

struct Fixture {
    root: TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self::with_configuration("")
    }

    fn with_configuration(configuration: &str) -> Self {
        let root = TempDir::new().unwrap();
        for directory in ["config/lspctl", "state", "home"] {
            fs::create_dir_all(root.path().join(directory)).unwrap();
        }
        let events = format!("--event-log={}", root.path().join("events.log").display());
        fs::write(
            root.path().join("config/lspctl/config.toml"),
            format!(
                "version = 1\nroutes = [{{ server = \"fake\", language_id = \"rust\", extensions = [\".rs\"] }}]\n[servers.fake]\nexecutable = {:?}\nargs = [{events:?}]\n{configuration}",
                env!("CARGO_BIN_EXE_lspctl-fake-server")
            ),
        )
        .unwrap();
        let fixture = Self { root };
        fixture.worktree("workspace");
        fixture
    }

    /// Its `main.rs` holds the name, so an answer from another worktree shows.
    fn worktree(&self, name: &str) -> PathBuf {
        let worktree = self.root.path().join(name);
        fs::create_dir(&worktree).unwrap();
        fs::write(worktree.join("main.rs"), text_of(name)).unwrap();
        worktree
    }

    fn workspace(&self) -> PathBuf {
        self.root.path().join("workspace")
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = self.environment(Command::new(env!("CARGO_BIN_EXE_lspctl")));
        command.args(arguments);
        command
    }

    fn environment(&self, mut command: Command) -> Command {
        command
            .current_dir(self.root.path())
            .env("XDG_CONFIG_HOME", self.root.path().join("config"))
            .env("XDG_STATE_HOME", self.root.path().join("state"))
            .env("HOME", self.root.path().join("home"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    /// Makes the one library call that `examples/embedded.rs` understands.
    fn embedded(&self, request: Value) -> Value {
        let executable =
            Path::new(env!("CARGO_BIN_EXE_lspctl")).with_file_name("examples/embedded");
        assert!(
            executable.is_file(),
            "`cargo test --test` builds no examples; run `cargo build --example embedded` first"
        );
        let output = self
            .environment(Command::new(executable))
            .arg("--call")
            .arg(self.workspace())
            .arg(request.to_string())
            .output()
            .unwrap();
        envelope(&output)
    }

    /// Asks the server for the text it was shown as `main.rs` of the worktree.
    fn spawn_text_query(&self, worktree: &Path) -> Child {
        let file = worktree.join("main.rs");
        let uri = url::Url::from_file_path(&file).unwrap();
        self.raw(
            worktree,
            "test/document-text",
            &json!({"uri": uri.as_str()}),
        )
        .arg("--sync-file")
        .arg(&file)
        .spawn()
        .unwrap()
    }

    fn raw(&self, worktree: &Path, method: &str, params: &Value) -> Command {
        self.command(&[
            "raw",
            "--workspace",
            worktree.to_str().unwrap(),
            "--server",
            "fake",
            "--method",
            method,
            "--params-json",
            &params.to_string(),
        ])
    }

    /// Starts a request that the server holds, and returns once the server has it.
    fn spawn_held_request(&self) -> Child {
        let marker = self.root.path().join("held");
        let params = json!({"marker": marker, "releaseMarker": self.root.path().join("never")});
        let client = self
            .raw(&self.workspace(), "test/await-file-change", &params)
            .spawn()
            .unwrap();
        wait_until("the server has the request", || marker.exists());
        client
    }

    /// Whatever edit arrives while it is the active request is written to the files.
    fn spawn_editing_command(&self) -> Child {
        self.command(&[
            "execute-command",
            "--workspace",
            self.workspace().to_str().unwrap(),
            "--server",
            "fake",
            "--command",
            "fixture.run",
            "--apply-edits",
        ])
        .spawn()
        .unwrap()
    }

    /// Returns once the Owner has the request, whether it waits or runs.
    fn wait_until_accepted(&self, method: &str) {
        wait_until("the Owner has the request", || {
            let workspace = self.workspace();
            let selection = [
                "session",
                "status",
                "--workspace",
                workspace.to_str().unwrap(),
            ];
            let status = envelope(&self.command(&selection).output().unwrap());
            let status = &status["result"];
            status["queueDepth"] == 1 || status["activeQuery"]["method"] == method
        });
    }

    fn endpoint(&self) -> (PathBuf, Value) {
        let endpoints = self.root.path().join("state/lspctl/owners/endpoints");
        let [endpoint] = fs::read_dir(endpoints)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>()
            .try_into()
            .expect("one Owner endpoint");
        let record = serde_json::from_slice(&fs::read(&endpoint).unwrap()).unwrap();
        (endpoint, record)
    }

    fn signal_owner(&self, signal: i32) {
        let owners = self.owners();
        assert_eq!(owners.len(), 1);
        assert_eq!(unsafe { libc::kill(owners[0], signal) }, 0);
    }

    /// `kill` returns while threads of the Owner still run, and one of them may answer a client.
    fn stop_owner(&self) {
        self.signal_owner(libc::SIGSTOP);
        let tasks = PathBuf::from(format!("/proc/{}/task", self.owners()[0]));
        wait_until("every thread of the Owner is stopped", || {
            fs::read_dir(&tasks).unwrap().all(|task| {
                let status = fs::read_to_string(task.unwrap().path().join("status")).unwrap();
                status.contains("State:\tT")
            })
        });
    }

    fn dispatched(&self, method: &str) -> usize {
        let events = fs::read_to_string(self.root.path().join("events.log")).unwrap();
        events.lines().filter(|event| *event == method).count()
    }

    /// Processes of this fixture whose command line holds `marker`.
    fn processes(&self, marker: &str) -> Vec<i32> {
        let root = self.root.path().to_str().unwrap();
        fs::read_dir("/proc")
            .unwrap()
            .flatten()
            .filter_map(|entry| {
                let pid = entry.file_name().to_str()?.parse().ok()?;
                let command = fs::read(entry.path().join("cmdline")).ok()?;
                let command = String::from_utf8_lossy(&command).into_owned();
                (command.contains(root) && command.contains(marker)).then_some(pid)
            })
            .collect()
    }

    fn owners(&self) -> Vec<i32> {
        self.processes("\0__owner\0")
    }

    fn servers(&self) -> Vec<i32> {
        self.processes("--event-log=")
    }
}

/// By process and not through the Owner, which a test may have stopped or broken.
impl Drop for Fixture {
    fn drop(&mut self) {
        for pid in self.owners().into_iter().chain(self.servers()) {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }
}

fn text_of(worktree: &str) -> String {
    format!("fn {worktree}() {{}}\n")
}

fn envelope(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("invalid answer: {error}: {output:?}"))
}

fn success(child: Child) -> Value {
    let answer = envelope(&child.wait_with_output().unwrap());
    assert_eq!(answer["ok"], true, "{answer}");
    answer
}

fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "not within 5 seconds: {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

/// `[code, delivery, retry]` of a failure that came within `limit`.
fn failure(client: Child, limit: Duration) -> Value {
    let started = Instant::now();
    let answer = envelope(&client.wait_with_output().unwrap());
    let took = started.elapsed();
    assert!(took < limit, "{took:?} is not within {limit:?}: {answer}");
    let error = &answer["error"];
    json!([error["code"], error["delivery"], error["retry"]])
}

fn read_frame(stream: &mut TcpStream) -> Vec<u8> {
    let mut length = [0; 4];
    stream.read_exact(&mut length).unwrap();
    let mut body = vec![0; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut body).unwrap();
    body
}

fn frame(body: &[u8]) -> Vec<u8> {
    [&(body.len() as u32).to_be_bytes(), body].concat()
}

/// Stands between the clients and the Owner: a dispatched request gets `reply`, anything else the
/// Owner's own answer.
fn break_dispatch(fixture: &Fixture, reply: Vec<u8>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (path, mut endpoint) = fixture.endpoint();
    let owner = endpoint["address"].as_str().unwrap().to_owned();
    endpoint["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(path, endpoint.to_string()).unwrap();
    thread::spawn(move || {
        for client in listener.incoming() {
            let mut client = client.unwrap();
            let request = read_frame(&mut client);
            let decoded: Value = serde_json::from_slice(&request).unwrap();
            if decoded["request"]["kind"] == "dispatch" {
                client.write_all(&reply).unwrap();
                // Kept open: only the reply itself may tell the client.
                std::mem::forget(client);
                continue;
            }
            let mut owner = TcpStream::connect(&owner).unwrap();
            owner.write_all(&frame(&request)).unwrap();
            let answer = read_frame(&mut owner);
            // A client that gave up has closed its end.
            let _ = client.write_all(&frame(&answer));
        }
    });
}

#[test]
fn clients_arriving_together_are_all_answered_by_one_owner() {
    let fixture = Fixture::new();
    let workspace = fixture.workspace();
    let mut generations = BTreeSet::new();

    // The first round meets no Owner, the others a warm one.
    for _ in 0..20 {
        let clients = (0..CLIENTS)
            .map(|_| fixture.spawn_text_query(&workspace))
            .collect::<Vec<_>>();
        for client in clients {
            let answer = success(client);
            assert_eq!(answer["result"], json!(text_of("workspace")));
            generations.insert(answer["context"]["ownerGeneration"].to_string());
        }
    }

    assert_eq!(generations.len(), 1, "{generations:?}");
    assert_eq!(fixture.owners().len(), 1);
    assert_eq!(fixture.servers().len(), 1);
}

#[test]
fn cold_worktrees_are_answered_by_their_own_owners() {
    let fixture = Fixture::new();
    let names = (0..CLIENTS)
        .map(|index| format!("worktree_{index}"))
        .collect::<Vec<_>>();
    let worktrees = names
        .iter()
        .map(|name| fixture.worktree(name))
        .collect::<Vec<_>>();

    let clients = worktrees
        .iter()
        .map(|worktree| fixture.spawn_text_query(worktree))
        .collect::<Vec<_>>();
    let mut generations = BTreeSet::new();
    for (name, client) in names.iter().zip(clients) {
        let answer = success(client);
        assert_eq!(answer["result"], json!(text_of(name)));
        generations.insert(answer["context"]["ownerGeneration"].to_string());
    }

    assert_eq!(generations.len(), CLIENTS);
    assert_eq!(fixture.owners().len(), CLIENTS);
    assert_eq!(fixture.servers().len(), CLIENTS);
}

#[test]
fn workspace_put_where_another_one_was_gets_its_own_owner() {
    let fixture = Fixture::new();
    let first = fixture.worktree("project");
    let generation = |workspace: &Path| {
        let answer = success(fixture.spawn_text_query(workspace));
        answer["context"]["ownerGeneration"].to_string()
    };
    let before = generation(&first);
    assert_eq!(generation(&first), before);

    fs::rename(&first, first.with_file_name("moved")).unwrap();
    let second = fixture.worktree("project");
    assert_eq!(second, first);
    let after = generation(&second);
    assert_ne!(after, before);
    assert_eq!(generation(&second), after);
}

#[test]
fn client_that_is_not_admitted_waits_until_its_deadline() {
    let fixture = Fixture::new();
    let workspace = fixture.workspace();
    success(fixture.spawn_text_query(&workspace));
    let address = fixture.endpoint().1["address"].as_str().unwrap().to_owned();
    // Peers that never authenticate take every handshake: four at once, each for a second.
    let stalled = (0..12)
        .map(|_| TcpStream::connect(&address).unwrap())
        .collect::<Vec<_>>();

    let started = Instant::now();
    let refused = fixture
        .raw(&workspace, "test/refused", &json!({}))
        .args(["--deadline", "1s"])
        .spawn()
        .unwrap();
    assert_eq!(
        failure(refused, Duration::from_secs(1) + SLACK),
        json!(["queue_deadline_exceeded", "not_sent", "safe"])
    );
    assert!(started.elapsed() >= Duration::from_secs(1));

    drop(stalled);
    success(fixture.spawn_text_query(&workspace));
    assert_eq!(fixture.dispatched("test/refused"), 0);
    assert_eq!(fixture.owners().len(), 1);
}

#[test]
fn idle_owner_that_shuts_down_takes_no_request_and_the_next_one_replaces_it() {
    let fixture = Fixture::with_configuration("[session]\nidle_timeout = \"1s\"\n");
    let workspace = fixture.workspace();
    let release = fixture.root.path().join("release");
    let hold = json!({"releaseMarker": release});
    let mut client = fixture.raw(&workspace, "test/hold-shutdown", &hold);
    success(client.spawn().unwrap());
    let (_, endpoint) = fixture.endpoint();
    wait_until("the idle Owner shuts down", || {
        fixture.dispatched("shutdown") == 1
    });

    // A client that had found the Owner before it began to shut down.
    let mut early = TcpStream::connect(endpoint["address"].as_str().unwrap()).unwrap();
    let request = json!({
        "ownerProtocolVersion": endpoint["ownerProtocolVersion"],
        "sessionIdentity": endpoint["sessionIdentity"],
        "ownerGeneration": endpoint["ownerGeneration"],
        "token": endpoint["token"],
        "request": {
            "kind": "dispatch", "method": "test/early", "refresh_open_documents": false,
            "raw_request": true, "request_timeout_ms": 1000, "trace_protocol": false,
            "apply_edits": false
        }
    });
    early
        .write_all(&frame(request.to_string().as_bytes()))
        .unwrap();
    let next = fixture.spawn_text_query(&workspace);
    // Long enough for the next client to meet the lock of the old Owner.
    thread::sleep(Duration::from_millis(500));
    fs::write(&release, "").unwrap();

    let refused: Value = serde_json::from_slice(&read_frame(&mut early)).unwrap();
    let error = &refused["error"];
    assert_eq!(
        json!([error["code"], error["delivery"], error["retry"]]),
        json!(["owner_unavailable", "not_sent", "safe"])
    );
    let answer = success(next);
    assert_eq!(answer["result"], json!(text_of("workspace")));
    assert_ne!(
        answer["context"]["ownerGeneration"],
        endpoint["ownerGeneration"]
    );
}

#[test]
fn client_that_waits_for_the_startup_lock_finds_a_healthy_owner() {
    let fixture = Fixture::with_configuration("[session]\nowner_startup_timeout = \"5s\"\n");
    let workspace = fixture.workspace();
    success(fixture.spawn_text_query(&workspace));
    let (endpoint, record) = fixture.endpoint();
    let identity = record["sessionIdentity"].as_str().unwrap();
    let locks = fixture.root.path().join("state/lspctl/owners/locks");
    let startup_lock = fs::File::create(locks.join(format!("{identity}.startup.lock"))).unwrap();
    // Held to the end, as by a stopped client that was about to start the Owner.
    startup_lock.lock().unwrap();
    let hidden = fixture.root.path().join("hidden");
    fs::rename(&endpoint, &hidden).unwrap();

    let waiting = fixture.spawn_text_query(&workspace);
    // Long enough for the client to look for an Owner and then wait for the lock.
    thread::sleep(Duration::from_millis(500));
    fs::rename(&hidden, &endpoint).unwrap();

    let answer = success(waiting);
    assert_eq!(
        answer["context"]["ownerGeneration"],
        record["ownerGeneration"]
    );
}

#[test]
fn stopped_owner_ends_the_request_it_holds_with_uncertain_delivery() {
    let fixture = Fixture::new();
    let held = fixture.spawn_held_request();
    fixture.stop_owner();

    assert_eq!(
        failure(held, SILENCE + SLACK),
        json!(["transport_failed", "uncertain", "unsafe"])
    );
    assert_eq!(fixture.dispatched("test/await-file-change"), 1);
}

#[test]
fn killed_owner_ends_the_request_it_holds_with_uncertain_delivery() {
    let fixture = Fixture::new();
    let held = fixture.spawn_held_request();
    fixture.signal_owner(libc::SIGKILL);

    assert_eq!(
        failure(held, SLACK),
        json!(["transport_failed", "uncertain", "unsafe"])
    );
    fs::write(fixture.root.path().join("never"), "").unwrap();
    success(fixture.spawn_text_query(&fixture.workspace()));
}

#[test]
fn invalid_answers_end_a_dispatched_request_with_uncertain_delivery() {
    let answer_time = Duration::from_millis(2200);
    let cases = [
        (frame(b"not JSON"), SLACK),
        (u32::MAX.to_be_bytes().to_vec(), SLACK),
        // The Owner still answers status requests, so only the deadline can end this one.
        (Vec::new(), answer_time + SILENCE + SLACK),
    ];
    thread::scope(|scope| {
        for (reply, limit) in cases {
            scope.spawn(move || {
                let fixture =
                    Fixture::with_configuration("[session]\ncancellation_grace = \"100ms\"\n");
                success(fixture.spawn_text_query(&fixture.workspace()));
                break_dispatch(&fixture, reply);
                let client = fixture
                    .raw(&fixture.workspace(), "test/broken", &json!({}))
                    .args(["--deadline", "2s", "--request-timeout", "100ms"])
                    .spawn()
                    .unwrap();
                assert_eq!(
                    failure(client, limit),
                    json!(["transport_failed", "uncertain", "unsafe"])
                );
            });
        }
    });
}

#[test]
fn apply_against_a_stopped_owner_is_refused_and_writes_once_afterwards() {
    let fixture = Fixture::new();
    let source = fixture.workspace().join("main.rs");
    let text = fs::read(&source).unwrap();
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(&text)));
    let renamed = fixture.embedded(json!({
        "call": "rename", "file": "main.rs", "newName": "new",
        "expected": [{"path": "main.rs", "digest": digest}]
    }));
    let apply = json!({"call": "apply", "id": renamed["previewId"]});
    assert!(apply["id"].is_string(), "{renamed}");

    fixture.stop_owner();
    let started = Instant::now();
    let refused = fixture.embedded(apply.clone());
    assert!(started.elapsed() < SILENCE + SLACK);
    // Not `preview_stale`: the Preview is still good.
    assert_eq!(refused["code"], "owner_unavailable");
    assert_eq!(fs::read(&source).unwrap(), text);

    fixture.signal_owner(libc::SIGCONT);
    assert_eq!(fixture.embedded(apply)["ok"], true);
    assert_eq!(fs::read(&source).unwrap(), b"fn newkspace() {}\n");
}

const MIB: usize = 1024 * 1024;
const LOG_MESSAGE: &str =
    r#"{"jsonrpc":"2.0","method":"window/logMessage","params":{"type":3,"message":""#;

/// The parameters of `test/large-message` for a message that holds 2 MiB after `start`.
fn large_message(start: &str, end: &str, more: Value) -> Value {
    let mut params = json!({"bytes": 2 * MIB, "start": start, "end": end});
    params
        .as_object_mut()
        .unwrap()
        .extend(more.as_object().unwrap().clone());
    params
}

#[test]
fn oversized_answer_fails_its_query_and_keeps_the_owner() {
    let cases = [
        (MIB, 2 * MIB),
        // The server may send it, but it does not fit the Owner's own answer to the client.
        (128 * MIB, 64 * MIB),
    ];
    thread::scope(|scope| {
        for (limit, bytes) in cases {
            scope.spawn(move || {
                let fixture = Fixture::with_configuration(&format!(
                    "[protocol]\nmax_message_bytes = {limit}\n"
                ));
                let workspace = fixture.workspace();
                let before = success(fixture.spawn_text_query(&workspace));

                let client = fixture
                    .raw(&workspace, "test/large-message", &json!({"bytes": bytes}))
                    .spawn()
                    .unwrap();
                assert_eq!(
                    failure(client, SILENCE),
                    json!(["inbound_message_too_large", "uncertain", "unsafe"]),
                    "{bytes}"
                );

                let after = success(fixture.spawn_text_query(&workspace));
                assert_eq!(after["result"], json!(text_of("workspace")));
                assert_eq!(
                    after["context"]["ownerGeneration"],
                    before["context"]["ownerGeneration"]
                );
            });
        }
    });
}

#[test]
fn oversized_server_request_is_refused_and_its_query_goes_on() {
    let fixture = Fixture::with_configuration("[protocol]\nmax_message_bytes = 1048576\n");
    let workspace = fixture.workspace();
    let params = large_message(
        r#"{"jsonrpc":"2.0","id":"large","method":"workspace/applyEdit","params":{"label":""#,
        r#""}}"#,
        json!({"answered": true}),
    );

    let client = fixture.raw(&workspace, "test/large-message", &params);
    let answer = success({ client }.spawn().unwrap());

    assert_eq!(answer["result"]["id"], "large");
    assert_eq!(answer["result"]["error"]["code"], -32603);
    // A guarded rename has to learn that the server tried to edit.
    let ledger = &answer["applyEditLedger"];
    assert_eq!(ledger[0]["outcome"], "rejected", "{answer}");
}

#[test]
fn edit_that_follows_an_oversized_log_message_stays_with_its_own_query() {
    let fixture = Fixture::with_configuration("[protocol]\nmax_message_bytes = 1048576\n");
    let workspace = fixture.workspace();
    let source = workspace.join("main.rs");
    let [marker, release] = ["marker", "release"].map(|name| fixture.root.path().join(name));
    let params = large_message(
        LOG_MESSAGE,
        r#""}}"#,
        json!({
            "hold": "after", "marker": marker, "releaseMarker": release, "answered": true,
            "uri": url::Url::from_file_path(&source).unwrap().as_str()
        }),
    );
    let logging = fixture
        .raw(&workspace, "test/large-message", &params)
        .spawn()
        .unwrap();
    wait_until("the server sent its log message", || marker.exists());
    let editing = fixture.spawn_editing_command();
    fixture.wait_until_accepted("workspace/executeCommand");
    fs::write(&release, "").unwrap();

    success(editing);
    assert_eq!(fs::read_to_string(&source).unwrap(), text_of("workspace"));
    let logged = success(logging);
    assert_eq!(
        logged["result"]["result"]["failureReason"],
        "preview_required"
    );
}

#[test]
fn oversized_message_of_unknown_effect_ends_the_owner() {
    let cases = [
        r#"{"jsonrpc":"2.0","method":"$/progress","params":{"token":"any","value":{"kind":"end","message":""#,
        r#"{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"diagnostics":[],"uri":{"a":""#,
        r#"{"jsonrpc":"2.0","params":{"a":{"message":""#,
    ];
    thread::scope(|scope| {
        for start in cases {
            scope.spawn(move || {
                let fixture =
                    Fixture::with_configuration("[protocol]\nmax_message_bytes = 1048576\n");
                let workspace = fixture.workspace();
                let [marker, release] =
                    ["marker", "release"].map(|name| fixture.root.path().join(name));
                let params = large_message(
                    start,
                    r#""}}}"#,
                    json!({"hold": "before", "marker": marker, "releaseMarker": release}),
                );
                let running = fixture
                    .raw(&workspace, "test/large-message", &params)
                    .spawn()
                    .unwrap();
                wait_until("the server has the request", || marker.exists());
                let queued = fixture.spawn_editing_command();
                fixture.wait_until_accepted("workspace/executeCommand");
                fs::write(&release, "").unwrap();

                assert_eq!(
                    failure(running, SILENCE),
                    json!(["protocol_failed", "uncertain", "unsafe"]),
                    "{start}"
                );
                assert_eq!(
                    failure(queued, SILENCE),
                    json!(["owner_unavailable", "not_sent", "safe"]),
                    "{start}"
                );
                assert_eq!(fixture.dispatched("workspace/executeCommand"), 0);
                success(fixture.spawn_text_query(&workspace));
            });
        }
    });
}

#[test]
fn least_recently_queried_document_is_evicted() {
    let fixture = Fixture::with_configuration("[synchronization]\nmax_open_documents = 2\n");
    let workspace = fixture.workspace();
    let [oldest, newer, newest] = ["z.rs", "a.rs", "m.rs"].map(|name| {
        let file = workspace.join(name);
        fs::write(&file, text_of("evicted")).unwrap();
        file
    });
    let query = |command: &str, options: &[&str]| {
        let selection = [
            "--workspace",
            workspace.to_str().unwrap(),
            "--server",
            "fake",
        ];
        let arguments = [&[command], &selection[..], options].concat();
        success(fixture.command(&arguments).spawn().unwrap())
    };
    let symbols = |file: &Path| query("document-symbols", &["--file", file.to_str().unwrap()]);

    symbols(&oldest);
    symbols(&newer);
    // Refreshes both, in the order of their names, and asks about neither.
    query("workspace-symbols", &["--query", "any"]);
    symbols(&newest);

    let client = fixture.raw(&workspace, "test/open-documents", &json!({}));
    let open = success({ client }.spawn().unwrap());
    let uris = [&newer, &newest].map(|file| url::Url::from_file_path(file).unwrap());
    assert_eq!(open["result"]["uris"], json!(uris.map(String::from)));
}
