#![cfg(all(feature = "fake-server", target_os = "linux"))]

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use lspctl::MAX_PLACES;
use serde_json::{Value, json};
use tempfile::TempDir;

struct Fixture {
    root: TempDir,
    workspace: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = TempDir::new().unwrap();
        let workspace = root.path().join("workspace");
        for directory in ["workspace", "config/lspctl", "state", "home", "empty-path"] {
            fs::create_dir_all(root.path().join(directory)).unwrap();
        }
        fs::write(workspace.join("main.rs"), "fn example() {}\n").unwrap();
        fs::write(
            root.path().join("config/lspctl/config.toml"),
            format!(
                "version = 1\nroutes = [{{ server = \"fake\", language_id = \"rust\", extensions = [\".rs\"] }}]\n[servers.fake]\nexecutable = {:?}\n",
                env!("CARGO_BIN_EXE_lspctl-fake-server")
            ),
        )
        .unwrap();
        Self { root, workspace }
    }

    fn command(&self, executable: &Path) -> Command {
        let mut command = Command::new(executable);
        command
            .current_dir(self.root.path())
            .env("XDG_CONFIG_HOME", self.root.path().join("config"))
            .env("XDG_STATE_HOME", self.root.path().join("state"))
            .env("HOME", self.root.path().join("home"))
            .env("PATH", self.root.path().join("empty-path"));
        command
    }

    fn embedded(&self, arguments: &[&str]) -> Output {
        let (file, flags) = arguments.split_last().unwrap();
        self.command(&embedded_executable())
            .args(flags)
            .arg(&self.workspace)
            .arg(file)
            .output()
            .unwrap()
    }

    /// As many as a batch has places, all with this text.
    fn files(&self, text: &str) -> Vec<String> {
        let names = (0..MAX_PLACES).map(|index| format!("file{index}.rs"));
        let names: Vec<_> = names.collect();
        for name in &names {
            fs::write(self.workspace.join(name), text).unwrap();
        }
        names
    }

    fn configure(&self, more: &str) {
        let path = self.root.path().join("config/lspctl/config.toml");
        let text = fs::read_to_string(&path).unwrap();
        fs::write(path, text + more).unwrap();
    }

    /// The Owner that runs, by its generation.
    fn generation(&self) -> Value {
        let endpoint = fs::read(&self.endpoints()[0]).unwrap();
        let endpoint: Value = serde_json::from_slice(&endpoint).unwrap();
        endpoint["ownerGeneration"].clone()
    }

    /// `places` are files with a line and a column.
    fn definitions(&self, places: &[(&str, u32, u32)]) -> Output {
        self.definitions_within(places, 30_000)
    }

    fn definitions_within(&self, places: &[(&str, u32, u32)], milliseconds: u64) -> Output {
        let places = places
            .iter()
            .map(|(file, line, column)| json!({"file": file, "line": line, "column": column}));
        let request = json!({
            "call": "definitions",
            "places": places.collect::<Vec<_>>(),
            "timeMs": milliseconds
        });
        self.command(&embedded_executable())
            .arg("--call")
            .arg(&self.workspace)
            .arg(request.to_string())
            .output()
            .unwrap()
    }

    fn endpoints(&self) -> Vec<PathBuf> {
        fs::read_dir(self.root.path().join("state/lspctl/owners/endpoints"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    }
}

/// Runs on the red path too, so that a failed assertion leaves no Owner behind.
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self
            .command(Path::new(env!("CARGO_BIN_EXE_lspctl")))
            .args(["session", "stop", "--force", "--workspace"])
            .arg(&self.workspace)
            .output();
    }
}

fn embedded_executable() -> PathBuf {
    let executable = Path::new(env!("CARGO_BIN_EXE_lspctl")).with_file_name("examples/embedded");
    assert!(
        executable.is_file(),
        "`cargo test --test` builds no examples; run `cargo build --example embedded` first"
    );
    executable
}

fn success(output: Output) -> Value {
    assert!(output.status.success(), "command failed: {output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn embedding_program_is_its_own_persistent_owner() {
    let fixture = Fixture::new();

    let first = success(fixture.embedded(&["main.rs"]));
    let second = success(fixture.embedded(&["main.rs"]));

    assert!(first["ownerGeneration"].is_string());
    assert_eq!(first["ownerGeneration"], second["ownerGeneration"]);
    let endpoints = fixture.endpoints();
    let [endpoint] = endpoints.as_slice() else {
        panic!("expected one Owner endpoint, found {endpoints:?}");
    };
    let endpoint: Value = serde_json::from_slice(&fs::read(endpoint).unwrap()).unwrap();
    let owner = fs::read_link(format!("/proc/{}/exe", endpoint["ownerPid"])).unwrap();
    assert_eq!(owner, embedded_executable().canonicalize().unwrap());
}

#[test]
fn unregistered_program_starts_no_owner() {
    let fixture = Fixture::new();

    let output = fixture.embedded(&["--unregistered", "main.rs"]);

    assert_eq!(output.status.code(), Some(1));
    let failure: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(failure, json!({"code": "owner_entrypoint_missing"}));
    assert_eq!(fixture.endpoints(), Vec::<PathBuf>::new());
}

#[test]
fn relative_file_resolves_against_the_workspace() {
    let fixture = Fixture::new();
    // The process runs in the fixture root, where the same name holds other bytes.
    fs::write(fixture.root.path().join("main.rs"), "fn decoy() {}\n").unwrap();

    let relative = success(fixture.embedded(&["main.rs"]));
    let absolute = fixture.workspace.join("main.rs");
    let absolute = success(fixture.embedded(&[absolute.to_str().unwrap()]));

    assert!(relative["digest"].is_string());
    assert_eq!(relative["digest"], absolute["digest"]);
}

#[test]
fn navigation_is_refused_only_without_its_provider() {
    let fixture = Fixture::new();

    let supported = success(fixture.embedded(&["--implementation", "main.rs"]));
    let unsupported = fixture.embedded(&["--declaration", "main.rs"]);

    // The server answers a single Location, which the result carries as a list.
    assert_eq!(supported["result"].as_array().unwrap().len(), 1);
    assert_eq!(unsupported.status.code(), Some(1));
    let failure: Value = serde_json::from_slice(&unsupported.stdout).unwrap();
    assert_eq!(failure, json!({"code": "capability_unavailable"}));
}

/// The server answers them in another order, and refuses one.
#[test]
fn each_of_many_places_has_its_own_answer() {
    let fixture = Fixture::new();
    for file in ["main.rs", "other.rs"] {
        fs::write(fixture.workspace.join(file), "\n🦀 f\n\n\n").unwrap();
    }

    let answers = success(fixture.definitions(&[
        ("main.rs", 1, 2),
        ("other.rs", 3, 0),
        ("absent.rs", 0, 0),
        ("main.rs", 9, 0),
        ("other.rs", 2, 0),
        ("main.rs", 0, 0),
    ]));

    let found = |file: &str, line: u32, character: u32| {
        let root = fixture.workspace.canonicalize().unwrap();
        let place = json!({"line": line, "character": character});
        let uri = format!("file://{}/{file}", root.display());
        json!([{"uri": uri, "range": {"start": place, "end": place}}])
    };
    let expected = json!([
        found("main.rs", 1, 3),
        "server_error",
        "workspace_selection_failed",
        "invalid_source_position",
        found("other.rs", 2, 0),
        [],
    ]);
    assert_eq!(answers, expected);
}

/// The first waits in the server for the last, so that they cannot be asked about one after another.
#[test]
fn symbols_of_many_files_are_asked_at_once_and_name_their_bytes() {
    let fixture = Fixture::new();
    fs::write(fixture.workspace.join("held.rs"), "fn held() {}\n").unwrap();
    let request = json!({"call": "symbols", "files": ["held.rs", "absent.rs", "main.rs"]});

    let answers = fixture
        .command(&embedded_executable())
        .arg("--call")
        .arg(&fixture.workspace)
        .arg(request.to_string())
        .output();
    let answers = success(answers.unwrap());

    assert_eq!(answers[0][0], json!([{"name": "held"}]));
    assert_eq!(answers[1], "workspace_selection_failed");
    assert_eq!(answers[2][0], json!([]));
    for answer in [&answers[0], &answers[2]] {
        let documents = answer[1]["documents"].as_array().unwrap();
        assert_eq!(documents.len(), 2, "{answer}");
        assert_eq!(answer[1]["ownerGeneration"], fixture.generation());
    }
}

/// Else a late answer to one of them would come to the Owner as that to an unknown request.
#[test]
fn a_place_without_an_answer_in_time_is_cancelled_and_the_others_are_kept() {
    let fixture = Fixture::new();
    fs::write(fixture.workspace.join("main.rs"), "\n  \n\n").unwrap();

    // Cancelled, the first is refused by the server and the last gets an empty answer.
    let held = [("main.rs", 1, 0), ("main.rs", 0, 0), ("main.rs", 1, 1)];
    let late = success(fixture.definitions_within(&held, 300));

    assert_eq!(late, json!(["request_timeout", [], "request_timeout"]));
    let before = fixture.generation();
    let answers = success(fixture.definitions(&[("main.rs", 2, 0)]));
    assert_eq!(answers.as_array().unwrap().len(), 1);
    assert_eq!(answers[0].as_array().unwrap().len(), 1);
    assert_eq!(fixture.generation(), before);
}

#[test]
fn an_oversized_answer_fails_its_place_and_keeps_the_others_and_the_owner() {
    let fixture = Fixture::new();
    fixture.configure("[protocol]\nmax_message_bytes = 1048576\n");
    fs::write(fixture.workspace.join("main.rs"), "\n\n\n\n\n").unwrap();

    // As the last one too, when it completes the batch.
    for places in [[0, 4, 0], [0, 0, 4]] {
        let places = places.map(|line| ("main.rs", line, 0));
        let answers = success(fixture.definitions(&places));
        let expected = places.map(|(_, line, _)| match line {
            4 => json!("inbound_message_too_large"),
            _ => json!([]),
        });
        assert_eq!(answers, json!(expected));
        let owner = fixture.generation();
        success(fixture.definitions(&[("main.rs", 0, 0)]));
        assert_eq!(fixture.generation(), owner);
    }
}

/// The answers to a full batch are as many as the frames that the server may send at such a time.
#[test]
fn a_full_batch_is_answered_while_a_request_of_the_server_is_processed() {
    let fixture = Fixture::new();
    fs::write(fixture.workspace.join("main.rs"), "\n\n  \n").unwrap();
    let mut places = vec![("main.rs", 1, 0); MAX_PLACES - 1];
    places.push(("main.rs", 2, 1));

    for _ in 0..20 {
        let answers = success(fixture.definitions(&places));
        let answers = answers.as_array().unwrap();
        assert!(answers.iter().all(Value::is_array), "{answers:?}");
    }
}

/// Such a server stops reading once its own messages are not read.
#[test]
fn many_files_are_opened_in_a_server_that_writes_about_each() {
    // Few and long, which fill the pipe, or many and short, which fill what the Owner keeps.
    for (count, length) in [(2, 2048), (30, 10)] {
        let fixture = Fixture::new();
        let noise = format!("// noise {length}\n").repeat(count);
        let names = fixture.files(&format!("{noise}{}", "x".repeat(20 * 1024)));
        let places: Vec<_> = names.iter().map(|name| (name.as_str(), 0, 0)).collect();

        let answers = success(fixture.definitions_within(&places, 10_000));

        assert_eq!(answers, json!(vec![json!([]); MAX_PLACES]));
    }
}

/// A write that is broken off ends the server, so it must not be broken off with the time of a request.
#[test]
fn a_batch_with_little_time_left_does_not_end_the_owner() {
    let fixture = Fixture::new();
    success(fixture.definitions(&[("main.rs", 0, 0)]));
    let owner = fixture.generation();
    let names = fixture.files(&"x".repeat(200 * 1024));
    let places: Vec<_> = names.iter().map(|name| (name.as_str(), 0, 0)).collect();

    for milliseconds in [0, 1, 5] {
        let answers = success(fixture.definitions_within(&places, milliseconds));
        assert_eq!(answers.as_array().unwrap().len(), MAX_PLACES);
        assert_eq!(fixture.generation(), owner);
    }
}

#[test]
fn a_call_hierarchy_item_goes_back_to_the_server_as_it_came() {
    let fixture = Fixture::new();
    let uri = format!(
        "file://{}/main.rs",
        fixture.workspace.canonicalize().unwrap().display()
    );
    let item = json!({"name": "example", "uri": uri, "data": "kept"});

    for (flag, end) in [("--incoming", "from"), ("--outgoing", "to")] {
        let calls = success(fixture.embedded(&[flag, "main.rs"]));
        assert_eq!(calls["result"], json!([{end: item, "fromRanges": []}]));
        // The file of the item was shown, so its bytes can be compared.
        assert!(calls["digest"].is_string());
    }
}

#[test]
fn a_code_action_is_resolved_as_it_came_and_makes_no_preview() {
    let fixture = Fixture::new();

    let resolved = success(fixture.embedded(&["--action", "main.rs"]));

    let range = json!({
        "start": {"line": 0, "character": 0},
        "end": {"line": 0, "character": 2}
    });
    let context = json!({"diagnostics": [], "only": ["quickfix"]});
    assert_eq!(
        resolved["result"],
        json!({"title": "example", "data": [range, context], "edit": {"changes": {}}})
    );
    assert!(resolved["digest"].is_string());
    assert!(
        !fixture
            .root
            .path()
            .join("state/lspctl/mutation-v1")
            .exists()
    );
}

#[test]
fn build_info_agrees_with_the_version_command() {
    let output = Command::new(env!("CARGO_BIN_EXE_lspctl"))
        .arg("version")
        .output()
        .unwrap();
    let version = success(output);

    let build = serde_json::to_value(lspctl::build_info()).unwrap();
    for (name, value) in build.as_object().unwrap() {
        assert_eq!(&version["result"][name], value, "{name}");
    }
}

#[test]
fn setup_judges_every_server_and_starts_none() {
    let fixture = Fixture::new();
    fs::write(
        fixture.workspace.join(".lspctl.toml"),
        format!(
            "version = 1\n[servers.absent]\nexecutable = \"/nonexistent/server\"\n[servers.untrusted]\nexecutable = {:?}\n",
            env!("CARGO_BIN_EXE_lspctl-fake-server")
        ),
    )
    .unwrap();

    let output = fixture
        .command(&embedded_executable())
        .arg("--call")
        .arg(&fixture.workspace)
        .arg(json!({"call": "setup"}).to_string())
        .output()
        .unwrap();

    let executable = Path::new(env!("CARGO_BIN_EXE_lspctl-fake-server"));
    let server = |name: &str, extensions: Value, executable: Value, refusal: Value| {
        json!({
            "name": name,
            "default": false,
            "extensions": extensions,
            "executable": executable,
            "refusal": refusal,
        })
    };
    assert_eq!(
        success(output),
        json!([
            server(
                "absent",
                json!([]),
                Value::Null,
                json!("server_executable_unavailable")
            ),
            server(
                "fake",
                json!([".rs"]),
                json!(executable.canonicalize().unwrap()),
                Value::Null
            ),
            server(
                "untrusted",
                json!([]),
                Value::Null,
                json!("project_trust_required")
            ),
        ])
    );
    assert!(!fixture.root.path().join("state/lspctl/owners").exists());
}

#[test]
fn a_command_gets_its_arguments_and_the_edit_it_sends_back_is_refused() {
    let fixture = Fixture::new();

    let answer = success(fixture.embedded(&["--execute", "main.rs"]));

    // The server sends an edit only when it was given a file.
    assert_eq!(answer["result"], json!({"callbackApplied": false}));
    let text = fs::read_to_string(fixture.workspace.join("main.rs")).unwrap();
    assert_eq!(text, "fn example() {}\n");
}
