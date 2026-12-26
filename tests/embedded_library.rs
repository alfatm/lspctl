#![cfg(all(feature = "fake-server", target_os = "linux"))]

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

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

    /// `places` are files with a line and a column.
    fn definitions(&self, places: &[(&str, u32, u32)]) -> Output {
        let places = places
            .iter()
            .map(|(file, line, column)| json!({"file": file, "line": line, "column": column}));
        let request = json!({"call": "definitions", "places": places.collect::<Vec<_>>()});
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

/// Else a late answer to one of them would come to the Owner as that to an unknown request.
#[test]
fn many_places_that_time_out_are_all_cancelled() {
    let fixture = Fixture::new();
    let configuration = fixture.root.path().join("config/lspctl/config.toml");
    let text = fs::read_to_string(&configuration).unwrap();
    fs::write(
        &configuration,
        format!("{text}request_timeout = \"300ms\"\n"),
    )
    .unwrap();
    fs::write(fixture.workspace.join("main.rs"), "\n\n\n").unwrap();

    let late = fixture.definitions(&[("main.rs", 1, 0), ("main.rs", 0, 0), ("main.rs", 1, 0)]);

    let late: Value = serde_json::from_slice(&late.stdout).unwrap();
    assert_eq!(late["code"], "request_timeout");
    let generation = |path: &PathBuf| -> Value {
        let endpoint: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        endpoint["ownerGeneration"].clone()
    };
    let before = generation(&fixture.endpoints()[0]);
    let answers = success(fixture.definitions(&[("main.rs", 2, 0)]));
    assert_eq!(answers.as_array().unwrap().len(), 1);
    assert_eq!(answers[0].as_array().unwrap().len(), 1);
    assert_eq!(generation(&fixture.endpoints()[0]), before);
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
