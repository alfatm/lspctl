#![cfg(all(feature = "fake-server", target_os = "linux"))]

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const TEXT: &str = "fn foo() {}\n";

struct Fixture {
    root: TempDir,
    workspace: PathBuf,
}

impl Fixture {
    fn new(server_arguments: &[&str]) -> Self {
        let root = TempDir::new().unwrap();
        let workspace = root.path().join("workspace");
        for directory in [
            "workspace",
            "foreign",
            "config/lspctl",
            "state",
            "home",
            "empty-path",
        ] {
            fs::create_dir_all(root.path().join(directory)).unwrap();
        }
        for file in ["main.rs", "other.rs"] {
            fs::write(workspace.join(file), TEXT).unwrap();
        }
        fs::write(
            root.path().join("config/lspctl/config.toml"),
            format!(
                "version = 1\nroutes = [{{ server = \"fake\", language_id = \"rust\", extensions = [\".rs\"] }}]\n[servers.fake]\nexecutable = {:?}\nargs = {server_arguments:?}\n",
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

    fn cli(&self, arguments: &[&str]) -> Output {
        self.command(Path::new(env!("CARGO_BIN_EXE_lspctl")))
            .args(arguments)
            .output()
            .unwrap()
    }

    fn call_in(&self, workspace: &Path, request: &Value) -> Output {
        let executable =
            Path::new(env!("CARGO_BIN_EXE_lspctl")).with_file_name("examples/embedded");
        assert!(
            executable.is_file(),
            "`cargo test --test` builds no examples; run `cargo build --example embedded` first"
        );
        self.command(&executable)
            .arg("--call")
            .arg(workspace)
            .arg(request.to_string())
            .output()
            .unwrap()
    }

    fn call(&self, request: Value) -> Value {
        success(&self.call_in(&self.workspace, &request))
    }

    /// Asserts the refusal, and that it left neither a changed file nor another record.
    fn refused(&self, request: Value, code: &str) -> Value {
        self.refused_in(&self.workspace, request, code)
    }

    fn refused_in(&self, workspace: &Path, request: Value, code: &str) -> Value {
        let before = self.state();
        let output = self.call_in(workspace, &request);
        assert_eq!(output.status.code(), Some(1), "{request}: {output:?}");
        let failure: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(failure["code"], code, "{request}: {failure}");
        assert_eq!(self.state(), before, "{request}");
        failure["data"].clone()
    }

    /// The bytes of every workspace file, and the names of the stored records.
    fn state(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let records = self.root.path().join("state/lspctl/mutation-v1");
        let entries = |directory: PathBuf| {
            fs::read_dir(directory)
                .into_iter()
                .flatten()
                .map(|entry| entry.unwrap().path())
        };
        let mut state = BTreeMap::new();
        for path in entries(self.workspace.clone()) {
            let bytes = fs::read(&path).unwrap();
            state.insert(path, bytes);
        }
        for kind in ["previews", "receipts", "transactions"] {
            state.extend(entries(records.join(kind)).map(|path| (path, Vec::new())));
        }
        state
    }

    fn target(&self, file: &str) -> Value {
        let bytes = fs::read(self.workspace.join(file)).unwrap();
        json!({"path": file, "digest": digest(&bytes)})
    }

    fn evidence(&self) -> Value {
        self.evidence_of(&["main.rs"])
    }

    fn evidence_of(&self, files: &[&str]) -> Value {
        self.call(json!({"call": "evidence", "files": files}))
    }

    fn uri(&self, file: &str) -> String {
        url::Url::from_file_path(self.workspace.join(file))
            .unwrap()
            .to_string()
    }

    /// Only before the first call: an Owner keeps the settings it was started with.
    fn configure(&self, settings: &str) {
        let path = self.root.path().join("config/lspctl/config.toml");
        let configuration = fs::read_to_string(&path).unwrap();
        fs::write(path, format!("{configuration}{settings}")).unwrap();
    }

    /// Renames `foo` in every file.
    fn edit(&self, files: &[&str]) -> Value {
        let changes = files
            .iter()
            .map(|file| {
                let edits = json!([{
                    "range": {
                        "start": {"line": 0, "character": 3},
                        "end": {"line": 0, "character": 6}
                    },
                    "newText": "bar"
                }]);
                (self.uri(file), edits)
            })
            .collect::<serde_json::Map<_, _>>();
        json!({"changes": changes})
    }

    fn preview_request(&self, edit: Value, expected: Value) -> Value {
        json!({
            "call": "preview_edit",
            "edit": edit,
            "evidence": self.evidence(),
            "expected": expected
        })
    }

    fn preview(&self, files: &[&str]) -> Value {
        let expected = files
            .iter()
            .map(|file| self.target(file))
            .collect::<Vec<_>>();
        let mut request = self.preview_request(self.edit(files), json!(expected));
        request["evidence"] = self.evidence_of(files);
        self.call(request)
    }

    fn preview_id(&self, files: &[&str]) -> String {
        self.preview(files)["previewId"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn read(&self, file: &str) -> String {
        fs::read_to_string(self.workspace.join(file)).unwrap()
    }

    fn sessions(&self) -> Value {
        let mut answer = success(&self.cli(&["session", "list"]));
        answer["result"].take()
    }

    fn stop_owner(&self) {
        let workspace = self.workspace.to_str().unwrap();
        success(&self.cli(&["session", "stop", "--workspace", workspace]));
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.sessions() != json!([]) {
            assert!(Instant::now() < deadline, "the Owner did not stop");
            thread::sleep(Duration::from_millis(20));
        }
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

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

fn success(output: &Output) -> Value {
    assert!(output.status.success(), "command failed: {output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn rename(expected: Value) -> Value {
    json!({"call": "rename", "file": "main.rs", "newName": "bar", "expected": expected})
}

#[test]
fn preview_edit_applies_exactly_once() {
    let fixture = Fixture::new(&[]);
    // `other.rs` is expected but not touched, so the recorded proof leaves it out.
    let expected = json!([fixture.target("main.rs"), fixture.target("other.rs")]);
    let request = fixture.preview_request(fixture.edit(&["main.rs"]), expected);
    let preview = fixture.call(request.clone());

    assert_eq!(fixture.read("main.rs"), TEXT);
    let id = &preview["previewId"];
    assert_eq!(
        preview["source"]["guard"],
        json!({
            "ownerGeneration": request["evidence"]["ownerGeneration"],
            "expectedTargets": [{
                "path": fixture.workspace.join("main.rs"),
                "digest": digest(TEXT.as_bytes())
            }]
        })
    );
    assert_eq!(
        fixture.call(json!({"call": "preview_show", "id": id})),
        preview
    );

    let applied = fixture.call(json!({"call": "apply", "id": id}));
    assert_eq!(applied["outcome"], "applied");
    assert_eq!(fixture.read("main.rs"), "fn bar() {}\n");
    assert_eq!(fixture.read("other.rs"), TEXT);

    fs::write(fixture.workspace.join("main.rs"), "altered\n").unwrap();
    let repeated = fixture.call(json!({"call": "apply", "id": id}));
    assert_eq!(repeated["outcome"], "already_applied");
    assert_eq!(
        repeated["result"]["transactionId"],
        applied["result"]["transactionId"]
    );
    assert_eq!(fixture.read("main.rs"), "altered\n");
}

#[test]
fn preview_edit_refuses_what_the_caller_did_not_verify() {
    let fixture = Fixture::new(&[]);
    let main = fixture.workspace.join("main.rs");
    let other = fixture.workspace.join("other.rs");
    let current = fixture.target("main.rs");
    let stale = json!({"path": "main.rs", "digest": digest(b"earlier\n")});

    let both = fixture.edit(&["main.rs", "other.rs"]);
    let data = fixture.refused(
        fixture.preview_request(both, json!([current])),
        "unexpected_target",
    );
    assert_eq!(
        data,
        json!({"unexpected": [other], "changed": [], "unsupported": []})
    );

    let edit = fixture.edit(&["main.rs"]);
    let data = fixture.refused(
        fixture.preview_request(edit.clone(), json!([stale])),
        "unexpected_target",
    );
    assert_eq!(
        data["changed"],
        json!([{
            "path": main,
            "expectedDigest": stale["digest"],
            "actualDigest": current["digest"]
        }])
    );

    for expected in [
        json!([]),
        json!([{"path": "main.rs", "digest": "sha256:0"}]),
        json!([current, {"path": main, "digest": stale["digest"]}]),
    ] {
        fixture.refused(
            fixture.preview_request(edit.clone(), expected),
            "invalid_arguments",
        );
    }
}

#[test]
fn preview_edit_refuses_evidence_of_other_bytes() {
    let fixture = Fixture::new(&[]);
    let main = fixture.workspace.join("main.rs");
    let earlier = fixture.target("main.rs");

    let both = fixture.edit(&["main.rs", "other.rs"]);
    let expected = json!([earlier, fixture.target("other.rs")]);
    let data = fixture.refused(fixture.preview_request(both, expected), "proposal_stale");
    assert_eq!(data["reasons"].as_array().unwrap().len(), 1);
    assert_eq!(data["reasons"][0]["code"], "document_not_shown");
    assert_eq!(
        data["reasons"][0]["path"],
        json!(fixture.workspace.join("other.rs"))
    );

    let mut request = fixture.preview_request(fixture.edit(&["main.rs"]), json!([earlier]));
    let mut respelled = request["evidence"]["documents"][0].clone();
    respelled["uri"] = json!(fixture.uri("main.rs").replace("main.rs", "%6Dain.rs"));
    respelled["digest"] = json!(digest(b"earlier\n"));
    request["evidence"]["documents"]
        .as_array_mut()
        .unwrap()
        .insert(0, respelled.clone());
    let data = fixture.refused(request.clone(), "proposal_stale");
    assert_eq!(data["reasons"][0]["code"], "document_changed");

    // The spelling alone is no reason to refuse.
    respelled["digest"] = earlier["digest"].clone();
    request["evidence"]["documents"] = json!([respelled]);
    fixture.call(request.clone());

    // The edit has no version, so only the evidence tells that its ranges are of other bytes.
    fs::write(&main, "// new\nfn foo() {}\n").unwrap();
    let current = fixture.target("main.rs");
    request["expected"] = json!([current]);
    let data = fixture.refused(request, "proposal_stale");
    let reason = &data["reasons"][0];
    assert_eq!(reason["code"], "document_changed");
    assert_eq!(reason["path"], json!(main));
    assert_eq!(reason["expectedDigest"], current["digest"]);
    assert_eq!(reason["actualDigest"], earlier["digest"]);
}

#[test]
fn preview_edit_refuses_evidence_of_another_workspace_or_server() {
    let fixture = Fixture::new(&[]);
    let expected = json!([fixture.target("main.rs")]);
    let request = fixture.preview_request(fixture.edit(&["main.rs"]), expected);
    let foreign = url::Url::from_file_path(fixture.root.path().join("foreign")).unwrap();

    for (field, value) in [("workspaceUri", foreign.as_str()), ("server", "another")] {
        let mut request = request.clone();
        request["evidence"][field] = json!(value);
        let data = fixture.refused(request, "proposal_stale");
        assert_eq!(data["reasons"][0]["code"], "server_declaration", "{field}");
    }
}

#[test]
fn preview_edit_refuses_a_second_operation_on_changed_bytes() {
    let fixture = Fixture::new(&[]);
    let uri = fixture.uri("main.rs");
    let respelled = uri.replace("main.rs", "%6Dain.rs");
    let expected = json!([fixture.target("main.rs")]);

    // On the output of the first operation, the second changes nothing with "bar" and something
    // with "barn".
    for new_text in ["bar", "barn"] {
        let mut edits = fixture.edit(&["main.rs"])["changes"][&uri].clone();
        edits[0]["newText"] = json!(new_text);
        let document_change =
            json!({"textDocument": {"uri": uri, "version": null}, "edits": edits});
        for edit in [
            json!({"changes": {(uri.as_str()): edits, (respelled.as_str()): edits}}),
            json!({"documentChanges": [document_change, document_change]}),
        ] {
            let data = fixture.refused(
                fixture.preview_request(edit, expected.clone()),
                "unexpected_target",
            );
            assert_eq!(
                data["changed"],
                json!([{
                    "path": fixture.workspace.join("main.rs"),
                    "expectedDigest": expected[0]["digest"],
                    "actualDigest": digest(format!("fn {new_text}() {{}}\n").as_bytes())
                }])
            );
        }
    }
}

#[test]
fn preview_edit_accepts_a_repeated_operation_without_edits() {
    let fixture = Fixture::new(&[]);
    let uri = fixture.uri("main.rs");
    let edits = fixture.edit(&["main.rs"])["changes"][&uri].clone();
    let change =
        |edits: Value| json!({"textDocument": {"uri": uri, "version": null}, "edits": edits});
    let edit = json!({"documentChanges": [change(edits), change(json!([]))]});

    let request = fixture.preview_request(edit, json!([fixture.target("main.rs")]));
    let preview = fixture.call(request);

    assert_eq!(preview["plan"]["operations"].as_array().unwrap().len(), 1);
}

#[test]
fn preview_edit_refuses_resource_operations() {
    let fixture = Fixture::new(&[]);
    let uri = |file: &str| fixture.uri(file);
    let expected = json!([fixture.target("main.rs"), fixture.target("other.rs")]);

    // Each touches only expected files as far as it can, so that the kind alone is refused.
    for operation in [
        json!({"kind": "create", "uri": uri("main.rs"), "options": {"overwrite": true}}),
        json!({"kind": "rename", "oldUri": uri("main.rs"), "newUri": uri("other.rs"), "options": {"overwrite": true}}),
        json!({"kind": "delete", "uri": uri("main.rs")}),
    ] {
        let edit = json!({"documentChanges": [operation]});
        let data = fixture.refused(
            fixture.preview_request(edit, expected.clone()),
            "unexpected_target",
        );
        assert_eq!(data["unexpected"], json!([]), "{operation}");
        assert_eq!(data["unsupported"][0]["kind"], operation["kind"]);
    }
}

#[test]
fn preview_edit_refuses_ranges_the_text_does_not_have() {
    let fixture = Fixture::new(&[]);
    // The crab is two UTF-16 units, 3 and 4 on its line.
    fs::write(
        fixture.workspace.join("main.rs"),
        "// 🦀 a\r\nfn foo() {}\n",
    )
    .unwrap();
    let edit = |ranges: &[[u32; 4]]| {
        let edits = ranges
            .iter()
            .map(|[line, start, end_line, end]| {
                json!({
                    "range": {
                        "start": {"line": line, "character": start},
                        "end": {"line": end_line, "character": end}
                    },
                    "newText": "x"
                })
            })
            .collect::<Vec<_>>();
        json!({"changes": {fixture.uri("main.rs"): edits}})
    };
    let request = |ranges: &[[u32; 4]]| {
        fixture.preview_request(edit(ranges), json!([fixture.target("main.rs")]))
    };

    for (code, ranges) in [
        ("invalid_range", &[[0, 4, 0, 5]][..]), // starts inside the crab
        ("invalid_range", &[[0, 3, 0, 4]]),     // ends inside it
        ("invalid_range", &[[1, 6, 1, 3]]),     // reversed
        ("invalid_range", &[[0, 8, 0, 8]]),     // between the two bytes of a CRLF
        ("invalid_range", &[[1, 0, 1, 99]]),    // past the end of the line
        ("invalid_range", &[[9, 0, 9, 0]]),     // past the end of the text
        ("overlapping_edits", &[[1, 3, 1, 6], [1, 5, 1, 8]]), // overlapping
        ("overlapping_edits", &[[1, 3, 1, 6], [1, 3, 1, 3]]), // an insertion where a replacement starts
    ] {
        let data = fixture.refused(request(ranges), "invalid_workspace_edit");
        assert_eq!(data["problems"][0]["code"], code, "{ranges:?}");
    }

    // The same places are fine where the text has them.
    let preview = fixture.call(request(&[[0, 3, 0, 5], [1, 3, 1, 6], [1, 6, 1, 6]]));
    fixture.call(json!({"call": "apply", "id": preview["previewId"]}));
    assert_eq!(fixture.read("main.rs"), "// x a\r\nfn xx() {}\n");
}

#[test]
fn symlink_out_of_the_workspace_is_refused() {
    let fixture = Fixture::new(&[]);
    let outside = fixture.root.path().join("outside.rs");
    fs::write(&outside, TEXT).unwrap();
    std::os::unix::fs::symlink(&outside, fixture.workspace.join("link.rs")).unwrap();

    let request = fixture.preview_request(
        fixture.edit(&["link.rs"]),
        json!([fixture.target("link.rs")]),
    );
    let data = fixture.refused(request, "invalid_workspace_edit");

    assert_eq!(data["problems"][0]["code"], "symlink_or_reparse_point");
    assert_eq!(fs::read_to_string(outside).unwrap(), TEXT);
}

#[test]
fn rename_is_limited_to_the_expected_files() {
    let fixture = Fixture::new(&["--rename-also=other.rs"]);
    let main = fixture.target("main.rs");
    let other = fixture.target("other.rs");

    let data = fixture.refused(rename(json!([main])), "unexpected_target");
    assert_eq!(
        data["unexpected"],
        json!([fixture.workspace.join("other.rs")])
    );
    fixture.refused(rename(json!([other])), "invalid_arguments");

    let preview = fixture.call(rename(json!([main, other])));
    // Both files were shown to the server by this very request.
    let shown = preview["source"]["context"]["synchronization"]["before"]
        .as_array()
        .unwrap()
        .iter()
        .map(|document| &document["digest"])
        .collect::<Vec<_>>();
    assert_eq!(shown, [&main["digest"], &other["digest"]]);
    fixture.call(json!({"call": "apply", "id": preview["previewId"]}));
    assert_eq!(fixture.read("main.rs"), "fn bar() {}\n");
    assert_eq!(fixture.read("other.rs"), "fn bar() {}\n");
}

#[test]
fn rename_refuses_a_changed_file_its_edit_leaves_alone() {
    let fixture = Fixture::new(&[]);
    let stale = json!({"path": "other.rs", "digest": digest(b"earlier\n")});

    let data = fixture.refused(
        json!({
            "call": "rename", "file": "main.rs", "newName": "bar",
            "expected": [fixture.target("main.rs"), stale]
        }),
        "unexpected_target",
    );

    assert_eq!(
        data["changed"][0]["path"],
        json!(fixture.workspace.join("other.rs"))
    );
}

#[test]
fn rename_refuses_an_edit_the_server_sent_on_its_own() {
    for ending in ["edit", "error", "null"] {
        let fixture = Fixture::new(&[&format!("--rename-callback={ending}")]);

        let data = fixture.refused(
            rename(json!([fixture.target("main.rs")])),
            "server_edit_unguarded",
        );

        let main = fixture.workspace.join("main.rs");
        assert_eq!(
            data,
            json!({"edits": 1, "paths": [main], "undiscardedPreviewIds": []}),
            "{ending}"
        );
    }

    // The command line keeps both the rename and the callback's Preview.
    let fixture = Fixture::new(&["--rename-callback=edit"]);
    let renamed = success(&fixture.cli(&[
        "rename",
        "--workspace",
        fixture.workspace.to_str().unwrap(),
        "--file",
        fixture.workspace.join("main.rs").to_str().unwrap(),
        "--line",
        "0",
        "--column",
        "3",
        "--new-name",
        "bar",
    ]));
    let callback = renamed["applyEditLedger"][0]["previewId"].as_str().unwrap();
    success(&fixture.cli(&["preview", "show", callback]));
}

#[test]
fn rename_names_a_server_edit_it_could_not_discard() {
    let fixture = Fixture::new(&[
        "--rename-callback=edit",
        "--corrupt-callback-preview=../state/lspctl/mutation-v1/previews",
    ]);
    let request = rename(json!([fixture.target("main.rs")]));

    let output = fixture.call_in(&fixture.workspace, &request);

    let failure: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(failure["code"], "server_edit_unguarded", "{failure}");
    let left = fs::read_dir(
        fixture
            .root
            .path()
            .join("state/lspctl/mutation-v1/previews"),
    )
    .unwrap()
    .map(|entry| entry.unwrap().path().file_stem().unwrap().to_owned())
    .map(|id| id.into_string().unwrap())
    .collect::<Vec<_>>();
    assert_eq!(left.len(), 1);
    assert_eq!(failure["data"]["undiscardedPreviewIds"], json!(left));
    assert_eq!(fixture.read("main.rs"), TEXT);
}

#[test]
fn rename_refuses_more_than_the_server_may_hold_open() {
    for (settings, data) in [
        (
            "[synchronization]\nmax_open_documents = 1\n",
            json!({
                "resource": "openDocuments",
                "setting": "synchronization.max_open_documents",
                "limit": 1,
                "observed": 2
            }),
        ),
        (
            "[synchronization]\nmax_document_bytes = 20\nmax_total_text_bytes = 20\n",
            json!({
                "resource": "totalTextBytes",
                "setting": "synchronization.max_total_text_bytes",
                "limit": 20,
                "observed": 2 * TEXT.len()
            }),
        ),
    ] {
        let fixture = Fixture::new(&[]);
        fixture.configure(settings);
        let expected = json!([fixture.target("main.rs"), fixture.target("other.rs")]);
        assert_eq!(
            fixture.refused(rename(expected), "resource_limit_exceeded"),
            data
        );
    }
}

#[test]
fn rename_names_an_expected_file_without_a_route() {
    let fixture = Fixture::new(&[]);
    let notes = fixture.workspace.join("notes.txt");
    fs::write(&notes, TEXT).unwrap();

    let expected = json!([fixture.target("main.rs"), fixture.target("notes.txt")]);
    let data = fixture.refused(rename(expected), "server_selection_failed");

    assert_eq!(data["path"], json!(notes));
}

/// `notes.txt` is routed to another server, and the server that renames edits it all the same.
fn with_a_file_of_another_server(text: &str, log: &Path) -> Fixture {
    let log = format!("--event-log={}", log.display());
    let fixture = Fixture::new(&["--rename-also=notes.txt", &log]);
    let configuration = fixture.root.path().join("config/lspctl/config.toml");
    let routes = fs::read_to_string(&configuration).unwrap().replace(
        "routes = [",
        "routes = [{ server = \"other\", language_id = \"text\", extensions = [\".txt\"] }, ",
    );
    let servers = routes + "[servers.other]\nexecutable = \"/none\"\n";
    fs::write(&configuration, servers).unwrap();
    fs::write(fixture.workspace.join("notes.txt"), text).unwrap();
    fixture
}

#[test]
fn rename_edits_a_file_of_another_server_without_opening_it() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let fixture = with_a_file_of_another_server("my foo\n", log.path());
    let expected = json!([fixture.target("main.rs"), fixture.target("notes.txt")]);

    let preview = fixture.call(rename(expected));

    let events = fs::read_to_string(log.path()).unwrap();
    assert_eq!(events.matches("didOpen").count(), 1, "{events}");
    fixture.call(json!({"call": "apply", "id": preview["previewId"]}));
    assert_eq!(fixture.read("notes.txt"), "my bar\n");
}

#[test]
fn rename_refuses_other_text_in_a_file_of_another_server() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let fixture = with_a_file_of_another_server("the foo\n", log.path());
    let expected = json!([fixture.target("main.rs"), fixture.target("notes.txt")]);

    let data = fixture.refused(rename(expected), "proposal_stale");

    assert_eq!(data["reasons"][0]["code"], "document_not_shown");
    assert_eq!(
        data["reasons"][0]["path"],
        json!(fixture.workspace.join("notes.txt"))
    );
}

#[test]
fn rename_refuses_a_changed_file_of_another_server() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let fixture = with_a_file_of_another_server("my foo\n", log.path());
    let expected = json!([fixture.target("main.rs"), fixture.target("notes.txt")]);
    fs::write(fixture.workspace.join("notes.txt"), "my foo, changed\n").unwrap();

    let data = fixture.refused(rename(expected), "unexpected_target");

    assert_eq!(
        data["changed"][0]["path"],
        json!(fixture.workspace.join("notes.txt"))
    );
}

#[test]
fn rename_refuses_a_server_that_takes_no_document_contents() {
    // The other scenarios announce no capabilities.
    let fixture = Fixture::new(&["--scenario=fragmented"]);

    let data = fixture.refused(
        rename(json!([fixture.target("main.rs")])),
        "capability_unavailable",
    );

    assert_eq!(data["provider"], "textSynchronization");
}

#[test]
fn apply_refuses_a_file_changed_after_the_preview() {
    let fixture = Fixture::new(&[]);
    let id = fixture.preview_id(&["main.rs", "other.rs"]);
    fs::write(fixture.workspace.join("other.rs"), "fn foo() {} // new\n").unwrap();

    let data = fixture.refused(json!({"call": "apply", "id": id}), "preview_stale");

    assert_eq!(data["reasons"][0]["code"], "resource_content");
}

#[test]
fn records_of_another_workspace_are_refused() {
    let fixture = Fixture::new(&[]);
    let foreign = fixture.root.path().join("foreign");
    let id = fixture.preview_id(&["main.rs"]);

    for call in ["apply", "preview_show", "preview_discard"] {
        fixture.refused_in(&foreign, json!({"call": call, "id": id}), "preview_foreign");
    }

    fixture.call(json!({"call": "apply", "id": id}));
    fixture.refused_in(
        &foreign,
        json!({"call": "apply", "id": id}),
        "preview_foreign",
    );
    fixture.refused_in(
        &foreign,
        json!({"call": "receipt_show", "id": id}),
        "receipt_foreign",
    );
    let receipt = fixture.call(json!({"call": "receipt_show", "id": id}));
    assert_eq!(receipt["receiptId"], json!(id));
}

#[test]
fn unguarded_preview_belongs_to_the_command_line() {
    let fixture = Fixture::new(&[]);
    let evidence = fixture.evidence();
    let created = success(&fixture.cli(&[
        "preview",
        "create",
        "--workspace",
        fixture.workspace.to_str().unwrap(),
        "--server",
        "fake",
        "--session-identity",
        evidence["sessionIdentity"].as_str().unwrap(),
        "--position-encoding",
        "utf-16",
        "--workspace-edit-json",
        &fixture.edit(&["main.rs"]).to_string(),
    ]));
    let id = created["result"]["previewId"].as_str().unwrap();

    for call in ["apply", "preview_discard"] {
        fixture.refused(json!({"call": call, "id": id}), "preview_unguarded");
    }

    // Its Owner is of no concern to an unguarded Preview.
    fixture.stop_owner();
    success(&fixture.cli(&["apply", id]));
    assert_eq!(fixture.read("main.rs"), "fn bar() {}\n");
}

#[test]
fn guarded_preview_ends_with_its_owner() {
    let fixture = Fixture::new(&[]);
    let expected = json!([fixture.target("main.rs")]);
    let request = fixture.preview_request(fixture.edit(&["main.rs"]), expected);
    let preview = fixture.call(request.clone());
    let apply = json!({"call": "apply", "id": preview["previewId"]});

    fixture.stop_owner();
    let without_owner = fixture.refused(apply.clone(), "preview_stale");
    let evidence_without_owner = fixture.refused(request.clone(), "proposal_stale");
    assert_eq!(fixture.sessions(), json!([]), "a check started an Owner");

    let replacement = fixture.evidence();
    assert_ne!(
        replacement["ownerGeneration"],
        request["evidence"]["ownerGeneration"]
    );
    let replaced = fixture.refused(apply, "preview_stale");
    let evidence_replaced = fixture.refused(request.clone(), "proposal_stale");
    for data in [
        without_owner,
        evidence_without_owner,
        replaced,
        evidence_replaced,
    ] {
        let codes = data["reasons"]
            .as_array()
            .unwrap()
            .iter()
            .map(|reason| &reason["code"])
            .collect::<Vec<_>>();
        assert_eq!(codes, ["owner_generation"]);
    }

    let mut foreign = request;
    foreign["evidence"] = replacement;
    foreign["evidence"]["sessionIdentity"] = json!(format!("sid_{}", "0".repeat(64)));
    let data = fixture.refused(foreign, "proposal_stale");
    assert_eq!(data["reasons"][0]["code"], "server_declaration");
}

#[test]
fn tampered_preview_is_refused_at_apply() {
    let fixture = Fixture::new(&[]);
    let id = fixture.preview_id(&["main.rs"]);
    let wider = fixture.preview(&["main.rs", "other.rs"]);
    let path = fixture
        .root
        .path()
        .join(format!("state/lspctl/mutation-v1/previews/{id}.json"));
    let original: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let other_digest = json!(digest(b"another\n"));

    let mut digest_altered = original.clone();
    digest_altered["preview"]["source"]["guard"]["expectedTargets"][0]["digest"] =
        other_digest.clone();
    let mut manifest_altered = original.clone();
    manifest_altered["preview"]["plan"]["beforeManifest"][0]["contentDigest"] = other_digest;
    // Consistent in itself, so only the recorded guard tells that `other.rs` was not verified.
    let mut plan_widened = original.clone();
    plan_widened["preview"]["plan"] = wider["plan"].clone();
    let mut text_altered = original;
    text_altered["preview"]["plan"]["operations"][0]["edits"][0]["newText"] = json!("evil");

    for (record, code) in [
        (digest_altered, "unexpected_target"),
        (manifest_altered, "unexpected_target"),
        (plan_widened, "unexpected_target"),
        (text_altered, "state_unavailable"),
    ] {
        fs::write(&path, record.to_string()).unwrap();
        fixture.refused(json!({"call": "apply", "id": id}), code);
    }
}

#[test]
fn expired_preview_is_refused_at_apply() {
    let fixture = Fixture::new(&[]);
    let id = fixture.preview_id(&["main.rs"]);
    let path = fixture
        .root
        .path()
        .join(format!("state/lspctl/mutation-v1/previews/{id}.json"));
    let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(record["expiresUnixSeconds"].is_i64());
    record["expiresUnixSeconds"] = json!(1);
    fs::write(&path, record.to_string()).unwrap();

    let output = fixture.call_in(&fixture.workspace, &json!({"call": "apply", "id": id}));
    let failure: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(failure["code"], "preview_unknown", "{failure}");
    assert_eq!(fixture.read("main.rs"), TEXT);
    assert!(!path.exists(), "an expired Preview is not kept");
}
