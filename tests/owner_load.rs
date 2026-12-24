#![cfg(all(feature = "fake-server", target_os = "linux"))]

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
};

use serde_json::{Value, json};
use tempfile::TempDir;

const CLIENTS: usize = 8;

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
        let mut command = Command::new(env!("CARGO_BIN_EXE_lspctl"));
        command
            .args(arguments)
            .current_dir(self.root.path())
            .env("XDG_CONFIG_HOME", self.root.path().join("config"))
            .env("XDG_STATE_HOME", self.root.path().join("state"))
            .env("HOME", self.root.path().join("home"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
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
