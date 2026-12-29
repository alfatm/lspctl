//! The smallest program that embeds lspctl:
//! `embedded [--unregistered | --declaration | --implementation | --incoming | --outgoing | --action | --execute] WORKSPACE FILE`.
//!
//! `embedded --call WORKSPACE REQUEST` makes the one guarded or record call the JSON names.

#![allow(clippy::result_large_err)]

use std::{env, ffi::OsString, path::Path, process::ExitCode, time::Duration};

use lspctl::{
    Backend, DocumentEvidence, Evidence, ExpectedTarget, Failure, PositionEncoding, SourcePosition,
};
use serde_json::{Value, json};

fn main() -> ExitCode {
    let mut arguments = env::args_os().collect::<Vec<_>>();
    if arguments
        .get(1)
        .is_some_and(|argument| argument == "--unregistered")
    {
        arguments.remove(1);
    } else if let Some(code) = lspctl::owner_entrypoint(&arguments) {
        return code;
    }
    let answer = match arguments.as_slice() {
        [_, flag, workspace, request] if flag == "--call" => call(workspace, request),
        [_, workspace, file] => query("", workspace, file),
        [_, name, workspace, file] => query(name.to_str().unwrap_or_default(), workspace, file),
        _ => {
            eprintln!(
                "usage: embedded [--unregistered | --declaration | --implementation | --incoming | --outgoing | --action | --execute] WORKSPACE FILE"
            );
            eprintln!("       embedded --call WORKSPACE REQUEST");
            return ExitCode::from(2);
        }
    };
    match answer {
        Ok(answer) => {
            println!("{answer}");
            ExitCode::SUCCESS
        }
        Err(failure) => {
            let mut answer = json!({"code": failure.code});
            if arguments[1] == "--call" {
                answer["data"] = failure.data;
            }
            println!("{answer}");
            ExitCode::FAILURE
        }
    }
}

fn open(workspace: &OsString) -> Result<Backend, Failure> {
    Backend::open(Path::new(workspace), Some("fake"), None)
}

fn query(name: &str, workspace: &OsString, file: &OsString) -> Result<Value, Failure> {
    let backend = open(workspace)?;
    let file = Path::new(file);
    let start = SourcePosition { line: 0, column: 0 };
    let answer = match name {
        "--declaration" => backend.declaration(file, start),
        "--implementation" => backend.implementation(file, start),
        "--incoming" | "--outgoing" => {
            let items = backend.call_hierarchy(file, start)?;
            let item = &items.result[0];
            if name == "--incoming" {
                backend.incoming_calls(file, item)
            } else {
                backend.outgoing_calls(file, item)
            }
        }
        "--action" => {
            let range = start..SourcePosition { line: 0, column: 2 };
            let context = json!({"diagnostics": [], "only": ["quickfix"]});
            let actions = backend.code_actions(file, range, &context, 100)?;
            backend.resolve_code_action(file, &actions.result[0])
        }
        "--execute" => {
            let uri = &backend.document_symbols(file)?.evidence.documents[0].uri;
            backend.execute_command("fixture.run", &[json!(uri)])
        }
        _ => backend.document_symbols(file),
    }?;
    let digest = answer
        .evidence
        .documents
        .first()
        .map(|document| &document.digest);
    Ok(json!({
        "result": answer.result,
        "ownerGeneration": answer.evidence.owner_generation,
        "digest": digest,
    }))
}

fn call(workspace: &OsString, request: &OsString) -> Result<Value, Failure> {
    let backend = open(workspace)?;
    let request: Value =
        serde_json::from_str(request.to_str().unwrap()).expect("REQUEST must be JSON");
    let text = |name: &str| request[name].as_str().unwrap_or_default();
    let expected = request["expected"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|target| ExpectedTarget {
            path: target["path"].as_str().unwrap().into(),
            digest: target["digest"].as_str().unwrap().to_owned(),
        })
        .collect::<Vec<_>>();
    match text("call") {
        "evidence" => {
            let files = request["files"].as_array().unwrap();
            for file in files {
                backend.document_symbols(Path::new(file.as_str().unwrap()))?;
            }
            // Its evidence names every open file, not only its own.
            let first = Path::new(files[0].as_str().unwrap());
            let start = SourcePosition { line: 0, column: 0 };
            let answer = backend.references(first, start, true, 100)?;
            Ok(evidence_json(&answer.evidence))
        }
        "definitions" => {
            let places = request["places"].as_array().unwrap().iter().map(|place| {
                let number = |name: &str| place[name].as_u64().unwrap() as u32;
                let at = SourcePosition {
                    line: number("line"),
                    column: number("column"),
                };
                (Path::new(place["file"].as_str().unwrap()), at)
            });
            let time = Duration::from_millis(request["timeMs"].as_u64().unwrap());
            let answers = backend.definitions(&places.collect::<Vec<_>>(), time)?;
            let answers = answers.into_iter().map(|answer| match answer {
                Ok(answer) => answer,
                Err(failure) => json!(failure.code),
            });
            Ok(answers.collect())
        }
        "symbols" => {
            let files = request["files"].as_array().unwrap().iter();
            let files: Vec<_> = files
                .map(|file| Path::new(file.as_str().unwrap()))
                .collect();
            let answers = backend.symbols_of(&files, Duration::from_secs(10))?;
            let answers = answers.into_iter().map(|answer| match answer {
                Ok(answer) => json!([answer.result, evidence_json(&answer.evidence)]),
                Err(failure) => json!(failure.code),
            });
            Ok(answers.collect())
        }
        "setup" => backend.setup().map(|setup| {
            let server = |server: lspctl::ServerSetup| {
                json!({
                    "name": server.name,
                    "default": server.default,
                    "extensions": server.extensions,
                    "executable": server.executable.as_ref().ok(),
                    "refusal": server.executable.as_ref().err().map(|failure| &failure.code),
                })
            };
            json!(setup.servers.into_iter().map(server).collect::<Vec<_>>())
        }),
        "preview_edit" => backend
            .preview_edit(
                &request["edit"],
                &evidence_from(&request["evidence"]),
                &expected,
            )
            .map(|preview| json!(preview)),
        "rename" => backend
            .rename(
                Path::new(text("file")),
                SourcePosition { line: 0, column: 3 },
                text("newName"),
                &expected,
            )
            .map(|preview| json!(preview)),
        "apply" => backend.apply(text("id")),
        "preview_show" => backend.preview_show(text("id")),
        "preview_discard" => backend.preview_discard(text("id")),
        "receipt_show" => backend.receipt_show(text("id")),
        other => panic!("unknown call {other}"),
    }
}

fn evidence_json(evidence: &Evidence) -> Value {
    let documents = evidence
        .documents
        .iter()
        .map(|document| {
            json!({"uri": document.uri, "digest": document.digest, "version": document.version})
        })
        .collect::<Vec<_>>();
    json!({
        "workspaceUri": evidence.workspace_uri,
        "server": evidence.server,
        "sessionIdentity": evidence.session_identity,
        "ownerGeneration": evidence.owner_generation,
        "utf8": evidence.position_encoding == PositionEncoding::Utf8,
        "documents": documents,
    })
}

fn evidence_from(evidence: &Value) -> Evidence {
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    Evidence {
        workspace_uri: text(&evidence["workspaceUri"]),
        server: text(&evidence["server"]),
        session_identity: text(&evidence["sessionIdentity"]),
        owner_generation: text(&evidence["ownerGeneration"]),
        position_encoding: if evidence["utf8"] == true {
            PositionEncoding::Utf8
        } else {
            PositionEncoding::Utf16
        },
        documents: evidence["documents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|document| DocumentEvidence {
                uri: text(&document["uri"]),
                digest: text(&document["digest"]),
                version: document["version"].as_i64().unwrap(),
            })
            .collect(),
        progress: Vec::new(),
        server_status: None,
        refresh_failures: Vec::new(),
    }
}
