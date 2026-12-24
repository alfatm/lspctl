//! The smallest program that embeds lspctl:
//! `embedded [--unregistered | --declaration | --implementation] WORKSPACE FILE`.

#![allow(clippy::result_large_err)]

use std::{env, path::Path, process::ExitCode};

use serde_json::json;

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
    let (query, workspace, file) = match arguments.as_slice() {
        [_, workspace, file] => ("", workspace, file),
        [_, query, workspace, file] => (query.to_str().unwrap_or_default(), workspace, file),
        _ => {
            eprintln!(
                "usage: embedded [--unregistered | --declaration | --implementation] WORKSPACE FILE"
            );
            return ExitCode::from(2);
        }
    };
    let start = lspctl::SourcePosition { line: 0, column: 0 };

    let answer =
        lspctl::Backend::open(Path::new(workspace), Some("fake"), None).and_then(|backend| {
            match query {
                "--declaration" => backend.declaration(Path::new(file), start),
                "--implementation" => backend.implementation(Path::new(file), start),
                _ => backend.document_symbols(Path::new(file)),
            }
        });
    match answer {
        Ok(answer) => {
            let digest = answer
                .evidence
                .documents
                .first()
                .map(|document| &document.digest);
            println!(
                "{}",
                json!({
                    "result": answer.result,
                    "ownerGeneration": answer.evidence.owner_generation,
                    "digest": digest,
                })
            );
            ExitCode::SUCCESS
        }
        Err(failure) => {
            println!("{}", json!({"code": failure.code}));
            ExitCode::FAILURE
        }
    }
}
