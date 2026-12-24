//! The smallest program that embeds lspctl: `embedded [--unregistered] WORKSPACE FILE`.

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
    let [_, workspace, file] = arguments.as_slice() else {
        eprintln!("usage: embedded [--unregistered] WORKSPACE FILE");
        return ExitCode::from(2);
    };

    let answer = lspctl::Backend::open(Path::new(workspace), Some("fake"), None)
        .and_then(|backend| backend.document_symbols(Path::new(file)));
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
