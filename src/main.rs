use std::{env, process::ExitCode};

fn main() -> ExitCode {
    let arguments = env::args_os().collect::<Vec<_>>();
    if let Some(code) = lspctl::owner_entrypoint(&arguments) {
        return code;
    }
    lspctl::run_cli(arguments)
}
