//! Typed access to lspctl for its own frontends; see `docs/library.md`.

mod api;
mod canonical_value;
mod cli;
mod configuration;
mod contract;
mod mutation;
mod query;
mod session;
mod skill_install;
mod state_permissions;
mod workspace;

use std::{ffi::OsString, process::ExitCode, sync::atomic::Ordering};

pub use api::{
    Backend, BuildInfo, DiagnosticState, DocumentEvidence, Evidence, ExpectedTarget, Failure,
    MAX_PLACES, Page, PositionEncoding, QueryResult, ServerSetup, ServerStatus, Setup,
    SourcePosition, build_info,
};
pub use cli::run_cli;

/// Runs the background Owner when this process was started as one.
///
/// MUST be the first call in `main`: the Owner is this same executable, started again with a
/// hidden argument. Exit with the returned code; `None` means an ordinary start.
pub fn owner_entrypoint(arguments: &[OsString]) -> Option<ExitCode> {
    session::OWNER_ENTRYPOINT_REGISTERED.store(true, Ordering::Relaxed);
    arguments
        .get(1)
        .is_some_and(|argument| argument == "__owner")
        .then(|| session::run_hidden_owner(&arguments[1..]))
}
