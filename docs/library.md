# lspctl as a library

lspctl is a command first. The library exists so that another frontend of ours can ask the same questions with typed
Rust calls, without a second `lspctl` binary to install, find on `PATH` and keep at a matching version, and without
encoding every request as arguments and decoding every answer from text.

Both frontends share one implementation: configuration, project trust, Owners, Previews and Receipts are the same, in
the same places on disk.

## `owner_entrypoint` comes first

An embedding program must make `lspctl::owner_entrypoint` the first call in `main`, and exit with the code it returns:

```rust
let arguments = std::env::args_os().collect::<Vec<_>>();
if let Some(code) = lspctl::owner_entrypoint(&arguments) {
    return code;
}
```

The background Owner is the embedding program's own executable, started again with a hidden argument. Work done before
the call would run again in every Owner. A program that never makes the call would start a second copy of itself instead
of an Owner, so lspctl refuses to start one and answers `owner_entrypoint_missing`. Such a program can still use an
Owner that is already running.

## What a caller meets

| Subject | Behaviour |
|---|---|
| Relative file | resolved against the Workspace, not the current directory |
| Threads | calls block; do not make them inside an async runtime |
| Edits | an existing Preview can be shown, applied or discarded; the library does not create one |
| Empty result | check `Evidence.progress`: a server that is still indexing answers an empty list with success |
| Open files changed on disk | refreshed before every query that depends on other files; one that cannot be read is listed in `Evidence.refresh_failures` and does not fail the query |
| Owner of another build | refused with `owner_build_incompatible` and left running, because another client may be using it; after `lspctl session stop` the next query starts one of its own build. Two frontends share an Owner only when both are built from one lspctl commit |
| Agent sessions | share one Owner: variables that name the calling agent are not passed to the server. One that the server needs is declared in its `environment` table |

## No stability promise

The API is internal to lspctl's own frontends. It may change in any release, without a deprecation and without a major
version. Pin an exact version or commit. The stable contract is the command line and its JSON.
