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
| `setup` | judges every declared server as a query would (executable, Trust) and starts none |
| `incoming_calls`, `outgoing_calls` | take an item as an earlier answer gave it, with its file. It holds positions in that file: compare the digests in the `Evidence` of both answers, because lspctl does not notice an item that has gone stale |
| `definitions` | asks about up to `MAX_PLACES` places at once, and answers each in its order. Every query reads all open files again before and after it, which is most of what a small one costs; here that is done once for all. A place that does not exist, that the server refuses, or that has no answer after `time` fails alone; a file that changes meanwhile fails the whole call, because one check proves all answers. Where no server was named, the file of the first place selects it |
| `symbols_of` | `document_symbols` of up to `MAX_PLACES` files at once, each answered in its order, with the time and the failures of `definitions`. It is for a server that waits before it answers: the Svelte one takes a second for each file, however small, and queries go to a server one after another. The time is one for all, so give few files at once to a server that works all the time: one that does not even answer to a cancellation is ended. The `Evidence` of each answer names all the files and only them, but none that `synchronization.max_open_documents` closed for the others: ask for such a one again |
| `resolve_code_action` | takes an action as `code_actions` gave it, with its file, and answers with the action itself. It makes no Preview: give its `edit` to `preview_edit` with the `Evidence` of this answer. A `command` in it is not run |
| `execute_command` | runs one of the commands that the server declares, and fails with `capability_unavailable` for any other. An edit that the server sends back is refused, so none is written unseen. What the server does itself is out of sight: use it only for commands known to change no file, such as `typescript.tsserverRequest` with `projectInfo` |
| Edits | `preview_edit` and `rename` create a guarded Preview; `apply` writes it |
| Empty result | check `Evidence.progress`: a server that is still indexing answers an empty list with success |
| The server's own state | `Evidence.server_status`, from servers that send `experimental/serverStatus` as rust-analyzer does: until it is `quiescent` it is still loading, also while no progress runs; with health `error` it may not have loaded the project at all, and answers empty lists with success |
| Open files changed on disk | refreshed before every query that depends on other files; one that cannot be read is listed in `Evidence.refresh_failures` and does not fail the query |
| More files than `synchronization.max_open_documents` | the one whose last query is the oldest is closed first; the refresh above does not count as a query |
| Owner of another build | refused with `owner_build_incompatible` and left running, because another client may be using it; after `lspctl session stop` the next query starts one of its own build. Two frontends share an Owner only when both are built from one lspctl commit |
| Agent sessions | share one Owner: variables that name the calling agent or its terminal are not passed to the server. One that the server needs is declared in its `environment` table |
| Many clients at once | wait their turn; a caller needs no reconnect loop. Each Workspace has one Owner for a server, also when many clients start it together |
| Server message over `protocol.max_message_bytes` | not read, but judged by its first 4 KiB, see below |

### Server messages over the limit

lspctl ends a query early only when nothing of it is left running in the server. Otherwise the next query would start
beside it, and an edit the server sends late would be written with the permission given to the next one. So a message
that is skipped may not simply fail the running query:

| Skipped message | What follows |
|---|---|
| Answer to a query | the query fails with `inbound_message_too_large` |
| Request of the server | the server gets an error (`-32603`) and the query goes on; an edit is listed as rejected in the ledger of the query |
| `window/logMessage`, `window/showMessage`, `telemetry/event`, `$/logTrace` | dropped, and the query goes on |
| Anything else, also when its first 4 KiB do not tell what it is | the state of the server is unknown: the Owner ends, the running query fails with `protocol_failed` (`uncertain`), waiting ones with `owner_unavailable` (`not_sent`) |
| Any message during initialization | the start fails with `initialization_failed` |

Ending the Owner costs a restart of the server for a very large `$/progress` or `textDocument/publishDiagnostics`. Raise the
limit for a server that sends them.

## Time limits and delivery

A caller has to know whether a request that failed may still have been carried out, and no failure may keep it
waiting for ever. A deadline alone cannot give both: the wait for a busy Owner is legitimate and has no natural length.
So a client that waits also asks the Owner for its status, which a live Owner answers at any time, and gives up when
that stays unanswered for 10 seconds. The cost is that a stopped Owner is noticed only after those 10 seconds.

The limit rests on how long other connections can hold back a live Owner. It reads four requests at a time and drops a
connection that sends nothing for 1 second, or whose request is not complete after 5. So about thirty silent
connections at once, or eight that send slowly, can make a live Owner look hung.

| Situation | Failure | `delivery` | At the latest after |
|---|---|---|---|
| The deadline passes before the request is dispatched, because the Owner is busy or still starting, or hung before it got the request | `queue_deadline_exceeded` | `not_sent` | the deadline and 1 second; 1 second more for every four silent connections that came first |
| No deadline, and the Owner does not answer from the start | `owner_unavailable` | `not_sent` | `session.owner_startup_timeout` |
| The Owner hangs while it holds the request | `transport_failed` | `uncertain` | 11 seconds, whatever the deadline |
| The Owner dies while it holds the request, or its answer is not valid | `transport_failed` | `uncertain` | at once |
| The Owner lives but never answers a dispatched request | `transport_failed` | `uncertain` | the deadline, `request_timeout`, `session.cancellation_grace` and 10 seconds; without a deadline there is no limit |
| The Owner stops, for idleness or on request, before it dispatched the request | `owner_unavailable`; after an idle one the next call starts a new Owner | `not_sent` | the end of the shutdown |
| `preview_edit` or `apply` of a guarded Preview while the Owner hangs | `owner_unavailable`, nothing written; the Preview stays good | `not_sent` | 10 seconds for each check of the Owner |

lspctl sends no request a second time. `retry` is `safe` exactly where `delivery` is `not_sent` above.

## Guarded edits

A language server may edit files it was never shown in this session. Such an edit carries no version, and lspctl hashes
the file only after the server computed the edit: a file changed in between gets the coordinates of its old text and the
digest of its new one, and the Preview looks valid. The caller knows which bytes it has read, so it passes them as
`ExpectedTarget`s (path and `sha256:` digest), and lspctl refuses a plan that touches anything else. The proof is kept
in the Preview record, so the caller stores nothing.

The cost is that a caller must name every file in advance. An incomplete list is refused, never extended: the refusal
names the missing files, to be read and passed next time.

| Subject | Behaviour |
|---|---|
| Expected targets | at least one; one the edit does not touch is fine, one that no longer exists is refused |
| Edits of one file | all computed on its expected bytes; a second operation that holds edits is refused, also when it spells the path differently |
| Create, rename, delete of a file | refused, even on expected files |
| `rename` | shows every expected file it has a route for to the server first; its own file must be one of them, and the server must accept Document contents |
| Size of a `rename` | the expected files must fit `synchronization.max_open_documents` (128 by default) and `synchronization.max_total_text_bytes` together, because the server has to hold them all open |
| Expected file that only other servers have a route for | `rename` does not show it to the server, which reads it itself: it must be in its expected state when the Preview is made, and every edit in it must replace the same text as one in a file that was shown, else `proposal_stale` |
| Expected file without a language route | `rename` is refused with `server_selection_failed`; `data.path` names the file |
| Edits the server sends on its own during a `rename` | refused with their Previews discarded, whatever the rename itself answers; the command line keeps them as separate Previews |
| `preview_edit` | needs the `Evidence` of the query its ranges come from, while the Owner that answered is alive. The evidence must hold every file the edit touches, in its expected state: a query on one file proves nothing about the ranges in another |
| Edit that changes nothing | `None`, and no Preview |
| Record | `source.guard` holds the Owner generation and the expected targets the plan touches |
| `apply` | refuses when a file, the plan or the Owner generation is no longer the recorded one; starts no Owner |
| Repeated `apply` | returns the first Receipt and writes nothing; so does an id that `lspctl apply` has applied, guarded or not (`already_applied`) |
| `lspctl apply` | accepts guarded Previews with the same checks, and unguarded ones as before |

An Owner that stopped, even from idleness, ends its guarded Previews: make a new one.

| Refusal | Meaning | Retry |
|---|---|---|
| `unexpected_target` | `data.unexpected`: files not in the list; `data.changed`: files in another state, or edited twice; `data.unsupported`: file operations | after change |
| `proposal_stale` | the evidence is of another Workspace or server (`server_declaration`), or of an Owner that is gone (`owner_generation`); or the server was shown a touched file in another state (`document_changed`) or not at all (`document_not_shown`), and `data.reasons[].path` names it | after change |
| `server_edit_unguarded` | the server sent edits of its own during a `rename`: `data.edits` counts them, `data.paths` names their files as far as known, `data.undiscardedPreviewIds` the Previews that could not be discarded | never |
| `resource_limit_exceeded` | more expected files, or more text, than the server may hold open: `data.setting`, `data.limit`, `data.observed` | after change |
| `preview_stale` | the same at `apply`, or a file changed after the Preview | after change |
| `preview_unguarded` | `apply` or `preview_discard` of a Preview made without expected targets | never |
| `preview_foreign`, `receipt_foreign` | the record belongs to another Workspace | never |

The guard protects against files that change and servers that edit too much. It is no protection against a program that
can rewrite lspctl's own state directory: such a program can write the source files directly.

## No stability promise

The API is internal to lspctl's own frontends. It may change in any release, without a deprecation and without a major
version. Pin an exact version or commit. The stable contract is the command line and its JSON.
