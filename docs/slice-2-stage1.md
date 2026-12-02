# Slice 2, stage 1: durable polling, no delivery execution

This implements the first working path of the [approved plan](slice-2-plan.md),
not all of slice 2. Existing `watch` remains a separate, non-durable command.

## Operation

```sh
ci-lookout [--state-dir /absolute/path] register --repo owner/name --run ID --attempt N --handoff COMMAND [--interval 30] [--handoff-timeout 60]
ci-lookout [--state-dir /absolute/path] status [--watch WATCH_ID | --delivery DELIVERY_ID] [--json]
ci-lookout [--state-dir /absolute/path] daemon
```

Registration is entirely offline, captures the current absolute cwd and returns
a stable opaque watch ID after the SQLite commit. It does not launch anything.
Re-registering the same normalized repository/run/attempt and identical command,
cwd, interval and timeout returns the original watch, including terminal state.
Conflicting immutable settings fail. Different attempts are distinct watches.
GitHub unsigned IDs are stored as decimal TEXT, without signed truncation.

The daemon explicitly stays in the foreground. Ctrl-C/SIGTERM stops it; the OS
releases its lock even on abrupt process death. It polls only attempt-scoped run
and jobs endpoints, following only pagination links under that attempt's jobs
path. It verifies repository/run/attempt identity, a full SHA, and job run IDs
(and job attempt when returned by GitHub). It refuses redirects. A harmless
completion becomes `no_action`; an actionable completion and its immutable
payload/`pending` delivery are committed in one transaction. Both survive
restart and are never polled again. No handoff process is created in this stage.

The daemon discovers registrations by rescanning at most 500ms after finishing
a scan; each HTTP request has a 60s timeout. Due watches are ordered by due time
and ID. Slow networks/many pages can delay a scan; precise intervals are not
promised. It fetches the gh token into memory at startup, never stores it, and
uses fixed, sanitized durable errors instead of server bodies or raw errors.
Transient network/429/5xx failures retry on schedule. Authentication and permanent
API/identity errors block only that watch. Explicit restart re-enables blocked
polling without clearing its previous error until a new observation replaces it.
A failed gh lookup blocks due watches visibly rather than discarding them.

Exit 0 means registration committed or status read successfully, not monitoring
or delivery success. Invalid input, conflicts, missing filtered IDs, lock/store
and startup errors exit 2. Status with errored watches exits 0. Unfiltered status
on a missing registry returns an empty registry without creating directories.
JSON status has `schema_version: 1`. Human/JSON status omits command, cwd,
payload and raw child output; it includes identity, SHA/conclusion, poll times,
errors, transition, delivery ID/state/count/outcome and recovery action. Lock
held and heartbeat timestamps are diagnostics, not health guarantees.

The registry uses a private 0700 state directory and 0600 database/lock (SQLite
sidecars inherit the database mode). Existing symlink, nonregular or hardlinked
database/lock/sidecar targets are rejected. SQLite uses foreign keys, FULL
synchronous transactions, a five-second busy timeout and a versioned schema.
Corruption/unknown versions fail closed; the store is never silently replaced.
Transactions do not span HTTP, gh or sleep. Retain terminal identities; deleting
the state directory forfeits history. Use a local filesystem, not NFS. Do not
remove/recreate `worker.lock`; its stable inode is OS-locked nonblockingly for
the entire daemon lifetime. Descriptors are close-on-exec (SQLite uses its Unix
close-on-exec defaults). Multiple state directories intentionally do not dedup.

## Implemented interfaces frozen for the next stage

`src/registry.rs` owns SQLite and durable types:

- `Registration`: original `repo`, u64 `run_id`/`attempt`, immutable `command`,
  absolute `cwd: PathBuf`, seconds `interval`/`timeout` (default 30/60 at CLI).
- `Watch`: opaque `id`, registration, monotonic `revision: i64`, `WatchState`,
  observed SHA/conclusion, last/next poll, diagnostic and transition timestamp.
  States: `Watching`, `Blocked`, `NoAction`, `Actionable`.
- `DeliveryInput`: immutable stable `delivery_id`, compact schema-v1 `payload`
  including its final newline, command, absolute cwd and timeout seconds.
  `Delivery`: input, watch ID, revision, `DeliveryState`, monotonic local
  `dispatch_count: u64` (currently zero), optional `execution: RunnerResult`,
  sanitized error and transition timestamp.
- `DeliveryState`: `Pending`, `DispatchIntent`, `NeedsReview`,
  `CommandSucceeded`, `ResolvedHandled`; serde uses snake_case.
- `RunnerOutcome`: `CommandSucceeded`, `NotStarted`, `Nonzero { exit_code }`,
  `Signal { signal }`, `TimedOut`, `StdinError`, `WaitError`, `Interrupted`,
  `OutcomeUnknown`; serde is tagged with `kind`. Success MUST mean full stdin
  write/close plus observed zero exit, not just zero exit. `RunnerResult`
  carries this outcome plus `stdin_complete: bool`, `exit_code: Option<i32>`,
  `signal: Option<i32>` and `timed_out: bool`, retaining secondary observations
  such as exit zero after incomplete stdin without calling it success.
- `Store::register(settings, now) -> Watch` is transactional/idempotent;
  `due(now) -> Vec<Watch>` selects snapshots; `observe(&snapshot, &Run,
  Decision, now)` conditionally updates expected revision and atomically inserts
  delivery plus event; `poll_error` conditionally records sanitized failure.
  Stale/terminal snapshots fail rather than overwrite state. A commit error can
  mean uncertainty and stops the daemon. `delivery(id) -> Delivery` reads saved
  input; **reading is not authorization to spawn**.
- `restart_polling(&WorkerLock, now)` re-enables only blocked watches and retains
  prior errors. `heartbeat(&WorkerLock, now)` records diagnostic time. Both
  verify the lock belongs to the same canonical registry directory.
- `status(watch_filter, delivery_filter) -> Status` is the safe projection.
  Timestamps are Unix seconds from the coordinator; `next_poll` is injectable.
- Schema version 1: `watches` unique normalized repo/run/attempt, `deliveries`
  unique watch foreign key, `events` unique `(watch_id, revision)`, `worker`
  singleton heartbeat. SQL columns retain ID/state/revision/due selection, JSON
  records hold typed snapshots. Event names currently are `registered`,
  `poll_running`, `poll_error`, `polling_restart`, `completed_no_action`,
  `completed_pending`. A later schema change must migrate/version, not reset.

`src/polling.rs` owns durable HTTP intake and coordinator scans:

- `PollSource::poll(&Registration) -> Result<(Run, Decision), PollError>`;
  `PollError` carries permanence and a fixed safe diagnostic. `AttemptGitHub`
  implements it. `Result<AttemptGitHub, PollError>` projects gh startup failure.
- `poll_once(&mut Store, &WorkerLock, &impl PollSource, clock) -> Result<usize>`
  performs a finite due scan, heartbeat and conditional result persistence. It
  does not select/execute deliveries. Store failure stops further work.
- A loopback-only constructor exists for controlled adapter integration tests;
  there is no production API-root CLI/environment override.

`src/main.rs` owns CLI parsing, gh-token acquisition, the foreground daemon
rescan loop, and unchanged foreground watch/handoff behavior.

## Precisely unfinished

There is no process runner, dispatch-intent writer, dispatch count increment,
startup unresolved-intent recovery, retry/resolve CLI, recovery audit or child
environment injection yet. Non-pending delivery states/outcome types are reserved
seams, not implemented transitions or proof of recovery. The timeout is persisted
but is not exercised because no delivery command runs. Pending deliveries remain
pending indefinitely across restarts in this stage. No token refresh while a
daemon stays running, service installation, automatic start, GitLab, log excerpts
or real agent handoff is provided. No exactly-once/eventual-delivery/receipt claim.

## Next-stage ownership and decomposition

Use one integrator for `registry.rs`, `main.rs`, schema/migrations and shared
integration tests. The runner can be a separately owned `src/runner.rs` plus its
own inert process-boundary tests, after agreeing on `DeliveryInput` and
`RunnerResult`/`RunnerOutcome`; never let parallel writers edit shared files/worktrees.

1. Runner owner: bounded nonblocking execution lane accepting only saved
   `DeliveryInput` after authorization. Execute `sh -c` in saved cwd with daemon
   environment/PATH and explicit `CI_LOOKOUT_DELIVERY_ID`. Cover complete stdin
   and execution with saved timeout, suppress raw output, report precise facts,
   and bound process-group termination/reaping on timeout/shutdown. Keep polling
   responsive while stdin/command blocks. Detached/remote effects may survive.
2. Integrator: add short conditional delivery transactions and durable event
   audit. Claim only `Pending` at expected revision, atomically increment local
   dispatch count and commit `DispatchIntent` **before spawn**. Return input plus
   claimed revision/count as the dispatch ticket. On commit error/uncertainty,
   never spawn and stop dispatch. Accept runner facts only for that ticket;
   commit success only on full stdin+exit 0, otherwise `NeedsReview`. A failed
   outcome commit must stop dispatch and leave unresolved intent, not guess.
3. Integrator/recovery owner (serialized shared-file changes): after acquiring
   lock, convert unresolved intent to `NeedsReview(OutcomeUnknown)`. Do not
   infer a previous child is dead. Resume only genuinely `Pending` work. Add
   conditional `retry` and `resolve` transactions with expected revision/state,
   retained outcomes/reasons and a new immutable audit authorization per retry.
   Only proven `NotStarted` may retry without risk acceptance; all other failed
   or uncertain work needs `--accept-duplicate-risk --reason TEXT`. Resolve
   handled is distinct from command success. Reject active and terminal work.
4. Verify real process-death boundaries with deterministic barriers/sentinels,
   authorization races, ambiguous intent and failed success commits. The present
   tests prove polling persistence/atomic pending only, not those delivery rules.

None of these remaining steps changes the owner's approved product decisions.
