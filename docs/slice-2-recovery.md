# Durable dispatch and manual recovery

This documents the slice-2 store/CLI contract on top of durable polling. The
runner is now wired through `src/daemon.rs`; see the current [operation guide](slice-2-operation.md).
The approved [slice-2 plan](slice-2-plan.md) remains authoritative.

## Storage

`src/registry.rs` owns the durable types and schema. GitHub unsigned IDs are
stored losslessly as decimal TEXT. Watches are unique by ASCII-normalized
repository/run/attempt; deliveries are unique by watch foreign key. Watch
`events` are unique by `(watch_id, revision)`; `worker` holds the diagnostic
heartbeat. SQL columns support identity/state/revision/due selection, with typed
snapshots serialized as JSON.

The registry uses a private 0700 state directory and 0600 database/lock; SQLite
sidecars inherit the database mode. Existing symlink, nonregular or hardlinked
database/lock/sidecar targets are rejected. Foreign keys, FULL synchronous
transactions and a five-second busy timeout are enabled. Corruption, unsupported
versions and unversioned nonempty stores fail closed, never silently replace
history. Descriptors are close-on-exec (SQLite uses its Unix defaults).

Schema version 2 migrates v1 without changing saved inputs or watch history. It
adds `delivery_events`, unique by `(delivery_id, revision)`, foreign-keyed to
delivery, with snapshots of state/count/outcome, operator reasons and risk
acceptance. Existing v1 deliveries receive a `migrated_snapshot` audit entry.
New pending results receive their audit entry in the same result transaction.
Audit is available via `Store::delivery_history`, not default status; reasons
are operator text and are deliberately not printed by status.

## State and safety

Only a lock-owning coordinator can commit dispatch intent or runner facts.
`recover_dispatches` runs once per acquired OS lock before any claim. It converts
all unresolved intents to `needs_review`/`outcome_unknown` atomically, preserves
genuinely pending work, and does not infer whether an old child is dead.
Repeated startup recovery under the same live lock is rejected.

`pending` becomes `dispatch_intent` and increments the local count in a committed
transaction before the caller receives a ticket. A transaction/ticket error
poisons that lock's dispatch lane, even if the Store is reopened. No spawn may
follow an error. Outcome persistence is fenced by exact lock instance, registry,
revision, ID, immutable input and dispatch count. A failed success commit leaves
intent ambiguous; stop new dispatch, clean up the lane and exit without guessing.
A new lock's recovery holds that work for review rather than retrying it.

`command_succeeded` requires complete stdin plus observed exit zero, with no
signal or timeout. Pure normalization conservatively rejects contradictory
success/not-started facts. All other outcomes need review. An unsubmitted ticket
can be explicitly cancelled as `not_started`; this never automatically requeues.

## Manual CLI

```sh
ci-lookout [--state-dir /absolute/path] retry --delivery ID [--accept-duplicate-risk --reason TEXT]
ci-lookout [--state-dir /absolute/path] resolve --delivery ID --handled --reason TEXT
```

These commands only make short conditional SQLite requests, never spawn, fetch
GitHub or change saved command/cwd/payload/deadline/ID. They work while a daemon
runs without taking its lifetime OS lock: only `needs_review` at the selected
revision is eligible. Active `dispatch_intent`, already-pending, terminal and
stale work is rejected. SQLite serialization plus conditional state/revision
updates prevents recovery from racing a claim or authorizing multiple children.

Only a proven `not_started` result can retry without risk acknowledgement.
Otherwise `--accept-duplicate-risk` and a nonblank `--reason` are required; a
previous child may still run or already have acted. Retry success means one
pending authorization, not delivered. It retains prior diagnostics until new
facts exist; audit retains all prior outcomes and reasons permanently.

`resolve --handled` requires a nonblank reason and records operator inspection,
not observed command success. It preserves prior runner facts and is terminal.
Re-registration does not reset any results or authorizations. Exit 0 means a
request committed; exit 2 means invalid, conflicting, stale, missing or failed
store operation. Commit ambiguity requires rereading status, not blind retries.

## Exact integration API

`src/registry.rs` preserves `DeliveryInput`, `RunnerResult` and `RunnerOutcome`.
New operations (all return `anyhow::Result`):

- `recover_dispatches(&mut self, &WorkerLock, now: i64) -> usize`: once-per-lock
  startup reconciliation, before selection/claims.
- `next_pending_delivery(&self) -> Option<Delivery>`: bounded one-row snapshot
  for the lane. `pending_deliveries(&self) -> Vec<Delivery>` reads all pending
  snapshots for inspection/tests; neither grants authorization.
- `claim_delivery(&mut self, &WorkerLock, id: &str, expected_revision: i64,
  now: i64) -> DispatchTicket`: committed intent/count/audit, or no ticket.
- `DispatchTicket::{input() -> &DeliveryInput, revision() -> i64,
  dispatch_count() -> u64}`: private unforgeable fields, no Clone; retain ticket
  in the coordinator, pass a clone of saved input to the runner only after claim.
- `complete_dispatch(&mut self, &WorkerLock, &DispatchTicket, RunnerResult,
  now: i64) -> Delivery`: after execution/reaping, normalizes and fences outcome.
- `cancel_unstarted_dispatch(&mut self, &WorkerLock, &DispatchTicket,
  now: i64) -> Delivery`: caller proves input was never submitted/spawned;
  records not-started review, never silently requeues. If child may have started,
  complete with Interrupted/OutcomeUnknown instead.
- `retry_delivery(&mut self, id, expected_revision, accept_duplicate_risk,
  reason: Option<&str>, now) -> Delivery` and `resolve_delivery(&mut self, id,
  expected_revision, handled: bool, reason: &str, now) -> Delivery`: conditional
  CLI authorizations, no lock needed because active intent is never eligible.
- `delivery_history(&self, id) -> Vec<DeliveryAudit>`: ordered revision audit.
- `RunnerResult::normalized(self) -> Self` and `Delivery::validate_retry(...)`
  are pure policy and do not perform IO.

Audit event types: Pending, MigratedSnapshot, DispatchIntent, Completed,
CancelledNotStarted, StartupUnknown, RetryAuthorized, ResolvedHandled.
Status remains version 1 and safely exposes pending/active/review/terminal state,
last facts/errors, count and recovery advice, without command/output/reason text.

## Runner wiring

`Dispatcher` borrows the OS lock through cancellation/cleanup/join and retains
one in-flight ticket in the control thread. After startup recovery, the daemon
polls CI and services a bounded nonblocking execution lane between watches.
When idle, it selects one snapshot, commits a claim and only then submits saved
input to `runner::run` on a dedicated thread. No SQLite transaction spans HTTP
or execution. Failed thread submission or observed shutdown before submission
cancels as definitively not-started; possible execution remains reviewable.
Only the exact ticket's returned facts can be persisted. Store ambiguity halts
new claims, cancels/joins the lane and exits without further writes. Recovery
never runs twice under a live lock.

The runner sets `CI_LOOKOUT_DELIVERY_ID`, enforces saved stdin/execution deadline,
suppresses raw child output and attempts bounded termination/reaping. SIGINT and
SIGTERM set the same shared cancellation flag directly, independent of polling.
Normal shutdown persists interruption facts; a hard kill leaves intent for
unknown/manual review. `tests/dispatch.rs` proves real crash windows before
intent, after intent/before spawn, after spawn/before side effect, after a durable
side effect with an old child
still alive, after exit zero/before durable success, after durable success, and
failed success commit. Inert helpers and socket/stdio barriers replace timing
assumptions. Exactly-once, recipient acknowledgement, power-loss-everywhere and
old-child-dead guarantees are deliberately not claimed.
