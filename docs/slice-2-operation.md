# Slice 2: durable daemon operation

Implemented locally for validation; not a deployment or service installation.
The [approved plan](slice-2-plan.md) and [recovery/API contract](slice-2-recovery.md)
describe the product and store invariants. Foreground `watch` remains independent
and unchanged; it does not share durable deduplication.

## Register, inspect, run

```sh
ci-lookout register --repo owner/name --run 123 --attempt 2 --handoff 'your-command' --handoff-timeout 60
ci-lookout status --json
ci-lookout status --watch WATCH_ID
ci-lookout status --delivery DELIVERY_ID --json
ci-lookout daemon
```

Registration is offline durable acceptance, not GitHub validation, monitoring or
delivery. An explicit foreground daemon reuses `gh auth token` in memory, fetches
only the registered attempt/run and attempt-scoped jobs, checks returned identity
and saves the full head SHA and schema-v1 payload. A newer GitHub rerun is a
separate registration; it cannot replace an older delivery's saved inputs.
Registration captures the absolute cwd. Repeating the same repository (ASCII
case-insensitive), run and attempt with identical command, cwd, interval and
timeout returns the existing watch, including terminal results. Conflicting
settings are rejected; no delivery is reset implicitly. `--interval` defaults
to 30 seconds; run, attempt, interval and timeout must be positive.

Default state is `$XDG_STATE_HOME/ci-lookout` for absolute XDG paths, otherwise
`$HOME/.local/state/ci-lookout`. An absolute `--state-dir` selects an independent
deduplication domain. Private local SQLite/lock files must not be copied between
live dispatchers. Use a local filesystem, not NFS. Retain terminal identities;
deleting the state directory forfeits history. Stop the old binary before
upgrading its schema; see the [storage contract](slice-2-recovery.md#storage)
for migration and file-safety details.

Status JSON has `schema_version: 1` and works offline, while the daemon runs or
is stopped. Unfiltered status includes terminal records; a missing registry
returns empty status without creating it. Missing filtered IDs exit 2. Status
with CI/delivery errors still exits 0. Human/JSON status includes exact identity,
SHA/conclusion, poll times/errors, transitions, delivery ID/state/dispatch count,
execution facts and recovery advice. It omits token, command, cwd, payload, raw
child/server output and operator reasons. Lock/heartbeat are diagnostics, not
proof that a daemon or old child is healthy/dead.

## Execution and stop

One exclusive OS `worker.lock` covers startup, polling and runner cleanup; a
second daemon is rejected before HTTP or dispatch. The inode is never deleted
or replaced. Short SQLite transactions permit concurrent registration/status
and fenced CLI recovery requests. No transaction spans HTTP or child execution.

The control thread polls CI and commits intents/results. One dedicated runner
lane executes `sh -c` using saved command, cwd, timeout and exact payload bytes
plus their saved final newline. It inherits daemon environment/PATH and sets
`CI_LOOKOUT_DELIVERY_ID` to the stable delivery ID. The private GitHub token is
not persisted or explicitly added to the handoff environment. Child stdout and
stderr are discarded. The default 60-second deadline covers nonblocking stdin
and execution; full stdin plus exit zero is required for local success. It is
not proof of recipient parsing, durable acceptance or business effects.

Polling remains independent of a blocked handoff. Its HTTP calls are synchronous
but have a 60-second per-request bound; the lane is serviced between watches.
Shutdown prevents another page request, but may wait for the current HTTP
request. SIGINT/SIGTERM immediately set the runner's cancellation flag even
while HTTP is in progress. Idle control rescans at 100ms. Token lookup uses the
local `gh` executable at startup, with no token refresh during that daemon's
lifetime; no daemon/service is launched automatically.

Due watches are ordered by next poll time and ID; slow networks or many pages
can delay scans, so strict intervals are not promised. Jobs pagination stays
under the pinned attempt's path; redirects and identity mismatches are rejected.
Transient network/429/5xx errors retry on schedule. Authentication and permanent
API/identity errors block only the affected watch. Explicit daemon restart
re-enables blocked polling, retaining the prior diagnostic until a fresh
observation replaces it; it never retries uncertain handoffs. A failed `gh`
lookup visibly blocks due watches rather than discarding them.

On timeout/interruption/error the runner closes stdin, sends group TERM, allows
200ms grace, sends group KILL and attempts direct-child reaping for one further
second. Retaining the leader PID until group cleanup avoids group-ID reuse.
The worker lock is retained through lane cleanup/join. Normal shutdown records
interruption/facts; a store error stops dispatch, joins cleanup and leaves
unresolved intent for review rather than attempting more uncertain writes.
A new dispatcher reconciles such intent exactly once to outcome_unknown.

## Review, retry, resolve

```sh
ci-lookout retry --delivery ID --accept-duplicate-risk --reason 'checked prior effects and old worker'
ci-lookout resolve --delivery ID --handled --reason 'operator inspected and handled'
```

Only `needs_review` is eligible. Active intent, pending, stale and terminal work
is rejected transactionally, so requests can safely run while a daemon is active.
Retry queues one authorization without spawning or refetching GitHub. It reuses
all immutable inputs and the ID and retains earlier facts in audit. Only proven
`not_started` can omit duplicate-risk acceptance and reason. Otherwise explicit
risk acceptance plus a nonblank reason is required; a prior child may still run
or have acted. Pending work can resume after restart. Failed/uncertain work
never automatically retries, even after multiple restarts.

Resolve requires `--handled` and a nonblank reason. It is terminal operator
confirmation, not `command_succeeded`; prior execution facts are retained.
Prior outcomes, request reasons and risk acknowledgement remain in private
ordered audit. Registration cannot reset resolved/successful work. Exit 0 on a
mutating CLI means committed acceptance, not delivery. Exit 2 means invalid,
missing, conflicting, stale, lock or store error. A commit error is potentially
ambiguous: inspect status before any further request, never blindly retry.

## Verification and limits

`tests/recovery.rs` exercises pure policy, real SQLite intent/result/audit
transitions, deferred-FK commit failures, immutable retry/rerun identity,
concurrent retry barriers, state fencing and offline CLI. `tests/runner.rs`
exercises real inert process IO, saved environment/cwd/ID, blocked-stdin timeout,
nonzero-after-side-effect, signals and process-group cancellation/reaping.
`tests/dispatch.rs` proves real process death before intent, after intent/before
spawn, after spawn before a side effect, after side effect with the old child
still alive, after zero exit/before
success commit, after success commit, and failed success commit. It also tests
actual daemon CLI SIGTERM and failed-success exit with a local fake `gh`, plus
polling/registration/status responsiveness during a blocked handoff. Socket,
stdio and durable sentinel barriers select boundaries; there are no sleep-based
elapsed-time assertions. All commands are inert local helpers, never recipients.

No exactly-once delivery, recipient acknowledgement, side-effect rollback,
detached-child termination or universal kernel/power-loss guarantee is made.
Escaped descendants and remote effects may survive even after group cleanup.
Successful shell exit does not prove that background descendants exited.
Uninterruptible tasks/blocked spawn cannot be made hard-real-time bounded; if
bounded reap fails, the runner reports unknown and attempts background reaping,
not a claim of proven death. The OS wait-error/uninterruptible-task fallback is
not forced in tests. Tests prove local process kill/SQLite durability windows,
not every storage/filesystem power-loss combination. Rust 1.88 remains the MSRV;
checks on a newer installed compiler are not an actual 1.88 build claim.
