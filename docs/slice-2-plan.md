# Slice 2 plan: durable exact-run watches

**Status: approved plan, implemented for local validation.** Current operation
and limitations are in [slice-2-operation.md](slice-2-operation.md); this is not
deployment evidence. This consolidates the owner's slice 2 decisions following
the two planning reports, against slice 1 base
`4c1bfa70189958aa51132fbae036b882234989ea`. It does not install or enable
anything. Owner decisions are distinguished below from proposed implementation
interfaces; merging this plan is not evidence of implementation or deployment.

## Goal and boundaries

Register one exact GitHub Actions run **and attempt**, return after a local
durable commit, and let an explicitly launched worker poll it without a model.
Registrations survive restart. Status exposes pending work, polling problems,
and failed or uncertain handoffs without requiring a running daemon.

**Owner-decided:** preserve foreground `watch` unchanged; add `register`,
foreground `daemon`, and `status`. Use SQLite, a single-daemon OS lock, and
conservative manual recovery of failed/uncertain handoffs. Require `--attempt`;
never retarget to a latest run/attempt. Handoffs have a configurable timeout,
default 60 seconds, covering stdin and execution. Preserve terminal dedup keys.

No auto-start, systemd installation, GitLab, log excerpts, webhooks, automatic
merge, multi-recipient routing, or generalized provider framework. The
[foreground slice 1 contract](slice-1-plan.md) remains intact, including its
exit codes and lack of durable deduplication. Do not imply a separate `watch`
process shares the durable registry's duplicate suppression.

## CLI contract

Proposed spelling and exit conventions for the approved command interfaces:

```sh
ci-lookout watch --repo owner/name --run ID --handoff COMMAND [--interval 30]
ci-lookout [--state-dir /absolute/path] register --repo owner/name --run ID --attempt N --handoff COMMAND [--interval 30] [--handoff-timeout 60]
ci-lookout [--state-dir /absolute/path] daemon
ci-lookout [--state-dir /absolute/path] status [--watch WATCH_ID | --delivery DELIVERY_ID] [--json]
ci-lookout [--state-dir /absolute/path] retry --delivery DELIVERY_ID [--accept-duplicate-risk --reason TEXT]
ci-lookout [--state-dir /absolute/path] resolve --delivery DELIVERY_ID --handled --reason TEXT
```

- Registration validates locally, captures an absolute cwd, commits, and
  returns a stable watch ID and current state. No GitHub lookup, gh invocation,
  shell execution, daemon startup, or waiting for CI. Bounded local database
  contention is possible; timeout must produce a clear retryable error.
- Require positive run ID, attempt, interval and timeout. Same exact identity
  and immutable settings (command, cwd, interval, timeout) is idempotent:
  return the original ID/state without resetting results or authorizations.
  Same identity with conflicting settings is an error, not another recipient.
- `daemon` stays in the foreground until stopped. Registration works while it
  is stopped; output must not equate registration with active monitoring.
- Status is local-only, available offline, and includes terminal records by
  default. Expose exact identity, watch/delivery IDs, observed SHA/conclusion,
  last/next poll, polling error, delivery state, local dispatch count,
  error/exit/signal/timeout, last transition, and available recovery action.
  Worker lock presence and heartbeat age are diagnostics, not proof of health.
- Proposed exit codes for new commands: 0 means registration/retry/resolve was
  durably accepted, or status was successfully read; 2 means invalid input,
  conflict, missing requested ID, lock/startup/store error. A status row with
  CI/delivery errors still exits 0. Retry success means queued, not delivered.
  Missing store in unfiltered status means empty registry, without creating it.
- Human and versioned JSON status distinguish `command_succeeded`, operator
  `resolved_handled`, and `outcome_unknown`. Never expose tokens, raw child
  output, or command text by default.

## Exact identity and immutable inputs

Proposed uniqueness key: `(github.com, ASCII-case-normalized owner/repo,
run_id, run_attempt)`, preserving original repository spelling for display.
GitHub attempt and local dispatch attempt are different counters. Store IDs
losslessly; SQLite's signed integer range must not truncate parsed unsigned
GitHub IDs. A registration is one-shot, not a subscription to later reruns.
Another attempt is a separate watch; equal SHAs across runs do not collide.

Owner-decided intake uses these attempt-scoped REST endpoints with pagination:

```text
GET /repos/{owner}/{repo}/actions/runs/{run_id}/attempts/{attempt}
GET /repos/{owner}/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs
```

Verify returned run/attempt identity, capture full head SHA and run metadata,
and build jobs/payload only from that attempt. Never use `filter=latest` for
durable watches or combine attempt N's conclusion with N+1's jobs. An identity
mismatch is a visible error, not permission to fall back. Check endpoint fields
and pagination against canonical API documentation during implementation.
Actionable conclusions and schema-v1 stdin JSON stay as defined in slice 1.

Allocate a stable opaque watch ID at registration and a stable delivery ID
when saving an actionable result. Each delivery has a monotonic local dispatch
counter. Retry reuses the **saved immutable payload, command, absolute cwd,
timeout and delivery ID**; it neither refetches GitHub nor accepts replacement
inputs. Preserve completed/no-action/resolved identity records with no implicit
expiry. Deleting/changing the state directory forfeits that instance's history.

Run `sh -c` in the captured cwd using the daemon's environment/PATH, not an
environment snapshot from registration. Missing cwd is a visible execution
error. Never persist the gh token or copy it into handoff-specific environment.
Keep token access in daemon memory using `gh auth token`; redact diagnostics.
Pass `CI_LOOKOUT_DELIVERY_ID` explicitly to the child, preserving schema-v1
stdin JSON. A stable ID helps recipients deduplicate but does not require them
to do so or provide an acknowledgement.

## SQLite and process invariants

**Owner-decided:** private XDG state directory, default
`$XDG_STATE_HOME/ci-lookout` or `~/.local/state/ci-lookout`, absolute
`--state-dir` override, SQLite transactional records, single-daemon OS lock,
Rust 1.88 compatibility. Dependencies may be selected in implementation, not
added by this documentation change.

Proposed implementation contract:

- Ignore empty/relative XDG_STATE_HOME in favor of the HOME fallback; fail if
  no valid default or absolute override is available. Directory mode 0700;
  database, lock and SQLite sidecars private (0600). Reject unsafe nonregular
  or symlink database/lock targets. Local filesystem only, no NFS guarantee.
- Version schema/migrations; fail closed on corruption, unsupported versions,
  permission or commit errors. Never silently replace a failed store. Enforce
  unique watch/event keys and foreign-key relationships in SQLite. Configure
  durable synchronous transactions, bounded busy waits, and safe reader/writer
  behavior; journal mode is an implementation choice, not a product feature.
- Registration acknowledgement follows confirmed transaction commit. Commit
  ambiguity is reported honestly; re-registering identical inputs is safe.
- Persist completed watch/result plus its pending delivery in **one**
  transaction. No terminal actionable watch without a delivery. Persist saved
  inputs and audit records before they are needed for dispatch/recovery.
- Short transactions only: never hold one across HTTP, gh, sleeps, stdin or
  child wait. Use conditional state/revision updates and uniqueness rather
  than overwriting stale snapshots. Concurrent registrations/status and retry
  requests must not lose changes or authorize multiple children.
- Hold a stable-inode, nonblocking OS `worker.lock` for the daemon lifetime;
  a second daemon for that state directory exits clearly. Do not use PID files
  or expiring leases as exclusion. Do not delete/recreate live lock files.
  Lock/database descriptors must not leak to children. Different state
  directories intentionally create different deduplication domains.
- Only the lock-owning daemon dispatches. Retry/resolve CLIs make transactional
  state requests, never spawn. Startup recovery occurs only after obtaining
  the worker lock; PID absence/heartbeat age cannot justify stealing work.

## Delivery, crash recovery and manual review

**Owner-decided guarantee:** persist intent before spawn; resume genuinely
pending work, but **never automatically retry failed or uncertain handoffs**.
SQLite cannot atomically commit arbitrary shell/remote side effects. This is
not exactly-once delivery, guaranteed eventual delivery, or recipient receipt.

Proposed state names make those decisions explicit:

| State/event | Durable outcome and restart action |
| --- | --- |
| `watching` | Poll the pinned attempt; resume after restart. |
| Completed harmless result | `no_action`, terminal; never spawn. |
| Completed actionable result | Save immutable payload and `pending` delivery atomically. |
| `pending` selected | Commit exclusive `dispatch_intent` and next local dispatch count **before** spawning. |
| Intent commit fails/is uncertain | Do not spawn; fail closed and expose store error. |
| Intent exists, child still running | In-flight, not eligible for retry or resolve. |
| Restart finds unresolved intent | `needs_review(outcome_unknown)`; no automatic spawn, even if crash occurred before actual spawn. |
| Spawn definitively failed, fact saved | `needs_review(not_started)`; no automatic retry. Shell command-not-found after spawn is not this case. |
| Full stdin write/close plus observed exit 0 | Commit terminal `command_succeeded`; only local command success, not recipient acknowledgement. |
| Nonzero/signal/stdin/wait error or timeout | `needs_review` with precise cause; side effects may already have occurred. |
| Success observed but durable success commit fails | Stop further dispatch, retain intent/uncertainty; recovery must not guess success or spawn again. |
| Explicit retry accepted | Queue one new dispatch authorization using original saved inputs/ID; crash rules apply again. |
| Operator resolves handled | Terminal `resolved_handled`, with reason; distinct from observed command success. |

The approved timeout defaults to 60 seconds per registration and covers the
entire stdin/execution phase, including blocked writes. On timeout or graceful
shutdown attempt bounded process-group termination and reaping where possible;
hold interrupted work for review. Detached descendants and remote effects may
survive. Restart does not prove an old child is dead; manual retry warns it may
still be running. No claim that timeout undoes side effects.

Approved recovery interface:

- `retry --delivery ID` may authorize a proven `not_started` delivery.
- For failed/uncertain work, require `--accept-duplicate-risk --reason TEXT`;
  timeout, nonzero exit and I/O/wait errors are not proof of no effect.
- `resolve --delivery ID --handled --reason TEXT` records operator confirmation
  after inspection, not command success. Retain prior outcomes and reasons.
- Reject retries/resolutions of terminal or actively owned work. Conditional
  transactions reject duplicate concurrent authorizations; one authorization
  permits one dispatch, never an automatic retry loop.

## Worker scheduling and visible errors

Proposed minimal architecture: one polling/control loop and one bounded
handoff-execution lane. The lane handles stdin/deadline/reaping off the polling
loop and reports results back for transactional updates. No async framework,
process-per-watch or generalized job system is required. Polling continues
while a handoff runs, status/registration use independent SQLite connections,
and queued pending work remains visible. Fix ownership and communication
interfaces before assigning these pieces to separate implementers.

Poll due watches fairly with finite HTTP timeouts and bounded idle rescanning
so new registrations are discovered without RPC. Strict poll intervals under
slow networks are not promised. Auth failures, permanent watch errors and
transient retry diagnostics must be persisted/sanitized and visible while
other eligible work continues. Keep existing slice-1 HTTP classification
unless separately changed: transient network/429/5xx versus 401/403/404 errors.
No indefinite wait on a child or transaction may block the polling loop.

**Owner-decided:** re-evaluate watches blocked by authentication or permanent
GitHub API errors on an explicit daemon restart after credentials/access are
fixed, with no new `resume` command; transient errors retry on schedule.
Restart never retries failed or uncertain handoffs: those remain subject to
explicit manual recovery above. Do not silently delete/reset blocked work.
Other details (crate selection, schema layout, scan cadence, cleanup grace)
are implementation choices constrained by the contracts above.

## Incremental implementation and ownership

These are proposed work assignments, not current worker ownership. One
integrator owns shared files and serializes integration; parallel work begins
only after CLI/types, transaction operations and event interfaces are fixed.
Each stage leaves a demonstrable complete path, not an isolated technical layer.

1. **Integrator:** freeze small interfaces: registration/settings, watch and
   delivery IDs, immutable payload, transition events, status view, store
   transactions, runner result. Build register → real SQLite → status, with
   offline idempotence/conflict and reopen proof. No daemon required yet.
2. **Polling owner (integrator initially):** add locked daemon → pinned attempt
   polling → durable harmless completion; demonstrate stop/restart of pending
   work. Reuse pure slice-1 decisions and retain foreground compatibility.
3. **Delivery owner + integrator:** actionable completion → atomic pending →
   committed intent → bounded inert child → durable outcome/status. Keep
   polling active while child is blocked. With frozen seams, runner work can
   be isolated from polling work; integrator alone merges shared-store/CLI
   changes. No simultaneous writers in the same checkout.
4. **Recovery owner + integrator:** startup unknown handling, retry/resolve and
   audit; demonstrate a real worker kill after a child sentinel followed by
   restart with no automatic second dispatch. Complete crash-window and
   concurrency checks before calling slice 2 ready. Document manual operation;
   no service installation or actual agent wake-up without separate approval.

## Verification and acceptance

**Tier selection:** unit tests prove pure policy; focused real SQLite/process
integration proves commits, exclusion and OS crash boundaries that mocks cannot.
Reuse slice-1 fixtures/helpers. No browser suite or sleep-driven commit tests.
Unit/integration run per commit and before PR; real-network acceptance is manual
or MR/nightly, not a per-commit dependency.

- **Unit:** normalized identity and settings conflicts, distinct run/attempt
  identities, state/recovery/retry eligibility, immutable retry inputs, status
  projections/exit conventions, due selection using an injected clock, and
  zero exit without full stdin not counting as success. Keep IO adapters thin.
- **SQLite/CLI boundary:** one shared temporary-store harness covers offline
  durable register/reopen, duplicate/conflicting settings, concurrent writers,
  conditional authorization races, atomic result+pending, migrations/errors
  failing closed, and status with stopped daemon. Assert rows/output, not call
  counts; do not retest all pure transition cases through the CLI.
- **Process boundary:** one shared inert child with pipe barriers and a durable
  sentinel proves exact stdin/newline, cwd/environment delivery ID, blocked
  stdin timeout, group cleanup/reaping, lock exclusion and release. Inject
  deadline events rather than sleeping for elapsed time. Keep safety watchdogs
  distinct from timing assertions; clean all helper processes.
- **Crash-window scenarios:** use real SQLite, fresh worker processes and
  explicit failpoints/barriers. Kill/reap at the named boundary, reopen, then
  assert stored state and sentinel count:

  | Boundary | Required restart outcome |
  | --- | --- |
  | Registration committed, CI still pending | Watch survives and polling resumes. |
  | Pending committed, before intent commit | Dispatch remains eligible. |
  | Intent committed, before spawn | Unknown/review, no automatic spawn. |
  | After spawn, before/after sentinel side effect | Unknown/review, no automatic additional sentinel. |
  | Exit 0 observed, before success commit | Unknown/review, not inferred success. |
  | Success commit durable | Terminal suppression across restarts and duplicate registration. |
  | Success commit fails after child acts | No new dispatch; uncertainty remains visible. |
  | Nonzero/timeout after possible side effect | Review, never automatic retry. |
  | Explicit risk-accepted retry | Same delivery ID/payload, incremented dispatch count; a second sentinel is possible. |

  Actual process death matters here; a mocked return error alone is inadequate.
  Do not claim this proves power-loss durability on every filesystem.
- **HTTP boundary:** one controlled attempt-scoped/pagination scenario using
  shared fixtures proves adapter wiring, identity mismatch handling and
  sanitized errors. Pure actionability stays at unit tier. Verify no token in
  stored data/status/errors.
- **Manual final wiring check, separately authorized:** register a controlled
  exact GitHub run/attempt offline; observe pending status while stopped;
  launch, interrupt/restart pending polling, and observe terminal result.
  For an actionable run use a temporary JSON sink only, never a real agent
  handoff. This checks gh/actual API wiring that local tests cannot; do not
  duplicate crash-policy logic as a heavyweight live-CI suite. Check existing
  `watch` compatibility, fmt, clippy and the full commit-tier suite as well.
