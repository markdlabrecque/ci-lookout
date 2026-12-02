# ci-lookout

Deterministic CI monitoring that hands work to AI agents only when there is
something for them to act on.

## Status

**Slice 1: watch one GitHub Actions run.** The first implementation slice,
planned in [docs/slice-1-plan.md](docs/slice-1-plan.md), runs in the
foreground and watches one exact run. There is no systemd service yet.

```sh
cargo build --release
ci-lookout watch --repo owner/name --run <run-id> --handoff "<command>" [--interval <seconds>]
```

It reuses the `gh` login (`gh auth token`) and polls the run every
`--interval` seconds (default 30) until it completes. If the conclusion is
actionable, it runs `--handoff` once through `sh -c` with the handoff JSON on
stdin, then exits 1. It exits 0 when no action is needed and 2 on errors. The
plan documents the handoff JSON and which conclusions are actionable.

**Slice 2: durable polling, bounded handoff and explicit recovery implemented
for local validation.** The [approved slice 2 plan](docs/slice-2-plan.md)
adds offline `register`, local `status`, and an explicitly launched foreground
`daemon` polling an exact run **and required attempt**. Harmless completions
are terminal; actionable results atomically save the schema-v1 payload and a
pending delivery. The daemon commits intent before executing immutable saved
inputs on one bounded lane, while polling remains independent of a blocked
handoff. Foreground `watch` is unchanged and does not share durable deduplication.

```sh
ci-lookout register --repo owner/name --run <run-id> --attempt <attempt> --handoff '<command>'
ci-lookout status --json
ci-lookout daemon  # foreground; stop with Ctrl-C or SIGTERM
ci-lookout retry --delivery <id> --accept-duplicate-risk --reason 'inspected previous effects'
ci-lookout resolve --delivery <id> --handled --reason 'operator confirmed handled'
```

Registration durably accepts local work; it neither checks GitHub nor starts
monitoring. State defaults to `$XDG_STATE_HOME/ci-lookout` (absolute XDG paths
only), otherwise `$HOME/.local/state/ci-lookout`. An absolute `--state-dir`
override selects an independent registry/deduplication domain. Status works
while the daemon is stopped and never invokes `gh`. Polling uses `gh auth
token`; blocked watches are rechecked only on explicit daemon restart.

Saved handoffs use `sh -c`, original cwd/PATH, exact JSON plus newline, and
`CI_LOOKOUT_DELIVERY_ID`. `--handoff-timeout` defaults to 60 seconds covering
stdin and execution, followed by bounded best-effort process-group cleanup.
Complete stdin plus exit zero is local command success, not recipient acceptance.
Failures and crash-ambiguous intents never automatically retry; restart cannot
prove an old child dead. Retry requires explicit risk acceptance and a reason,
except a proven `not_started` result. Resolve records operator handling, not
command success. All retries reuse the same delivery ID and saved inputs.

See [slice 2 operation, recovery and limitations](docs/slice-2-operation.md)
and the [store/API contract](docs/slice-2-recovery.md). Historical stage-1 notes
remain in [slice-2-stage1.md](docs/slice-2-stage1.md). No service is installed or
launched automatically, and this is not an exactly-once delivery guarantee.

## Purpose

AI coding agents often wait on CI by polling: they sleep, check a pipeline,
and check again. That wastes model time and attention, and it is easy to get
wrong (watching the wrong run, missing a rerun, or acting on a stale result).

ci-lookout aims to do the waiting deterministically, outside any model, and to
wake an agent with an event-driven handoff only when a CI result needs action.

## Constraints

- **Deterministic waiting.** Watching CI and deciding whether anything happened
  should not require a model.
- **Exact identity.** Every watch and every handoff names the exact repository,
  commit and CI run it concerns, never "the latest run" or a guess.
- **Deduplication.** The same CI result must not produce repeated handoffs.
- **No automatic merging.** ci-lookout reports results; it never merges, approves
  or closes anything on its own.
- **Handoffs only for actionable failures.** An agent is woken when a result
  needs work from it, not for every status change.

## Design decisions

Decided by the owner on 2026-12-01.

- **Language:** Rust.
- **CI provider:** GitHub Actions first. A GitLab adapter comes later.
- **Host:** the owner's machine, run as a systemd user service.
- **CI intake:** poll the GitHub API for the exact runs being watched. No
  webhooks, so no public endpoint and no webhook authentication.
- **Registering watches:** one CLI command per watch, naming the exact
  repository and commit or run. No repository-list config file in the first
  version.
- **GitHub authentication:** reuse the existing `gh` CLI login. No dedicated
  token or GitHub App.
- **Handoff:** for actionable failures only, run a configured command with the
  handoff as JSON on stdin.
- **License:** MIT OR Apache-2.0.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
