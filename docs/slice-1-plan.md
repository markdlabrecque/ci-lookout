# Slice 1 plan: watch one GitHub Actions run

**Status: plan only. Implementation has not started.** The owner approved this
plan's scope on 2026-12-01. Building it needs a separate go-ahead after review.
It builds on the [design decisions](../README.md#design-decisions) in the README.

## Goal

The smallest end-to-end path: wait on one exact GitHub Actions run without a
model, and wake an agent through a handoff command only if the run failed in
an actionable way.

## Command

```sh
ci-lookout watch --repo owner/name --run <run-id> --handoff "<command>" [--interval <seconds>]
```

- Runs in the foreground and polls that exact run until its `status` is
  `completed`. It never looks up "the latest run".
- `--interval`: seconds between polls. Default 30.
- `--handoff`: the command run on an actionable failure, through `sh -c`.

## GitHub access

- Get the token once at startup by running `gh auth token`, reusing the
  existing `gh` login. If that fails, exit with an error that says to run
  `gh auth login`.
- Make every request from Rust over HTTPS to the GitHub REST API. Never shell
  out to `gh api`.
- Never log, print or persist the token, including in error and debug output.
  Keep it in memory only.
- Endpoints:
  - `GET /repos/{owner}/{repo}/actions/runs/{run_id}`: `status`,
    `conclusion`, `html_url`, `head_sha`, `name`, `run_attempt`.
  - `GET /repos/{owner}/{repo}/actions/runs/{run_id}/jobs`, fetched once
    after the run completes, following pagination: failed job names and
    `html_url`s.

## Outcomes and exit codes

| Run result | Handoff | Exit code |
| --- | --- | --- |
| Completed, not actionable (see below) | Not run | 0 |
| Completed, actionable | Run exactly once | 1 |
| Error (bad arguments, auth, run not found, handoff could not start) | Not run | 2 |

- Success runs no handoff command and no model.
- On an actionable failure, ci-lookout writes the handoff JSON to the
  command's stdin, closes stdin, waits for the command, then exits 1. It exits
  1 even if the handoff command itself fails, and reports the command's exit
  status on stderr.
- Transient API errors (network errors, HTTP 5xx) are retried at the next
  poll. Errors that will not fix themselves (401, 403, 404) exit 2.

## Which conclusions are actionable

> **Proposal for the owner to confirm in review.**

- **Actionable** (handoff runs): `failure`, `timed_out`, `cancelled`.
- **Not actionable** (exit 0, no handoff): `success`, `skipped`, `neutral`.
- **Open question:** GitHub also reports `action_required`, `stale` and
  `startup_failure`. Until the owner decides, slice 1 treats any conclusion
  outside the lists above as actionable, so nothing is silently dropped.

## Handoff JSON (schema version 1)

Written to the handoff command's stdin as one line of compact JSON followed by
a newline. The example below is pretty-printed for reading.

| Field | Type | Meaning |
| --- | --- | --- |
| `schema_version` | integer | Always `1` for this shape. Bumped on breaking changes. |
| `repo` | string | `owner/name`, as passed to `--repo`. |
| `run_id` | integer | GitHub Actions run ID. |
| `run_attempt` | integer | Attempt number of the run that completed (reruns reuse the run ID). |
| `run_url` | string | The run's web URL (`html_url`). |
| `head_sha` | string | Full 40-character commit SHA the run tested. |
| `workflow_name` | string | Workflow name (the run's `name`). |
| `conclusion` | string | The run's conclusion as GitHub reports it, for example `failure`. |
| `failed_jobs` | array | Jobs in the latest attempt whose conclusion is actionable. May be empty (for example, a run cancelled before any job started). |
| `failed_jobs[].name` | string | Job name. |
| `failed_jobs[].url` | string | Job web URL (`html_url`). |

```json
{
  "schema_version": 1,
  "repo": "markdlabrecque/ci-lookout",
  "run_id": 12345678901,
  "run_attempt": 1,
  "run_url": "https://github.com/markdlabrecque/ci-lookout/actions/runs/12345678901",
  "head_sha": "0123456789abcdef0123456789abcdef01234567",
  "workflow_name": "lookout-e2e-fail",
  "conclusion": "failure",
  "failed_jobs": [
    {
      "name": "always-fails",
      "url": "https://github.com/markdlabrecque/ci-lookout/actions/runs/12345678901/job/34567890123"
    }
  ]
}
```

`run_attempt` is not in the owner's field list; it is added so a handoff names
the exact attempt, per the README's exact-identity constraint.

## Out of scope for slice 1

- systemd user service (slice 1 runs in the foreground).
- Watching several runs at once.
- Persistent deduplication state. Within one process the handoff fires at most
  once, then the process exits.
- Log excerpts in the handoff.
- GitLab.

## Verification

**Unit tests (commit suite).** Tier: unit, because the pass/fail decision is
pure logic and needs no network or process.

- Keep the decision in a plain function: parsed run and jobs JSON in; out
  comes "still running", "no action" or "hand off" with the handoff payload.
  The polling loop, HTTP client and process spawning stay thin and call it.
- Fixtures: GitHub API responses recorded with `gh api` from real runs and
  stored under `tests/fixtures/`, shared by every test. One set per case:
  in progress, `success`, `failure` with one failed job, `cancelled`,
  `timed_out`, `skipped`, `neutral`, and a jobs response spread over two pages.
- Assert on outcomes: the decision returned and the exact handoff JSON
  produced, not on which functions were called.

**One real end-to-end run (manual, before the slice is called done).** Tier:
end-to-end, because only a real run proves the wiring the unit tests cannot:
the `gh` token, the real API, polling to completion and spawning the handoff.

1. Add a test workflow to ci-lookout, for example
   `.github/workflows/lookout-e2e-fail.yml`, with one job that runs `exit 1`.
   Trigger it only by `workflow_dispatch`, so it never fails pushes or PRs.
2. Start it with `gh workflow run lookout-e2e-fail.yml` and note its run ID.
3. Run `ci-lookout watch --repo markdlabrecque/ci-lookout --run <run-id>
   --handoff 'tee -a /tmp/lookout-handoffs.jsonl' --interval 5`.
4. Check: exit code 1; the file holds exactly one line; its fields match
   `gh run view <run-id> --json`; the token appears nowhere in the output.

This run is not added to the commit suite, since it needs the network and
waits on real CI.
