# Test fixtures

GitHub API responses recorded with `gh api` on 2026-12-01 from real runs of
throwaway workflows on the scratch branch `lookout-e2e/fixtures` (since
deleted) in this repository. Each `run_<case>.json` is
`GET /repos/markdlabrecque/ci-lookout/actions/runs/{run_id}` and each
`jobs_<case>.json` is `.../runs/{run_id}/jobs`.

| Case | Run ID | Notes |
| --- | --- | --- |
| `in_progress` | 46791101637 | Recorded while the run was still running. |
| `success` | 46791101524 | One passing job. |
| `failure` | 46791102673 | One passing job, one failing job (`always-fails`). |
| `cancelled` | 46791101576 | Cancelled with `gh run cancel` while its job ran. |
| `skipped` | 46791101528 | Its only job has `if: false`. |
| `pages` | 46791101719 | Jobs fetched with `per_page=2`: `jobs_pages_1.json` (with its `Link` header in `jobs_pages_1.link`) and `jobs_pages_2.json`. |
| `timed_out` | 46791101637 | **Derived.** GitHub reported this `timeout-minutes` run and its job as `cancelled`; only the `conclusion` fields were changed to `timed_out`. |
| `neutral` | 46791101524 | **Derived.** `run_success.json` with only `conclusion` changed to `neutral`. |

Workflow runs do not end `timed_out` or `neutral` in practice (a job that hits
`timeout-minutes` is reported as `cancelled`), so those two cases could not be
recorded and are derived from real responses as noted.
