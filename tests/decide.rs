//! Unit tests for the watch decision, driven by GitHub API responses recorded
//! from real runs (see tests/fixtures/README.md). No network or processes.

use std::convert::Infallible;
use std::fs;
use std::path::PathBuf;

use ci_lookout::{
    Decision, FailedJob, Handoff, Job, JobsPage, Run, collect_jobs, decide, is_actionable,
    next_page_url, validate_repo,
};

const REPO: &str = "markdlabrecque/ci-lookout";

fn fixture(name: &str) -> String {
    let path: PathBuf = [env!("CARGO_MANIFEST_DIR"), "tests", "fixtures", name]
        .iter()
        .collect();
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()))
}

fn run(case: &str) -> Run {
    serde_json::from_str(&fixture(&format!("run_{case}.json"))).expect("run fixture parses")
}

fn jobs(case: &str) -> Vec<Job> {
    let page: JobsPage =
        serde_json::from_str(&fixture(&format!("jobs_{case}.json"))).expect("jobs fixture parses");
    page.jobs
}

/// Decide using the recorded run and jobs responses for `case`.
fn decide_case(case: &str) -> Decision {
    let result: Result<Decision, Infallible> = decide(REPO, &run(case), || Ok(jobs(case)));
    result.unwrap()
}

fn handoff(decision: Decision) -> Handoff {
    match decision {
        Decision::HandOff(handoff) => handoff,
        other => panic!("expected a handoff, got {other:?}"),
    }
}

fn failed_job_names(handoff: &Handoff) -> Vec<&str> {
    handoff
        .failed_jobs
        .iter()
        .map(|j| j.name.as_str())
        .collect()
}

#[test]
fn in_progress_run_keeps_polling() {
    assert_eq!(
        decide_case("in_progress"),
        Decision::Running {
            status: "in_progress".into()
        }
    );
}

#[test]
fn harmless_conclusions_need_no_action() {
    for case in ["success", "skipped", "neutral"] {
        assert_eq!(
            decide_case(case),
            Decision::NoAction {
                conclusion: case.into()
            },
            "case {case}"
        );
    }
}

#[test]
fn failure_hands_off_exact_schema_v1_json() {
    let handoff = handoff(decide_case("failure"));
    assert_eq!(
        handoff.to_line(),
        concat!(
            r#"{"schema_version":1,"repo":"markdlabrecque/ci-lookout","#,
            r#""run_id":46791102673,"run_attempt":1,"#,
            r#""run_url":"https://github.com/markdlabrecque/ci-lookout/actions/runs/46791102673","#,
            r#""head_sha":"1c355ac7a3e82c94f0088f532177ea3bc2d643be","#,
            r#""workflow_name":"fx-failure","conclusion":"failure","#,
            r#""failed_jobs":[{"name":"always-fails","#,
            r#""url":"https://github.com/markdlabrecque/ci-lookout/actions/runs/46791102673/job/143153470256"}]}"#,
            "\n"
        )
    );
}

#[test]
fn cancelled_hands_off_with_the_cancelled_job() {
    let handoff = handoff(decide_case("cancelled"));
    assert_eq!(handoff.conclusion, "cancelled");
    assert_eq!(handoff.run_id, 46791101576);
    assert_eq!(
        handoff.failed_jobs,
        vec![FailedJob {
            name: "waits".into(),
            url: "https://github.com/markdlabrecque/ci-lookout/actions/runs/46791101576/job/143153465372".into(),
        }]
    );
}

#[test]
fn timed_out_hands_off_with_the_timed_out_job() {
    let handoff = handoff(decide_case("timed_out"));
    assert_eq!(handoff.conclusion, "timed_out");
    assert_eq!(failed_job_names(&handoff), ["too-slow"]);
}

#[test]
fn unrecognised_conclusion_hands_off() {
    let mut run = run("failure");
    run.conclusion = Some("startup_failure".into());
    let result: Result<Decision, Infallible> = decide(REPO, &run, || Ok(Vec::new()));
    let handoff = handoff(result.unwrap());
    assert_eq!(handoff.conclusion, "startup_failure");
    assert!(handoff.failed_jobs.is_empty());
}

#[test]
fn rerun_attempt_is_reported() {
    let mut run = run("failure");
    run.run_attempt = 2;
    let result: Result<Decision, Infallible> = decide(REPO, &run, || Ok(jobs("failure")));
    assert_eq!(handoff(result.unwrap()).run_attempt, 2);
}

#[test]
fn jobs_fetch_error_is_passed_back_for_retry() {
    assert_eq!(
        decide(REPO, &run("failure"), || Err("HTTP 502")),
        Err("HTTP 502")
    );
}

#[test]
fn jobs_spread_over_two_pages_are_all_collected() {
    let first_url = "https://api.github.com/repos/markdlabrecque/ci-lookout/actions/runs/46791101719/jobs?per_page=2";
    let link = fixture("jobs_pages_1.link");
    let second_url = next_page_url(&link).expect("page 1 has a next link");

    let fetch_page = |url: &str| -> Result<(JobsPage, Option<String>), Infallible> {
        let (file, link) = if url == first_url {
            ("jobs_pages_1.json", Some(link.trim().to_owned()))
        } else if url == second_url {
            ("jobs_pages_2.json", None)
        } else {
            panic!("unexpected page URL {url}");
        };
        Ok((serde_json::from_str(&fixture(file)).unwrap(), link))
    };

    let result: Result<Decision, Infallible> =
        decide(REPO, &run("pages"), || collect_jobs(first_url, fetch_page));
    let handoff = handoff(result.unwrap());
    assert_eq!(failed_job_names(&handoff), ["third-fails"]);
    assert_eq!(
        handoff.failed_jobs[0].url,
        "https://github.com/markdlabrecque/ci-lookout/actions/runs/46791101719/job/143153517502"
    );
}

#[test]
fn last_page_link_has_no_next() {
    let link = r#"<https://api.github.com/x?page=1>; rel="prev", <https://api.github.com/x?page=1>; rel="first""#;
    assert_eq!(next_page_url(link), None);
}

#[test]
fn actionable_conclusions_match_owner_decision() {
    for c in [
        "failure",
        "timed_out",
        "cancelled",
        "startup_failure",
        "action_required",
        "stale",
        "",
    ] {
        assert!(is_actionable(c), "{c:?} should be actionable");
    }
    for c in ["success", "skipped", "neutral"] {
        assert!(!is_actionable(c), "{c:?} should not be actionable");
    }
}

#[test]
fn repo_must_be_owner_slash_name() {
    assert!(validate_repo("markdlabrecque/ci-lookout").is_ok());
    for bad in [
        "",
        "ci-lookout",
        "a/b/c",
        "/name",
        "owner/",
        "own er/name",
        "o/../x",
        "../x",
        "owner/..",
        "./x",
        "owner/.",
    ] {
        assert!(validate_repo(bad).is_err(), "{bad:?} should be rejected");
    }
}
