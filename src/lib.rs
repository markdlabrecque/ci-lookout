//! CI decision logic with separate durable registry, polling and execution modules.
//! The decision functions are independent of network and process access.

pub mod daemon;
pub mod polling;
pub mod registry;
pub mod runner;

use serde::{Deserialize, Serialize};

/// The fields ci-lookout reads from
/// `GET /repos/{owner}/{repo}/actions/runs/{run_id}`.
#[derive(Debug, Clone, Deserialize)]
pub struct Run {
    pub id: u64,
    pub name: Option<String>,
    pub status: Option<String>,
    pub conclusion: Option<String>,
    pub html_url: String,
    pub head_sha: String,
    pub run_attempt: u64,
}

/// One page of `GET /repos/{owner}/{repo}/actions/runs/{run_id}/jobs`.
#[derive(Debug, Clone, Deserialize)]
pub struct JobsPage {
    pub jobs: Vec<Job>,
}

/// The fields ci-lookout reads from one job.
#[derive(Debug, Clone, Deserialize)]
pub struct Job {
    pub name: String,
    pub conclusion: Option<String>,
    pub html_url: String,
}

/// Handoff payload, schema version 1. Field order is the serialised order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Handoff {
    pub schema_version: u32,
    pub repo: String,
    pub run_id: u64,
    pub run_attempt: u64,
    pub run_url: String,
    pub head_sha: String,
    pub workflow_name: String,
    pub conclusion: String,
    pub failed_jobs: Vec<FailedJob>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FailedJob {
    pub name: String,
    pub url: String,
}

impl Handoff {
    /// One line of compact JSON followed by a newline, as written to the
    /// handoff command's stdin.
    pub fn to_line(&self) -> String {
        let mut line = serde_json::to_string(self).expect("handoff serialises to JSON");
        line.push('\n');
        line
    }
}

/// What to do after looking at the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// The run has not completed; poll again.
    Running { status: String },
    /// The run completed and needs no action.
    NoAction { conclusion: String },
    /// The run completed in an actionable way; run the handoff.
    HandOff(Handoff),
}

/// Whether a run or job conclusion needs an agent's attention. Anything not
/// known to be harmless is actionable, so nothing is silently dropped.
pub fn is_actionable(conclusion: &str) -> bool {
    !matches!(conclusion, "success" | "skipped" | "neutral")
}

/// Decide what to do with a run. `fetch_jobs` is called only when the run has
/// completed with an actionable conclusion; its error is passed back
/// unchanged so the caller can retry at the next poll.
pub fn decide<E>(
    repo: &str,
    run: &Run,
    fetch_jobs: impl FnOnce() -> Result<Vec<Job>, E>,
) -> Result<Decision, E> {
    let status = run.status.clone().unwrap_or_default();
    if status != "completed" {
        return Ok(Decision::Running { status });
    }

    // A completed run without a conclusion is unexpected; treat it as
    // actionable and report the conclusion as an empty string.
    let conclusion = run.conclusion.clone().unwrap_or_default();
    if !is_actionable(&conclusion) {
        return Ok(Decision::NoAction { conclusion });
    }

    let failed_jobs = fetch_jobs()?
        .into_iter()
        .filter(|job| job.conclusion.as_deref().is_some_and(is_actionable))
        .map(|job| FailedJob {
            name: job.name,
            url: job.html_url,
        })
        .collect();

    Ok(Decision::HandOff(Handoff {
        schema_version: 1,
        repo: repo.to_owned(),
        run_id: run.id,
        run_attempt: run.run_attempt,
        run_url: run.html_url.clone(),
        head_sha: run.head_sha.clone(),
        workflow_name: run.name.clone().unwrap_or_default(),
        conclusion,
        failed_jobs,
    }))
}

/// Collects every job by following pagination. `fetch_page` gets a URL and
/// returns that page plus the response's `Link` header, if any. Its error is
/// passed back unchanged.
pub fn collect_jobs<E>(
    first_url: &str,
    mut fetch_page: impl FnMut(&str) -> Result<(JobsPage, Option<String>), E>,
) -> Result<Vec<Job>, E> {
    let mut jobs = Vec::new();
    let mut url = Some(first_url.to_owned());
    while let Some(current) = url {
        let (page, link) = fetch_page(&current)?;
        jobs.extend(page.jobs);
        url = link.as_deref().and_then(next_page_url);
    }
    Ok(jobs)
}

/// The `rel="next"` URL from a GitHub `Link` response header, if any.
pub fn next_page_url(link_header: &str) -> Option<String> {
    link_header.split(',').find_map(|part| {
        let (url, params) = part.split_once(';')?;
        let is_next = params
            .split(';')
            .any(|param| param.trim() == r#"rel="next""#);
        let url = url.trim().strip_prefix('<')?.strip_suffix('>')?;
        is_next.then(|| url.to_owned())
    })
}

/// Checks that `repo` looks like `owner/name`.
pub fn validate_repo(repo: &str) -> Result<(), String> {
    let valid_part = |part: &str| {
        !part.is_empty()
            && part != "."
            && part != ".."
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    match repo.split_once('/') {
        Some((owner, name)) if valid_part(owner) && valid_part(name) => Ok(()),
        _ => Err(format!("--repo must be owner/name, got {repo:?}")),
    }
}
