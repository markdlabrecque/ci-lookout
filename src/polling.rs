//! Durable attempt-scoped HTTP adapter and one polling/control iteration.
//! Existing foreground watch is intentionally independent and unchanged.
use std::collections::HashSet;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use anyhow::Result;
use serde::Deserialize;

use crate::registry::{Registration, Store, Watch, WorkerLock};
use crate::{Decision, Job, Run, decide, next_page_url};

const API_ROOT: &str = "https://api.github.com/";

/// Diagnostics are deliberately fixed strings, never server bodies, tokens,
/// URLs from untrusted pagination, or raw transport/deserialization errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollError {
    pub permanent: bool,
    pub message: &'static str,
}
impl PollError {
    fn fatal(message: &'static str) -> Self {
        Self {
            permanent: true,
            message,
        }
    }
    fn transient(message: &'static str) -> Self {
        Self {
            permanent: false,
            message,
        }
    }
    pub fn authentication() -> Self {
        Self::fatal(
            "could not get a GitHub token from gh auth token; fix gh login and restart daemon",
        )
    }
}

pub trait PollSource {
    fn poll(&self, registration: &Registration) -> std::result::Result<(Run, Decision), PollError>;
}

/// No Debug/Display: credential remains only in memory, never in registry.
pub struct AttemptGitHub {
    agent: ureq::Agent,
    token: String,
    root: String,
    stop: Option<Arc<AtomicBool>>,
}
impl AttemptGitHub {
    pub fn new(token: String) -> Self {
        Self::with_root(token, API_ROOT.to_owned())
    }

    fn with_root(token: String, root: String) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .max_redirects_will_error(false)
            .timeout_global(Some(Duration::from_secs(60)))
            .build()
            .into();
        Self {
            agent,
            token,
            root,
            stop: None,
        }
    }

    pub fn cancellable(token: String, stop: Arc<AtomicBool>) -> Self {
        let mut client = Self::new(token);
        client.stop = Some(stop);
        client
    }

    /// Test-only constructor accepts a controlled loopback HTTP server. There
    /// is no production CLI/environment override for the trusted API origin.
    #[doc(hidden)]
    pub fn loopback_for_test(token: String, address: std::net::SocketAddr) -> Self {
        assert!(address.ip().is_loopback());
        Self::with_root(token, format!("http://{address}/"))
    }

    fn get<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
    ) -> std::result::Result<(T, Option<String>), PollError> {
        if self
            .stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::Acquire))
        {
            return Err(PollError::transient(
                "GitHub polling interrupted by daemon shutdown",
            ));
        }
        if !url.starts_with(&self.root) {
            return Err(PollError::fatal(
                "refused request outside trusted API origin",
            ));
        }
        let response = self
            .agent
            .get(url)
            .header("Authorization", &format!("Bearer {}", self.token))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header(
                "User-Agent",
                concat!("ci-lookout/", env!("CARGO_PKG_VERSION")),
            )
            .call()
            .map_err(|_| PollError::transient("GitHub transport error; retry scheduled"))?;
        match response.status().as_u16() {
            200 => (),
            401 => {
                return Err(PollError::fatal(
                    "GitHub HTTP 401; fix gh login and restart daemon",
                ));
            }
            403 => {
                return Err(PollError::fatal(
                    "GitHub HTTP 403; access denied or rate limited; restart daemon after correction",
                ));
            }
            404 => {
                return Err(PollError::fatal(
                    "GitHub HTTP 404; repository/run/attempt missing or inaccessible",
                ));
            }
            429 | 500..=599 => {
                return Err(PollError::transient("GitHub HTTP 429/5xx; retry scheduled"));
            }
            _ => {
                return Err(PollError::fatal(
                    "unexpected GitHub HTTP status (redirects are not followed)",
                ));
            }
        }
        let link = response
            .headers()
            .get("link")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let body = response
            .into_body()
            .read_to_string()
            .map_err(|_| PollError::transient("GitHub body read failed; retry scheduled"))?;
        let value = serde_json::from_str(&body)
            .map_err(|_| PollError::fatal("unexpected GitHub JSON response"))?;
        Ok((value, link))
    }
}

#[derive(Deserialize)]
struct AttemptRun {
    #[serde(flatten)]
    run: Run,
    repository: Repository,
}
#[derive(Deserialize)]
struct Repository {
    full_name: String,
}
#[derive(Deserialize)]
struct AttemptJobs {
    jobs: Vec<AttemptJob>,
}
#[derive(Deserialize)]
struct AttemptJob {
    #[serde(flatten)]
    job: Job,
    run_id: u64,
    // GitHub's schema has this field optional; when present verify it too.
    run_attempt: Option<u64>,
}

impl PollSource for AttemptGitHub {
    fn poll(&self, registration: &Registration) -> std::result::Result<(Run, Decision), PollError> {
        let base = format!(
            "{}repos/{}/actions/runs/{}/attempts/{}",
            self.root, registration.repo, registration.run_id, registration.attempt
        );
        let (attempt, _) = self.get::<AttemptRun>(&base)?;
        let run = attempt.run;
        if run.id != registration.run_id
            || run.run_attempt != registration.attempt
            || !attempt
                .repository
                .full_name
                .eq_ignore_ascii_case(&registration.repo)
        {
            return Err(PollError::fatal(
                "GitHub pinned repository/run/attempt identity mismatch",
            ));
        }
        if !matches!(run.head_sha.len(), 40 | 64)
            || !run.head_sha.bytes().all(|c| c.is_ascii_hexdigit())
        {
            return Err(PollError::fatal("GitHub response lacks a full head SHA"));
        }
        let decision = decide(&registration.repo, &run, || {
            let jobs_base = format!("{base}/jobs?");
            let mut next = Some(format!("{jobs_base}per_page=100"));
            let mut seen = HashSet::new();
            let mut jobs = Vec::new();
            while let Some(url) = next {
                // Do not allow a pagination link to switch origin OR attempt.
                if !url.starts_with(&jobs_base) || !seen.insert(url.clone()) || seen.len() > 10_000
                {
                    return Err(PollError::fatal(
                        "invalid or cyclic attempt-job pagination link",
                    ));
                }
                let (page, link) = self.get::<AttemptJobs>(&url)?;
                for job in page.jobs {
                    if job.run_id != registration.run_id
                        || job.run_attempt.is_some_and(|n| n != registration.attempt)
                    {
                        return Err(PollError::fatal("GitHub job run/attempt identity mismatch"));
                    }
                    jobs.push(job.job);
                }
                next = link.as_deref().and_then(next_page_url);
            }
            Ok(jobs)
        })?;
        Ok((run, decision))
    }
}

/// A failed gh lookup is visible on every due watch without terminating other
/// watches or hiding the registry. Explicit restart constructs a new source.
impl PollSource for std::result::Result<AttemptGitHub, PollError> {
    fn poll(&self, registration: &Registration) -> std::result::Result<(Run, Decision), PollError> {
        self.as_ref().map_err(Clone::clone)?.poll(registration)
    }
}

pub fn poll_watch(
    store: &mut Store,
    watch: &Watch,
    observation: std::result::Result<(Run, Decision), PollError>,
    observed_at: i64,
) -> Result<()> {
    match observation {
        Ok((run, decision)) => store.observe(watch, &run, decision, observed_at),
        Err(error) => store.poll_error(watch, error.message, error.permanent, observed_at),
    }
}

/// One finite scan. Inject clock for due/error/restart tests; store errors stop
/// the caller rather than continuing after an uncertain commit. No transaction
/// spans source.poll(). Delivery execution is separately owned by the daemon lane.
pub fn poll_once(
    store: &mut Store,
    lock: &WorkerLock,
    source: &impl PollSource,
    mut clock: impl FnMut() -> i64,
) -> Result<usize> {
    let now = clock();
    store.heartbeat(lock, now)?;
    let watches = store.due(now)?;
    let count = watches.len();
    for watch in watches {
        let result = source.poll(&watch.registration);
        let observed_at = clock();
        poll_watch(store, &watch, result, observed_at)?;
        store.heartbeat(lock, observed_at)?;
    }
    Ok(count)
}
