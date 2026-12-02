//! `ci-lookout watch`: poll one exact GitHub Actions run until it completes,
//! and run a handoff command only if it completed in an actionable way.
//!
//! Exit codes: 0 no action needed, 1 handoff ran, 2 error.

use std::io::Write;
use std::process::{Command, ExitCode, Stdio};
use std::thread::sleep;
use std::time::Duration;

use ci_lookout::{Decision, Handoff, JobsPage, Run, collect_jobs, decide, validate_repo};
use clap::{Parser, Subcommand};

const API_ROOT: &str = "https://api.github.com/";

#[derive(Parser)]
#[command(
    version,
    about = "Deterministic CI monitoring with handoffs to AI agents"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Poll one GitHub Actions run until it completes; run the handoff
    /// command once if the result is actionable.
    Watch {
        /// Repository as owner/name.
        #[arg(long)]
        repo: String,
        /// GitHub Actions run ID.
        #[arg(long)]
        run: u64,
        /// Command run through `sh -c` on an actionable result, with the
        /// handoff JSON on stdin.
        #[arg(long)]
        handoff: String,
        /// Seconds between polls.
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
        interval: u64,
    },
}

/// An API failure, split by whether retrying at the next poll can help.
enum ApiError {
    Transient(String),
    Fatal(String),
}

/// The GitHub token. Deliberately has no `Debug` or `Display`, so it cannot
/// end up in log or error output by accident.
struct Token(String);

struct GitHub {
    agent: ureq::Agent,
    token: Token,
}

impl GitHub {
    fn new(token: Token) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(60)))
            .build()
            .into();
        GitHub { agent, token }
    }

    /// GET a GitHub API URL; returns the body and the `Link` header.
    fn get(&self, url: &str) -> Result<(String, Option<String>), ApiError> {
        // The token is only ever sent to the GitHub API, even if a
        // pagination link pointed somewhere else.
        if !url.starts_with(API_ROOT) {
            return Err(ApiError::Fatal(format!(
                "refusing to send a request outside {API_ROOT}: {url}"
            )));
        }
        let response = self
            .agent
            .get(url)
            .header("Authorization", &format!("Bearer {}", self.token.0))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header(
                "User-Agent",
                concat!("ci-lookout/", env!("CARGO_PKG_VERSION")),
            )
            .call()
            .map_err(|e| ApiError::Transient(format!("GET {url}: {e}")))?;

        let status = response.status().as_u16();
        let link = response
            .headers()
            .get("link")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let body = response
            .into_body()
            .read_to_string()
            .map_err(|e| ApiError::Transient(format!("GET {url}: reading body: {e}")))?;

        match status {
            200..=299 => Ok((body, link)),
            401 => Err(ApiError::Fatal(format!(
                "GET {url}: HTTP 401; the gh token was rejected, run `gh auth login`"
            ))),
            403 => Err(ApiError::Fatal(format!(
                "GET {url}: HTTP 403; access denied or rate limited"
            ))),
            404 => Err(ApiError::Fatal(format!(
                "GET {url}: HTTP 404; repository or run not found, or no access"
            ))),
            429 | 500..=599 => Err(ApiError::Transient(format!("GET {url}: HTTP {status}"))),
            _ => Err(ApiError::Fatal(format!("GET {url}: HTTP {status}"))),
        }
    }

    fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
    ) -> Result<(T, Option<String>), ApiError> {
        let (body, link) = self.get(url)?;
        let value = serde_json::from_str(&body)
            .map_err(|e| ApiError::Fatal(format!("GET {url}: unexpected response: {e}")))?;
        Ok((value, link))
    }
}

fn gh_token() -> Result<Token, String> {
    const HINT: &str = "could not get a GitHub token from `gh auth token`; run `gh auth login`";
    let output = Command::new("gh")
        .args(["auth", "token"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map_err(|e| format!("{HINT} ({e})"))?;
    let token = String::from_utf8(output.stdout).unwrap_or_default();
    let token = token.trim();
    if !output.status.success() || token.is_empty() {
        return Err(HINT.to_owned());
    }
    Ok(Token(token.to_owned()))
}

fn main() -> ExitCode {
    let Commands::Watch {
        repo,
        run,
        handoff,
        interval,
    } = Cli::parse().command;
    ExitCode::from(watch(&repo, run, &handoff, interval))
}

fn watch(repo: &str, run_id: u64, handoff_command: &str, interval: u64) -> u8 {
    if let Err(message) = validate_repo(repo) {
        eprintln!("ci-lookout: {message}");
        return 2;
    }
    let github = match gh_token() {
        Ok(token) => GitHub::new(token),
        Err(message) => {
            eprintln!("ci-lookout: {message}");
            return 2;
        }
    };

    let run_url = format!("{API_ROOT}repos/{repo}/actions/runs/{run_id}");
    let jobs_url = format!("{run_url}/jobs?filter=latest&per_page=100");

    loop {
        let decision = github.get_json::<Run>(&run_url).and_then(|(run, _)| {
            decide(repo, &run, || {
                collect_jobs(&jobs_url, |url| github.get_json::<JobsPage>(url))
            })
        });

        match decision {
            Ok(Decision::Running { status }) => {
                eprintln!("ci-lookout: run {run_id} is {status}; polling again in {interval}s");
            }
            Ok(Decision::NoAction { conclusion }) => {
                eprintln!("ci-lookout: run {run_id} completed: {conclusion}; no action needed");
                return 0;
            }
            Ok(Decision::HandOff(handoff)) => return run_handoff(handoff_command, &handoff),
            Err(ApiError::Transient(message)) => {
                eprintln!("ci-lookout: {message}; retrying in {interval}s");
            }
            Err(ApiError::Fatal(message)) => {
                eprintln!("ci-lookout: {message}");
                return 2;
            }
        }
        sleep(Duration::from_secs(interval));
    }
}

/// Runs the handoff command once with the JSON on stdin. Returns 1 whatever
/// the command's own result, or 2 if it could not be started.
fn run_handoff(command: &str, handoff: &Handoff) -> u8 {
    eprintln!(
        "ci-lookout: run {} attempt {} completed: {}; running handoff",
        handoff.run_id, handoff.run_attempt, handoff.conclusion
    );
    let mut child = match Command::new("sh")
        .args(["-c", command])
        .stdin(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(e) => {
            eprintln!("ci-lookout: could not start the handoff command: {e}");
            return 2;
        }
    };

    if let Some(mut stdin) = child.stdin.take()
        && let Err(e) = stdin.write_all(handoff.to_line().as_bytes())
    {
        eprintln!("ci-lookout: writing the handoff to the command's stdin failed: {e}");
    }
    // stdin is closed here, when it goes out of scope.

    match child.wait() {
        Ok(status) => eprintln!("ci-lookout: handoff command exited: {status}"),
        Err(e) => eprintln!("ci-lookout: waiting for the handoff command failed: {e}"),
    }
    1
}
