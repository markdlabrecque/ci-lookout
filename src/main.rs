//! Foreground watching and durable exact-attempt registration/dispatch.
//!
//! `watch` exits 0 for no action, 1 after handoff, 2 on error. Durable commands
//! exit 0 for committed acceptance or a successful status read, 2 on error;
//! acceptance does not imply monitoring or delivery.

use std::io::Write;
use std::process::{Command, ExitCode, Stdio};
use std::thread::sleep;
use std::time::Duration;

use ci_lookout::registry::{self, Registration, Store};
use ci_lookout::{Decision, Handoff, JobsPage, Run, collect_jobs, decide, validate_repo};
use clap::{Parser, Subcommand};
use std::path::PathBuf;

const API_ROOT: &str = "https://api.github.com/";

#[derive(Parser)]
#[command(
    version,
    about = "Deterministic CI monitoring with handoffs to AI agents"
)]
struct Cli {
    /// Private durable registry directory (must be absolute).
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Register offline. Does not start a daemon or execute a command.
    Register {
        #[arg(long)]
        repo: String,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        run: u64,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        attempt: u64,
        #[arg(long)]
        handoff: String,
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
        interval: u64,
        #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..))]
        handoff_timeout: u64,
    },
    /// Poll registered pinned attempts and execute pending handoffs in the
    /// foreground. Stop with Ctrl-C or SIGTERM (bounded child cleanup).
    Daemon,
    /// Queue one explicit retry using saved immutable inputs; never spawns.
    Retry {
        #[arg(long)]
        delivery: String,
        #[arg(long)]
        accept_duplicate_risk: bool,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Record operator confirmation, distinct from command success.
    Resolve {
        #[arg(long)]
        delivery: String,
        #[arg(long, required = true)]
        handled: bool,
        #[arg(long)]
        reason: String,
    },
    /// Read local status, including terminal watches; requires no GitHub access.
    Status {
        #[arg(long, conflicts_with = "delivery")]
        watch: Option<String>,
        #[arg(long)]
        delivery: Option<String>,
        #[arg(long)]
        json: bool,
    },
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
    let cli = Cli::parse();
    if let Commands::Watch {
        repo,
        run,
        handoff,
        interval,
    } = cli.command
    {
        return ExitCode::from(watch(&repo, run, &handoff, interval));
    }
    match durable(cli.state_dir, cli.command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ci-lookout: {error:#}");
            ExitCode::from(2)
        }
    }
}

fn durable(override_dir: Option<PathBuf>, command: Commands) -> anyhow::Result<()> {
    let dir = registry::state_dir(
        override_dir,
        std::env::var_os("XDG_STATE_HOME").map(PathBuf::from),
        std::env::var_os("HOME").map(PathBuf::from),
    )?;
    match command {
        Commands::Register {
            repo,
            run,
            attempt,
            handoff,
            interval,
            handoff_timeout,
        } => {
            let registration = Registration {
                repo,
                run_id: run,
                attempt,
                command: handoff,
                cwd: std::env::current_dir()?,
                interval,
                timeout: handoff_timeout,
            };
            registration.validate()?;
            let watch = Store::open(&dir)?.register(registration, now())?;
            println!(
                "Registered watch {} ({:?}). Durable acceptance only; monitoring requires an explicitly launched daemon.",
                watch.id, watch.state
            );
        }
        Commands::Daemon => {
            let lock = registry::WorkerLock::acquire(&dir)?;
            let mut store = Store::open(&dir)?;
            store.recover_dispatches(&lock, now())?;
            store.restart_polling(&lock, now())?;
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let term = signal_hook::flag::register(signal_hook::consts::SIGTERM, stop.clone())?;
            let interrupt = signal_hook::flag::register(signal_hook::consts::SIGINT, stop.clone())?;
            let source = gh_token()
                .map(|token| ci_lookout::polling::AttemptGitHub::cancellable(token.0, stop.clone()))
                .map_err(|_| ci_lookout::polling::PollError::authentication());
            eprintln!(
                "ci-lookout: foreground daemon polling pinned attempts; one bounded handoff lane enabled"
            );
            let result = ci_lookout::daemon::run(&mut store, &lock, &source, stop, now);
            signal_hook::low_level::unregister(term);
            signal_hook::low_level::unregister(interrupt);
            result?;
        }
        Commands::Retry {
            delivery,
            accept_duplicate_risk,
            reason,
        } => {
            let mut store = Store::open(&dir)?;
            let snapshot = store.delivery(&delivery)?;
            if accept_duplicate_risk {
                eprintln!(
                    "ci-lookout: warning: the previous child may still be running or may already have acted; retry can duplicate effects"
                );
            }
            let queued = store.retry_delivery(
                &delivery,
                snapshot.revision,
                accept_duplicate_risk,
                reason.as_deref(),
                now(),
            )?;
            println!(
                "Delivery {} retry durably queued at revision {}; not delivered. An explicitly running daemon must dispatch it.",
                queued.input.delivery_id, queued.revision
            );
        }
        Commands::Resolve {
            delivery,
            handled,
            reason,
        } => {
            let mut store = Store::open(&dir)?;
            let snapshot = store.delivery(&delivery)?;
            let resolved =
                store.resolve_delivery(&delivery, snapshot.revision, handled, &reason, now())?;
            println!(
                "Delivery {} resolved_handled by operator; this is not observed command success.",
                resolved.input.delivery_id
            );
        }
        Commands::Status {
            watch,
            delivery,
            json,
        } => {
            let exists = match std::fs::symlink_metadata(dir.join("registry.sqlite3")) {
                Ok(_) => true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                Err(e) => return Err(e.into()),
            };
            let status = if !exists {
                anyhow::ensure!(
                    watch.is_none() && delivery.is_none(),
                    "requested watch/delivery not found"
                );
                registry::empty_status()
            } else {
                Store::open(&dir)?.status(watch.as_deref(), delivery.as_deref())?
            };
            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
            } else {
                println!(
                    "{}\nWorker lock held: {}; heartbeat: {:?}; age seconds: {:?}",
                    status.diagnostic_note,
                    status.worker_lock_held,
                    status.heartbeat_at,
                    status.heartbeat_age_seconds
                );
                for watch in status.watches {
                    println!(
                        "Watch {} github.com/{} run {} attempt {}: {:?}\n  SHA: {:?}; conclusion: {:?}\n  last/next poll: {:?}/{:?}; error: {:?}\n  transition: {}; recovery: {}",
                        watch.watch_id,
                        watch.repo,
                        watch.run_id,
                        watch.run_attempt,
                        watch.state,
                        watch.head_sha,
                        watch.conclusion,
                        watch.last_poll,
                        watch.next_poll,
                        watch.polling_error,
                        watch.last_transition,
                        watch.recovery_action
                    );
                    if let Some(d) = watch.delivery {
                        println!(
                            "  Delivery {}: {:?}; dispatches: {}; outcome: {:?}; error: {:?}; transition: {}",
                            d.delivery_id,
                            d.state,
                            d.dispatch_count,
                            d.execution,
                            d.error,
                            d.last_transition
                        );
                    }
                }
            }
        }
        Commands::Watch { .. } => unreachable!(),
    }
    Ok(())
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(i64::MAX as u64) as i64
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
