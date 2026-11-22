//! Fetch layer: runs the `gh` CLI as a subprocess and decodes JSON.

pub mod capacity;
pub mod check_history;
pub mod continuation;
pub mod git_files;
pub mod issues;
pub mod pull_requests;
pub mod rate_limit;
pub mod user_search;

use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::error::{Error, Result};
use capacity::{CapacityPause, PauseGuard, Readings};
use rate_limit::RateLimitTracker;

/// Abstraction over the `gh` subprocess so tests can substitute fixtures.
pub trait GhTransport: Send + Sync {
    /// Run `gh` with the given arguments and return stdout on success.
    fn run(&self, arguments: &[String]) -> Result<String>;

    /// Whether separate clients may share this transport for parallel work.
    fn supports_parallel_requests(&self) -> bool {
        false
    }
}

/// Default wall-clock limit for one `gh` invocation.
const GH_TIMEOUT: Duration = Duration::from_secs(120);
/// Environment variable overriding the 120-second `gh` deadline, in whole seconds.
pub const GH_DEADLINE_ENV: &str = "GITHUBDW_GH_DEADLINE_SECS";
/// Set to a non-empty value to log each `gh` request's operation and timing.
pub const GH_CALL_LOG_ENV: &str = "GITHUBDW_LOG_GH_CALLS";
/// Set to a non-empty value to include GraphQL query text in request logs.
pub const GH_QUERY_LOG_ENV: &str = "GITHUBDW_LOG_GH_QUERIES";

fn gh_call_logging_enabled() -> bool {
    std::env::var_os(GH_CALL_LOG_ENV).is_some_and(|value| !value.is_empty())
}

fn gh_query_logging_enabled() -> bool {
    std::env::var_os(GH_QUERY_LOG_ENV).is_some_and(|value| !value.is_empty())
}

/// A safe operation label: never include GraphQL query text or variables.
fn gh_operation(arguments: &[String]) -> String {
    match arguments.get(1).map(String::as_str) {
        Some("graphql") => "gh api graphql".into(),
        Some("api") => format!(
            "gh api {}",
            arguments
                .get(2)
                .and_then(|path| path.split('?').next())
                .unwrap_or_default()
        ),
        Some(command) => format!("gh {command}"),
        None => "gh".into(),
    }
}

fn graphql_query(arguments: &[String]) -> Option<&str> {
    arguments.windows(2).find_map(|pair| {
        if pair[0] == "-f" {
            pair[1].strip_prefix("query=")
        } else {
            None
        }
    })
}

/// Real transport: shells out to the `gh` binary on PATH.
pub struct GhCommandLine {
    program: std::ffi::OsString,
    timeout: Duration,
}

impl GhCommandLine {
    /// `gh` on PATH, killed after 120s (or `GITHUBDW_GH_DEADLINE_SECS`).
    pub fn new() -> Self {
        let timeout = std::env::var(GH_DEADLINE_ENV)
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|seconds| *seconds > 0)
            .map_or(GH_TIMEOUT, Duration::from_secs);
        Self {
            program: "gh".into(),
            timeout,
        }
    }
}

impl Default for GhCommandLine {
    fn default() -> Self {
        Self::new()
    }
}

/// Turn a finished `gh` process into the transport result.
///
/// `gh api graphql` exits 1 when the response carries GraphQL `errors`, yet
/// still prints the whole body. When that body is a GraphQL response (a
/// `data` or `errors` key) it is returned so the caller decides: a search
/// skips inaccessible nodes, while `GhClient::graphql` still rejects any
/// `errors`. A rate-limited response stays an error so it is retried.
pub(crate) fn interpret_gh_output(
    arguments: &[String],
    exit_code: Option<i32>,
    stdout: &str,
    stderr: &str,
) -> Result<String> {
    if exit_code == Some(0) {
        return Ok(stdout.to_string());
    }
    if arguments.get(1).map(String::as_str) == Some("graphql")
        || arguments.get(2).map(String::as_str) == Some("graphql")
    {
        // `--include` puts response headers before the JSON body.
        let body = split_included(stdout).map_or(stdout, |(_, body)| body);
        let response = serde_json::from_str::<Value>(body).ok();
        let graphql_body = response
            .as_ref()
            .is_some_and(|r| r.get("data").is_some() || r.get("errors").is_some());
        let throttled = response
            .as_ref()
            .and_then(|r| r.get("errors"))
            .and_then(Value::as_array)
            .is_some_and(|errors| {
                errors
                    .iter()
                    .any(|e| e.get("type").and_then(Value::as_str) == Some("RATE_LIMITED"))
            });
        let error = Error::GhCommand {
            exit_code,
            stderr: stderr.to_string(),
        };
        // A throttle stays an error so the retry/backoff path handles it.
        if graphql_body && !throttled && !is_rate_limit(&error) {
            return Ok(stdout.to_string());
        }
        return Err(error);
    }
    Err(Error::GhCommand {
        exit_code,
        stderr: stderr.to_string(),
    })
}

impl GhTransport for GhCommandLine {
    fn supports_parallel_requests(&self) -> bool {
        true
    }

    fn run(&self, arguments: &[String]) -> Result<String> {
        let mut child = Command::new(&self.program)
            .args(arguments)
            .env("GH_PROMPT_DISABLED", "1")
            .env_remove("GH_DEBUG")
            .env_remove("DEBUG")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| Error::GhUnavailable(format!("failed to run gh: {error}")))?;
        let mut stdout = child.stdout.take().expect("stdout is piped");
        let mut stderr = child.stderr.take().expect("stderr is piped");
        let (out_tx, out_rx) = mpsc::channel();
        thread::spawn(move || {
            let mut buffer = Vec::new();
            let _ = stdout.read_to_end(&mut buffer);
            let _ = out_tx.send(buffer);
        });
        let (err_tx, err_rx) = mpsc::channel();
        thread::spawn(move || {
            let mut buffer = Vec::new();
            let _ = stderr.read_to_end(&mut buffer);
            let _ = err_tx.send(buffer);
        });
        let deadline = Instant::now() + self.timeout;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => {}
                Err(error) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(Error::GhUnavailable(format!(
                        "failed to wait for gh: {error}"
                    )));
                }
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                // Not worded as a "timeout": a hung gh is not retried.
                return Err(Error::GhCommand {
                    exit_code: None,
                    stderr: format!(
                        "gh {} killed after {}s without finishing (set {GH_DEADLINE_ENV} to change)",
                        arguments.first().map(String::as_str).unwrap_or_default(),
                        self.timeout.as_secs()
                    ),
                });
            }
            thread::sleep(Duration::from_millis(10));
        };
        // A grandchild can keep a pipe open after gh exits; do not wait on it.
        let drain = |rx: &mpsc::Receiver<Vec<u8>>| {
            rx.recv_timeout(Duration::from_secs(5))
                .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
                .unwrap_or_default()
        };
        let stdout = drain(&out_rx);
        let stderr = drain(&err_rx);
        interpret_gh_output(arguments, status.code(), &stdout, &stderr)
    }
}

/// An error the provider raises for a node the viewer may not see. These are
/// expected skips (counted, never stored, never failures).
pub(crate) fn is_inaccessible(error: &Value) -> bool {
    let kind = error
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_lowercase();
    matches!(kind, "FORBIDDEN" | "NOT_FOUND")
        || message.contains("saml")
        || message.contains("ip allow list")
        || message.contains("resource not accessible")
}

/// The search node index an error points at (`["search","nodes",i,...]`).
pub(crate) fn node_index(error: &Value) -> Option<usize> {
    let path = error.get("path")?.as_array()?;
    if path.first()?.as_str()? != "search" || path.get(1)?.as_str()? != "nodes" {
        return None;
    }
    path.get(2)?.as_u64().map(|i| i as usize)
}

/// Maximum retry attempts for retryable errors.
const RETRY_ATTEMPTS: u32 = 7;
/// Exponential backoff schedule in seconds (attempt N sleeps SCHEDULE[N-1]).
const BACKOFF_SECONDS: [u64; 6] = [2, 4, 8, 16, 32, 64];
/// How many times one call waits out a provider rate-limit response. These
/// waits do not use up [`RETRY_ATTEMPTS`]: a spent primary budget can take
/// up to an hour to reset, and the call should then go through, not fail.
const RATE_LIMIT_WAITS: u32 = 4;
/// A budget at or below this many requests counts as spent when a
/// rate-limit answer arrives, and the wait runs to its reset.
const NEARLY_SPENT: i64 = 50;
/// Longest single wait for a reset, in case the reported time is far off.
const MAX_RATE_LIMIT_WAIT: Duration = Duration::from_secs(65 * 60);
/// A capped client reads the budget from the free `rate_limit` endpoint
/// before a request when no response has reported it for this long.
const LIVE_READING_MAX_AGE: Duration = Duration::from_secs(10);

/// Minimum spacing between GitHub *search* calls.
///
/// Search has its own budget — 30 requests per minute for an authenticated
/// user — an order of magnitude tighter than the 5,000 points/hour the
/// repository path spends on ordinary GraphQL. The observed `rateLimit` block
/// tracks the latter and says nothing about the former, so search is paced on
/// its own clock: 2.1s between calls leaves ~28 requests/minute, under the cap
/// with room for clock skew.
const SEARCH_MIN_INTERVAL: Duration = Duration::from_millis(2100);

/// Client for the GitHub API via the `gh` CLI.
pub struct GhClient {
    transport: Arc<dyn GhTransport>,
    rate_limit: Arc<Mutex<RateLimitTracker>>,
    /// Optional pacing delay between requests (bulk-sync politeness).
    inter_request_delay: Option<Duration>,
    /// When false (tests), never actually sleep.
    sleeping_enabled: bool,
    /// When the last search call was issued, for search-specific pacing.
    last_search_at: Arc<Mutex<Option<Instant>>>,
    /// Requests (attempts, retries included) this client may still issue
    /// before refusing locally with [`Error::QuotaReserve`]. `None` = no cap.
    request_allowance: Option<u64>,
    /// Requests (attempts, retries included) issued over the transport.
    requests_issued: Arc<AtomicU64>,
    /// When set, every call reads the provider's `x-ratelimit-*` response
    /// headers and refuses locally before spending into the reserve.
    quota_guard: Option<QuotaGuard>,
    /// Checked before every request and during every wait.
    cancel: Option<Arc<AtomicBool>>,
    /// When set, a rate-limit wait longer than this is not slept: the call
    /// returns [`Error::RateLimited`] with the wake time instead.
    defer_waits_over: Option<Duration>,
    /// Response bytes received (stdout length), for cost measurement.
    bytes_received: Arc<AtomicU64>,
    /// Share of each hourly budget this client may use ([`capacity`]).
    max_rate_use: Option<f64>,
    /// GitHub's own budget readings, for the cap.
    capacity_state: Arc<Mutex<ParallelCapacity>>,
    shared_worker: bool,
    /// Sum of `rateLimit.cost` over every GraphQL response that reported it.
    graphql_points: Arc<AtomicI64>,
    /// REST calls issued (every attempt), against the separate core budget.
    rest_requests: Arc<AtomicU64>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Default)]
struct ParallelCapacity {
    readings: Readings,
    pending: std::collections::BTreeMap<&'static str, i64>,
}

struct CapacityReservation {
    state: Arc<Mutex<ParallelCapacity>>,
    resource: &'static str,
    estimate: i64,
}

impl Drop for CapacityReservation {
    fn drop(&mut self) {
        if let Some(pending) = lock(&self.state).pending.get_mut(self.resource) {
            *pending -= self.estimate;
        }
    }
}

/// Rate-limit state observed from data responses (never from the separate
/// `rate_limit` endpoint, which was seen reporting a different bucket than
/// the data calls draw from on the same token).
#[derive(Debug, Clone)]
struct QuotaGuard {
    reserve: i64,
    /// resource (`core`, `graphql`) -> (remaining, reset epoch).
    observed: std::collections::BTreeMap<String, (i64, i64)>,
}

/// Rate-limit facts parsed from one response's headers. Only these values are
/// read; no other header (and never an auth header) is kept or logged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitHeaders {
    pub resource: String,
    pub remaining: i64,
    pub reset: i64,
}

/// Split `gh api --include` output into its rate-limit headers and body.
/// Returns `(None, raw)` when the output carries no status line. Header
/// names are matched case-insensitively; a present but unparsable value is
/// reported as `Err` so a caller enforcing a budget can fail closed.
pub fn split_included(raw: &str) -> Result<(Option<RateLimitHeaders>, &str)> {
    if !raw.starts_with("HTTP/") {
        return Ok((None, raw));
    }
    let (head, body) = match raw.find("\r\n\r\n") {
        Some(index) => (&raw[..index], &raw[index + 4..]),
        None => match raw.find("\n\n") {
            Some(index) => (&raw[..index], &raw[index + 2..]),
            None => (raw, ""),
        },
    };
    let mut remaining = None;
    let mut reset = None;
    let mut resource = None;
    for line in head.lines().skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        match name.trim().to_ascii_lowercase().as_str() {
            "x-ratelimit-remaining" => remaining = Some(value),
            "x-ratelimit-reset" => reset = Some(value),
            "x-ratelimit-resource" => resource = Some(value),
            _ => {}
        }
    }
    let headers = match (remaining, reset, resource) {
        (None, None, None) => None,
        (Some(remaining), Some(reset), Some(resource)) => {
            let parse = |value: &str, what: &str| {
                value.parse::<i64>().map_err(|_| {
                    Error::QuotaReserve(format!("malformed x-ratelimit-{what} header"))
                })
            };
            if resource.is_empty()
                || !resource
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(Error::QuotaReserve(
                    "malformed x-ratelimit-resource header".into(),
                ));
            }
            Some(RateLimitHeaders {
                resource: resource.to_ascii_lowercase(),
                remaining: parse(remaining, "remaining")?,
                reset: parse(reset, "reset")?,
            })
        }
        _ => {
            return Err(Error::QuotaReserve(
                "incomplete x-ratelimit-* headers".into(),
            ));
        }
    };
    Ok((headers, body))
}

impl GhClient {
    /// Create a client over the real `gh` binary. It uses at most
    /// [`capacity::DEFAULT_MAX_RATE_USE`] of each hourly budget;
    /// [`Self::set_max_rate_use`] changes that.
    pub fn new() -> Self {
        let mut client = Self::with_transport(Box::new(GhCommandLine::new()));
        client.max_rate_use = Some(capacity::DEFAULT_MAX_RATE_USE);
        client
    }

    /// Create a client over a custom transport (fixtures in tests).
    pub fn with_transport(transport: Box<dyn GhTransport>) -> Self {
        Self {
            transport: Arc::from(transport),
            rate_limit: Arc::new(Mutex::new(RateLimitTracker::new())),
            inter_request_delay: None,
            sleeping_enabled: true,
            last_search_at: Arc::default(),
            request_allowance: None,
            requests_issued: Arc::default(),
            quota_guard: None,
            cancel: None,
            defer_waits_over: None,
            bytes_received: Arc::default(),
            max_rate_use: None,
            capacity_state: Arc::default(),
            shared_worker: false,
            graphql_points: Arc::default(),
            rest_requests: Arc::default(),
        }
    }

    /// Make a worker with the same budget, transport, and accounting as its parent.
    /// Explicit request allowances and quota reserves still use the sequential path.
    pub(crate) fn parallel_worker(&self) -> Option<Self> {
        if !self.transport.supports_parallel_requests()
            || self.request_allowance.is_some()
            || self.quota_guard.is_some()
        {
            return None;
        }
        Some(Self {
            transport: Arc::clone(&self.transport),
            rate_limit: Arc::clone(&self.rate_limit),
            inter_request_delay: self.inter_request_delay,
            sleeping_enabled: self.sleeping_enabled,
            last_search_at: Arc::clone(&self.last_search_at),
            request_allowance: None,
            requests_issued: Arc::clone(&self.requests_issued),
            quota_guard: None,
            cancel: self.cancel.clone(),
            defer_waits_over: self.defer_waits_over,
            bytes_received: Arc::clone(&self.bytes_received),
            max_rate_use: self.max_rate_use,
            capacity_state: Arc::clone(&self.capacity_state),
            shared_worker: true,
            graphql_points: Arc::clone(&self.graphql_points),
            rest_requests: Arc::clone(&self.rest_requests),
        })
    }

    /// GraphQL points this client has spent, summed from the `rateLimit.cost`
    /// each response reported. A query that selects no `rateLimit` block is
    /// not counted, so every query githubdw issues selects one.
    pub fn graphql_points_spent(&self) -> i64 {
        self.graphql_points.load(Ordering::Relaxed)
    }

    /// REST calls issued so far (every attempt), against the core budget.
    pub fn rest_requests_issued(&self) -> u64 {
        self.rest_requests.load(Ordering::Relaxed)
    }

    /// The share of `resource`'s hourly budget already used, judged from the
    /// most used live reading GitHub has given this client. Reads the free
    /// `rate_limit` endpoint first when no reading is recent. `None` when
    /// GitHub gave no usable reading.
    pub fn used_share(&mut self, resource: &str) -> Option<f64> {
        if !lock(&self.capacity_state)
            .readings
            .fresh(resource, LIVE_READING_MAX_AGE)
        {
            self.read_rate_limit();
        }
        let now = chrono::Utc::now().timestamp();
        lock(&self.capacity_state)
            .readings
            .live(resource, now)
            .iter()
            .filter(|b| b.limit > 0)
            .map(|b| b.used as f64 / b.limit as f64)
            .max_by(f64::total_cmp)
    }

    /// Use at most `fraction` (above 0, at most 1) of each hourly GitHub
    /// budget, judged from GitHub's live readings before every request; at
    /// the cap the client waits for the reset (or, with
    /// [`Self::set_defer_waits_over`], returns [`Error::RateLimited`]).
    /// `None` removes the cap. [`Self::new`] starts at 0.95; a client from
    /// [`Self::with_transport`] starts with no cap.
    pub fn set_max_rate_use(&mut self, fraction: Option<f64>) -> Result<()> {
        self.max_rate_use = fraction.map(capacity::validate).transpose()?;
        Ok(())
    }

    /// The cap in force, as a fraction of each budget.
    pub fn max_rate_use(&self) -> Option<f64> {
        self.max_rate_use
    }

    /// Observe `flag`: once it is set, the next request (or the current wait)
    /// returns [`Error::Cancelled`].
    pub fn set_cancellation(&mut self, flag: Option<Arc<AtomicBool>>) {
        self.cancel = flag;
    }

    /// Return [`Error::RateLimited`] instead of sleeping through a rate-limit
    /// wait longer than `limit`. `None` restores the blocking behaviour.
    pub fn set_defer_waits_over(&mut self, limit: Option<Duration>) {
        self.defer_waits_over = limit;
    }

    /// Response bytes received over the transport so far.
    pub fn bytes_received(&self) -> u64 {
        self.bytes_received.load(Ordering::Relaxed)
    }

    fn cancelled(&self) -> bool {
        self.cancel
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }

    /// Sleep in short slices so a cancellation is noticed within ~200 ms.
    fn wait(&self, duration: Duration) -> Result<()> {
        if !self.sleeping_enabled {
            return if self.cancelled() {
                Err(Error::Cancelled)
            } else {
                Ok(())
            };
        }
        let deadline = Instant::now() + duration;
        loop {
            if self.cancelled() {
                return Err(Error::Cancelled);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(());
            }
            std::thread::sleep((deadline - now).min(Duration::from_millis(200)));
        }
    }

    /// Wait out a rate limit, or report it when the wait is too long.
    fn wait_for_rate_limit(&self, resource: &str, wait: Duration, reason: &str) -> Result<()> {
        if let Some(limit) = self.defer_waits_over
            && wait > limit
        {
            return Err(Error::RateLimited {
                resource: resource.to_string(),
                wake_at: chrono::Utc::now()
                    + chrono::Duration::from_std(wait).unwrap_or(chrono::Duration::hours(1)),
                reason: reason.to_string(),
            });
        }
        self.wait(wait)
    }

    /// Enforce a quota reserve from the provider's own response headers:
    /// every call is issued with `--include`, its `x-ratelimit-*` headers
    /// update the observed remaining quota per resource, and a call is
    /// refused locally ([`Error::QuotaReserve`]) when one more attempt would
    /// reach the reserve. Before anything is observed for a resource, a
    /// single attempt (no retry) is allowed to learn it; a success without
    /// usable rate-limit headers fails closed. Best-effort only: other
    /// consumers of the same token can spend between two responses, so this
    /// is never an atomic reservation.
    pub fn enforce_quota_reserve(&mut self, reserve: i64) {
        self.quota_guard = Some(QuotaGuard {
            reserve,
            observed: Default::default(),
        });
    }

    /// Requests left above the reserve for `resource`, when observed.
    pub fn quota_headroom(&self, resource: &str) -> Option<i64> {
        let guard = self.quota_guard.as_ref()?;
        guard
            .observed
            .get(resource)
            .map(|(remaining, _)| remaining - guard.reserve)
    }

    /// Last observed `(remaining, reset)` for `resource`.
    pub fn observed_quota(&self, resource: &str) -> Option<(i64, i64)> {
        self.quota_guard.as_ref()?.observed.get(resource).copied()
    }

    /// Cap how many more requests (every attempt, retries included) this
    /// client may issue. Past the cap a call fails with
    /// [`Error::QuotaReserve`] without reaching the provider. `None` lifts it.
    pub fn set_request_allowance(&mut self, allowance: Option<u64>) {
        self.request_allowance = allowance;
    }

    /// Requests this client may still issue, when capped.
    pub fn request_allowance(&self) -> Option<u64> {
        self.request_allowance
    }

    /// Requests issued over the transport so far (every attempt).
    pub fn requests_issued(&self) -> u64 {
        self.requests_issued.load(Ordering::Relaxed)
    }

    /// Disable real sleeping (test fixtures).
    pub fn without_sleeping(mut self) -> Self {
        self.sleeping_enabled = false;
        self
    }

    /// Set an inter-request pacing delay.
    pub fn with_inter_request_delay(mut self, delay: Duration) -> Self {
        self.inter_request_delay = Some(delay);
        self
    }

    /// Verify `gh` is installed and authenticated. Call once at startup.
    pub fn preflight(&self) -> Result<()> {
        let started = Instant::now();
        if gh_call_logging_enabled() {
            eprintln!("githubdw: GH request start: gh auth status");
        }
        self.transport
            .run(&["auth".into(), "status".into()])
            .map(|_| {
                if gh_call_logging_enabled() {
                    eprintln!(
                        "githubdw: GH request complete: gh auth status ({:.3}s)",
                        started.elapsed().as_secs_f64()
                    );
                }
            })
            .map_err(|error| {
                if gh_call_logging_enabled() {
                    eprintln!(
                        "githubdw: GH request failed: gh auth status ({:.3}s): {error}",
                        started.elapsed().as_secs_f64()
                    );
                }
                Error::GhUnavailable(format!(
                    "`gh auth status` failed — install the GitHub CLI and run `gh auth login` \
                     (set GH_HOST for GitHub Enterprise): {error}"
                ))
            })
    }

    fn graphql_arguments(query: &str, variables: &[(&str, &str)]) -> Vec<String> {
        let mut arguments: Vec<String> = vec![
            "api".into(),
            "graphql".into(),
            "-f".into(),
            format!("query={query}"),
        ];
        for (name, value) in variables {
            // `-F` coerces `123`, `true`, `null` to JSON and reads `@file`;
            // only variables the query declares Int or Boolean may use it.
            let typed = ["Int", "Boolean"]
                .iter()
                .any(|kind| query.contains(&format!("${name}: {kind}")));
            arguments.push(if typed { "-F" } else { "-f" }.into());
            arguments.push(format!("{name}={value}"));
        }
        arguments
    }

    /// Execute a search query and return `data` together with any GraphQL
    /// `errors`, without failing on them. The caller classifies each error
    /// (an inaccessible node is an expected skip; anything else is a
    /// failure). Fails only when the response carries no `data` at all.
    pub fn graphql_search_with_errors(
        &mut self,
        query: &str,
        variables: &[(&str, &str)],
    ) -> Result<(Value, Vec<Value>)> {
        self.pace_search()?;
        self.graphql_with_errors(query, variables)
    }

    /// [`Self::graphql_search_with_errors`] without the search pacing, for
    /// queries that address nodes directly (`nodes(ids:)`, aliased lookups),
    /// where one inaccessible or missing node must not fail the others.
    pub fn graphql_with_errors(
        &mut self,
        query: &str,
        variables: &[(&str, &str)],
    ) -> Result<(Value, Vec<Value>)> {
        let arguments = Self::graphql_arguments(query, variables);
        let response: Value = self.run_with_retry(&arguments)?;
        let errors = response
            .get("errors")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let data = response
            .get("data")
            .filter(|data| !data.is_null())
            .cloned()
            .ok_or_else(|| {
                Error::GitHubApi(format!(
                    "response has no data: {}",
                    errors
                        .iter()
                        .filter_map(|e| e.get("message").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("; ")
                ))
            })?;
        Ok((data, errors))
    }

    fn pace_search(&mut self) -> Result<()> {
        let mut last = lock(&self.last_search_at);
        if let Some(previous) = *last {
            let elapsed = previous.elapsed();
            if elapsed < SEARCH_MIN_INTERVAL {
                self.wait(SEARCH_MIN_INTERVAL - elapsed)?;
            }
        }
        *last = Some(Instant::now());
        Ok(())
    }

    /// Execute a GraphQL query with string variables, returning the `data` value.
    pub fn graphql(&mut self, query: &str, variables: &[(&str, &str)]) -> Result<Value> {
        let arguments = Self::graphql_arguments(query, variables);
        let response: Value = self.run_with_retry(&arguments)?;
        if let Some(errors) = response.get("errors").and_then(Value::as_array)
            && !errors.is_empty()
        {
            let joined = errors
                .iter()
                .map(|error| {
                    error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown GraphQL error")
                        .to_string()
                })
                .collect::<Vec<_>>()
                .join("; ");
            return Err(Error::GitHubApi(joined));
        }
        let data = response
            .get("data")
            .cloned()
            .ok_or_else(|| Error::GitHubApi("response has no data field".into()))?;
        Ok(data)
    }

    /// Execute a GraphQL query against the **search** connection.
    ///
    /// Identical to [`Self::graphql`] except it first waits out a minimum
    /// interval since the previous search call, so a long
    /// user-scoped walk stays inside search's own 30-requests-per-minute budget
    /// instead of tripping a secondary rate limit halfway through.
    pub fn graphql_search(&mut self, query: &str, variables: &[(&str, &str)]) -> Result<Value> {
        self.pace_search()?;
        self.graphql(query, variables)
    }

    /// Execute a REST call (`gh api <path>`), returning the parsed JSON.
    pub fn rest(&mut self, path: &str) -> Result<Value> {
        let arguments: Vec<String> = vec!["api".into(), path.into()];
        self.run_with_retry(&arguments)
    }

    fn run_with_retry(&mut self, arguments: &[String]) -> Result<Value> {
        if self.cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(delay) = self.inter_request_delay {
            self.wait(delay)?;
        }
        // Primary rate limit: sleep until reset before issuing the call, or
        // report the wake time when the caller defers long waits.
        let wait_needed = self
            .rate_limit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .wait_needed();
        if let Some(wait) = wait_needed {
            self.wait_for_rate_limit(
                "graphql",
                wait,
                "primary GraphQL budget below its safety floor",
            )?;
        }
        let mut attempt: u32 = 0;
        let mut rate_limit_waits: u32 = 0;
        // With a quota guard: which bucket this call draws from, and the
        // arguments with `--include` so the response headers come back.
        let resource = if arguments.get(1).map(String::as_str) == Some("graphql") {
            "graphql"
        } else {
            "core"
        };
        // Reading the budget spends none of it.
        let free = arguments.get(1).map(String::as_str) == Some("rate_limit");
        let included: Vec<String>;
        let sent: &[String] = if self.quota_guard.is_some() || self.max_rate_use.is_some() {
            let mut with_headers = Vec::with_capacity(arguments.len() + 1);
            with_headers.push(arguments[0].clone());
            with_headers.push("--include".to_string());
            with_headers.extend(arguments[1..].iter().cloned());
            included = with_headers;
            &included
        } else {
            arguments
        };
        loop {
            if self.cancelled() {
                return Err(Error::Cancelled);
            }
            let reservation = if free {
                None
            } else if self.shared_worker && self.max_rate_use.is_some() {
                Some(self.reserve_capacity(resource)?)
            } else {
                self.respect_capacity(resource)?;
                None
            };
            // A first call against an unobserved bucket is a single probe.
            let mut probe = false;
            if let Some(guard) = &mut self.quota_guard {
                match guard.observed.get_mut(resource) {
                    Some((remaining, reset)) => {
                        if *remaining - 1 < guard.reserve {
                            return Err(Error::QuotaReserve(format!(
                                "{resource} quota {remaining} would reach reserve {} \
                                 (resets at epoch {reset}); not sent",
                                guard.reserve
                            )));
                        }
                        // Count the attempt now: an error response carries no
                        // headers we can read, so assume it was charged.
                        *remaining -= 1;
                    }
                    None if attempt == 0 => probe = true,
                    None => {
                        return Err(Error::QuotaReserve(format!(
                            "{resource} quota unknown after a failed probe; not retried"
                        )));
                    }
                }
            }
            if let Some(allowance) = self.request_allowance {
                if allowance == 0 {
                    return Err(Error::QuotaReserve(format!(
                        "request allowance spent before `gh {}`",
                        arguments.get(1).map(String::as_str).unwrap_or_default()
                    )));
                }
                self.request_allowance = Some(allowance - 1);
            }
            self.requests_issued.fetch_add(1, Ordering::Relaxed);
            if resource == "core" && !free {
                self.rest_requests.fetch_add(1, Ordering::Relaxed);
            }
            let started = Instant::now();
            if gh_call_logging_enabled() {
                eprintln!(
                    "githubdw: GH request start: {} (attempt {})",
                    gh_operation(arguments),
                    attempt + 1
                );
                if gh_query_logging_enabled()
                    && let Some(query) = graphql_query(arguments)
                {
                    eprintln!("githubdw: GraphQL query:\n{query}");
                }
            }
            let response = self.transport.run(sent);
            let mut observed = false;
            if let Ok(stdout) = &response {
                if self.max_rate_use.is_some()
                    && let Some((seen, budget)) = capacity::from_headers(stdout)
                {
                    lock(&self.capacity_state).readings.record(&seen, budget);
                    observed = seen == resource;
                }
                if resource == "graphql" {
                    let body = split_included(stdout).map_or(stdout.as_str(), |(_, b)| b);
                    if let Ok(value) = serde_json::from_str::<Value>(body)
                        && let Some(data) = value.get("data")
                    {
                        observed |= self.observe_rate_limit(data);
                    }
                }
            }
            if reservation.is_some() && !observed {
                lock(&self.capacity_state).readings.mark_stale(resource);
            }
            drop(reservation);
            match response {
                Ok(stdout) => {
                    self.bytes_received
                        .fetch_add(stdout.len() as u64, Ordering::Relaxed);
                    if gh_call_logging_enabled() {
                        eprintln!(
                            "githubdw: GH request complete: {} (attempt {}, {:.3}s, {} bytes)",
                            gh_operation(arguments),
                            attempt + 1,
                            started.elapsed().as_secs_f64(),
                            stdout.len()
                        );
                    }
                    let Some(guard) = &mut self.quota_guard else {
                        let body = split_included(&stdout).map_or(stdout.as_str(), |(_, b)| b);
                        return serde_json::from_str(body).map_err(Error::from);
                    };
                    let (headers, body) = split_included(&stdout)?;
                    let headers = headers.ok_or_else(|| {
                        Error::QuotaReserve(format!(
                            "{resource} response carried no rate-limit headers; failing closed"
                        ))
                    })?;
                    if headers.resource != resource {
                        return Err(Error::QuotaReserve(format!(
                            "response drew from the {} bucket, expected {resource}; failing closed",
                            headers.resource
                        )));
                    }
                    guard
                        .observed
                        .insert(headers.resource, (headers.remaining, headers.reset));
                    return serde_json::from_str(body).map_err(Error::from);
                }
                Err(error)
                    if !probe && is_rate_limit(&error) && rate_limit_waits < RATE_LIMIT_WAITS =>
                {
                    rate_limit_waits += 1;
                    // A primary budget that is spent resets at a known time;
                    // a secondary limit asks for a minute or more.
                    // Until the known reset; otherwise 1, 5, 15, then 30
                    // minutes, which outlasts an hourly primary window.
                    let fallback = [60, 300, 900, 1800][(rate_limit_waits as usize - 1).min(3)];
                    let wait = self
                        .rate_limit_reset_wait(resource)
                        .unwrap_or(Duration::from_secs(fallback))
                        .max(Duration::from_secs(60))
                        .min(MAX_RATE_LIMIT_WAIT)
                        + jitter();
                    eprintln!(
                        "githubdw: GitHub rate limit on {resource} ({}); waiting {}s before retry {rate_limit_waits}/{RATE_LIMIT_WAITS}",
                        first_line(&error),
                        wait.as_secs()
                    );
                    self.wait_for_rate_limit(resource, wait, "provider rate limit response")?;
                }
                Err(error) => {
                    if gh_call_logging_enabled() {
                        eprintln!(
                            "githubdw: GH request failed: {} (attempt {}, {:.3}s): {error}",
                            gh_operation(arguments),
                            attempt + 1,
                            started.elapsed().as_secs_f64()
                        );
                    }
                    attempt += 1;
                    if probe || attempt >= RETRY_ATTEMPTS || !is_retryable(&error) {
                        return Err(error);
                    }
                    let backoff_index = (attempt as usize - 1).min(BACKOFF_SECONDS.len() - 1);
                    let backoff = Duration::from_secs(BACKOFF_SECONDS[backoff_index]);
                    if is_rate_limit(&error) {
                        // GitHub asks for at least a minute after a secondary
                        // limit; a deferring caller gets that wake time.
                        self.wait_for_rate_limit(
                            resource,
                            backoff.max(Duration::from_secs(60)),
                            "provider rate limit response",
                        )?;
                    } else {
                        self.wait(backoff)?;
                    }
                }
            }
        }
    }

    /// Time until the `resource` bucket resets, when this client last saw it
    /// nearly spent (GraphQL `rateLimit` block, or the quota guard's
    /// `x-ratelimit-*` headers). `None` otherwise: GitHub also answers "API
    /// rate limit already exceeded" for secondary limits while the budget is
    /// healthy, and those clear in a minute or so.
    fn rate_limit_reset_wait(&self, resource: &str) -> Option<Duration> {
        let now = chrono::Utc::now().timestamp();
        let seen = match resource {
            "graphql" => {
                let tracker = lock(&self.rate_limit);
                tracker
                    .remaining()
                    .zip(tracker.reset_at().map(|t| t.timestamp()))
            }
            _ => None,
        }
        .or_else(|| {
            self.quota_guard
                .as_ref()
                .and_then(|g| g.observed.get(resource))
                .copied()
        });
        let (remaining, reset) = seen?;
        if remaining > NEARLY_SPENT {
            return None;
        }
        u64::try_from(reset - now)
            .ok()
            .filter(|s| *s > 0)
            .map(Duration::from_secs)
    }

    fn observe_rate_limit(&mut self, data: &Value) -> bool {
        let Some(block) = data.get("rateLimit") else {
            return false;
        };
        self.graphql_points.fetch_add(
            block.get("cost").and_then(Value::as_i64).unwrap_or(0),
            Ordering::Relaxed,
        );
        lock(&self.rate_limit).observe(block);
        let Some(budget) = capacity::from_graphql_block(block) else {
            return false;
        };
        lock(&self.capacity_state)
            .readings
            .record("graphql", budget);
        true
    }

    fn reserve_capacity(&mut self, resource: &'static str) -> Result<CapacityReservation> {
        let max_use = self
            .max_rate_use
            .expect("workers with a cap reserve capacity");
        loop {
            if self.cancelled() {
                return Err(Error::Cancelled);
            }
            if !lock(&self.capacity_state)
                .readings
                .fresh(resource, LIVE_READING_MAX_AGE)
            {
                self.read_rate_limit();
            }
            // Use the highest observed GraphQL query cost as a floor for the
            // next estimate. REST read attempts cost one request.
            let estimate = if resource == "graphql" {
                lock(&self.rate_limit).last_cost().unwrap_or(1).max(1)
            } else {
                1
            };
            let now = chrono::Utc::now().timestamp();
            let (pending, tightest) = {
                let mut state = lock(&self.capacity_state);
                let pending = state.pending.get(resource).copied().unwrap_or(0);
                let tightest = state
                    .readings
                    .live(resource, now)
                    .into_iter()
                    .filter(|budget| budget.limit > 0)
                    .min_by(|a, b| {
                        let headroom =
                            |b: &capacity::Budget| max_use * b.limit as f64 - b.used as f64;
                        headroom(a).total_cmp(&headroom(b))
                    });
                let fresh = state.readings.fresh(resource, LIVE_READING_MAX_AGE);
                let allowed = (fresh || pending == 0)
                    && tightest.map_or(pending == 0, |budget| {
                        (budget.used + pending + estimate) as f64 <= max_use * budget.limit as f64
                    });
                if allowed {
                    *state.pending.entry(resource).or_default() += estimate;
                    return Ok(CapacityReservation {
                        state: Arc::clone(&self.capacity_state),
                        resource,
                        estimate,
                    });
                }
                (pending, tightest)
            };
            if pending > 0 {
                self.wait(Duration::from_millis(100))?;
            } else if let Some(budget) = tightest {
                let wait = Duration::from_secs((budget.reset - now).max(1) as u64);
                self.wait_for_rate_limit(
                    resource,
                    wait.min(MAX_RATE_LIMIT_WAIT) + jitter(),
                    "estimated request cost would exceed the shared budget cap",
                )?;
                self.read_rate_limit();
            }
        }
    }

    /// Before spending on `resource`, wait while GitHub's live readings put
    /// it at or over the cap. Without a recent reading, one is taken from
    /// the free `rate_limit` endpoint first.
    fn respect_capacity(&mut self, resource: &str) -> Result<()> {
        let Some(max_use) = self.max_rate_use else {
            return Ok(());
        };
        let mut probe = !lock(&self.capacity_state)
            .readings
            .fresh(resource, LIVE_READING_MAX_AGE);
        loop {
            if probe {
                self.read_rate_limit();
            }
            let now = chrono::Utc::now().timestamp();
            let live = lock(&self.capacity_state).readings.live(resource, now);
            let Some((worst, wait)) = capacity::wait_needed(&live, max_use, now) else {
                return Ok(());
            };
            let until = chrono::DateTime::from_timestamp(worst.reset, 0)
                .unwrap_or_else(|| chrono::Utc::now() + chrono::Duration::hours(1));
            let percent = (max_use * 100.0).round();
            let reason = format!(
                "{} of {} {resource} points used, at the {percent}% cap; \
                 waiting for the reset to leave the rest for other gh use",
                worst.used, worst.limit
            );
            eprintln!(
                "githubdw: GitHub {reason} ({}s, until {})",
                wait.as_secs(),
                until.to_rfc3339()
            );
            let _pause = PauseGuard::start(CapacityPause {
                resource: resource.to_string(),
                used: worst.used,
                limit: worst.limit,
                max_use,
                until,
            });
            self.wait_for_rate_limit(resource, wait.min(MAX_RATE_LIMIT_WAIT) + jitter(), &reason)?;
            // Past the reset: read the new budget before spending.
            probe = true;
        }
    }

    /// Record the `core` and `graphql` budgets from `gh api rate_limit`,
    /// which costs nothing. A failure is logged; the next response's own
    /// headers then supply the reading.
    fn read_rate_limit(&mut self) {
        let arguments = ["api".to_string(), "rate_limit".to_string()];
        let body = self
            .transport
            .run(&arguments)
            .and_then(|stdout| serde_json::from_str::<Value>(&stdout).map_err(Error::from));
        match body {
            Ok(body) => {
                for resource in ["core", "graphql"] {
                    if let Some(budget) = capacity::from_rate_limit_endpoint(&body, resource) {
                        lock(&self.capacity_state).readings.record(resource, budget);
                    }
                }
            }
            Err(error) => eprintln!(
                "githubdw: could not read the GitHub rate limit ({}); continuing on the last reading",
                first_line(&error)
            ),
        }
    }
}

impl Default for GhClient {
    fn default() -> Self {
        Self::new()
    }
}

/// A few seconds of spread, so several clients waiting on the same reset do
/// not all retry in the same second.
fn jitter() -> Duration {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    Duration::from_millis(1_000 + u64::from(nanos % 9_000))
}

fn first_line(error: &Error) -> String {
    error
        .to_string()
        .lines()
        .next()
        .unwrap_or_default()
        .to_string()
}

/// A throttle response (primary or secondary rate limit).
fn is_rate_limit(error: &Error) -> bool {
    match error {
        Error::GhCommand { stderr, .. } => {
            let lowered = stderr.to_lowercase();
            lowered.contains("rate limit")
                || lowered.contains("abuse detection")
                || lowered.contains("http 429")
        }
        _ => false,
    }
}

/// Classify whether an error is worth retrying (throttles, transient failures).
/// A 403 is retried only when it is a rate limit; SAML, permission and
/// blocked-repository 403s are permanent and fail on the first attempt.
fn is_retryable(error: &Error) -> bool {
    match error {
        Error::GhCommand { stderr, .. } => {
            let lowered = stderr.to_lowercase();
            is_rate_limit(error)
                || lowered.contains("http 5")
                || lowered.contains("timeout")
                || lowered.contains("timed out")
                || lowered.contains("connection reset")
                || lowered.contains("connection refused")
                || lowered.contains("connection closed")
                || lowered.contains("unexpected eof")
        }
        _ => false,
    }
}

#[cfg(test)]
pub mod test_support {
    use super::*;
    use std::sync::Mutex;

    /// Transport that replays queued responses and records invocations.
    pub struct FixtureTransport {
        pub responses: Mutex<Vec<Result<String>>>,
        pub calls: Mutex<Vec<Vec<String>>>,
    }

    impl FixtureTransport {
        pub fn new(responses: Vec<Result<String>>) -> Self {
            Self {
                responses: Mutex::new(responses),
                calls: Mutex::new(Vec::new()),
            }
        }
    }

    impl GhTransport for FixtureTransport {
        fn run(&self, arguments: &[String]) -> Result<String> {
            self.calls.lock().unwrap().push(arguments.to_vec());
            let mut responses = self.responses.lock().unwrap();
            if responses.is_empty() {
                return Err(Error::GitHubApi("no more fixture responses".into()));
            }
            responses.remove(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::FixtureTransport;
    use super::*;

    /// Shares a fixture transport with the test, to inspect its calls.
    struct SharedFixture(std::sync::Arc<FixtureTransport>);
    impl GhTransport for SharedFixture {
        fn run(&self, arguments: &[String]) -> Result<String> {
            self.0.run(arguments)
        }
    }

    fn capped(
        responses: Vec<Result<String>>,
        cap: f64,
    ) -> (GhClient, std::sync::Arc<FixtureTransport>) {
        let transport = std::sync::Arc::new(FixtureTransport::new(responses));
        let mut client =
            GhClient::with_transport(Box::new(SharedFixture(transport.clone()))).without_sleeping();
        client.set_max_rate_use(Some(cap)).unwrap();
        (client, transport)
    }

    fn rate_limit_body(graphql_used: i64, core_used: i64) -> Result<String> {
        let reset = chrono::Utc::now().timestamp() + 1800;
        Ok(serde_json::json!({"resources": {
            "core": {"limit": 5000, "used": core_used, "remaining": 5000 - core_used, "reset": reset},
            "graphql": {"limit": 5000, "used": graphql_used, "remaining": 5000 - graphql_used, "reset": reset}
        }})
        .to_string())
    }

    fn with_headers(resource: &str, used: i64, body: &str) -> Result<String> {
        let reset = chrono::Utc::now().timestamp() + 1800;
        Ok(format!(
            "HTTP/2.0 200 OK\r\nX-Ratelimit-Limit: 5000\r\nX-Ratelimit-Remaining: {}\r\n\
             X-Ratelimit-Reset: {reset}\r\nX-Ratelimit-Resource: {resource}\r\n\
             X-Ratelimit-Used: {used}\r\n\r\n{body}",
            5000 - used
        ))
    }

    #[test]
    fn a_capped_client_reads_the_live_budget_then_spends_under_the_cap() {
        let (mut client, transport) = capped(
            vec![
                rate_limit_body(3999, 10),
                with_headers("graphql", 4000, r#"{"data":{"x":1}}"#),
            ],
            0.8,
        );
        assert_eq!(
            client.graphql("{ x }", &[]).unwrap(),
            serde_json::json!({"x": 1})
        );
        let calls = transport.calls.lock().unwrap();
        assert_eq!(calls[0], vec!["api", "rate_limit"]);
        assert_eq!(calls[1][..3], ["api", "--include", "graphql"]);
        assert_eq!(client.requests_issued(), 1, "reading the budget is free");
    }

    #[test]
    fn a_capped_client_at_the_cap_waits_instead_of_spending() {
        let (mut client, transport) = capped(vec![rate_limit_body(4000, 10)], 0.8);
        client.set_defer_waits_over(Some(Duration::ZERO));
        let error = client.graphql("{ x }", &[]).unwrap_err();
        let Error::RateLimited {
            resource,
            wake_at,
            reason,
        } = &error
        else {
            panic!("{error}");
        };
        assert_eq!(resource, "graphql");
        assert!(*wake_at > chrono::Utc::now() + chrono::Duration::minutes(29));
        assert!(
            reason.contains("4000 of 5000 graphql points used, at the 80% cap"),
            "{reason}"
        );
        assert_eq!(transport.calls.lock().unwrap().len(), 1, "nothing spent");
        // REST draws on the core budget, which is far under the cap.
        let (mut client, _) = capped(
            vec![rate_limit_body(4000, 10), with_headers("core", 11, "{}")],
            0.8,
        );
        client.set_defer_waits_over(Some(Duration::ZERO));
        client.rest("user").unwrap();
    }

    #[test]
    fn a_response_reading_counts_without_another_probe() {
        // The first response reports 4,750 of 5,000: the second call stops
        // at the 95% cap on that reading, with no new rate_limit read.
        let (mut client, transport) = capped(
            vec![rate_limit_body(100, 100), with_headers("core", 4750, "{}")],
            0.95,
        );
        client.set_defer_waits_over(Some(Duration::ZERO));
        client.rest("a").unwrap();
        assert!(matches!(client.rest("b"), Err(Error::RateLimited { .. })));
        assert_eq!(transport.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn the_busier_of_two_answers_decides() {
        // GitHub can answer from two views of one budget with different
        // resets; a quieter later reading must not hide a busier one.
        let busy = Ok(format!(
            "HTTP/2.0 200 OK\r\nX-Ratelimit-Limit: 5000\r\nX-Ratelimit-Remaining: 200\r\n\
             X-Ratelimit-Reset: {}\r\nX-Ratelimit-Resource: graphql\r\n\
             X-Ratelimit-Used: 4800\r\n\r\n{{\"data\":{{}}}}",
            chrono::Utc::now().timestamp() + 600
        ));
        let (mut client, _) = capped(vec![rate_limit_body(100, 0), busy], 0.95);
        client.graphql("{ a }", &[]).unwrap();
        client.set_defer_waits_over(Some(Duration::ZERO));
        // The rate_limit reading (100 used, later reset) does not mask it.
        let error = client.graphql("{ b }", &[]).unwrap_err();
        assert!(matches!(error, Error::RateLimited { .. }), "{error}");
    }

    #[test]
    fn an_unreadable_budget_does_not_stop_the_request() {
        let (mut client, transport) = capped(
            vec![
                Err(Error::GhCommand {
                    exit_code: Some(1),
                    stderr: "HTTP 502".into(),
                }),
                with_headers("core", 10, "{}"),
            ],
            0.8,
        );
        client.rest("a").unwrap();
        assert_eq!(transport.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn caps_are_validated_and_new_clients_default_to_95_percent() {
        let mut client = GhClient::with_transport(Box::new(FixtureTransport::new(vec![])));
        assert_eq!(client.max_rate_use(), None);
        assert!(client.set_max_rate_use(Some(1.2)).is_err());
        assert!(client.set_max_rate_use(Some(0.0)).is_err());
        client.set_max_rate_use(Some(0.8)).unwrap();
        assert_eq!(client.max_rate_use(), Some(0.8));
        assert_eq!(
            GhClient::new().max_rate_use(),
            Some(capacity::DEFAULT_MAX_RATE_USE)
        );
    }

    #[test]
    fn the_request_allowance_counts_retries_and_refuses_without_calling() {
        let transport = FixtureTransport::new(vec![
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "HTTP 502".into(),
            }),
            Ok("{}".into()),
            Ok("{}".into()),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        client.set_request_allowance(Some(2));
        client.rest("a").unwrap(); // one retry: both attempts are spent
        assert_eq!(client.request_allowance(), Some(0));
        assert!(matches!(client.rest("b"), Err(Error::QuotaReserve(_))));
        assert_eq!(client.requests_issued(), 2, "the refused call never ran");
        client.set_request_allowance(None);
        client.rest("c").unwrap();
    }

    fn included(resource: &str, remaining: i64, body: &str) -> Result<String> {
        // Shape of `gh api --include`, with an auth-like header that must
        // never surface anywhere.
        Ok(format!(
            "HTTP/2.0 200 OK\r\nAuthorization: token SECRET123\r\nX-Ratelimit-Limit: 5000\r\n\
             X-Ratelimit-Remaining: {remaining}\r\nX-Ratelimit-Reset: 1791386933\r\n\
             X-Ratelimit-Resource: {resource}\r\nX-Ratelimit-Used: 651\r\n\r\n{body}"
        ))
    }

    #[test]
    fn included_output_yields_only_rate_limit_facts_and_the_body() {
        let raw = included("core", 4349, "{\"a\":1}").unwrap();
        let (headers, body) = split_included(&raw).unwrap();
        assert_eq!(
            headers,
            Some(RateLimitHeaders {
                resource: "core".into(),
                remaining: 4349,
                reset: 1791386933
            })
        );
        assert_eq!(body, "{\"a\":1}");
        assert!(!format!("{headers:?}").contains("SECRET"));
        assert_eq!(split_included("{}").unwrap(), (None, "{}"));
        let malformed = "HTTP/2.0 200 OK\r\nX-Ratelimit-Remaining: lots\r\n\
                         X-Ratelimit-Reset: 1\r\nX-Ratelimit-Resource: core\r\n\r\n{}";
        assert!(matches!(
            split_included(malformed),
            Err(Error::QuotaReserve(_))
        ));
        let partial = "HTTP/2.0 200 OK\r\nX-Ratelimit-Remaining: 5\r\n\r\n{}";
        assert!(matches!(
            split_included(partial),
            Err(Error::QuotaReserve(_))
        ));
    }

    #[test]
    fn the_reserve_is_enforced_from_data_response_headers() {
        let transport = std::sync::Arc::new(FixtureTransport::new(vec![
            included("core", 503, "{}"),
            included("core", 502, "{}"),
            included("core", 501, "{}"),
            included("core", 500, "{}"),
        ]));
        struct Shared(std::sync::Arc<FixtureTransport>);
        impl GhTransport for Shared {
            fn run(&self, arguments: &[String]) -> Result<String> {
                self.0.run(arguments)
            }
        }
        let mut client =
            GhClient::with_transport(Box::new(Shared(transport.clone()))).without_sleeping();
        client.enforce_quota_reserve(500);
        client.rest("a").unwrap(); // probe: learns 503
        client.rest("b").unwrap(); // 503-1 >= 500
        client.rest("c").unwrap(); // 502-1 >= 500, observes 501
        client.rest("d").unwrap(); // 501-1 == 500: lands exactly on the reserve
        let error = client.rest("e").unwrap_err();
        assert!(matches!(error, Error::QuotaReserve(_)), "{error}");
        assert!(!error.to_string().contains("SECRET"));
        let calls = transport.calls.lock().unwrap();
        assert_eq!(calls.len(), 4, "the refused call never ran");
        assert_eq!(calls[0], vec!["api", "--include", "a"]);
        assert_eq!(client.observed_quota("core"), Some((500, 1791386933)));
    }

    #[test]
    fn a_guarded_client_fails_closed_on_missing_or_foreign_headers() {
        let mut client =
            GhClient::with_transport(Box::new(FixtureTransport::new(vec![Ok("{}".into())])))
                .without_sleeping();
        client.enforce_quota_reserve(500);
        assert!(matches!(client.rest("a"), Err(Error::QuotaReserve(_))));
        let mut client = GhClient::with_transport(Box::new(FixtureTransport::new(vec![included(
            "search", 29, "{}",
        )])))
        .without_sleeping();
        client.enforce_quota_reserve(500);
        assert!(matches!(client.rest("a"), Err(Error::QuotaReserve(_))));
    }

    #[test]
    fn an_unobserved_bucket_is_probed_once_without_retries() {
        let transport = FixtureTransport::new(vec![
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "HTTP 502".into(),
            }),
            included("core", 4000, "{}"),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        client.enforce_quota_reserve(500);
        assert!(matches!(client.rest("a"), Err(Error::GhCommand { .. })));
        assert_eq!(
            client.requests_issued(),
            1,
            "no retry before quota is known"
        );
    }

    #[test]
    fn retries_and_pages_each_spend_observed_quota() {
        let transport = FixtureTransport::new(vec![
            included("core", 502, "{}"),
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "HTTP 502".into(),
            }),
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "HTTP 502".into(),
            }),
            included("core", 900, "{}"),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        client.enforce_quota_reserve(500);
        client.rest("a").unwrap(); // observes 502
        // 502 -> 501 (attempt 1 fails) -> 500 (attempt 2 fails); a third
        // attempt would spend below the reserve: refused locally.
        assert!(matches!(client.rest("b"), Err(Error::QuotaReserve(_))));
        assert_eq!(client.requests_issued(), 3);
    }

    #[test]
    fn an_unguarded_client_sends_the_original_arguments() {
        let transport = std::sync::Arc::new(FixtureTransport::new(vec![Ok("{}".into())]));
        struct Shared(std::sync::Arc<FixtureTransport>);
        impl GhTransport for Shared {
            fn run(&self, arguments: &[String]) -> Result<String> {
                self.0.run(arguments)
            }
        }
        let mut client =
            GhClient::with_transport(Box::new(Shared(transport.clone()))).without_sleeping();
        client.rest("a").unwrap();
        assert_eq!(transport.calls.lock().unwrap()[0], vec!["api", "a"]);
    }

    #[test]
    fn graphql_extracts_data_and_surfaces_errors() {
        let transport = FixtureTransport::new(vec![
            Ok(r#"{"data": {"ok": true, "rateLimit": {"limit": 5000, "cost": 1, "remaining": 4999, "resetAt": "2099-01-01T00:00:00Z"}}}"#.into()),
            Ok(r#"{"data": null, "errors": [{"message": "Could not resolve"}]}"#.into()),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        let data = client.graphql("query {}", &[]).expect("first call ok");
        assert_eq!(data.get("ok"), Some(&Value::Bool(true)));
        let error = client.graphql("query {}", &[]).unwrap_err();
        assert!(matches!(error, Error::GitHubApi(_)));
    }

    /// The shared primary budget is nearly spent: every call answers
    /// "API rate limit already exceeded" until the reset. The client waits
    /// it out (bounded) instead of failing the sync, and with a deferring
    /// caller reports the known reset as the wake time.
    #[test]
    fn a_spent_primary_budget_is_waited_out_not_failed() {
        let reset = (chrono::Utc::now() + chrono::Duration::minutes(10)).to_rfc3339();
        let first = format!(
            r#"{{"data": {{"rateLimit": {{"limit": 5000, "cost": 1, "remaining": 20, "resetAt": "{reset}"}}, "ok": true}}}}"#
        );
        let spent = || {
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "gh: API rate limit already exceeded for user ID 27492.".into(),
            })
        };
        let mut responses = vec![Ok(first.clone())];
        responses.extend((0..9).map(|_| spent()));
        responses.push(Ok(r#"{"data": {"ok": true}}"#.into()));
        let mut client =
            GhClient::with_transport(Box::new(FixtureTransport::new(responses))).without_sleeping();
        client.graphql("query {}", &[]).expect("first call");
        let data = client
            .graphql("query {}", &[])
            .expect("nine rate-limit answers in a row are waited out");
        assert_eq!(data.get("ok"), Some(&Value::Bool(true)));
        assert_eq!(client.requests_issued(), 11);

        // The known reset is the wait: a deferring caller is told to wake then.
        let mut client =
            GhClient::with_transport(Box::new(FixtureTransport::new(vec![Ok(first), spent()])))
                .without_sleeping();
        client.set_defer_waits_over(Some(Duration::from_secs(30)));
        client.graphql("query {}", &[]).expect("first call");
        match client.graphql("query {}", &[]).unwrap_err() {
            Error::RateLimited { wake_at, .. } => {
                let minutes = (wake_at - chrono::Utc::now()).num_minutes();
                assert!((9..=10).contains(&minutes), "wake in {minutes} min");
            }
            other => panic!("expected RateLimited, got {other}"),
        }
    }

    /// The same words with a healthy budget are a secondary limit: a short
    /// wait, not the hour until the reset.
    #[test]
    fn a_rate_limit_answer_with_budget_left_waits_briefly() {
        let reset = (chrono::Utc::now() + chrono::Duration::minutes(40)).to_rfc3339();
        let first = format!(
            r#"{{"data": {{"rateLimit": {{"limit": 5000, "cost": 1, "remaining": 4400, "resetAt": "{reset}"}}, "ok": true}}}}"#
        );
        let mut client = GhClient::with_transport(Box::new(FixtureTransport::new(vec![
            Ok(first),
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "gh: API rate limit already exceeded for user ID 27492.".into(),
            }),
        ])))
        .without_sleeping();
        client.set_defer_waits_over(Some(Duration::from_secs(120)));
        client.graphql("query {}", &[]).expect("first call");
        match client.graphql("query {}", &[]).unwrap_err() {
            // 60 s + jitter is under the 120 s deferral, so it was slept;
            // the fixture then has nothing left.
            Error::GitHubApi(message) => assert!(message.contains("no more fixture")),
            other => panic!("expected a short wait then a retry, got {other}"),
        }
    }

    #[test]
    fn retries_on_secondary_rate_limit_then_succeeds() {
        let transport = FixtureTransport::new(vec![
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "HTTP 403: You have exceeded a secondary rate limit".into(),
            }),
            Ok(r#"{"data": {"ok": true}}"#.into()),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        let data = client.graphql("query {}", &[]).expect("retried call ok");
        assert_eq!(data.get("ok"), Some(&Value::Bool(true)));
    }

    #[test]
    fn a_cancelled_client_sends_nothing() {
        let transport = std::sync::Arc::new(FixtureTransport::new(vec![Ok("{}".into())]));
        struct Shared(std::sync::Arc<FixtureTransport>);
        impl GhTransport for Shared {
            fn run(&self, arguments: &[String]) -> Result<String> {
                self.0.run(arguments)
            }
        }
        let mut client =
            GhClient::with_transport(Box::new(Shared(transport.clone()))).without_sleeping();
        client.set_cancellation(Some(Arc::new(AtomicBool::new(true))));
        assert!(matches!(client.rest("a"), Err(Error::Cancelled)));
        assert!(transport.calls.lock().unwrap().is_empty());
        assert_eq!(client.requests_issued(), 0);
    }

    #[test]
    fn the_inter_request_delay_is_waited_before_each_call() {
        let transport = FixtureTransport::new(vec![Ok("{}".into()), Ok("{}".into())]);
        let mut client = GhClient::with_transport(Box::new(transport))
            .with_inter_request_delay(Duration::from_millis(5));
        let started = Instant::now();
        client.rest("a").unwrap();
        client.rest("b").unwrap();
        assert!(started.elapsed() >= Duration::from_millis(10));
        assert_eq!(client.requests_issued(), 2);
    }

    #[test]
    fn cancellation_interrupts_the_search_pacing_wait() {
        // The first search sets the flag; the second must stop in its pacing
        // wait (2.1 s) without reaching the transport.
        struct CancelOnFirst {
            flag: Arc<AtomicBool>,
            calls: std::sync::Mutex<usize>,
        }
        impl GhTransport for CancelOnFirst {
            fn run(&self, _arguments: &[String]) -> Result<String> {
                *self.calls.lock().unwrap() += 1;
                self.flag.store(true, Ordering::SeqCst);
                Ok(r#"{"data": {"search": {}}}"#.into())
            }
        }
        let flag = Arc::new(AtomicBool::new(false));
        let transport = Arc::new(CancelOnFirst {
            flag: flag.clone(),
            calls: std::sync::Mutex::new(0),
        });
        struct Shared(Arc<CancelOnFirst>);
        impl GhTransport for Shared {
            fn run(&self, arguments: &[String]) -> Result<String> {
                self.0.run(arguments)
            }
        }
        let mut client = GhClient::with_transport(Box::new(Shared(transport.clone())));
        client.set_cancellation(Some(flag));
        let started = Instant::now();
        client.graphql_search_with_errors("query {}", &[]).unwrap();
        let error = client
            .graphql_search_with_errors("query {}", &[])
            .unwrap_err();
        assert!(matches!(error, Error::Cancelled), "{error}");
        assert!(started.elapsed() < SEARCH_MIN_INTERVAL);
        assert_eq!(*transport.calls.lock().unwrap(), 1);
    }

    #[test]
    fn a_search_response_without_data_reports_its_errors() {
        let transport = FixtureTransport::new(vec![
            Ok(r#"{"data": null, "errors": [{"message": "first"}, {"type": "X"}, {"message": "second"}]}"#.into()),
            Ok(r#"{"data": {"search": {"issueCount": 0}}, "errors": [{"message": "partial"}]}"#.into()),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        let error = client
            .graphql_search_with_errors("query {}", &[])
            .unwrap_err();
        match error {
            Error::GitHubApi(message) => assert_eq!(message, "response has no data: first; second"),
            other => panic!("unexpected {other}"),
        }
        let (data, errors) = client.graphql_search_with_errors("query {}", &[]).unwrap();
        assert_eq!(data["search"]["issueCount"], 0);
        assert_eq!(
            errors.len(),
            1,
            "errors beside data are returned, not raised"
        );
    }

    #[test]
    fn an_exhausted_primary_budget_is_deferred_or_waited() {
        let exhausted = r#"{"data": {"rateLimit": {"limit": 5000, "cost": 1, "remaining": 0, "resetAt": "2099-01-01T00:00:00Z"}}}"#;
        let transport = FixtureTransport::new(vec![Ok(exhausted.into()), Ok(exhausted.into())]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        client.graphql("query {}", &[]).unwrap();
        client.set_defer_waits_over(Some(Duration::from_secs(1)));
        match client.graphql("query {}", &[]).unwrap_err() {
            Error::RateLimited {
                resource, reason, ..
            } => {
                assert_eq!(resource, "graphql");
                assert!(reason.contains("primary GraphQL budget"), "{reason}");
            }
            other => panic!("unexpected {other}"),
        }
        assert_eq!(client.requests_issued(), 1, "the deferred call never ran");
        // Without deferral the (non-sleeping) client waits, then sends.
        client.set_defer_waits_over(None);
        client.graphql("query {}", &[]).unwrap();
        assert_eq!(client.requests_issued(), 2);
    }

    #[test]
    fn does_not_retry_fatal_errors() {
        let transport = FixtureTransport::new(vec![
            Err(Error::GhCommand {
                exit_code: Some(1),
                stderr: "HTTP 404: Not Found".into(),
            }),
            Ok(r#"{"data": {"ok": true}}"#.into()),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        assert!(client.graphql("query {}", &[]).is_err());
    }

    fn gh_failure(stderr: &str) -> Result<String> {
        Err(Error::GhCommand {
            exit_code: Some(1),
            stderr: stderr.into(),
        })
    }

    #[test]
    fn a_permanent_403_costs_one_attempt() {
        for stderr in [
            "HTTP 403: Resource protected by organization SAML enforcement.",
            "HTTP 403: Must have admin rights to Repository.",
            "HTTP 403: Repository access blocked",
        ] {
            let transport = FixtureTransport::new(vec![gh_failure(stderr), Ok("{}".into())]);
            let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
            assert!(client.rest("a").is_err(), "{stderr}");
            assert_eq!(client.requests_issued(), 1, "{stderr}");
        }
    }

    #[test]
    fn throttles_and_transient_network_errors_are_retried() {
        for stderr in [
            "HTTP 403: You have exceeded a secondary rate limit.",
            "HTTP 403: API rate limit exceeded for user ID 1.",
            "HTTP 403: You have triggered an abuse detection mechanism.",
            "HTTP 429: Too Many Requests",
            "HTTP 502: Bad Gateway",
            "Post \"https://api.github.com/graphql\": read: connection reset by peer",
            "dial tcp: connect: connection refused",
            "net/http: TLS handshake timeout",
        ] {
            let transport = FixtureTransport::new(vec![gh_failure(stderr), Ok("{}".into())]);
            let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
            client.rest("a").unwrap_or_else(|e| panic!("{stderr}: {e}"));
            assert_eq!(client.requests_issued(), 2, "{stderr}");
        }
        // "connection" alone is not a transient signal.
        let transport = FixtureTransport::new(vec![
            gh_failure("GraphQL: Field 'connection' doesn't exist on type 'Query'"),
            Ok("{}".into()),
        ]);
        let mut client = GhClient::with_transport(Box::new(transport)).without_sleeping();
        assert!(client.rest("a").is_err());
        assert_eq!(client.requests_issued(), 1);
    }

    #[test]
    fn string_variables_are_sent_raw_and_declared_ints_typed() {
        let query = "query($owner: String!, $name: String!, $number: Int!, $flag: Boolean) { x }";
        let arguments = GhClient::graphql_arguments(
            query,
            &[
                ("owner", "123"),
                ("name", "true"),
                ("number", "42"),
                ("flag", "false"),
                ("cursor", "@etc/passwd"),
                ("q", "null"),
            ],
        );
        let expected: Vec<String> = [
            "api",
            "graphql",
            "-f",
            &format!("query={query}"),
            "-f",
            "owner=123",
            "-f",
            "name=true",
            "-F",
            "number=42",
            "-F",
            "flag=false",
            "-f",
            "cursor=@etc/passwd",
            "-f",
            "q=null",
        ]
        .iter()
        .map(|a| a.to_string())
        .collect();
        assert_eq!(arguments, expected);
    }

    #[test]
    fn a_graphql_exit_1_with_a_body_returns_the_body() {
        let graphql = ["api".to_string(), "graphql".to_string()];
        let partial =
            r#"{"data":{"a":{"name":"githubdw"},"b":null},"errors":[{"type":"NOT_FOUND"}]}"#;
        assert_eq!(
            interpret_gh_output(&graphql, Some(1), partial, "gh: Could not resolve").unwrap(),
            partial
        );
        // A body with errors and null data is also the caller's to classify.
        let no_data = r#"{"data":null,"errors":[{"message":"bad cursor"}]}"#;
        assert_eq!(
            interpret_gh_output(&graphql, Some(1), no_data, "gh: bad cursor").unwrap(),
            no_data
        );
        // With `--include`, headers precede the body.
        let included = [
            "api".to_string(),
            "--include".to_string(),
            "graphql".to_string(),
        ];
        let with_headers = format!("HTTP/2.0 200 OK\r\nX-Foo: 1\r\n\r\n{partial}");
        assert_eq!(
            interpret_gh_output(&included, Some(1), &with_headers, "").unwrap(),
            with_headers
        );
        // Not a GraphQL body, a throttle, or a REST call: still an error.
        for (arguments, stdout, stderr) in [
            (&graphql[..], "", "HTTP 401: Bad credentials"),
            (&graphql[..], r#"{"message":"Bad credentials"}"#, "HTTP 401"),
            (
                &graphql[..],
                r#"{"errors":[{"type":"RATE_LIMITED","message":"slow"}]}"#,
                "gh: slow",
            ),
            (
                &graphql[..],
                r#"{"data":null,"errors":[{"message":"x"}]}"#,
                "HTTP 403: secondary rate limit",
            ),
            (
                &["api".to_string(), "repos/a/b".to_string()][..],
                partial,
                "HTTP 404",
            ),
        ] {
            match interpret_gh_output(arguments, Some(1), stdout, stderr) {
                Err(Error::GhCommand {
                    exit_code,
                    stderr: got,
                }) => {
                    assert_eq!((exit_code, got.as_str()), (Some(1), stderr));
                }
                other => panic!("{stdout} / {stderr}: {other:?}"),
            }
        }
    }

    /// A `gh` stand-in: a shell script at a temp path.
    #[cfg(unix)]
    fn fake_gh(body: &str, timeout: Duration) -> (tempfile::TempDir, GhCommandLine) {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gh");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let gh = GhCommandLine {
            program: path.into_os_string(),
            timeout,
        };
        (dir, gh)
    }

    #[cfg(unix)]
    #[test]
    fn real_transport_keeps_partial_data_from_an_exit_1() {
        let (_dir, gh) = fake_gh(
            r#"printf '%s' '{"data":{"a":{"name":"githubdw"},"b":null},"errors":[{"type":"NOT_FOUND"}]}'
echo 'gh: Could not resolve to a Repository' >&2
exit 1"#,
            Duration::from_secs(30),
        );
        let mut client = GhClient::with_transport(Box::new(gh)).without_sleeping();
        let (data, errors) = client
            .graphql_search_with_errors("query { a b }", &[])
            .unwrap();
        assert_eq!(data["a"]["name"], "githubdw");
        assert_eq!(errors.len(), 1);
        // The strict path still refuses any errors, without a retry.
        assert!(matches!(
            client.graphql("query { a b }", &[]),
            Err(Error::GitHubApi(_))
        ));
        assert_eq!(client.requests_issued(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn a_hung_gh_is_killed_at_the_deadline() {
        let (_dir, gh) = fake_gh("exec sleep 30", Duration::from_millis(300));
        let started = Instant::now();
        let error = gh.run(&["api".into(), "graphql".into()]).unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
        match &error {
            Error::GhCommand { exit_code, stderr } => {
                assert_eq!(*exit_code, None);
                assert!(stderr.contains("killed after 0s"), "{stderr}");
                assert!(stderr.contains(GH_DEADLINE_ENV), "{stderr}");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(!is_retryable(&error), "a hung gh is not retried");
    }

    #[cfg(unix)]
    #[test]
    fn gh_runs_without_prompts_or_debug_output() {
        let (_dir, gh) = fake_gh(
            r#"printf '%s|%s|%s' "${GH_PROMPT_DISABLED-unset}" "${GH_DEBUG-unset}" "${DEBUG-unset}""#,
            Duration::from_secs(30),
        );
        // SAFETY: no other test reads or writes GH_DEBUG or DEBUG.
        unsafe {
            std::env::set_var("GH_DEBUG", "api");
            std::env::set_var("DEBUG", "1");
        }
        let stdout = gh.run(&["version".into()]);
        unsafe {
            std::env::remove_var("GH_DEBUG");
            std::env::remove_var("DEBUG");
        }
        assert_eq!(stdout.unwrap(), "1|unset|unset");
    }
}
