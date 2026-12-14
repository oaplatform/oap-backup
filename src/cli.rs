//! The commands that talk to a running oap-backup service over its HTTP API: list, describe, status, refresh and run.

/// Returns from a command with a usage error.
macro_rules! usage {
    ($($arg:tt)*) => {
        return Err($crate::cli::Failure::Usage(format!($($arg)*)))
    };
}

mod render;
mod status;

use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::time::{Duration, Instant};

use reqwest::{Client, Method, Url};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::api::{ErrorResponse, LogResponse, RunResponse, TargetDetail, TargetList};
use crate::bail;
use crate::clock::{Time, Zone};
use crate::config::Getenv;
use crate::error::Error;
use crate::flags::{FlagError, Flags};
use crate::scheduler::TargetStatus;
use crate::textfmt::{duration_nanos, json_pretty, quote};

pub use render::{format_log_line, render_detail, render_list, short_duration};
pub use status::{InProgress, StatusReport, render_status};

// Exit codes.
pub const EXIT_OK: i32 = 0;
pub const EXIT_FAILED: i32 = 1;
pub const EXIT_USAGE: i32 = 2;

/// The environment variable with the default --server.
pub const SERVER_ENV: &str = "OAP_BACKUP_SERVER";

const DEFAULT_SERVER: &str = "http://localhost:9090";

/// Describes the commands.
pub const USAGE: &str = "\
Usage:
  oap-backup list [-o table|json]
      Backups that oap-backup detected: every pod with oap/backup-command,
      including the ones skipped because of invalid annotations.

  oap-backup describe <namespace>/<pod> [-o table|json]
      Everything about one backup: annotations, schedule, last run and the
      files on the backup storage.

  oap-backup status [--lines 15] [-o table|json]
      What oap-backup is doing now. For every backup in progress: how long
      it has been running (or that it is queued), its settings and the last
      lines of its log.

  oap-backup refresh [-o table|json]
      Rescan the pods now, instead of waiting for the next periodic scan
      (--refresh of the service), and list the result. Use it after you
      changed a pod's oap/backup-* annotations.

  oap-backup run <namespace>/<pod> [--wait] [--timeout 30m]
  oap-backup run --all [--wait] [--timeout 30m]
      Start a backup now. With --wait, print the backup's log while it
      runs, wait until it finishes and exit 1 if it failed.

Common flags:
  --server URL   address of the oap-backup service
                 (default $OAP_BACKUP_SERVER, else http://localhost:9090)

Without a command, oap-backup runs the service; see oap-backup --help.
";

/// Whether arg is a command (as opposed to a flag of the service).
pub fn is_command(arg: &str) -> bool {
    matches!(
        arg,
        "list" | "describe" | "run" | "refresh" | "status" | "help"
    )
}

/// Why a command did not succeed.
#[derive(Debug)]
enum Failure {
    Help,
    Usage(String),
    Failed(Error),
}

impl From<Error> for Failure {
    fn from(e: Error) -> Failure {
        Failure::Failed(e)
    }
}

type Result<T, E = Failure> = std::result::Result<T, E>;

/// Runs commands.
pub struct App {
    /// The default --server.
    pub server: String,
    pub stdout: Box<dyn Write + Send>,
    pub stderr: Box<dyn Write + Send>,
    pub http: Client,
    /// For the times in log lines.
    pub zone: Zone,
    /// How often `run --wait` asks for the state of the backup.
    pub poll: Duration,
    /// How long `run --wait` stays silent before it prints that the backup is still running.
    pub quiet: Duration,
}

impl App {
    pub fn new(
        getenv: Getenv,
        stdout: impl Write + Send + 'static,
        stderr: impl Write + Send + 'static,
    ) -> Result<App, Error> {
        crate::tls::provider();
        let http = Client::builder()
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|e| Error::chain(&e))?;
        let server = match getenv(SERVER_ENV) {
            server if server.is_empty() => DEFAULT_SERVER.into(),
            server => server,
        };
        Ok(App {
            server,
            stdout: Box::new(stdout),
            stderr: Box::new(stderr),
            http,
            zone: Zone::load("Local").unwrap_or(Zone::utc()),
            poll: Duration::from_secs(2),
            quiet: Duration::from_secs(30),
        })
    }

    /// Executes args (the command and its arguments) and returns the process exit code.
    pub async fn run(&mut self, args: &[String]) -> i32 {
        let Some((command, args)) = args.split_first() else {
            self.complain(USAGE);
            return EXIT_USAGE;
        };
        let result = match command.as_str() {
            "list" => self.list(command, Method::GET, "/targets", args).await,
            "refresh" => self.list(command, Method::POST, "/refresh", args).await,
            "status" => self.status(args).await,
            "describe" => self.describe(args).await,
            "run" => self.run_backups(args).await,
            "help" => Err(Failure::Help),
            _ => Err(Failure::Usage(format!(
                "unknown command {}",
                quote(command)
            ))),
        };
        match result {
            Ok(()) => EXIT_OK,
            Err(Failure::Help) => {
                self.print(USAGE);
                EXIT_OK
            }
            Err(Failure::Usage(text)) => {
                self.complain(&format!("oap-backup: {text}\n\n{USAGE}"));
                EXIT_USAGE
            }
            Err(Failure::Failed(e)) => {
                self.complain(&format!("oap-backup: {e}\n"));
                EXIT_FAILED
            }
        }
    }

    // There is nobody to tell if these fail.
    fn print(&mut self, text: &str) {
        let _ = self
            .stdout
            .write_all(text.as_bytes())
            .and_then(|()| self.stdout.flush());
    }

    fn complain(&mut self, text: &str) {
        let _ = self
            .stderr
            .write_all(text.as_bytes())
            .and_then(|()| self.stderr.flush());
    }

    /// Prints value as JSON, or the text.
    fn output(&mut self, o: &Options, value: &impl Serialize, text: impl FnOnce() -> String) {
        let text = if o.json { json_pretty(value) } else { text() };
        self.print(&text);
    }

    /// The flags that all commands have.
    fn flags(&self) -> Flags {
        let mut f = Flags::default();
        f.string("server", &self.server, "");
        f
    }

    fn flags_with_output(&self) -> Flags {
        let mut f = self.flags();
        f.string("o", "", "");
        f.string("output", "table", "");
        f
    }

    /// Implements the commands that print the targets: `list`, and `refresh`, which makes the service rescan the pods
    /// first.
    async fn list(
        &mut self,
        name: &str,
        method: Method,
        path: &str,
        args: &[String],
    ) -> Result<()> {
        let mut f = self.flags_with_output();
        if !parse(&mut f, args)?.is_empty() {
            usage!("{name} takes no arguments");
        }
        let o = Options::new(&f)?;
        let list: TargetList = self.call(&o.server, method, path).await?;
        self.output(&o, &list, || render_list(&list, Time::now()));
        Ok(())
    }

    async fn describe(&mut self, args: &[String]) -> Result<()> {
        let mut f = self.flags_with_output();
        let positional = parse(&mut f, args)?;
        let [target] = positional.as_slice() else {
            usage!("describe takes exactly one <namespace>/<pod>");
        };
        check_target(target)?;
        let o = Options::new(&f)?;
        let detail: TargetDetail = self
            .call(&o.server, Method::GET, &target_path(target))
            .await?;
        self.output(&o, &detail, || render_detail(&detail, Time::now()));
        Ok(())
    }

    async fn run_backups(&mut self, args: &[String]) -> Result<()> {
        let mut f = self.flags();
        f.bool("all", "");
        f.bool("wait", "");
        f.duration("timeout", 0, "");
        let positional = parse(&mut f, args)?;
        let (server, wait, timeout) = (
            f.get_string("server"),
            f.get_bool("wait"),
            f.get_duration("timeout"),
        );
        let target = match (f.get_bool("all"), positional.as_slice()) {
            (true, []) => "",
            (true, _) => usage!("run takes either <namespace>/<pod> or --all, not both"),
            (false, [target]) => {
                check_target(target)?;
                target
            }
            (false, _) => usage!("run takes exactly one <namespace>/<pod>, or --all"),
        };
        if timeout < 0 {
            usage!("--timeout must not be negative");
        }

        // The runs that finished before this one, to tell them from its result.
        let mut before = HashMap::new();
        if wait {
            let list: TargetList = self.call(&server, Method::GET, "/targets").await?;
            before.extend(
                list.targets
                    .iter()
                    .filter_map(|t| Some((t.target.key(), t.last_run.as_ref()?.seq))),
            );
        }
        let path = format!("/run?target={}", escape(target));
        let response: RunResponse = self.call(&server, Method::POST, &path).await?;
        if response.started.is_empty() {
            self.print(
                "No backup started: nothing is scheduled, or every backup is already running.\n",
            );
            return Ok(());
        }
        for key in &response.started {
            self.print(&format!("started backup of {key}\n"));
        }
        if !wait {
            self.print(
                "The backup runs in the background. Add --wait to follow its log and get its result,\n\
                 or check it with: oap-backup status\n",
            );
            return Ok(());
        }
        let run = Run {
            prefix: response.started.len() > 1,
            pending: response.started.into_iter().collect(),
            before,
            cursors: response.log_after.into_iter().collect(),
            failed: 0,
        };
        self.wait(&server, run, timeout).await
    }

    /// Polls until every started backup has finished. Meanwhile it prints the log lines the service records for them,
    /// then each result. It returns an error if any backup failed. timeout is in nanoseconds, 0 for none.
    async fn wait(&mut self, server: &str, mut run: Run, timeout: i64) -> Result<()> {
        let all = run.pending.len();
        let start = Instant::now();
        let mut last_output = start;
        loop {
            let list: TargetList = self.call(server, Method::GET, "/targets").await?;
            let targets: HashMap<String, TargetStatus> = list
                .targets
                .into_iter()
                .map(|t| (t.target.key(), t))
                .collect();
            for key in run.pending.clone() {
                // The log is read after the status: when the status says "finished", the log already has the run's
                // last line.
                if self.print_log(server, &key, &mut run).await {
                    last_output = Instant::now();
                }
                let (result, ok) = match targets.get(&key) {
                    Some(t) if t.running => continue,
                    None => ("no longer scheduled, result unknown".into(), false),
                    Some(t) => match &t.last_run {
                        Some(last) if run.before.get(&key) != Some(&last.seq) => {
                            render::result(last)
                        }
                        _ => ("did not run (oap-backup is shutting down?)".into(), false),
                    },
                };
                self.print(&format!("{key}: {result}\n"));
                run.failed += usize::from(!ok);
                run.pending.remove(&key);
            }
            if run.pending.is_empty() {
                break;
            }
            let pending = run.pending.iter().cloned().collect::<Vec<_>>().join(", ");
            if timeout > 0 && start.elapsed() >= Duration::from_nanos(timeout as u64) {
                bail!(
                    "timed out after {}; still running: {pending}",
                    duration_nanos(timeout)
                );
            }
            // A sign of life while the backup command produces no log lines.
            if last_output.elapsed() >= self.quiet {
                self.print(&format!(
                    "... still running after {}: {pending}\n",
                    short_duration(start.elapsed())
                ));
                last_output = Instant::now();
            }
            tokio::time::sleep(self.poll).await;
        }
        if run.failed > 0 {
            bail!("{} of {all} backups did not succeed", run.failed);
        }
        Ok(())
    }

    /// Prints the lines the service recorded for target since its cursor, advances the cursor, and returns whether it
    /// printed anything. Failing to read the log does not fail the wait.
    async fn print_log(&mut self, server: &str, target: &str, run: &mut Run) -> bool {
        let cursor = run.cursors.entry(target.into()).or_default();
        let path = format!("{}/log?after={cursor}", target_path(target));
        let Ok(log) = self.call::<LogResponse>(server, Method::GET, &path).await else {
            return false;
        };
        *cursor = log.next;
        let prefix = if run.prefix {
            format!("[{target}] ")
        } else {
            String::new()
        };
        for line in &log.lines {
            self.print(&format!(
                "{prefix}  {}\n",
                format_log_line(line, &self.zone)
            ));
        }
        !log.lines.is_empty()
    }

    /// Sends a request to the service and decodes a successful JSON response. Any other response becomes an error with
    /// the server's message.
    async fn call<T: DeserializeOwned>(
        &self,
        server: &str,
        method: Method,
        path: &str,
    ) -> Result<T> {
        let mut base = server.trim_end_matches('/').to_string();
        if !base.contains("://") {
            base = format!("http://{base}");
        }
        let url = match Url::parse(&format!("{base}{path}")) {
            Ok(url) => url,
            Err(e) => usage!("--server {}: {e}", quote(server)),
        };
        let failed = |e: reqwest::Error, what: &str| {
            Error::chain(&e.without_url()).context(format!("{what} {base}"))
        };
        let response = self.http.request(method.clone(), url).send().await;
        let response = response.map_err(|e| failed(e, "cannot reach oap-backup at"))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(|e| failed(e, "reading response from"))?;
        if !status.is_success() {
            let error = match serde_json::from_slice::<ErrorResponse>(&body) {
                Ok(e) if !e.error.is_empty() => e.error,
                _ => format!("{method} {base}{path}: {status}"),
            };
            return Err(Error::new(error).into());
        }
        serde_json::from_slice(&body).map_err(|e| {
            Error::new(format!(
                "unexpected response from {base}{path} (is it an oap-backup service?): {e}"
            ))
            .into()
        })
    }
}

/// The backups that `run --wait` waits for.
struct Run {
    pending: BTreeSet<String>,
    /// Whether log lines start with the target.
    prefix: bool,
    /// The last run of every target before this one.
    before: HashMap<String, u64>,
    /// Where the log of every target goes on.
    cursors: HashMap<String, u64>,
    failed: usize,
}

/// The flags of the commands that print something.
struct Options {
    server: String,
    json: bool,
}

impl Options {
    fn new(f: &Flags) -> Result<Options> {
        let output = match f.get_string("o") {
            o if o.is_empty() => f.get_string("output"),
            o => o,
        };
        if output != "table" && output != "json" {
            usage!("-o {}: must be table or json", quote(&output));
        }
        Ok(Options {
            server: f.get_string("server"),
            json: output == "json",
        })
    }
}

/// Parses flags that may come before, between or after the positional arguments, and returns the positional ones.
fn parse(flags: &mut Flags, mut args: &[String]) -> Result<Vec<String>> {
    let mut positional = Vec::new();
    loop {
        let rest = flags.parse(args).map_err(|e| match e {
            FlagError::Help => Failure::Help,
            FlagError::Invalid(text) => Failure::Usage(text),
        })?;
        let Some((arg, rest)) = rest.split_first() else {
            return Ok(positional);
        };
        positional.push(arg.clone());
        args = rest;
    }
}

fn check_target(arg: &str) -> Result<()> {
    match arg.split_once('/') {
        Some((namespace, pod))
            if !namespace.is_empty() && !pod.is_empty() && !pod.contains('/') =>
        {
            Ok(())
        }
        _ => usage!("target {}: must be <namespace>/<pod>", quote(arg)),
    }
}

/// The path of a target in the API.
fn target_path(target: &str) -> String {
    let (namespace, pod) = target.split_once('/').unwrap_or((target, ""));
    format!("/targets/{}/{}", escape(namespace), escape(pod))
}

/// Escapes text for any part of a URL.
fn escape(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
