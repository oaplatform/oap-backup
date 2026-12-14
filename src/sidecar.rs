//! The upload container of a backup pod: the hidden commands `oap-backup upload` and, for partitioned backups,
//! `oap-backup upload-parts`. It reads the output of the backup command, which runs in another container of the pod,
//! from a named pipe and stores it. The service ([`crate::k8s::Sidecars`]) creates the pod and learns the outcome from
//! this container's log and termination message.
//!
//! The service and the upload container can be of different versions for a while, so the command line, the events and
//! the results must stay compatible.

mod output;
mod parts;

use std::io::Write;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::annotations::Codec;
use crate::config::{self, Getenv, storage_flags, storage_from_flags};
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::flags::{FlagError, Flags};
use crate::pipeline::{self, File};
use crate::storage::{self, Progress, Storage, Stored};
use crate::textfmt::json;

pub use output::Output;
pub use parts::{
    NEXT_PIPE, PartsJob, PartsResult, Script, StartCommand, StoredPart, parse_parts_args,
    parts_args, parts_loop,
};

/// Stores the output of one backup command.
pub const COMMAND: &str = "upload";
/// Has the other container list the parts and back up every changed one; see [`parts_loop`].
pub const PARTS_COMMAND: &str = "upload-parts";

/// Whether name is a subcommand for [`main`].
pub fn is_command(name: &str) -> bool {
    matches!(name, COMMAND | PARTS_COMMAND)
}

/// Where the volume shared by the containers is mounted.
pub const DIR: &str = "/oap-backup-pipe";
/// The named pipe that carries the backup command's stdout.
pub const DUMP_PIPE: &str = "dump";
/// Receives the backup command's exit code and a newline after the command has ended. It exists, empty, from the start.
pub const EXIT_FILE: &str = "exit";

/// The limit of Kubernetes for a termination message.
pub const MAX_MESSAGE: usize = 4096;
/// Limits an error text in it, and in the log.
const MAX_ERROR_LEN: usize = 2000;

fn is_zero<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

/// The outcome of an upload: the container's termination message, as JSON.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UploadResult {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub location: String,
    pub size_bytes: i64,
    /// Is empty if the file was stored.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}

/// A line of the container's log, as JSON. The log is informational: what counts is the termination message.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Event {
    /// How much of the current file has been sent to the storage so far.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uploaded_bytes: Option<i64>,

    /// One of the EVENT_* constants, or empty for `uploaded_bytes`.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub event: String,
    /// The part id, except for [`EVENT_LISTED`].
    #[serde(skip_serializing_if = "String::is_empty")]
    pub part: String,
    /// The name of the part's backup file.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub file: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub location: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub size_bytes: i64,
    /// The timestamp of the newest backup of a part that no longer exists.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub last_backup: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
    // Numbers of parts, for EVENT_LISTED.
    #[serde(skip_serializing_if = "is_zero")]
    pub changed: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub unchanged: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub gone: usize,
}

// Events of a partitioned backup.
pub const EVENT_GONE: &str = "part_gone";
pub const EVENT_LISTED: &str = "parts_listed";
pub const EVENT_PART_START: &str = "part_start";
pub const EVENT_PART_DONE: &str = "part_done";
pub const EVENT_PART_FAILED: &str = "part_failed";

/// The value of --codec; it is empty without compression.
fn codec_arg(codec: Codec) -> String {
    match codec {
        Codec::None => "--codec=".into(),
        _ => format!("--codec={codec}"),
    }
}

fn parse_codec(name: &str) -> Result<Codec> {
    match name {
        "" => Ok(Codec::None),
        _ => Codec::parse(name)
            .ok_or_else(|| Error::new(format!("unsupported compression {name:?}"))),
    }
}

fn parse_flags(f: &mut Flags, args: &[String]) -> Result<()> {
    f.parse(args)
        .map(|_| ())
        .map_err(|e: FlagError| Error::new(e.to_string()))
}

/// The command line of the upload of file to storage.
pub fn args(storage: &config::Storage, file: &File) -> Vec<String> {
    let mut args = vec![COMMAND.to_string()];
    args.extend(storage.args());
    args.extend([
        format!("--dir={}", file.dir),
        format!("--name={}", file.name),
        codec_arg(file.codec),
        format!("--level={}", file.level),
    ]);
    args
}

/// The inverse of [`args`] (args without the command). The credentials come from getenv.
pub fn parse_args(args: &[String], getenv: Getenv) -> Result<(config::Storage, File)> {
    let mut f = Flags::default();
    storage_flags(&mut f);
    for name in ["dir", "name", "codec"] {
        f.string(name, "", "");
    }
    f.int("level", 0, "");
    parse_flags(&mut f, args)?;
    let file = File {
        dir: f.get_string("dir"),
        name: f.get_string("name"),
        codec: parse_codec(&f.get_string("codec"))?,
        level: f.get_int("level") as i32,
    };
    if file.dir.is_empty() || file.name.is_empty() {
        return Err(Error::new("--dir and --name are required"));
    }
    Ok((storage_from_flags(&f, getenv).map_err(Error::new)?, file))
}

/// Runs the subcommand `args[0]` with the remaining args until ctx ends and returns the exit code.
pub async fn main(ctx: &Ctx, args: &[String], getenv: Getenv<'_>) -> i32 {
    let u = Uploader::new(DIR, std::io::stdout());
    let (message, error) = if args[0] == PARTS_COMMAND {
        let (result, error) = u.run_parts(ctx, &args[1..], getenv).await;
        (
            termination_message(error.as_ref(), |error| PartsResult {
                error,
                ..result.clone()
            }),
            error,
        )
    } else {
        let (result, error) = match u.run(ctx, &args[1..], getenv).await {
            Ok(stored) => (
                UploadResult {
                    location: stored.location,
                    size_bytes: stored.size,
                    ..Default::default()
                },
                None,
            ),
            Err(e) => (UploadResult::default(), Some(e)),
        };
        (
            termination_message(error.as_ref(), |error| UploadResult {
                error,
                ..result.clone()
            }),
            error,
        )
    };
    if let Some(error) = &error {
        eprintln!("upload failed: {error}");
    }
    if let Err(e) = std::fs::write("/dev/termination-log", message) {
        eprintln!("cannot write the termination message: open /dev/termination-log: {e}");
        return 1;
    }
    i32::from(error.is_some())
}

/// The result that has the text of error, cut so that Kubernetes keeps the whole message: JSON escapes can make the
/// text a lot longer.
pub fn termination_message<T: Serialize>(
    error: Option<&Error>,
    result: impl Fn(String) -> T,
) -> String {
    let text = error.map(Error::to_string).unwrap_or_default();
    let mut limit = MAX_ERROR_LEN;
    loop {
        let message = json(&result(truncate(&text, limit)));
        if message.len() <= MAX_MESSAGE || limit < 100 {
            return message;
        }
        limit /= 2;
    }
}

fn truncate(s: &str, limit: usize) -> String {
    if s.len() <= limit {
        return s.into();
    }
    format!("{}...", &s[..s.floor_char_boundary(limit)])
}

/// Stores the output of the commands of the other container.
pub struct Uploader {
    /// The volume shared by the containers.
    pub dir: String,
    /// The container's log.
    pub stdout: Arc<Mutex<dyn Write + Send>>,
    /// Replaces the configured storage (tests).
    pub store: Option<Arc<dyn Storage>>,
    /// Replaces the other container of a partitioned backup (tests).
    pub start: Option<Box<StartCommand>>,
    /// How often an exit file is checked.
    pub poll: Duration,
    /// How long after the end of the output the exit code may take to appear.
    pub exit_timeout: Duration,
    /// How often the progress is logged.
    pub report: Duration,
}

impl Uploader {
    pub fn new(dir: &str, stdout: impl Write + Send + 'static) -> Uploader {
        Uploader {
            dir: dir.into(),
            stdout: Arc::new(Mutex::new(stdout)),
            store: None,
            start: None,
            poll: Duration::from_millis(200),
            exit_timeout: Duration::from_secs(30),
            report: Duration::from_secs(2),
        }
    }

    pub async fn run(&self, ctx: &Ctx, args: &[String], getenv: Getenv<'_>) -> Result<Stored> {
        let (storage, file) = parse_args(args, getenv)?;
        let store = self.storage(&storage);
        let path = |name| format!("{}/{name}", self.dir);
        let mut dump = self.output("backup command", path(DUMP_PIPE), path(EXIT_FILE));
        self.upload(ctx, &*store, &file, &mut dump).await
    }

    fn storage(&self, cfg: &config::Storage) -> Arc<dyn Storage> {
        self.store.clone().unwrap_or_else(|| storage::new(cfg))
    }

    /// The output of a command that is about to run.
    pub fn output(&self, what: &'static str, pipe: String, exit: String) -> Output {
        Output::new(what, pipe, exit, self.poll, self.exit_timeout)
    }

    /// Stores the output of dump as file and logs the progress.
    async fn upload(
        &self,
        ctx: &Ctx,
        store: &dyn Storage,
        file: &File,
        dump: &mut Output,
    ) -> Result<Stored> {
        let sent = Arc::new(AtomicI64::new(0));
        let counter = sent.clone();
        let progress: Progress = Arc::new(move |n| {
            counter.fetch_add(n, Ordering::Relaxed);
        });
        let stored = pipeline::store(ctx, store, file, &progress, async |ctx, out| {
            dump.read(ctx, out).await
        });
        tokio::select! {
            stored = stored => stored,
            never = self.report_progress(&sent) => match never {},
        }
    }

    /// Writes event as a line of the container's log.
    fn log(&self, event: &Event) {
        let line = json(event) + "\n";
        let mut out = self.stdout.lock().unwrap_or_else(PoisonError::into_inner);
        // The log only informs, so the upload goes on without it.
        let _ = out.write_all(line.as_bytes()).and_then(|()| out.flush());
    }

    /// Logs how much has been sent whenever that has changed, forever.
    pub async fn report_progress(&self, sent: &AtomicI64) -> std::convert::Infallible {
        let mut last = -1;
        loop {
            tokio::time::sleep(self.report).await;
            let n = sent.load(Ordering::Relaxed);
            if n != last {
                last = n;
                self.log(&Event {
                    uploaded_bytes: Some(n),
                    ..Default::default()
                });
            }
        }
    }
}
