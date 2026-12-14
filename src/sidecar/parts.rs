use std::collections::HashSet;
use std::io::Write;
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::{
    EVENT_GONE, EVENT_LISTED, EVENT_PART_DONE, EVENT_PART_FAILED, EVENT_PART_START, Event,
    MAX_ERROR_LEN, Output, PARTS_COMMAND, Uploader, codec_arg, parse_codec, parse_flags, truncate,
};
use crate::annotations::{Codec, FILE_PREFIX, PART_PLACEHOLDER, Part, for_part, parse_part_list};
use crate::bail;
use crate::config::{self, Getenv, storage_flags, storage_from_flags};
use crate::ctx::Ctx;
use crate::error::{Error, Kind, Result};
use crate::flags::Flags;
use crate::pipeline::{File, Sink};
use crate::storage::{Storage, Stored};
use crate::textfmt::duration;

// Layout of the shared volume in the pod of a partitioned backup. The upload container has the other one run commands,
// one after another. Every run has files of its own, so that a run that was given up cannot get in the way of the next
// one: `command.<n>` is the shell script to run, `dump.<n>` the named pipe for its stdout, and `exit.<n>` the file for
// its exit code.

/// The named pipe with the numbers of the runs, one per line. Its end means that there is nothing left to do.
pub const NEXT_PIPE: &str = "next";

/// The shell script of the container that runs the commands. A command that fails does not end it.
pub fn parts_loop(dir: &str) -> String {
    format!(
        r#"dir={dir}
exec 3<"$dir/next" || exit 1
while read -r n <&3; do
  sh "$dir/command.$n" </dev/null >"$dir/dump.$n" 3<&-
  echo "$?" >"$dir/exit.$n"
done"#
    )
}

/// Caps the output of the parts command.
const MAX_PARTS_OUTPUT: usize = 4 << 20;

/// A shell script: the text itself, or a file with it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Script {
    pub text: String,
    pub file: String,
}

impl Script {
    /// Returns the text. Errors must not contain it: it may be a secret.
    fn read(&self, what: &str) -> Result<String> {
        if self.file.is_empty() {
            return Ok(self.text.clone());
        }
        let text = std::fs::read_to_string(&self.file).map_err(|e| {
            Error::new(format!(
                "reading the script of the {what}: {}: {e}",
                self.file
            ))
        })?;
        if text.trim().is_empty() {
            bail!("the script of the {what} is empty");
        }
        Ok(text)
    }
}

/// A part that the storage has a folder for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub struct StoredPart {
    pub id: String,
    /// The timestamp (YYYYMMDDHHMMSS) of its newest backup, or empty if it has none.
    pub mt: String,
}

/// A partitioned backup.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartsJob {
    /// The folder with the part folders.
    pub dir: String,
    /// Together with codec and level describes the files; see [`crate::annotations::Target`] and [`File`].
    pub suffix: String,
    pub codec: Codec,
    pub level: i32,
    /// Limits listing the parts, and every part.
    pub timeout: Duration,
    /// Lists the parts.
    pub parts_command: Script,
    /// Backs up the part whose id replaces [`PART_PLACEHOLDER`].
    pub command: Script,
    /// Tells which parts no longer exist.
    pub stored: Vec<StoredPart>,
}

/// The outcome of a partitioned backup: the container's termination message, as JSON.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PartsResult {
    /// Is set if the parts command succeeded. Otherwise there are no numbers.
    pub listed: bool,
    // Parts by state; the first two are those the parts command printed.
    pub changed: usize,
    pub unchanged: usize,
    pub gone: usize,
    /// Together with `failed` counts the backups of changed parts.
    pub uploaded: usize,
    pub failed: usize,
    /// The total size of the uploaded ones.
    pub size_bytes: i64,
    /// Is empty if every changed part was stored.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}

/// The command line for job with the given storage.
pub fn parts_args(storage: &config::Storage, job: &PartsJob) -> Vec<String> {
    let mut args = vec![PARTS_COMMAND.to_string()];
    args.extend(storage.args());
    args.extend([
        format!("--dir={}", job.dir),
        format!("--suffix={}", job.suffix),
        codec_arg(job.codec),
        format!("--level={}", job.level),
        format!("--timeout={}", duration(job.timeout)),
        format!("--parts_command={}", job.parts_command.text),
        format!("--parts_script={}", job.parts_command.file),
        format!("--command={}", job.command.text),
        format!("--script={}", job.command.file),
    ]);
    args.extend(
        job.stored
            .iter()
            .map(|p| format!("--stored={}={}", p.id, p.mt)),
    );
    args
}

/// The inverse of [`parts_args`] (args without the command).
pub fn parse_parts_args(args: &[String], getenv: Getenv) -> Result<(config::Storage, PartsJob)> {
    let mut f = Flags::default();
    storage_flags(&mut f);
    for name in [
        "dir",
        "suffix",
        "codec",
        "parts_command",
        "parts_script",
        "command",
        "script",
    ] {
        f.string(name, "", "");
    }
    f.int("level", 0, "");
    f.duration("timeout", 0, "");
    f.list("stored", "");
    parse_flags(&mut f, args)?;
    let stored = f
        .get_list("stored")
        .into_iter()
        .map(|s| match s.split_once('=') {
            Some((id, mt)) => StoredPart {
                id: id.into(),
                mt: mt.into(),
            },
            None => StoredPart {
                id: s,
                mt: String::new(),
            },
        });
    let job = PartsJob {
        dir: f.get_string("dir"),
        suffix: f.get_string("suffix"),
        codec: parse_codec(&f.get_string("codec"))?,
        level: f.get_int("level") as i32,
        timeout: Duration::from_nanos(f.get_duration("timeout").try_into().unwrap_or(0)),
        parts_command: Script {
            text: f.get_string("parts_command"),
            file: f.get_string("parts_script"),
        },
        command: Script {
            text: f.get_string("command"),
            file: f.get_string("script"),
        },
        stored: stored.collect(),
    };
    if job.dir.is_empty() || job.suffix.is_empty() || job.timeout.is_zero() {
        bail!("--dir, --suffix and --timeout are required");
    }
    Ok((storage_from_flags(&f, getenv).map_err(Error::new)?, job))
}

/// Starts a script in the other container and returns its output. The second argument names the script in errors.
pub type StartCommand = dyn Fn(&str, &'static str) -> Result<Output>;

impl Uploader {
    /// Lists the parts and backs up every changed one into its folder, one after another. A part that fails does not
    /// stop the others. The result is also valid with an error.
    pub async fn run_parts(
        &self,
        ctx: &Ctx,
        args: &[String],
        getenv: Getenv<'_>,
    ) -> (PartsResult, Option<Error>) {
        let mut result = PartsResult::default();
        let error = self
            .try_run_parts(ctx, args, getenv, &mut result)
            .await
            .err();
        (result, error)
    }

    async fn try_run_parts(
        &self,
        ctx: &Ctx,
        args: &[String],
        getenv: Getenv<'_>,
        result: &mut PartsResult,
    ) -> Result<()> {
        let (storage, job) = parse_parts_args(args, getenv)?;
        let store = self.storage(&storage);
        let parts_command = job.parts_command.read("parts command")?;
        let command = job.command.read("backup command")?;
        if !command.contains(PART_PLACEHOLDER) {
            bail!(
                "the backup command must contain {PART_PLACEHOLDER}: without it every part would get the same backup"
            );
        }
        let mut commands = match &self.start {
            Some(start) => Commands::Replaced(start),
            None => Commands::Runs(Runs::open(self)?),
        };

        let parts = self
            .list_parts(ctx, &mut commands, &parts_command, job.timeout)
            .await?;
        let listed: HashSet<&str> = parts.iter().map(|p| p.id.as_str()).collect();
        for p in job
            .stored
            .iter()
            .filter(|p| !listed.contains(p.id.as_str()))
        {
            result.gone += 1;
            self.log(&Event {
                event: EVENT_GONE.into(),
                part: p.id.clone(),
                last_backup: p.mt.clone(),
                ..Default::default()
            });
        }
        let changed: Vec<&Part> = parts.iter().filter(|p| p.changed.is_some()).collect();
        (result.listed, result.changed, result.unchanged) =
            (true, changed.len(), parts.len() - changed.len());
        self.log(&Event {
            event: EVENT_LISTED.into(),
            changed: result.changed,
            unchanged: result.unchanged,
            gone: result.gone,
            ..Default::default()
        });

        let mut errors = Vec::new();
        for (i, part) in changed.iter().enumerate() {
            if let Some(e) = ctx.err() {
                errors.push(e);
                break;
            }
            match self
                .backup_part(ctx, &*store, &mut commands, &job, &command, part)
                .await
            {
                Ok(size) => {
                    result.uploaded += 1;
                    result.size_bytes += size;
                }
                Err(PartError { error, blocked }) => {
                    result.failed += 1;
                    errors.push(error.context(format!("part {}", part.id)));
                    if blocked {
                        let left = changed.len() - i - 1;
                        if left > 0 {
                            errors.push(Error::new(format!(
                                "gave up, {left} more changed parts were not backed up"
                            )));
                        }
                        break;
                    }
                }
            }
        }
        Error::join(errors).map_or(Ok(()), Err)
    }

    async fn list_parts(
        &self,
        ctx: &Ctx,
        commands: &mut Commands<'_>,
        parts_command: &str,
        timeout: Duration,
    ) -> Result<Vec<Part>> {
        let ctx = ctx.with_timeout(timeout);
        let mut out = commands.start(parts_command, "parts command")?;
        let mut list = Capped::default();
        out.read(&ctx, &mut list)
            .await
            .map_err(|e| timed_out(&ctx, timeout, "parts command", e))?;
        parse_part_list(&String::from_utf8_lossy(&list.0))
            .map_err(|e| e.context("parts command output"))
    }

    /// Backs up one part and returns the size of its file.
    async fn backup_part(
        &self,
        ctx: &Ctx,
        store: &dyn Storage,
        commands: &mut Commands<'_>,
        job: &PartsJob,
        command: &str,
        part: &Part,
    ) -> Result<i64, PartError> {
        let timestamp = part.changed.map(|t| t.compact()).unwrap_or_default();
        let file = File {
            dir: format!("{}/{}", job.dir, part.id),
            name: format!("{FILE_PREFIX}{timestamp}{}", job.suffix),
            codec: job.codec,
            level: job.level,
        };
        let event = |event: &str| Event {
            event: event.into(),
            part: part.id.clone(),
            file: file.name.clone(),
            ..Default::default()
        };
        self.log(&event(EVENT_PART_START));
        let stored = self
            .store_part(
                ctx,
                store,
                commands,
                job.timeout,
                &for_part(command, &part.id),
                &file,
            )
            .await;
        match stored {
            Ok(Stored { location, size }) => {
                self.log(&Event {
                    location,
                    size_bytes: size,
                    ..event(EVENT_PART_DONE)
                });
                Ok(size)
            }
            Err(e) => {
                let error = truncate(&e.error.to_string(), MAX_ERROR_LEN);
                self.log(&Event {
                    error,
                    ..event(EVENT_PART_FAILED)
                });
                Err(e)
            }
        }
    }

    async fn store_part(
        &self,
        ctx: &Ctx,
        store: &dyn Storage,
        commands: &mut Commands<'_>,
        timeout: Duration,
        command: &str,
        file: &File,
    ) -> Result<Stored, PartError> {
        let part_ctx = ctx.with_timeout(timeout);
        let blocked = |error| PartError {
            error,
            blocked: true,
        };
        let mut out = commands.start(command, "backup command").map_err(blocked)?;
        let error = match self.upload(&part_ctx, store, file, &mut out).await {
            Ok(stored) => return Ok(stored),
            Err(e) => timed_out(&part_ctx, timeout, "backup", e),
        };
        if out.no_exit_code() {
            return Err(blocked(error));
        }
        // The upload may have failed while the command was running.
        match out.finish(ctx, &part_ctx).await {
            Ok(()) => Err(PartError {
                error,
                blocked: false,
            }),
            Err(stuck) => Err(blocked(Error::join([error, stuck]).expect("two errors"))),
        }
    }
}

struct PartError {
    error: Error,
    /// The other container is not ready for the next part.
    blocked: bool,
}

/// Explains error if ctx has reached its timeout.
fn timed_out(ctx: &Ctx, timeout: Duration, what: &str, error: Error) -> Error {
    match ctx.err() {
        Some(e) if e.kind() == Kind::DeadlineExceeded => error.context(format!(
            "{what} did not finish within {}",
            duration(timeout)
        )),
        _ => error,
    }
}

enum Commands<'a> {
    Runs(Runs<'a>),
    Replaced(&'a StartCommand),
}

impl Commands<'_> {
    fn start(&mut self, script: &str, what: &'static str) -> Result<Output> {
        match self {
            Commands::Runs(runs) => runs.start(script, what),
            Commands::Replaced(start) => start(script, what),
        }
    }
}

/// Has the other container run commands; see [`parts_loop`]. Dropping it ends the loop there.
struct Runs<'a> {
    uploader: &'a Uploader,
    next: std::fs::File,
    n: usize,
}

impl<'a> Runs<'a> {
    fn open(uploader: &'a Uploader) -> Result<Runs<'a>> {
        // Open for reading too: so it neither waits for the other container nor fails if that has not opened the pipe
        // yet.
        let path = format!("{}/{NEXT_PIPE}", uploader.dir);
        let next = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path);
        Ok(Runs {
            uploader,
            next: next.map_err(|e| Error::new(format!("{path}: {e}")))?,
            n: 0,
        })
    }

    /// Starts script after the previous run has ended.
    fn start(&mut self, script: &str, what: &'static str) -> Result<Output> {
        self.remove();
        self.n += 1;
        let [command, dump, exit] = self.paths();
        let failed = |e: std::io::Error| Error::chain(&e).context(format!("starting the {what}"));
        // The other container may run as any user.
        create(&command, script, 0o644).map_err(failed)?;
        create(&exit, "", 0o666).map_err(failed)?;
        make_pipe(&dump)
            .map_err(|e| Error::chain(&e).context(format!("creating the pipe {dump}")))?;
        let out = self.uploader.output(what, dump, exit);
        self.next
            .write_all(format!("{}\n", self.n).as_bytes())
            .map_err(failed)?;
        Ok(out)
    }

    /// The files of the current run: command, dump and exit.
    fn paths(&self) -> [String; 3] {
        ["command", "dump", "exit"].map(|name| format!("{}/{name}.{}", self.uploader.dir, self.n))
    }

    /// Deletes the files of the current run, which has ended.
    fn remove(&self) {
        for path in self.paths() {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl Drop for Runs<'_> {
    fn drop(&mut self) {
        self.remove();
    }
}

#[cfg(unix)]
fn set_mode(path: &str, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

#[cfg(unix)]
fn create(path: &str, text: &str, mode: u32) -> std::io::Result<()> {
    std::fs::write(path, text)?;
    set_mode(path, mode) // regardless of the umask
}

#[cfg(unix)]
fn make_pipe(path: &str) -> std::io::Result<()> {
    nix::unistd::mkfifo(path, nix::sys::stat::Mode::from_bits_truncate(0o666))?;
    set_mode(path, 0o666)
}

// The binary also has to build on the machine of a developer; the upload container always runs on Linux.
#[cfg(not(unix))]
fn create(_: &str, _: &str, _: u32) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

#[cfg(not(unix))]
fn make_pipe(_: &str) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

/// Keeps the output of the parts command, which must not be longer than [`MAX_PARTS_OUTPUT`].
#[derive(Default)]
struct Capped(Vec<u8>);

impl Sink for Capped {
    async fn write(&mut self, data: Bytes) -> Result<()> {
        if self.0.len() + data.len() > MAX_PARTS_OUTPUT {
            bail!("output is larger than {MAX_PARTS_OUTPUT} bytes");
        }
        self.0.extend_from_slice(&data);
        Ok(())
    }
}
