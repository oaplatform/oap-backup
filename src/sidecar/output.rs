use std::io::{self, Read};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::bail;
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::pipeline::Sink;
use crate::textfmt::{parse_int, quote};

/// What one run of a command in the other container leaves: its stdout in a named pipe, and its exit code in a file
/// once it has ended.
pub struct Output {
    /// Names the command in errors.
    what: &'static str,
    /// The path of the file. It exists, empty, from the start; the exit code is complete with the newline after it.
    exit: String,
    /// How often the file is checked.
    poll: Duration,
    /// How long after the end of the output the exit code may take to appear.
    exit_timeout: Duration,
    /// What a thread reads from the pipe, after an empty chunk that says that the pipe is open. None once the pipe is
    /// released.
    data: Option<mpsc::Receiver<io::Result<Bytes>>>,
    no_exit_code: bool,
}

/// Opening blocks until the command's shell opens the pipe too, and reading until there is output, so this needs a
/// thread. It ends with the output, or at the next chunk after the receiver is gone.
fn read_pipe(path: &str, data: &mpsc::Sender<io::Result<Bytes>>) -> io::Result<()> {
    let mut pipe = std::fs::File::open(path)?;
    let mut chunk = Vec::new();
    while data.blocking_send(Ok(Bytes::from(chunk))).is_ok() {
        chunk = vec![0; 64 << 10];
        let n = loop {
            match pipe.read(&mut chunk) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                result => break result?,
            }
        };
        if n == 0 {
            break;
        }
        chunk.truncate(n);
    }
    Ok(())
}

impl Output {
    pub(super) fn new(
        what: &'static str,
        pipe: String,
        exit: String,
        poll: Duration,
        exit_timeout: Duration,
    ) -> Output {
        let (tx, rx) = mpsc::channel(1);
        std::thread::spawn(move || {
            if let Err(e) = read_pipe(&pipe, &tx) {
                let _ = tx.blocking_send(Err(e));
            }
        });
        Output {
            what,
            exit,
            poll,
            exit_timeout,
            data: Some(rx),
            no_exit_code: false,
        }
    }

    /// Closes the pipe, at the latest when the command opens it or writes to it. A command that goes on writing gets
    /// SIGPIPE.
    fn release(&mut self) {
        self.data = None;
    }

    /// The output has ended, but nobody knows whether the command has.
    pub(super) fn no_exit_code(&self) -> bool {
        self.no_exit_code
    }

    /// Copies the command's output to out. It returns Ok only if the command has exited with 0: the end of the pipe
    /// alone also comes when the command is killed.
    pub async fn read(&mut self, ctx: &Ctx, out: &mut impl Sink) -> Result<()> {
        self.open(ctx).await?;
        while let Some(chunk) = ctx.run(self.next()).await? {
            let chunk = chunk.map_err(|e| {
                Error::chain(&e).context(format!("reading the output of the {}", self.what))
            })?;
            ctx.run(out.write(chunk)).await??;
        }
        let deadline = Instant::now() + self.exit_timeout;
        loop {
            match self.exit_code()? {
                Some(0) => return Ok(()),
                Some(code) => return Err(self.exit_error(code)),
                None if Instant::now() > deadline => {
                    self.no_exit_code = true;
                    bail!(
                        "the output of the {} ended, but the command did not report its exit code (was its container \
                         killed?)",
                        self.what
                    );
                }
                None => ctx.sleep(self.poll).await?,
            }
        }
    }

    async fn next(&mut self) -> Option<io::Result<Bytes>> {
        self.data.as_mut()?.recv().await
    }

    /// Waits until the pipe is open. If the command's shell cannot open it, the shell only reports an exit code.
    async fn open(&mut self, ctx: &Ctx) -> Result<()> {
        loop {
            let poll = self.poll;
            if let Ok(opened) = ctx.run(tokio::time::timeout(poll, self.next())).await? {
                return match opened {
                    Some(Err(e)) => Err(Error::chain(&e)
                        .context(format!("opening the output of the {}", self.what))),
                    _ => Ok(()),
                };
            }
            match self.exit_code()? {
                None | Some(0) => {}
                Some(code) => return Err(self.exit_error(code)),
            }
        }
    }

    /// Releases the pipe and waits until the command has ended: at most the exit timeout longer than limit, which is
    /// derived from ctx.
    pub(super) async fn finish(&mut self, ctx: &Ctx, limit: &Ctx) -> Result<()> {
        self.release();
        let mut deadline = None;
        while self.exit_code()?.is_none() {
            if limit.err().is_some() {
                let deadline = *deadline.get_or_insert_with(|| Instant::now() + self.exit_timeout);
                if Instant::now() > deadline {
                    bail!("the {} is still running", self.what);
                }
            }
            ctx.sleep(self.poll).await?;
        }
        Ok(())
    }

    /// The exit code, or None until the command has ended.
    fn exit_code(&self) -> Result<Option<i64>> {
        let raw = std::fs::read(&self.exit).map_err(|e| {
            Error::chain(&e).context(format!("reading the exit code of the {}", self.what))
        })?;
        let raw = String::from_utf8_lossy(&raw);
        let Some(line) = raw.strip_suffix('\n') else {
            return Ok(None);
        };
        match parse_int(line.trim()) {
            Ok(code) => Ok(Some(code)),
            Err(_) => bail!("the exit code of the {} is {}", self.what, quote(line)),
        }
    }

    fn exit_error(&self, code: i64) -> Error {
        Error::new(format!("{} exited with code {code}", self.what))
    }
}
