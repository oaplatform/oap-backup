use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use suppaftp::tokio::{AsyncRustlsConnector, AsyncRustlsFtpStream};
use suppaftp::types::FileType;
use suppaftp::{FtpError, FtpResult, Mode, Status};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use super::{Body, CLEANUP_TIMEOUT, File, Progress, Storage, Stored};
use crate::clock::Time;
use crate::config::Ftp;
use crate::ctx::Ctx;
use crate::error::{Error, Result};

/// Is appended to the name of a file while FTP uploads it.
pub const TEMP_SUFFIX: &str = ".tmp";

/// Stores backups on an FTP server. Every operation opens its own connection, so a broken connection never outlives one
/// operation.
pub struct FtpStorage {
    cfg: Ftp,
    /// Is shared by all connections, because it keeps the TLS sessions: data connections can then resume the session of
    /// the control connection (required by e.g. vsftpd require_ssl_reuse).
    tls: OnceLock<Arc<rustls::ClientConfig>>,
}

struct Connection {
    ftp: AsyncRustlsFtpStream,
    /// The server has MLSD.
    mlsd: bool,
    /// The way to open data connections is known.
    mode_known: bool,
}

impl FtpStorage {
    pub fn new(cfg: Ftp) -> FtpStorage {
        FtpStorage {
            cfg,
            tls: OnceLock::new(),
        }
    }

    /// `<ftp_folder>/<dir>` as an absolute path.
    fn remote_dir(&self, dir: &str) -> String {
        let segments = [self.cfg.folder.as_str(), dir];
        let segments = segments
            .iter()
            .flat_map(|p| p.split('/'))
            .filter(|s| !s.is_empty());
        segments.fold(String::new(), |path, s| path + "/" + s)
    }

    fn tls_config(&self) -> Arc<rustls::ClientConfig> {
        let new = || {
            let mut roots = rustls::RootCertStore::empty();
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            let config = rustls::ClientConfig::builder_with_provider(crate::tls::provider())
                .with_safe_default_protocol_versions()
                .expect("ring supports the default protocol versions")
                .with_root_certificates(roots)
                .with_no_client_auth();
            Arc::new(config)
        };
        self.tls.get_or_init(new).clone()
    }

    async fn connect(&self) -> Result<Connection> {
        let (addr, timeout) = (&self.cfg.addr, self.cfg.timeout);
        let failed = |e: FtpError| ftp_error(e).context(format!("ftp connect {addr}"));
        let stream = dial(addr.clone(), timeout).await.map_err(failed)?;
        let mut ftp = AsyncRustlsFtpStream::connect_with_stream(stream)
            .await
            .map_err(failed)?
            .passive_stream_builder(move |addr: SocketAddr| {
                Box::pin(dial(addr, timeout)) as Pin<Box<_>>
            });
        if self.cfg.tls {
            let host = addr
                .rsplit_once(':')
                .map_or(addr.as_str(), |(host, _)| host);
            let host = host.trim_start_matches('[').trim_end_matches(']');
            let connector =
                AsyncRustlsConnector::from(tokio_rustls::TlsConnector::from(self.tls_config()));
            ftp = ftp.into_secure(connector, host).await.map_err(failed)?;
        }

        let user = if self.cfg.user.is_empty() {
            "anonymous"
        } else {
            &self.cfg.user
        };
        let failed = |e: FtpError| ftp_error(e).context(format!("ftp login as {user}"));
        ftp.login(user, &self.cfg.password).await.map_err(failed)?;
        let features = match ftp.feat().await {
            // A server without FEAT is an old one, not a broken one.
            Err(FtpError::UnexpectedResponse(_)) => Default::default(),
            features => features.map_err(failed)?,
        };
        let has = |feature: &str| features.keys().any(|f| f.eq_ignore_ascii_case(feature));
        ftp.transfer_type(FileType::Binary).await.map_err(failed)?;
        if has("UTF8") {
            match ftp
                .custom_command(
                    "OPTS UTF8 ON",
                    &[Status::CommandOk, Status::CommandNotImplemented],
                )
                .await
            {
                // Servers that always use UTF-8 may refuse the command.
                Ok(_) | Err(FtpError::UnexpectedResponse(_)) => {}
                Err(e) => return Err(failed(e)),
            }
        }
        Ok(Connection {
            mlsd: has("MLST"),
            ftp,
            mode_known: false,
        })
    }

    /// Connects, logs in, runs op and disconnects. When ctx ends, op is dropped and with it every network connection of
    /// the session.
    async fn with<T>(
        &self,
        ctx: &Ctx,
        op: impl AsyncFnOnce(&mut Connection) -> Result<T>,
    ) -> Result<T> {
        ctx.run(async {
            let mut c = self.connect().await?;
            let result = op(&mut c).await;
            let _ = tokio::time::timeout(Duration::from_secs(5), c.ftp.quit()).await;
            result
        })
        .await?
    }

    /// Deletes the temporary file of a failed upload, best effort. It uses a connection of its own and works after the
    /// context of the upload has ended: the upload's connection is usually broken or closed by then. If it fails,
    /// retention pruning deletes the file later.
    async fn remove_temp(&self, path: &str) {
        let ctx = Ctx::background().with_timeout(CLEANUP_TIMEOUT);
        let _ = self
            .with(&ctx, async |c| c.ftp.rm(path).await.map_err(ftp_error))
            .await;
    }

    /// The detailed listing of `<ftp_folder>/<dir>` without `.` and `..`.
    async fn entries(&self, ctx: &Ctx, dir: &str) -> Result<Vec<Entry>> {
        let dir = self.remote_dir(dir);
        self.with(ctx, async |c| {
            c.choose_mode().await?;
            let lines = match c.mlsd {
                true => c.ftp.mlsd(Some(&dir)).await,
                false => c.ftp.list(Some(&dir)).await,
            };
            let lines =
                empty_if_refused(lines).map_err(|e| e.context(format!("ftp LIST {dir}")))?;
            let now = Time::now();
            let parse = |line: &String| {
                if c.mlsd {
                    parse_mlsd(line)
                } else {
                    parse_list(line, now)
                }
            };
            Ok(lines
                .iter()
                .filter_map(parse)
                .filter(|e| e.name != "." && e.name != "..")
                .collect())
        })
        .await
    }

    async fn send(
        &self,
        ctx: &Ctx,
        dir: &str,
        path: &str,
        body: &mut Body,
        progress: &Progress,
        created: &mut bool,
    ) -> Result<i64> {
        let temp = format!("{path}{TEMP_SUFFIX}");
        self.with(ctx, async |c| {
            c.ensure_dir(dir).await?;
            c.choose_mode().await?;
            *created = true;
            let size = c.store(&temp, body, progress).await?;
            let renaming = |e: FtpError| ftp_error(e).context(format!("ftp RNTO {temp} -> {path}"));
            if let Err(e) = c.ftp.rename(temp.as_str(), path).await {
                // Some servers refuse to rename onto an existing file, which happens when the same backup is uploaded
                // again.
                if c.ftp.rm(path).await.is_err() {
                    return Err(renaming(e));
                }
                c.ftp.rename(temp.as_str(), path).await.map_err(renaming)?;
            }
            Ok(size)
        })
        .await
    }
}

async fn dial(addr: impl tokio::net::ToSocketAddrs, timeout: Duration) -> FtpResult<TcpStream> {
    let result = match tokio::time::timeout(timeout, TcpStream::connect(addr)).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout")),
    };
    result.map_err(FtpError::ConnectionError)
}

impl Connection {
    /// Prefers EPSV, which also works with IPv6 and NAT, and takes PASV if the server does not have it.
    async fn choose_mode(&mut self) -> Result<()> {
        if self.mode_known {
            return Ok(());
        }
        let mode = match self
            .ftp
            .custom_command("EPSV", &[Status::ExtendedPassiveMode])
            .await
        {
            Ok(_) => Mode::ExtendedPassive,
            Err(FtpError::UnexpectedResponse(_)) => {
                // The address in the answer to PASV may be one that only the server's own network knows.
                self.ftp.set_passive_nat_workaround(true);
                Mode::Passive
            }
            Err(e) => return Err(ftp_error(e).context("ftp EPSV")),
        };
        self.ftp.set_mode(mode);
        self.mode_known = true;
        Ok(())
    }

    /// Creates every missing component of an absolute remote dir.
    async fn ensure_dir(&mut self, dir: &str) -> Result<()> {
        let mut current = String::new();
        for part in dir.split('/').filter(|p| !p.is_empty()) {
            current = current + "/" + part;
            if self.ftp.cwd(&current).await.is_err() {
                self.ftp
                    .mkdir(&current)
                    .await
                    .map_err(|e| ftp_error(e).context(format!("ftp MKD {current}")))?;
            }
        }
        Ok(())
    }

    /// Sends body as the file path and returns its size.
    async fn store(&mut self, path: &str, body: &mut Body, progress: &Progress) -> Result<i64> {
        let failed = |e: Error| e.context(format!("ftp STOR {path}"));
        let mut data = self
            .ftp
            .put_with_stream(path)
            .await
            .map_err(|e| failed(ftp_error(e)))?;
        let mut size = 0;
        while let Some(chunk) = body.next().await.map_err(failed)? {
            let written = data.write_all(&chunk).await;
            if let Err(e) = written {
                // The server may say why it has closed the connection, e.g. that the disk is full.
                let answer = tokio::time::timeout(Duration::from_secs(5), data.finish()).await;
                let reason = match answer {
                    Ok(Err(e @ FtpError::UnexpectedResponse(_))) => Some(ftp_error(e)),
                    _ => None,
                };
                let all = [Some(Error::chain(&e)), reason].into_iter().flatten();
                return Err(failed(Error::join(all).expect("at least one error")));
            }
            size += chunk.len() as i64;
            progress(chunk.len() as i64);
        }
        data.finish().await.map_err(|e| failed(ftp_error(e)))?;
        Ok(size)
    }
}

fn ftp_error(e: FtpError) -> Error {
    match e {
        FtpError::UnexpectedResponse(r) => {
            let (code, text) = (
                r.status.code().to_string(),
                String::from_utf8_lossy(&r.body).trim().to_string(),
            );
            Error::new(if text.starts_with(&code) {
                text
            } else {
                format!("{code} {text}")
            })
        }
        FtpError::ConnectionError(e) => Error::chain(&e),
        e => Error::new(e.to_string()),
    }
}

/// The server refuses to list a directory that is missing or not readable: there is nothing in it then.
fn empty_if_refused(lines: FtpResult<Vec<String>>) -> Result<Vec<String>> {
    match lines {
        Err(FtpError::UnexpectedResponse(_)) => Ok(Vec::new()),
        lines => lines.map_err(ftp_error),
    }
}

#[async_trait]
impl Storage for FtpStorage {
    /// The file is sent as `<name>.tmp` and renamed to `<name>` only when it is complete, so a reader of the folder
    /// never takes a half-uploaded file for a backup. A .tmp file left behind by an interrupted upload is not a backup
    /// file; retention pruning deletes it once it is old enough.
    async fn upload(
        &self,
        ctx: &Ctx,
        dir: &str,
        name: &str,
        mut body: Body,
        progress: &Progress,
    ) -> Result<Stored> {
        ctx.run(body.ready()).await??;
        let dir = self.remote_dir(dir);
        let path = format!("{dir}/{name}");
        let mut created = false;
        match self
            .send(ctx, &dir, &path, &mut body, progress, &mut created)
            .await
        {
            Ok(size) => Ok(Stored {
                location: format!("ftp:{path}"),
                size,
            }),
            Err(e) => {
                if created {
                    self.remove_temp(&format!("{path}{TEMP_SUFFIX}")).await;
                }
                Err(e)
            }
        }
    }

    async fn list(&self, ctx: &Ctx, dir: &str) -> Result<Vec<String>> {
        let dir = self.remote_dir(dir);
        self.with(ctx, async |c| {
            c.choose_mode().await?;
            let lines = empty_if_refused(c.ftp.nlst(Some(&dir)).await);
            Ok(base_names(
                &lines.map_err(|e| e.context(format!("ftp NLST {dir}")))?,
            ))
        })
        .await
    }

    async fn list_files(&self, ctx: &Ctx, dir: &str) -> Result<Vec<File>> {
        let entries = self
            .entries(ctx, dir)
            .await?
            .into_iter()
            .filter(|e| e.kind == EntryKind::File);
        Ok(entries
            .map(|e| File {
                name: e.name,
                size: e.size,
                modified: e.time,
            })
            .collect())
    }

    async fn delete(&self, ctx: &Ctx, dir: &str, name: &str) -> Result<()> {
        let path = format!("{}/{name}", self.remote_dir(dir));
        let failed = |e| ftp_error(e).context(format!("ftp DELE {path}"));
        self.with(ctx, async |c| c.ftp.rm(&path).await.map_err(failed))
            .await
    }

    async fn list_dirs(&self, ctx: &Ctx, dir: &str) -> Result<Vec<String>> {
        let entries = self
            .entries(ctx, dir)
            .await?
            .into_iter()
            .filter(|e| e.kind == EntryKind::Folder);
        Ok(entries.map(|e| e.name).collect())
    }

    async fn remove_dir(&self, ctx: &Ctx, dir: &str) -> Result<()> {
        let dir = self.remote_dir(dir);
        let failed = |e| ftp_error(e).context(format!("ftp RMD {dir}"));
        self.with(ctx, async |c| c.ftp.rmdir(&dir).await.map_err(failed))
            .await
    }

    /// An unfinished FTP upload is an ordinary file (see [`TEMP_SUFFIX`]), so there is nothing to abort.
    async fn abort_incomplete(
        &self,
        _: &Ctx,
        _: &str,
        _: Time,
        _: &(dyn for<'a> Fn(&'a str) -> bool + Send + Sync),
    ) -> (Vec<String>, Result<()>) {
        (Vec::new(), Ok(()))
    }
}

/// Strips directory parts (servers differ on full paths vs bare names in NLST output) and drops `.` / `..` entries.
fn base_names(entries: &[String]) -> Vec<String> {
    let names = entries
        .iter()
        .map(|e| e.rsplit('/').next().unwrap_or_default());
    names
        .filter(|n| !matches!(*n, "" | "." | ".."))
        .map(str::to_string)
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntryKind {
    File,
    Folder,
    Other,
}

/// One line of a detailed listing.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
    name: String,
    kind: EntryKind,
    size: i64,
    time: Option<Time>,
}

/// Parses a line of MLSD (RFC 3659): `type=file;size=10;modify=20261105101500; name`.
fn parse_mlsd(line: &str) -> Option<Entry> {
    let (facts, name) = line.split_once(' ')?;
    let facts = facts.strip_suffix(';')?;
    let mut entry = Entry {
        name: name.into(),
        kind: EntryKind::Other,
        size: 0,
        time: None,
    };
    for fact in facts.split(';') {
        let (key, value) = fact.split_once('=')?;
        match key.to_ascii_lowercase().as_str() {
            "type" => {
                entry.kind = match value.to_ascii_lowercase().as_str() {
                    "file" => EntryKind::File,
                    "dir" | "cdir" | "pdir" => EntryKind::Folder,
                    _ => EntryKind::Other,
                }
            }
            "size" => entry.size = value.parse().ok()?,
            // There may be fractions of a second.
            "modify" => entry.time = Some(Time::parse_compact(value.split('.').next()?)?),
            _ => {}
        }
    }
    Some(entry)
}

/// Parses a line of LIST, which has no standard: the output of `ls -l` or of the DIR command of MS-DOS.
fn parse_list(line: &str, now: Time) -> Option<Entry> {
    parse_mlsd(line)
        .or_else(|| parse_ls(line, now))
        .or_else(|| parse_dir(line))
}

/// Takes the next word off the front of rest.
fn word<'a>(rest: &mut &'a str) -> Option<&'a str> {
    let text = rest.trim_start_matches(' ');
    let end = text.find(' ').unwrap_or(text.len());
    let (word, tail) = text.split_at(end);
    *rest = tail;
    (!word.is_empty()).then_some(word)
}

/// `-rw-r--r--   1 user group     65222236 Feb 24 00:39 backup-1.sql.gz`
fn parse_ls(line: &str, now: Time) -> Option<Entry> {
    let mut rest = line;
    let mode = word(&mut rest)?;
    // A longer mode has a mark for an access control list or a security context.
    if !matches!(mode.len(), 10 | 11) {
        return None;
    }
    let kind = match mode.as_bytes()[0] {
        b'-' => EntryKind::File,
        b'd' => EntryKind::Folder,
        _ => EntryKind::Other,
    };
    // Owner and group can be missing, and the link count can be anything. The month is the fixed point: the size is in
    // front of it.
    let mut words = Vec::new();
    let month = loop {
        let w = word(&mut rest)?;
        match month_number(w) {
            Some(month)
                if words
                    .last()
                    .is_some_and(|size: &&str| size.parse::<u64>().is_ok()) =>
            {
                break month;
            }
            _ if words.len() > 4 => return None,
            _ => words.push(w),
        }
    };
    let size = words.last()?.parse().ok()?;
    let day: i8 = word(&mut rest)?.parse().ok()?;
    let time = list_time(month, day, word(&mut rest)?, now)?;
    let name = rest.strip_prefix(' ')?;
    (!name.is_empty()).then(|| Entry {
        name: name.into(),
        kind,
        size,
        time: Some(time),
    })
}

fn month_number(name: &str) -> Option<i8> {
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    MONTHS
        .iter()
        .position(|m| m.eq_ignore_ascii_case(name))
        .map(|i| i as i8 + 1)
}

/// The time of a line of `ls`: files of the last six months have `hour:minute`, others the year. The zone is not known;
/// servers usually have UTC.
fn list_time(month: i8, day: i8, hour_or_year: &str, now: Time) -> Option<Time> {
    let compact = |year: i32, hour: i8, minute: i8| {
        Time::parse_compact(&format!(
            "{year:04}{month:02}{day:02}{hour:02}{minute:02}00"
        ))
    };
    let Some((hour, minute)) = hour_or_year.split_once(':') else {
        return compact(
            hour_or_year
                .parse()
                .ok()
                .filter(|_| hour_or_year.len() == 4)?,
            0,
            0,
        );
    };
    let (hour, minute) = (hour.parse().ok()?, minute.parse().ok()?);
    let this_year: i32 = now.compact()[..4].parse().ok()?;
    // February 29 of a year that has none was in the year before.
    let half_a_year = Duration::from_secs(183 * 86_400);
    match compact(this_year, hour, minute) {
        Some(time) if time < now + half_a_year => Some(time),
        _ => compact(this_year - 1, hour, minute),
    }
}

/// `11-05-26  10:15PM       <DIR>          pg`, also with a year of four digits and `2026-11-05  22:15`.
fn parse_dir(line: &str) -> Option<Entry> {
    let mut rest = line;
    let (date, clock) = (word(&mut rest)?, word(&mut rest)?);
    let numbers: Vec<i32> = date
        .split('-')
        .map(|n| n.parse().ok())
        .collect::<Option<_>>()?;
    let (year, month, day) = match numbers[..] {
        [year, month, day] if year > 31 => (year, month, day),
        [month, day, year] if year < 69 => (2000 + year, month, day),
        [month, day, year] if year < 100 => (1900 + year, month, day),
        [month, day, year] => (year, month, day),
        _ => return None,
    };
    let (hour, minute) = clock.split_once(':')?;
    let hour: i32 = hour.parse().ok()?;
    let (minute, hour) = match (minute.strip_suffix("AM"), minute.strip_suffix("PM")) {
        (Some(minute), _) => (minute, hour % 12),
        (_, Some(minute)) => (minute, hour % 12 + 12),
        _ => (minute, hour),
    };
    let minute: i32 = minute.parse().ok()?;
    let time = Time::parse_compact(&format!(
        "{year:04}{month:02}{day:02}{hour:02}{minute:02}00"
    ))?;
    let (kind, size) = match word(&mut rest)? {
        "<DIR>" => (EntryKind::Folder, 0),
        size => (EntryKind::File, size.parse().ok()?),
    };
    let name = rest.trim_start_matches(' ');
    (!name.is_empty()).then(|| Entry {
        name: name.into(),
        kind,
        size,
        time: Some(time),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn storage(folder: &str) -> FtpStorage {
        FtpStorage::new(Ftp {
            addr: "localhost:21".into(),
            user: String::new(),
            password: String::new(),
            folder: folder.into(),
            tls: false,
            timeout: Duration::from_secs(1),
        })
    }

    #[test]
    fn names() {
        let entries = [
            "/backups/pg/backup-1.sql.gz",
            "backup-2.sql.gz",
            ".",
            "..",
            "/backups/pg/..",
            "dir/",
        ];
        let entries: Vec<String> = entries.iter().map(|s| s.to_string()).collect();
        assert_eq!(base_names(&entries), ["backup-1.sql.gz", "backup-2.sql.gz"]);
    }

    #[test]
    fn remote_dirs() {
        for (folder, want) in [
            ("/", "/pg"),
            ("", "/pg"),
            ("backups", "/backups/pg"),
            ("/backups/", "/backups/pg"),
        ] {
            assert_eq!(storage(folder).remote_dir("pg"), want, "{folder:?}");
        }
    }

    #[test]
    fn listings() {
        let now = Time::parse_compact("20261214120000").unwrap();
        for (line, want) in [
            (
                "type=file;size=10;modify=20261105101500; a b.gz",
                Some(("a b.gz", EntryKind::File, 10, "20261105101500")),
            ),
            (
                "Type=dir;Modify=20261105101500.123;UNIX.mode=0755; pg",
                Some(("pg", EntryKind::Folder, 0, "20261105101500")),
            ),
            (
                "type=cdir;modify=20261105101500; .",
                Some((".", EntryKind::Folder, 0, "20261105101500")),
            ),
            (
                "-rw-r--r--    1 one      one      65222236 Feb 24 00:39 backup 1.gz",
                Some(("backup 1.gz", EntryKind::File, 65_222_236, "20260224003900")),
            ),
            // In the future by less than half a year: the clock of the server. More: the year before.
            (
                "-rw-r--r--+ 1 o g 5 Jan  1 10:00 x",
                Some(("x", EntryKind::File, 5, "20260101100000")),
            ),
            (
                "-rw-r--r-- 1 o g 5 Dec 31 10:00 x",
                Some(("x", EntryKind::File, 5, "20261231100000")),
            ),
            (
                "drwxr-xr-x 2 ftp ftp 4096 Nov  5  2025 pg",
                Some(("pg", EntryKind::Folder, 4096, "20251105000000")),
            ),
            (
                "-r--------   0 user group     65222236 Feb 24 00:39 U.csv",
                Some(("U.csv", EntryKind::File, 65_222_236, "20260224003900")),
            ),
            (
                "-rw-r--r-- 1 65222236 Feb 24 00:39 no-owner",
                Some(("no-owner", EntryKind::File, 65_222_236, "20260224003900")),
            ),
            (
                "lrwxrwxrwx 1 o g 5 Feb 24 00:39 a -> b",
                Some(("a -> b", EntryKind::Other, 5, "20260224003900")),
            ),
            (
                "11-05-26  10:15PM       <DIR>          pg",
                Some(("pg", EntryKind::Folder, 0, "20261105221500")),
            ),
            (
                "11-05-2026  12:15AM             1234 a b",
                Some(("a b", EntryKind::File, 1234, "20261105001500")),
            ),
            (
                "2026-11-05  22:15             1234 a",
                Some(("a", EntryKind::File, 1234, "20261105221500")),
            ),
            ("total 12", None),
            ("", None),
            ("-rw-r--r-- 1 o g 5 Feb 30 10:00 x", None),
        ] {
            let got = parse_list(line, now);
            let got = got
                .as_ref()
                .map(|e| (e.name.as_str(), e.kind, e.size, e.time.unwrap().compact()));
            let want = want.map(|(name, kind, size, time)| (name, kind, size, time.to_string()));
            assert_eq!(got, want, "{line:?}");
        }
    }
}
