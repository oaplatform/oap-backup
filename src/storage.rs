//! The remote backup stores: FTP and S3-compatible object storage.

mod ftp;
mod s3;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::mpsc;

use crate::clock::Time;
use crate::config;
use crate::ctx::Ctx;
use crate::error::{Error, Result};

pub use ftp::{FtpStorage, TEMP_SUFFIX};
pub use s3::S3Storage;

/// One stored file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File {
    pub name: String,
    pub size: i64,
    /// When the store last wrote the file, if it says so.
    pub modified: Option<Time>,
}

/// What an upload has stored.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stored {
    /// Where, for people.
    pub location: String,
    pub size: i64,
}

/// Is called while a file is being sent, each time with the number of bytes sent since the previous call. Data that is
/// sent again after an error is reported again.
pub type Progress = Arc<dyn Fn(i64) + Send + Sync>;

/// A remote location that holds backup files, organised as `<root>/<dir>/<name>`. `dir` is a backup target's file
/// folder (slash separated, without leading or trailing slashes).
#[async_trait]
pub trait Storage: Send + Sync {
    /// Stores everything body yields until its end as `<root>/<dir>/<name>`, creating dir if needed. The size need not
    /// be known in advance, and the store is contacted only once body has yielded its first bytes (or its end: an empty
    /// file is stored).
    ///
    /// The file appears under its name only when it is complete. If body fails, or ctx ends, nothing is stored and what
    /// was already sent is removed, best effort; see [`TEMP_SUFFIX`] and [`Storage::abort_incomplete`] for what can be
    /// left behind.
    async fn upload(
        &self,
        ctx: &Ctx,
        dir: &str,
        name: &str,
        body: Body,
        progress: &Progress,
    ) -> Result<Stored>;

    /// The names of the files directly inside `<root>/<dir>`. A missing or unreadable dir is empty and no error.
    async fn list(&self, ctx: &Ctx, dir: &str) -> Result<Vec<String>>;

    /// [`Storage::list`] with the size and modification time of every file.
    async fn list_files(&self, ctx: &Ctx, dir: &str) -> Result<Vec<File>>;

    /// Removes `<root>/<dir>/<name>`.
    async fn delete(&self, ctx: &Ctx, dir: &str, name: &str) -> Result<()>;

    /// The names of the folders directly inside `<root>/<dir>`. A missing or unreadable dir is empty and no error.
    async fn list_dirs(&self, ctx: &Ctx, dir: &str) -> Result<Vec<String>>;

    /// Removes the empty folder `<root>/<dir>`. On stores without real folders (S3) an empty folder does not exist and
    /// there is nothing to do.
    async fn remove_dir(&self, ctx: &Ctx, dir: &str) -> Result<()>;

    /// Drops the uploads below `<root>/<dir>` that never finished, do not show up as files, and were started before the
    /// given time (S3 multipart uploads). `matches` selects them by their path relative to dir. Returns the paths of the
    /// dropped uploads, also together with an error. FTP has none: its unfinished uploads are files with
    /// [`TEMP_SUFFIX`].
    async fn abort_incomplete(
        &self,
        ctx: &Ctx,
        dir: &str,
        before: Time,
        matches: &(dyn for<'a> Fn(&'a str) -> bool + Send + Sync),
    ) -> (Vec<String>, Result<()>);
}

/// The storage that cfg describes.
pub fn new(cfg: &config::Storage) -> Arc<dyn Storage> {
    match cfg {
        config::Storage::Ftp(cfg) => Arc::new(FtpStorage::new(cfg.clone())),
        config::Storage::S3(cfg) => Arc::new(S3Storage::new(cfg.clone())),
    }
}

/// Bounds the removal of an unfinished upload. It is shorter than the 30 seconds a backup pod gets to terminate.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(20);

enum Chunk {
    Data(Bytes),
    End,
    Failed(Error),
}

/// The data of an upload.
pub struct Body {
    chunks: mpsc::Receiver<Chunk>,
    first: Option<Bytes>,
    ended: bool,
}

/// Feeds a [`Body`]. The body is complete only after [`BodyWriter::finish`]: a writer that is dropped without it makes
/// the body fail, so data that is cut off is never taken for a whole file.
pub struct BodyWriter(mpsc::Sender<Chunk>);

/// A body and its writer. The writer waits for the reader.
pub fn body() -> (BodyWriter, Body) {
    let (tx, rx) = mpsc::channel(1);
    (
        BodyWriter(tx),
        Body {
            chunks: rx,
            first: None,
            ended: false,
        },
    )
}

impl BodyWriter {
    async fn send(&self, chunk: Chunk) -> Result<()> {
        self.0
            .send(chunk)
            .await
            .map_err(|_| Error::new("the upload has stopped"))
    }

    pub async fn write(&self, data: Bytes) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.send(Chunk::Data(data)).await
    }

    /// Ends the body: it is complete, or it fails with the error.
    pub async fn finish(self, result: Result<()>) {
        let chunk = match result {
            Ok(()) => Chunk::End,
            Err(e) => Chunk::Failed(e),
        };
        // Without a reader nobody needs to know.
        let _ = self.send(chunk).await;
    }
}

impl Body {
    /// The next data, or None when the body is complete.
    pub async fn next(&mut self) -> Result<Option<Bytes>> {
        if let Some(first) = self.first.take() {
            return Ok(Some(first));
        }
        if self.ended {
            return Ok(None);
        }
        match self.chunks.recv().await {
            Some(Chunk::Data(data)) => Ok(Some(data)),
            Some(Chunk::End) => {
                self.ended = true;
                Ok(None)
            }
            Some(Chunk::Failed(e)) => Err(e),
            None => Err(Error::new("the data of the upload was cut off")),
        }
    }

    /// Waits for the first data or the end. A backup command that fails right away, or needs a long time before its
    /// first output, therefore never opens a connection that sits idle.
    async fn ready(&mut self) -> Result<()> {
        self.first = self.next().await?;
        Ok(())
    }
}
