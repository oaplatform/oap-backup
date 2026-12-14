//! Streams the output of a backup command to the backup storage, compressed on the way and without staging it on disk.
//! The upload container of a backup pod uses it; the output comes from a named pipe.

use std::cell::RefCell;
use std::io::{self, Write};

use bytes::Bytes;
use flate2::write::GzEncoder;
use zstd::stream::write::Encoder as ZstdEncoder;

use crate::annotations::Codec;
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::storage::{BodyWriter, Progress, Storage, Stored, body};

/// The file to store.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct File {
    /// Together with `name` the place on the storage; see [`Storage`].
    pub dir: String,
    pub name: String,
    pub codec: Codec,
    /// 0 is the codec's default.
    pub level: i32,
}

/// Takes the output of a command.
pub trait Sink {
    fn write(&mut self, data: Bytes) -> impl Future<Output = Result<()>>;
}

/// Compresses what is written to it and passes it to the upload.
pub struct Output {
    /// Is None only while the compressor is at work, and after that has failed.
    compressor: Option<Compressor>,
    body: BodyWriter,
}

enum Compressor {
    None,
    Gzip(GzEncoder<Vec<u8>>),
    Zstd(ZstdEncoder<'static, Vec<u8>>),
}

impl Compressor {
    fn new(codec: Codec, level: i32) -> io::Result<Compressor> {
        Ok(match codec {
            Codec::None => Compressor::None,
            Codec::Gzip => {
                let level = match level {
                    0 => flate2::Compression::default(),
                    _ => flate2::Compression::new(level.clamp(1, 9) as u32),
                };
                Compressor::Gzip(GzEncoder::new(Vec::new(), level))
            }
            Codec::Zstd => {
                let mut encoder = ZstdEncoder::new(Vec::new(), level)?;
                encoder.include_checksum(true)?;
                Compressor::Zstd(encoder)
            }
        })
    }

    /// Returns what is ready.
    fn write(&mut self, data: &[u8]) -> io::Result<Vec<u8>> {
        let out = match self {
            Compressor::None => return Ok(data.to_vec()),
            Compressor::Gzip(encoder) => {
                encoder.write_all(data)?;
                encoder.get_mut()
            }
            Compressor::Zstd(encoder) => {
                encoder.write_all(data)?;
                encoder.get_mut()
            }
        };
        Ok(std::mem::take(out))
    }

    /// Returns the end of the stream.
    fn finish(self) -> io::Result<Vec<u8>> {
        match self {
            Compressor::None => Ok(Vec::new()),
            Compressor::Gzip(encoder) => encoder.finish(),
            Compressor::Zstd(encoder) => encoder.finish(),
        }
    }
}

impl Output {
    async fn finish(&mut self) -> Result<()> {
        let Some(compressor) = self.compressor.take() else {
            return Err(Error::new("the compressor has failed"));
        };
        let rest = blocking(move || compressor.finish()).await?;
        let rest = rest.map_err(|e| Error::chain(&e).context("finishing the compressed stream"))?;
        self.body.write(rest.into()).await
    }
}

impl Sink for Output {
    async fn write(&mut self, data: Bytes) -> Result<()> {
        if matches!(self.compressor, Some(Compressor::None)) {
            return self.body.write(data).await;
        }
        let Some(mut compressor) = self.compressor.take() else {
            return Err(Error::new("the compressor has failed"));
        };
        // A high level needs a lot of time, in which the upload must go on.
        let (compressor, ready) = blocking(move || {
            let ready = compressor.write(&data);
            (compressor, ready)
        })
        .await?;
        let ready = ready.map_err(|e| Error::chain(&e).context("compressing"))?;
        self.compressor = Some(compressor);
        self.body.write(ready.into()).await
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::new(format!("compressing: {e}")))
}

/// Runs produce and stores everything it writes as file.
///
/// The file is completed only if produce returns Ok, so produce must report any doubt that it wrote the whole output as
/// an error; nothing is stored then. If the upload fails, the context of produce is cancelled and its writes fail.
/// Either way this returns the error that came first, after produce has returned.
pub async fn store(
    ctx: &Ctx,
    storage: &dyn Storage,
    file: &File,
    progress: &Progress,
    produce: impl AsyncFnOnce(&Ctx, &mut Output) -> Result<()>,
) -> Result<Stored> {
    let compressor = Compressor::new(file.codec, file.level)
        .map_err(|e| Error::chain(&e).context(format!("{} level {}", file.codec, file.level)))?;
    let (ctx, cancel) = ctx.with_cancel();
    let (writer, body) = body();
    let mut output = Output {
        compressor: Some(compressor),
        body: writer,
    };
    // The error of the command, if it came before the one of the upload.
    let cause: RefCell<Option<Error>> = RefCell::new(None);

    let producer = async {
        let mut result = produce(&ctx, &mut output).await;
        if result.is_ok() {
            result = output.finish().await;
        }
        *cause.borrow_mut() = result.clone().err();
        output.body.finish(result.clone()).await;
        result
    };
    let uploader = async {
        let result = storage
            .upload(&ctx, &file.dir, &file.name, body, progress)
            .await;
        drop(cancel);
        result.map_err(|e| {
            cause
                .borrow()
                .clone()
                .unwrap_or_else(|| e.context("upload"))
        })
    };
    let (produced, stored) = tokio::join!(producer, uploader);
    let stored = stored?;
    produced?;
    Ok(stored)
}
