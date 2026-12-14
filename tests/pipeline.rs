use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use oap_backup::annotations::Codec;
use oap_backup::ctx::Ctx;
use oap_backup::error::{Error, Kind, Result};
use oap_backup::pipeline::{self, File, Output, Sink};
use oap_backup::storage::{Progress, Stored};

mod common;
use common::MemStore;

async fn store(
    ctx: &Ctx,
    m: &MemStore,
    codec: Codec,
    level: i32,
    produce: impl AsyncFnOnce(&Ctx, &mut Output) -> Result<()>,
) -> Result<Stored> {
    let file = File {
        dir: "d".into(),
        name: "f".into(),
        codec,
        level,
    };
    let progress: Progress = Arc::new(|_| {});
    pipeline::store(ctx, m, &file, &progress, produce).await
}

const CODECS: [Codec; 3] = [Codec::None, Codec::Gzip, Codec::Zstd];

#[tokio::test]
async fn codecs() {
    let dump = "dump-data ".repeat(10_000);
    let mut sizes = Vec::new();
    for (codec, level) in [
        (Codec::None, 0),
        (Codec::Gzip, 0),
        (Codec::Gzip, 1),
        (Codec::Gzip, 9),
        (Codec::Zstd, 0),
        (Codec::Zstd, 1),
        (Codec::Zstd, 19),
        (Codec::Zstd, 22),
    ] {
        let m = MemStore::default();
        let stored = store(&Ctx::background(), &m, codec, level, async |_, out| {
            for chunk in dump.as_bytes().chunks(30_000) {
                out.write(Bytes::copy_from_slice(chunk)).await?;
            }
            Ok(())
        })
        .await
        .unwrap();
        let data = m.data("d/f").unwrap();
        assert_eq!(
            stored,
            Stored {
                location: "mem:f".into(),
                size: data.len() as i64
            }
        );
        let mut plain = String::new();
        match codec {
            Codec::None => plain = String::from_utf8(data.clone()).unwrap(),
            Codec::Gzip => {
                flate2::read::GzDecoder::new(&data[..])
                    .read_to_string(&mut plain)
                    .unwrap();
            }
            Codec::Zstd => {
                zstd::stream::read::Decoder::new(&data[..])
                    .unwrap()
                    .read_to_string(&mut plain)
                    .unwrap();
            }
        }
        assert!(plain == dump, "{codec} {level}: {} bytes", plain.len());
        sizes.push(data.len());
    }
    assert!(sizes[3] <= sizes[2] && sizes[4] < sizes[0], "{sizes:?}");
}

/// An empty output is a valid file, for every codec.
#[tokio::test]
async fn empty() {
    for codec in CODECS {
        let m = MemStore::default();
        let stored = store(&Ctx::background(), &m, codec, 0, async |_, _| Ok(()))
            .await
            .unwrap();
        assert_eq!(m.paths(), ["d/f"], "{codec}");
        assert_eq!(
            stored.size == 0,
            codec == Codec::None,
            "{codec}: the header of the stream is stored"
        );
    }
}

/// Output that is cut off must never be stored, whatever the codec.
#[tokio::test]
async fn nothing_incomplete() {
    for codec in CODECS {
        let m = MemStore::default();
        let result = store(&Ctx::background(), &m, codec, 0, async |_, out| {
            out.write(vec![b'x'; 100_000].into()).await?;
            Err(Error::new("command failed"))
        })
        .await;
        assert_eq!(result, Err(Error::new("command failed")), "{codec}");
        assert!(m.paths().is_empty(), "{codec}");
    }
}

/// Writes data that cannot be compressed until it is stopped.
async fn endless(ctx: &Ctx, out: &mut Output) -> Result<()> {
    loop {
        if let Some(e) = ctx.err() {
            return Err(e);
        }
        let data: Vec<u8> = std::iter::repeat_with(|| fastrand::u8(..))
            .take(10_000)
            .collect();
        out.write(data.into()).await?;
    }
}

#[tokio::test]
async fn upload_fails() {
    for codec in CODECS {
        let m = MemStore::default();
        m.fail("d/f");
        let error = store(&Ctx::background(), &m, codec, 0, endless)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "upload: disk full", "{codec}");
    }
}

#[tokio::test]
async fn cancelled() {
    let m = MemStore::default();
    let ctx = Ctx::background().with_timeout(Duration::from_millis(50));
    let error = store(&ctx, &m, Codec::None, 0, endless).await.unwrap_err();
    assert_eq!(error.kind(), Kind::DeadlineExceeded, "{error}");
    assert!(m.paths().is_empty());
}
