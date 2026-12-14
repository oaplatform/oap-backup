//! The storages against real servers; README "Development" tells how to start them.

use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use oap_backup::clock::Time;
use oap_backup::config::{Ftp, S3};
use oap_backup::ctx::Ctx;
use oap_backup::error::{Error, Result};
use oap_backup::storage::{self, FtpStorage, Progress, S3Storage, Storage, Stored};

const HOUR: Duration = Duration::from_secs(3600);

fn var(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}-{}", Time::now().compact(), std::process::id())
}

fn silent() -> Progress {
    Arc::new(|_| {})
}

/// Uploads size bytes that end with result.
async fn upload(
    s: &dyn Storage,
    ctx: &Ctx,
    dir: &str,
    name: &str,
    data: &[u8],
    result: Result<()>,
    progress: &Progress,
) -> Result<Stored> {
    let (writer, body) = storage::body();
    let chunks: Vec<Bytes> = data.chunks(1 << 20).map(Bytes::copy_from_slice).collect();
    let write = async move {
        for chunk in chunks {
            if writer.write(chunk).await.is_err() {
                return;
            }
        }
        writer.finish(result).await;
    };
    tokio::join!(write, s.upload(ctx, dir, name, body, progress)).1
}

async fn names(s: &dyn Storage, ctx: &Ctx, dir: &str) -> Vec<String> {
    let mut names = s.list(ctx, dir).await.unwrap();
    names.sort();
    names
}

async fn files(s: &dyn Storage, ctx: &Ctx, dir: &str) -> Vec<(String, i64)> {
    let files = s.list_files(ctx, dir).await.unwrap();
    files.into_iter().map(|f| (f.name, f.size)).collect()
}

async fn exercise(s: &dyn Storage) {
    let ctx = &Ctx::background().with_timeout(Duration::from_secs(120));
    let root = unique("it");
    let dir = &format!("{root}/nested/pg");
    assert!(names(s, ctx, dir).await.is_empty());

    let data = b"backup-bytes";
    for name in ["backup-1.sql.gz", "backup-2.sql.gz"] {
        let sent = Arc::new(AtomicI64::new(0));
        let counter = sent.clone();
        let progress: Progress = Arc::new(move |n| {
            counter.fetch_add(n, Ordering::Relaxed);
        });
        let stored = upload(s, ctx, dir, name, data, Ok(()), &progress)
            .await
            .unwrap();
        assert!(
            stored.size == 12 && stored.location.ends_with(&format!("{dir}/{name}")),
            "{stored:?}"
        );
        assert_eq!(sent.load(Ordering::Relaxed), 12);
    }
    assert_eq!(
        names(s, ctx, dir).await,
        ["backup-1.sql.gz", "backup-2.sql.gz"]
    );
    s.delete(ctx, dir, "backup-1.sql.gz").await.unwrap();
    let listed = s.list_files(ctx, dir).await.unwrap();
    assert_eq!(
        (listed.len(), listed[0].name.as_str(), listed[0].size),
        (1, "backup-2.sql.gz", 12)
    );
    let modified = listed[0].modified.unwrap();
    assert!(
        modified.since(Time::now()) < HOUR && Time::now().since(modified) < HOUR,
        "{modified:?}"
    );
    assert!(files(s, ctx, &format!("{dir}/missing")).await.is_empty());

    // The same name again replaces the file, and nothing else is left behind.
    upload(
        s,
        ctx,
        dir,
        "backup-2.sql.gz",
        b"second version",
        Ok(()),
        &silent(),
    )
    .await
    .unwrap();
    assert_eq!(files(s, ctx, dir).await, [("backup-2.sql.gz".into(), 14)]);

    failed_uploads(s, ctx, dir).await;

    let parent = format!("{root}/nested");
    assert_eq!(s.list_dirs(ctx, &parent).await.unwrap(), ["pg"]);
    assert!(
        s.list_dirs(ctx, &format!("{dir}/missing"))
            .await
            .unwrap()
            .is_empty()
    );
    s.delete(ctx, dir, "backup-2.sql.gz").await.unwrap();
    s.remove_dir(ctx, dir).await.unwrap();
    assert!(s.list_dirs(ctx, &parent).await.unwrap().is_empty());

    let (cancelled, guard) = ctx.with_cancel();
    drop(guard);
    assert!(s.list(&cancelled, dir).await.is_err());
}

/// An upload whose data ends with an error, or that is cancelled, leaves nothing behind and keeps the existing file.
async fn failed_uploads(s: &dyn Storage, ctx: &Ctx, dir: &str) {
    let before = files(s, ctx, dir).await;
    let assert_unchanged = async |what: &str| {
        assert_eq!(files(s, ctx, dir).await, before, "{what}");
        let left = s
            .abort_incomplete(ctx, dir, Time::now() + HOUR, &|_: &str| true)
            .await;
        assert_eq!(left, (vec![], Ok(())), "{what}");
    };

    // The last one is more than two S3 parts.
    for size in [0, 1000, 12 << 20] {
        let broken = Err(Error::new("the command failed"));
        let result = upload(
            s,
            ctx,
            dir,
            "backup-2.sql.gz",
            &vec![0; size],
            broken,
            &silent(),
        )
        .await;
        let error = result.unwrap_err().to_string();
        assert!(
            error.contains("the command failed"),
            "{size} bytes: {error}"
        );
        assert_unchanged(&format!("failure after {size} bytes")).await;
    }

    let (cancelled, guard) = ctx.with_cancel();
    let (writer, body) = storage::body();
    let write = async {
        for _ in 0..6 {
            writer.write(vec![0; 1 << 20].into()).await.unwrap();
        }
        drop(guard);
        std::future::pending::<()>().await;
    };
    let progress = silent();
    let result = tokio::select! {
        result = s.upload(&cancelled, dir, "backup-3.sql.gz", body, &progress) => result,
        () = write => unreachable!(),
    };
    assert!(result.is_err());
    assert_unchanged("cancelled").await;

    let stored = upload(s, ctx, dir, "empty", b"", Ok(()), &silent())
        .await
        .unwrap();
    assert_eq!(stored.size, 0);
    assert!(names(s, ctx, dir).await.contains(&"empty".into()));
    s.delete(ctx, dir, "empty").await.unwrap();
}

#[tokio::test]
#[ignore = "needs an FTP server"]
async fn ftp() {
    let s = FtpStorage::new(Ftp {
        addr: var("OAP_TEST_FTP_ADDR"),
        user: var("OAP_TEST_FTP_USER"),
        password: var("OAP_TEST_FTP_PASSWORD"),
        folder: var("OAP_TEST_FTP_FOLDER"),
        tls: false,
        timeout: Duration::from_secs(10),
    });
    exercise(&s).await;
}

#[tokio::test]
#[ignore = "needs an S3 server"]
async fn s3() {
    let bucket = "oap-backup-it";
    let s = S3Storage::new(S3 {
        endpoint: var("OAP_TEST_S3_ENDPOINT"),
        bucket: bucket.into(),
        prefix: "prod".into(),
        region: "us-east-1".into(),
        insecure: true,
        access_key: env::var("OAP_TEST_S3_ACCESS_KEY").unwrap_or("minioadmin".into()),
        secret_key: env::var("OAP_TEST_S3_SECRET_KEY").unwrap_or("minioadmin".into()),
        part_size: 5 << 20,
    });
    let client = s.client(&Ctx::background()).await.unwrap();
    if client.head_bucket().bucket(bucket).send().await.is_err() {
        client.create_bucket().bucket(bucket).send().await.unwrap();
    }
    exercise(&s).await;
    abort_incomplete(&s, client, bucket).await;
}

/// Multipart uploads that a killed oap-backup has left behind.
async fn abort_incomplete(s: &dyn Storage, client: &aws_sdk_s3::Client, bucket: &str) {
    let dir = unique("it-mp");
    for path in ["a", "p1/b", "p1/deep/c"] {
        let key = format!("prod/{dir}/{path}");
        let upload = client
            .create_multipart_upload()
            .bucket(bucket)
            .key(&key)
            .send()
            .await
            .unwrap();
        let part = client
            .upload_part()
            .bucket(bucket)
            .key(&key)
            .upload_id(upload.upload_id().unwrap());
        part.part_number(1)
            .body(ByteStream::from_static(b"part"))
            .send()
            .await
            .unwrap();
    }
    let ctx = Ctx::background();
    let aborted = async |before: Time, matches: fn(&str) -> bool| {
        let (mut paths, result) = s.abort_incomplete(&ctx, &dir, before, &matches).await;
        result.unwrap();
        paths.sort();
        paths.join(" ")
    };
    let later = Time::now() + HOUR;
    assert_eq!(aborted(Time::now() - HOUR, |_| true).await, "", "too young");
    assert_eq!(aborted(later, |path| path == "p1/b").await, "p1/b");
    assert_eq!(aborted(later, |_| true).await, "a p1/deep/c");
    assert_eq!(aborted(later, |_| true).await, "");
}
