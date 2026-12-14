use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::interceptors::BeforeTransmitInterceptorContextMut;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{
    BehaviorVersion, ConfigBag, Credentials, Intercept, Region, RequestChecksumCalculation,
    ResponseChecksumValidation, RuntimeComponents, SharedHttpClient, StalledStreamProtectionConfig,
};
use aws_sdk_s3::error::{BoxError, ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::{ByteStream, DateTime, SdkBody};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use aws_smithy_http_client::tls;
use bytes::{Bytes, BytesMut};
use http_body::{Frame, SizeHint};
use tokio::sync::OnceCell;

use super::{Body, CLEANUP_TIMEOUT, File, Progress, Storage, Stored};
use crate::bail;
use crate::clock::Time;
use crate::config::S3;
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::humanize;

/// Stores backups in an S3-compatible bucket (AWS S3, MinIO, Ceph RGW, Hetzner/Wasabi/...). Objects are keyed
/// `<s3_prefix>/<dir>/<name>`.
pub struct S3Storage {
    cfg: S3,
    /// Is made by the first request, because the region may have to be asked for.
    client: OnceCell<Client>,
}

/// S3 does not take more parts for one object.
const MAX_PARTS: i32 = 10_000;

/// The time a request without much data gets for one attempt.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a new multipart upload may take to be created after the backup was cancelled.
const CREATE_GRACE: Duration = Duration::from_secs(5);

static HTTP: LazyLock<SharedHttpClient> = LazyLock::new(|| {
    let provider = tls::Provider::Rustls(tls::rustls_provider::CryptoMode::Ring);
    aws_smithy_http_client::Builder::new()
        .tls_provider(provider)
        .build_https()
});

impl S3Storage {
    pub fn new(cfg: S3) -> S3Storage {
        S3Storage {
            cfg,
            client: OnceCell::new(),
        }
    }

    fn key(&self, dir: &str, name: &str) -> String {
        let parts = [self.cfg.prefix.as_str(), dir, name];
        let segments: Vec<&str> = parts
            .iter()
            .flat_map(|p| p.split('/'))
            .filter(|s| !s.is_empty())
            .collect();
        segments.join("/")
    }

    /// The prefix of everything inside dir.
    fn dir_key(&self, dir: &str) -> String {
        self.key(dir, "") + "/"
    }

    fn location(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.cfg.bucket)
    }

    /// The client. The first call asks the server for the region if it is not configured.
    pub async fn client(&self, ctx: &Ctx) -> Result<&Client> {
        let connect = async {
            let region = match (self.cfg.region.as_str(), aws_region(&self.cfg.endpoint)) {
                ("", Some(Some(region))) => region,
                ("", _) => bucket_region(&self.cfg).await?,
                (region, _) => region.into(),
            };
            Ok(new_client(&self.cfg, &region))
        };
        ctx.run(self.client.get_or_try_init(|| connect)).await?
    }

    async fn upload_parts(
        &self,
        ctx: &Ctx,
        key: &str,
        id: &str,
        first: BytesMut,
        body: &mut Body,
        progress: &Progress,
    ) -> Result<i64> {
        let client = self.client(ctx).await?;
        let mut done = CompletedMultipartUpload::builder();
        let mut part = first;
        let mut size = 0;
        for number in 1.. {
            if number > MAX_PARTS {
                let part_size = humanize::bytes(self.cfg.part_size as i64);
                bail!(
                    "the file does not fit in {MAX_PARTS} parts of {part_size}; increase --s3_part_size"
                );
            }
            let last = part.len() < self.cfg.part_size;
            let data = part.freeze();
            size += data.len() as i64;
            let request = client
                .upload_part()
                .bucket(&self.cfg.bucket)
                .key(key)
                .upload_id(id)
                .part_number(number)
                .body(ByteStream::from(data.clone()))
                .customize()
                .interceptor(ReportProgress {
                    data: data.clone(),
                    progress: progress.clone(),
                })
                .send();
            let sent = ctx.run(request).await?.map_err(s3_error)?;
            done = done.parts(
                CompletedPart::builder()
                    .part_number(number)
                    .set_e_tag(sent.e_tag)
                    .build(),
            );
            if last {
                break;
            }
            // The memory of the part is free again, unless the HTTP client still holds on to it.
            part = data.try_into_mut().unwrap_or_default();
            part.clear();
            fill(&mut part, self.cfg.part_size, body).await?;
            if part.is_empty() {
                break;
            }
        }
        let request = client
            .complete_multipart_upload()
            .bucket(&self.cfg.bucket)
            .key(key)
            .upload_id(id)
            .multipart_upload(done.build())
            .send();
        ctx.run(request).await?.map_err(s3_error)?;
        Ok(size)
    }

    async fn put(&self, ctx: &Ctx, key: &str, body: &mut Body, progress: &Progress) -> Result<i64> {
        let client = self.client(ctx).await?;
        let mut first = BytesMut::new();
        fill(&mut first, self.cfg.part_size, body).await?;
        if first.len() < self.cfg.part_size {
            let size = first.len() as i64;
            let data = first.freeze();
            let request = client
                .put_object()
                .bucket(&self.cfg.bucket)
                .key(key)
                .content_type(CONTENT_TYPE)
                .body(ByteStream::from(data.clone()))
                .customize()
                .interceptor(ReportProgress {
                    data,
                    progress: progress.clone(),
                })
                .send();
            ctx.run(request).await?.map_err(s3_error)?;
            return Ok(size);
        }

        let request = client
            .create_multipart_upload()
            .bucket(&self.cfg.bucket)
            .key(key)
            .content_type(CONTENT_TYPE)
            .customize()
            .config_override(short_request())
            .send();
        // When ctx ends, the server may already have created the upload. Only its answer tells the id to abort it.
        let too_late = async {
            let error = ctx.done().await;
            tokio::time::sleep(CREATE_GRACE).await;
            error
        };
        let created = tokio::select! {
            created = request => created.map_err(s3_error)?,
            error = too_late => return Err(error),
        };
        let Some(id) = created.upload_id else {
            bail!("the server did not return an upload id");
        };
        let result = self
            .upload_parts(ctx, key, &id, first, body, progress)
            .await;
        if result.is_err() {
            // Also after ctx has ended. If it fails, retention pruning aborts the upload later.
            let abort = client
                .abort_multipart_upload()
                .bucket(&self.cfg.bucket)
                .key(key)
                .upload_id(&id)
                .send();
            let _ = tokio::time::timeout(CLEANUP_TIMEOUT, abort).await;
        }
        result
    }

    /// The files and the folders directly inside dir.
    async fn entries(&self, ctx: &Ctx, dir: &str) -> Result<(Vec<File>, Vec<String>)> {
        let prefix = self.dir_key(dir);
        let client = self.client(ctx).await?;
        let (mut files, mut dirs) = (Vec::new(), Vec::new());
        let mut token = None;
        loop {
            let request = client
                .list_objects_v2()
                .bucket(&self.cfg.bucket)
                .prefix(&prefix)
                .delimiter("/")
                .set_continuation_token(token)
                .customize()
                .config_override(short_request())
                .send();
            let page = ctx
                .run(request)
                .await?
                .map_err(|e| s3_error(e).context(format!("s3 list {}", self.location(&prefix))))?;
            for object in page.contents.unwrap_or_default() {
                let name = object
                    .key
                    .as_deref()
                    .and_then(|k| k.strip_prefix(&prefix))
                    .unwrap_or_default();
                if !name.is_empty() && !name.contains('/') {
                    files.push(File {
                        name: name.into(),
                        size: object.size.unwrap_or_default(),
                        modified: object.last_modified.map(time),
                    });
                }
            }
            for folder in page.common_prefixes.unwrap_or_default() {
                let name = folder
                    .prefix
                    .as_deref()
                    .and_then(|p| p.strip_prefix(&prefix)?.strip_suffix('/'));
                if let Some(name) = name.filter(|n| !n.is_empty()) {
                    dirs.push(name.into());
                }
            }
            token = page.next_continuation_token;
            if token.is_none() || page.is_truncated != Some(true) {
                return Ok((files, dirs));
            }
        }
    }

    async fn delete_key(&self, ctx: &Ctx, key: &str) -> Result<()> {
        let client = self.client(ctx).await?;
        let request = client.delete_object().bucket(&self.cfg.bucket).key(key);
        let request = request.customize().config_override(short_request()).send();
        match ctx.run(request).await? {
            Ok(_) => Ok(()),
            Err(e) => Err(s3_error(e).context(format!("s3 delete {}", self.location(key)))),
        }
    }

    /// The unfinished uploads below prefix that were started before the given time, as (key, upload id).
    async fn incomplete(
        &self,
        ctx: &Ctx,
        prefix: &str,
        before: Time,
    ) -> Result<Vec<(String, String)>> {
        let client = self.client(ctx).await?;
        let mut found = Vec::new();
        let (mut key_marker, mut id_marker) = (None, None);
        loop {
            let request = client
                .list_multipart_uploads()
                .bucket(&self.cfg.bucket)
                .prefix(prefix)
                .set_key_marker(key_marker)
                .set_upload_id_marker(id_marker)
                .customize()
                .config_override(short_request())
                .send();
            let page = ctx.run(request).await?.map_err(|e| {
                s3_error(e).context(format!(
                    "s3 list unfinished uploads {}",
                    self.location(prefix)
                ))
            })?;
            for upload in page.uploads.unwrap_or_default() {
                if let (Some(key), Some(id), Some(started)) =
                    (upload.key, upload.upload_id, upload.initiated)
                    && time(started) < before
                {
                    found.push((key, id));
                }
            }
            (key_marker, id_marker) = (page.next_key_marker, page.next_upload_id_marker);
            if page.is_truncated != Some(true) || key_marker.is_none() {
                return Ok(found);
            }
        }
    }
}

const CONTENT_TYPE: &str = "application/octet-stream";

#[async_trait]
impl Storage for S3Storage {
    /// The size is not known in advance, so a file bigger than one part is sent as a multipart upload: each part is
    /// collected in memory and then sent. An object exists only once its upload is completed; a failed one is aborted,
    /// also when ctx has ended.
    async fn upload(
        &self,
        ctx: &Ctx,
        dir: &str,
        name: &str,
        mut body: Body,
        progress: &Progress,
    ) -> Result<Stored> {
        let key = self.key(dir, name);
        let location = self.location(&key);
        ctx.run(body.ready()).await??;
        match self.put(ctx, &key, &mut body, progress).await {
            Ok(size) => Ok(Stored { location, size }),
            Err(e) => Err(e.context(format!("s3 put {location}"))),
        }
    }

    async fn list(&self, ctx: &Ctx, dir: &str) -> Result<Vec<String>> {
        let (files, _) = self.entries(ctx, dir).await?;
        Ok(files.into_iter().map(|f| f.name).collect())
    }

    async fn list_files(&self, ctx: &Ctx, dir: &str) -> Result<Vec<File>> {
        Ok(self.entries(ctx, dir).await?.0)
    }

    async fn delete(&self, ctx: &Ctx, dir: &str, name: &str) -> Result<()> {
        self.delete_key(ctx, &self.key(dir, name)).await
    }

    /// Folders are the common prefixes of the keys.
    async fn list_dirs(&self, ctx: &Ctx, dir: &str) -> Result<Vec<String>> {
        Ok(self.entries(ctx, dir).await?.1)
    }

    /// Object storage has no folders: a prefix disappears with its last object. Only a `<dir>/` placeholder object, as
    /// created by some S3 consoles, needs removing; deleting a missing key is not an error.
    async fn remove_dir(&self, ctx: &Ctx, dir: &str) -> Result<()> {
        self.delete_key(ctx, &self.dir_key(dir)).await
    }

    /// Aborts multipart uploads, whose parts take space but are not listed as objects.
    async fn abort_incomplete(
        &self,
        ctx: &Ctx,
        dir: &str,
        before: Time,
        matches: &(dyn for<'a> Fn(&'a str) -> bool + Send + Sync),
    ) -> (Vec<String>, Result<()>) {
        let prefix = self.dir_key(dir);
        let (client, stale) = match (
            self.client(ctx).await,
            self.incomplete(ctx, &prefix, before).await,
        ) {
            (Ok(client), Ok(stale)) => (client, stale),
            (Err(e), _) | (_, Err(e)) => return (Vec::new(), Err(e)),
        };
        let (mut aborted, mut errors) = (Vec::new(), Vec::new());
        for (key, id) in stale {
            let Some(path) = key.strip_prefix(&prefix).filter(|path| matches(path)) else {
                continue;
            };
            let request = client
                .abort_multipart_upload()
                .bucket(&self.cfg.bucket)
                .key(&key)
                .upload_id(id);
            let error = match ctx
                .run(request.customize().config_override(short_request()).send())
                .await
            {
                Ok(Err(e)) if e.code() == Some("NoSuchUpload") => None,
                Ok(result) => result.err().map(s3_error),
                Err(e) => Some(e),
            };
            match error {
                None => aborted.push(path.into()),
                Some(e) => {
                    errors.push(e.context(format!("s3 abort upload of {}", self.location(&key))))
                }
            }
        }
        (aborted, Error::join(errors).map_or(Ok(()), Err))
    }
}

/// Reads body into part until it has size bytes or the body ends.
async fn fill(part: &mut BytesMut, size: usize, body: &mut Body) -> Result<()> {
    if let Some(rest) = body.next().await? {
        let mut data = rest;
        loop {
            let n = data.len().min(size - part.len());
            if part.capacity() < size && part.len() + n > 1 << 20 {
                // Grow at once: doubling would need more memory than one part.
                part.reserve(size - part.len());
            }
            part.extend_from_slice(&data.split_to(n));
            if !data.is_empty() {
                body.first = Some(data);
            }
            if part.len() == size {
                break;
            }
            match body.next().await? {
                Some(next) => data = next,
                None => break,
            }
        }
    }
    Ok(())
}

/// The region in an AWS endpoint: None if the endpoint is none of AWS, Some(None) if it does not name a region.
fn aws_region(endpoint: &str) -> Option<Option<String>> {
    let host = endpoint.split(':').next()?;
    let host = host
        .strip_suffix(".amazonaws.com")
        .or_else(|| host.strip_suffix(".amazonaws.com.cn"))?;
    if host == "s3" {
        return Some(None);
    }
    let region = host
        .strip_prefix("s3.")
        .or_else(|| host.strip_prefix("s3-"))?;
    let region = region.strip_prefix("dualstack.").unwrap_or(region);
    // Anything longer, such as a VPC endpoint, has to be used as it is.
    (!region.contains('.')).then(|| Some(region.into()))
}

const DEFAULT_REGION: &str = "us-east-1";

/// Asks the server for the region of the bucket. Many S3-compatible servers do not have regions and take any.
async fn bucket_region(cfg: &S3) -> Result<String> {
    let client = new_client(cfg, DEFAULT_REGION);
    let request = client.get_bucket_location().bucket(&cfg.bucket);
    match request
        .customize()
        .config_override(short_request())
        .send()
        .await
    {
        Ok(output) => Ok(
            match output.location_constraint.as_ref().map(|r| r.as_str()) {
                None | Some("") => DEFAULT_REGION.into(),
                Some("EU") => "eu-west-1".into(),
                Some(region) => region.into(),
            },
        ),
        // The answer to a request for another region names the right one.
        Err(SdkError::ServiceError(e)) => Ok(e
            .raw()
            .headers()
            .get("x-amz-bucket-region")
            .unwrap_or(DEFAULT_REGION)
            .into()),
        Err(e) => Err(s3_error(e).context(format!("s3 region of the bucket {}", cfg.bucket))),
    }
}

fn new_client(cfg: &S3, region: &str) -> Client {
    let credentials = Credentials::new(&cfg.access_key, &cfg.secret_key, None, None, "oap-backup");
    let mut builder = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .http_client(HTTP.clone())
        .credentials_provider(credentials)
        .region(Region::new(region.to_string()))
        .retry_config(RetryConfig::standard().with_max_attempts(10))
        .timeout_config(
            TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(10))
                .build(),
        )
        // A part is sent as fast as the server takes it.
        .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
        // Not all S3-compatible servers know the checksums that the SDK adds by default. The payload is signed, and so
        // checked, anyway.
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
    if aws_region(&cfg.endpoint).is_none() || cfg.insecure {
        let scheme = if cfg.insecure { "http" } else { "https" };
        builder = builder.endpoint_url(format!("{scheme}://{}", cfg.endpoint));
        // Alibaba Cloud only takes the bucket as a part of the host name, most others only as a part of the path.
        builder = builder.force_path_style(!cfg.endpoint.contains(".aliyuncs.com"));
    }
    Client::from_conf(builder.build())
}

/// Limits one attempt of a request that does not carry the data of a file.
fn short_request() -> aws_sdk_s3::config::Builder {
    let timeouts = TimeoutConfig::builder()
        .connect_timeout(Duration::from_secs(10))
        .operation_attempt_timeout(ATTEMPT_TIMEOUT)
        .build();
    aws_sdk_s3::Config::builder().timeout_config(timeouts)
}

fn s3_error<E: ProvideErrorMetadata + std::error::Error + 'static, R: std::fmt::Debug + 'static>(
    error: SdkError<E, R>,
) -> Error {
    match (error.message(), error.code()) {
        (Some(message), Some(code)) if !message.is_empty() => {
            Error::new(format!("{message} ({code})"))
        }
        (_, Some(code)) => Error::new(code),
        _ => Error::chain(&error),
    }
}

fn time(t: DateTime) -> Time {
    Time::from_unix(t.secs())
}

/// Reports the bytes of a request body while they are sent. It replaces the body after the request is signed, so the
/// signature still covers the data.
struct ReportProgress {
    /// The body of the request. Its memory is shared, not copied.
    data: Bytes,
    progress: Progress,
}

impl std::fmt::Debug for ReportProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReportProgress")
    }
}

impl Intercept for ReportProgress {
    fn name(&self) -> &'static str {
        "ReportProgress"
    }

    fn modify_before_transmit(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> std::result::Result<(), BoxError> {
        let body = ReportedBody {
            data: self.data.clone(),
            progress: self.progress.clone(),
        };
        *context.request_mut().body_mut() = SdkBody::from_body_1_x(body);
        Ok(())
    }
}

struct ReportedBody {
    data: Bytes,
    progress: Progress,
}

impl http_body::Body for ReportedBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, Self::Error>>> {
        // The next piece is asked for when the one before has been sent.
        let n = self.data.len().min(64 << 10);
        if n == 0 {
            return Poll::Ready(None);
        }
        (self.progress)(n as i64);
        Poll::Ready(Some(Ok(Frame::data(self.data.split_to(n)))))
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.data.len() as u64)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn storage(prefix: &str) -> S3Storage {
        S3Storage::new(S3 {
            endpoint: "localhost:9000".into(),
            bucket: "b".into(),
            prefix: prefix.into(),
            region: String::new(),
            insecure: true,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            part_size: 5 << 20,
        })
    }

    #[test]
    fn keys() {
        for (prefix, want) in [
            ("", "pg/backup-1.sql.gz"),
            ("prod", "prod/pg/backup-1.sql.gz"),
            ("/prod/", "prod/pg/backup-1.sql.gz"),
        ] {
            let s = storage(prefix);
            assert_eq!(s.key("pg", "backup-1.sql.gz"), want);
            assert_eq!(s.dir_key("pg"), want.replace("backup-1.sql.gz", ""));
        }
    }

    #[test]
    fn regions_of_aws_endpoints() {
        for (endpoint, want) in [
            ("s3.amazonaws.com", Some(None)),
            (
                "s3.eu-west-1.amazonaws.com:443",
                Some(Some("eu-west-1".into())),
            ),
            ("s3-us-west-2.amazonaws.com", Some(Some("us-west-2".into()))),
            (
                "s3.dualstack.eu-central-1.amazonaws.com",
                Some(Some("eu-central-1".into())),
            ),
            (
                "s3.cn-north-1.amazonaws.com.cn",
                Some(Some("cn-north-1".into())),
            ),
            ("bucket.vpce-1.s3.eu-west-1.vpce.amazonaws.com", None),
            ("minio:9000", None),
        ] {
            assert_eq!(aws_region(endpoint), want, "{endpoint}");
        }
    }

    #[tokio::test]
    async fn parts() {
        let (writer, mut body) = super::super::body();
        let write = async {
            for n in [3, 10, 1, 6] {
                writer.write(Bytes::from(vec![b'x'; n])).await.unwrap();
            }
            writer.finish(Ok(())).await;
        };
        let read = async {
            let mut sizes = Vec::new();
            loop {
                let mut part = BytesMut::new();
                fill(&mut part, 8, &mut body).await.unwrap();
                sizes.push(part.len());
                if part.len() < 8 {
                    return sizes;
                }
            }
        };
        let (_, sizes) = tokio::join!(write, read);
        assert_eq!(sizes, [8, 8, 4]);
    }

    /// The whole body is reported and stays what it was.
    #[test]
    fn progress() {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = sent.clone();
        let mut body = ReportedBody {
            data: Bytes::from(vec![1; 100_000]),
            progress: Arc::new(move |n| log.lock().unwrap().push(n)),
        };
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut size = 0;
        while let Poll::Ready(Some(Ok(frame))) =
            http_body::Body::poll_frame(Pin::new(&mut body), &mut cx)
        {
            size += frame.into_data().unwrap().len();
        }
        assert_eq!(
            (size, sent.lock().unwrap().as_slice()),
            (100_000, [65_536, 34_464].as_slice())
        );
    }
}
