//! The command-line configuration of the service, and its storage part, which the upload container of a backup pod gets
//! too.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::clock::Zone;
use crate::flags::{FlagError, Flags};
use crate::textfmt::{duration, duration_nanos, quote};

// Environment variables holding storage credentials. Secrets are read from the environment only (never from flags) so
// they do not show up in the pod spec args or in `ps` output.
pub const ENV_FTP_PASSWORD: &str = "FTP_PASSWORD";
pub const ENV_S3_ACCESS_KEY: &str = "S3_ACCESS_KEY";
pub const ENV_S3_SECRET_KEY: &str = "S3_SECRET_KEY";

/// Looks up an environment variable; the empty string if it is not set.
pub type Getenv<'a> = &'a dyn Fn(&str) -> String;

/// The variables of this process.
pub fn getenv(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

/// The backup storage.
#[derive(Clone, Debug)]
pub enum Storage {
    Ftp(Ftp),
    S3(S3),
}

#[derive(Clone)]
pub struct Ftp {
    pub addr: String,
    pub user: String,
    pub password: String,
    pub folder: String,
    pub tls: bool,
    pub timeout: Duration,
}

/// An S3-compatible storage.
#[derive(Clone)]
pub struct S3 {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub insecure: bool,
    pub access_key: String,
    pub secret_key: String,
    /// The size in bytes of the parts of a multipart upload. Each running upload keeps one part in memory.
    pub part_size: usize,
}

// Credentials stay out of the debug output.
impl std::fmt::Debug for Ftp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Ftp({}@{}{})", self.user, self.addr, self.folder)
    }
}

impl std::fmt::Debug for S3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S3({} {}/{})", self.endpoint, self.bucket, self.prefix)
    }
}

/// With at most 10000 parts this allows files of up to 625 GiB.
const DEFAULT_S3_PART_SIZE_MIB: i64 = 64;
/// S3 limits the size of a part to 5 MiB - 5 GiB.
const MIN_S3_PART_SIZE_MIB: i64 = 5;
const MAX_S3_PART_SIZE_MIB: i64 = 5 << 10;

/// The parsed and validated configuration of the service.
#[derive(Clone, Debug)]
pub struct Config {
    /// How often pods are re-listed and the schedules reconciled.
    pub refresh: Duration,
    /// Restricts pod discovery to one namespace; empty means all.
    pub namespace: String,
    /// Is used for pods without the `oap/backup-schedule` annotation.
    pub default_schedule: String,
    /// The default zone of the schedules (a pod can have another one, with a `CRON_TZ=` prefix in its annotation).
    pub timezone: Zone,

    pub max_concurrent: usize,
    pub retries: u32,
    pub retry_delay: Duration,
    pub backup_timeout: Duration,
    pub helper_timeout: Duration,
    /// The age at which retention pruning takes an unfinished upload for an abandoned one. It exceeds `backup_timeout`,
    /// so an upload that is still running is never touched.
    pub stale_upload_age: Duration,
    /// The oap-backup image that uploads the backups: it runs in the backup pods, next to the backup command.
    pub sidecar_image: String,
    /// How long running backups may continue after SIGTERM before they are cancelled.
    pub shutdown_timeout: Duration,

    pub storage: Storage,

    pub metrics_port: u16,
    pub log_level: String,
}

fn flags() -> Flags {
    let mut f = Flags::default();
    f.duration(
        "refresh",
        60,
        "how often to re-list pods and reconcile backup schedules",
    );
    f.string(
        "namespace",
        "",
        "only discover pods in this namespace (default: all namespaces)",
    );
    f.string(
        "default_schedule",
        "@daily",
        "cron schedule for pods without the oap/backup-schedule annotation",
    );
    f.string(
        "timezone",
        "UTC",
        "default time zone for cron schedules (IANA name, e.g. Europe/Kyiv)",
    );
    f.int(
        "max_concurrent",
        2,
        "maximum number of backups running at the same time",
    );
    f.int("retries", 2, "how many times a failed backup is retried");
    f.duration("retry_delay", 5 * 60, "delay between backup retries");
    f.duration(
        "backup_timeout",
        3600,
        "timeout of a single backup attempt (backup command and upload); with oap/backup-parts: of listing the parts \
         and of every part",
    );
    f.duration(
        "helper_timeout",
        2 * 60,
        "how long to wait for the containers of a backup pod to start",
    );
    f.duration(
        "stale_upload_age",
        48 * 3600,
        "delete unfinished uploads (ftp: .tmp files, s3: multipart uploads) older than this; must exceed \
         --backup_timeout",
    );
    f.string(
        "sidecar_image",
        "",
        "oap-backup image for the backup pods, where it uploads the output of the backup command (required)",
    );
    f.duration(
        "shutdown_timeout",
        30,
        "on SIGTERM, how long running backups may finish before they are cancelled",
    );
    storage_flags(&mut f);
    f.int(
        "metrics_port",
        9090,
        "TCP port for /metrics, /healthz and /run",
    );
    f.string("loglevel", "info", "log level: debug, info, warn, or error");
    f
}

/// The service flags, one per line with type, description and default, sorted by name.
pub fn usage() -> String {
    flags().usage()
}

/// Parses and validates the flags of the service. `args` do not include the program name.
pub fn load(args: &[String], getenv: Getenv) -> Result<Config, FlagError> {
    let mut f = flags();
    let rest = f.parse(args)?;
    if !rest.is_empty() {
        return Err(FlagError::Invalid(format!(
            "unexpected arguments: {}",
            rest.join(" ")
        )));
    }
    from_flags(&f, getenv).map_err(FlagError::Invalid)
}

fn from_flags(f: &Flags, getenv: Getenv) -> Result<Config, String> {
    let positive = |name: &str| match f.get_duration(name) {
        n if n > 0 => Ok(Duration::from_nanos(n as u64)),
        n => Err(format!(
            "--{name} must be positive, got {}",
            duration_nanos(n)
        )),
    };
    let not_negative = |name: &str| match f.get_duration(name) {
        n if n >= 0 => Ok(Duration::from_nanos(n as u64)),
        n => Err(format!(
            "--{name} must not be negative, got {}",
            duration_nanos(n)
        )),
    };

    let refresh = positive("refresh")?;
    let default_schedule = f.get_string("default_schedule");
    if default_schedule.trim().is_empty() {
        return Err("--default_schedule must not be empty".into());
    }
    let timezone = f.get_string("timezone");
    let timezone = Zone::load(&timezone)
        .map_err(|e| format!("invalid --timezone {}: {e}", quote(&timezone)))?;
    let max_concurrent = match f.get_int("max_concurrent") {
        n if n > 0 => n as usize,
        n => return Err(format!("--max_concurrent must be positive, got {n}")),
    };
    let retries = match f.get_int("retries") {
        n if n >= 0 => u32::try_from(n).unwrap_or(u32::MAX),
        n => return Err(format!("--retries must not be negative, got {n}")),
    };
    let retry_delay = not_negative("retry_delay")?;
    let backup_timeout = positive("backup_timeout")?;
    let helper_timeout = positive("helper_timeout")?;
    let stale_upload_age = f.get_duration("stale_upload_age");
    if stale_upload_age <= f.get_duration("backup_timeout") {
        return Err(format!(
            "--stale_upload_age ({}) must be greater than --backup_timeout ({}), or uploads could be deleted while \
             they run",
            duration_nanos(stale_upload_age),
            duration(backup_timeout)
        ));
    }
    let shutdown_timeout = not_negative("shutdown_timeout")?;
    let metrics_port = match f.get_int("metrics_port") {
        n @ 1..=65535 => n as u16,
        n => {
            return Err(format!(
                "--metrics_port must be between 1 and 65535, got {n}"
            ));
        }
    };

    let storage = storage_from_flags(f, getenv)?;
    let sidecar_image = f.get_string("sidecar_image").trim().to_string();
    if sidecar_image.is_empty() {
        return Err(
            "--sidecar_image is required: the oap-backup image, normally the one of this service"
                .into(),
        );
    }
    if let Storage::S3(s3) = &storage
        && (s3.access_key.is_empty() || s3.secret_key.is_empty())
    {
        return Err(format!(
            "${ENV_S3_ACCESS_KEY} and ${ENV_S3_SECRET_KEY} are required with --storage=s3: the backup pods do not \
             have this service's IAM role"
        ));
    }
    Ok(Config {
        refresh,
        namespace: f.get_string("namespace"),
        default_schedule,
        timezone,
        max_concurrent,
        retries,
        retry_delay,
        backup_timeout,
        helper_timeout,
        stale_upload_age: Duration::from_nanos(stale_upload_age as u64),
        sidecar_image,
        shutdown_timeout,
        storage,
        metrics_port,
        log_level: f.get_string("loglevel"),
    })
}

/// Defines the flags that select and configure the storage. See [`storage_from_flags`].
pub fn storage_flags(f: &mut Flags) {
    f.string("storage", "ftp", "backup storage backend: ftp or s3");

    f.string("ftp_addr", "", "ftp: server address host:port");
    f.string(
        "ftp_user",
        "",
        "ftp: user name (password from $FTP_PASSWORD)",
    );
    f.string("ftp_folder", "/", "ftp: root folder for backups");
    f.bool("ftp_tls", "ftp: use explicit TLS (AUTH TLS)");
    f.duration("ftp_timeout", 30, "ftp: dial/command timeout");

    f.string(
        "s3_endpoint",
        "",
        "s3: endpoint host[:port], e.g. s3.amazonaws.com or minio:9000",
    );
    f.string("s3_bucket", "", "s3: bucket name");
    f.string("s3_prefix", "", "s3: key prefix (root folder) for backups");
    f.string("s3_region", "", "s3: region (optional)");
    f.bool("s3_insecure", "s3: use plain HTTP instead of HTTPS");
    f.int(
        "s3_part_size",
        DEFAULT_S3_PART_SIZE_MIB,
        "s3: part size of uploads in MiB; every running backup keeps one part in memory, and a file can have 10000 \
         parts",
    );
    f.unit("MiB");
}

/// Validates the flags of [`storage_flags`] once they are parsed. getenv supplies the credentials.
pub fn storage_from_flags(f: &Flags, getenv: Getenv) -> Result<Storage, String> {
    let required = |name: &str, storage: &str| match f.get_string(name) {
        v if v.is_empty() => Err(format!("--{name} is required with --storage={storage}")),
        v => Ok(v),
    };
    let storage = f.get_string("storage");
    match storage.to_lowercase().as_str() {
        "ftp" => {
            let addr = required("ftp_addr", "ftp")?;
            let timeout = match f.get_duration("ftp_timeout") {
                n if n > 0 => Duration::from_nanos(n as u64),
                n => {
                    return Err(format!(
                        "--ftp_timeout must be positive, got {}",
                        duration_nanos(n)
                    ));
                }
            };
            Ok(Storage::Ftp(Ftp {
                addr,
                user: f.get_string("ftp_user"),
                password: getenv(ENV_FTP_PASSWORD),
                folder: f.get_string("ftp_folder"),
                tls: f.get_bool("ftp_tls"),
                timeout,
            }))
        }
        "s3" => {
            let endpoint = required("s3_endpoint", "s3")?;
            let bucket = required("s3_bucket", "s3")?;
            let part_size = f.get_int("s3_part_size");
            if !(MIN_S3_PART_SIZE_MIB..=MAX_S3_PART_SIZE_MIB).contains(&part_size) {
                return Err(format!(
                    "--s3_part_size must be between {MIN_S3_PART_SIZE_MIB} and {MAX_S3_PART_SIZE_MIB} (MiB), got \
                     {part_size}"
                ));
            }
            Ok(Storage::S3(S3 {
                endpoint,
                bucket,
                prefix: f.get_string("s3_prefix"),
                region: f.get_string("s3_region"),
                insecure: f.get_bool("s3_insecure"),
                access_key: getenv(ENV_S3_ACCESS_KEY),
                secret_key: getenv(ENV_S3_SECRET_KEY),
                part_size: (part_size as usize) << 20,
            }))
        }
        _ => Err(format!(
            "--storage must be \"ftp\" or \"s3\", got {}",
            quote(&storage)
        )),
    }
}

impl Storage {
    /// The configuration as the flags that [`storage_flags`] defines. Credentials are not part of it; see
    /// [`Storage::secrets`].
    pub fn args(&self) -> Vec<String> {
        match self {
            Storage::Ftp(c) => vec![
                "--storage=ftp".into(),
                format!("--ftp_addr={}", c.addr),
                format!("--ftp_user={}", c.user),
                format!("--ftp_folder={}", c.folder),
                format!("--ftp_tls={}", c.tls),
                format!("--ftp_timeout={}", duration(c.timeout)),
            ],
            Storage::S3(c) => vec![
                "--storage=s3".into(),
                format!("--s3_endpoint={}", c.endpoint),
                format!("--s3_bucket={}", c.bucket),
                format!("--s3_prefix={}", c.prefix),
                format!("--s3_region={}", c.region),
                format!("--s3_insecure={}", c.insecure),
                format!("--s3_part_size={}", c.part_size >> 20),
            ],
        }
    }

    /// The credentials by the name of their environment variable; the ones that are not set are left out.
    pub fn secrets(&self) -> BTreeMap<String, String> {
        let all = match self {
            Storage::Ftp(c) => vec![(ENV_FTP_PASSWORD, &c.password)],
            Storage::S3(c) => vec![
                (ENV_S3_ACCESS_KEY, &c.access_key),
                (ENV_S3_SECRET_KEY, &c.secret_key),
            ],
        };
        all.into_iter()
            .filter(|(_, v)| !v.is_empty())
            .map(|(k, v)| (k.into(), v.clone()))
            .collect()
    }

    /// Where the backups are, for people.
    pub fn description(&self) -> String {
        match self {
            Storage::Ftp(c) => {
                let tls = if c.tls { " (tls)" } else { "" };
                format!("ftp://{}@{}{}{tls}", c.user, c.addr, c.folder)
            }
            Storage::S3(c) => format!("s3://{}/{} (endpoint {})", c.bucket, c.prefix, c.endpoint),
        }
    }
}
