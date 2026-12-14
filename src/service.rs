//! The service: everything that the Deployment runs.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;

use crate::api::Api;
use crate::backup::Runner;
use crate::clock::Time;
use crate::config::{self, Config};
use crate::ctx::Ctx;
use crate::k8s::{self, BackupPods, Helpers, Sidecars};
use crate::log::{Level, Logger};
use crate::metrics::Metrics;
use crate::runlog::Recorder;
use crate::scheduler::{Manager, Options};
use crate::{cli, error, info, storage, warn};

/// The help of both roles of the binary: the CLI commands and the service with its flags.
pub fn help() -> String {
    format!(
        "oap-backup backs up Kubernetes pods that are annotated with oap/backup-*.
The commands below talk to a running oap-backup service.

{}
Service (this is what the Deployment runs):
  oap-backup --sidecar_image=<oap-backup image> --storage=ftp --ftp_addr=<host:port> [flags]
  oap-backup --sidecar_image=<oap-backup image> --storage=s3 --s3_endpoint=<host[:port]> --s3_bucket=<bucket> [flags]

Service flags:
{}
Environment:
  {}                   FTP password
  {}, {}   S3 static credentials
  {}              default --server of the commands
",
        cli::USAGE,
        config::usage(),
        config::ENV_FTP_PASSWORD,
        config::ENV_S3_ACCESS_KEY,
        config::ENV_S3_SECRET_KEY,
        cli::SERVER_ENV
    )
}

/// Whether the first argument asks for the general help.
pub fn help_requested(args: &[String]) -> bool {
    matches!(
        args.first().map(String::as_str),
        Some("help" | "-h" | "-help" | "--help")
    )
}

/// Logs to stderr at level. Records of a backup target are also kept in logs, for `oap-backup run --wait`.
fn new_logger(level: &str, logs: Arc<Recorder>) -> Logger {
    let parsed = Level::parse(level);
    let logger = Logger::new(std::io::stderr(), parsed.unwrap_or(Level::Info), Some(logs));
    if parsed.is_none() {
        warn!(logger, "unknown --loglevel, defaulting to info", "loglevel" => level);
    }
    logger
}

async fn listen(port: u16) -> std::io::Result<TcpListener> {
    // Where there is IPv6, this is for both.
    match TcpListener::bind((Ipv6Addr::UNSPECIFIED, port)).await {
        Ok(listener) => Ok(listener),
        Err(_) => TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await,
    }
}

/// Runs the service until ctx ends, and returns the exit code.
pub async fn run(ctx: &Ctx, cfg: Config) -> i32 {
    let logs = Arc::new(Recorder::default());
    let logger = new_logger(&cfg.log_level, logs.clone());
    let client = match k8s::client().await {
        Ok(client) => client,
        Err(e) => {
            error!(logger, "cannot create Kubernetes client", "error" => e);
            return 1;
        }
    };

    let metrics = Arc::new(Metrics::default());
    let helpers = Helpers {
        client: client.clone(),
        timeout: cfg.helper_timeout,
        poll: Duration::from_secs(2),
    };
    let pods = BackupPods {
        storage: cfg.storage.clone(),
        image: cfg.sidecar_image.clone(),
        backup_timeout: cfg.backup_timeout,
    };
    let runner = Arc::new(Runner {
        sidecars: Arc::new(Sidecars {
            helpers: helpers.clone(),
            pods,
        }),
        storage: storage::new(&cfg.storage),
        metrics: metrics.clone(),
        logger: logger.clone(),
        retries: cfg.retries,
        retry_delay: cfg.retry_delay,
        backup_timeout: cfg.backup_timeout,
        stale_upload_age: cfg.stale_upload_age,
        now: Time::now,
    });
    let manager = Manager::new(Options {
        client,
        namespace: cfg.namespace.clone(),
        default_schedule: cfg.default_schedule.clone(),
        timezone: cfg.timezone.clone(),
        refresh: cfg.refresh,
        max_concurrent: cfg.max_concurrent,
        shutdown_timeout: cfg.shutdown_timeout,
        runner: runner.clone(),
        metrics: metrics.clone(),
        logger: logger.clone(),
    });

    let storage_location = cfg.storage.description();
    info!(logger, "starting oap-backup",
        "namespace" => if cfg.namespace.is_empty() { "<all>" } else { &cfg.namespace },
        "storage" => &storage_location,
        "default_schedule" => &cfg.default_schedule,
        "timezone" => cfg.timezone.name(),
        "refresh" => cfg.refresh,
        "max_concurrent" => cfg.max_concurrent,
        "retries" => cfg.retries,
        "retry_delay" => cfg.retry_delay,
        "backup_timeout" => cfg.backup_timeout,
        "stale_upload_age" => cfg.stale_upload_age,
        "sidecar_image" => &cfg.sidecar_image,
        "metrics_port" => cfg.metrics_port,
        "loglevel" => &cfg.log_level,
    );

    let (deleted, result) = helpers
        .cleanup_orphans(&ctx.with_timeout(Duration::from_secs(30)), &cfg.namespace)
        .await;
    if let Err(e) = result {
        warn!(logger, "cleaning up orphaned helper pods failed", "error" => e);
    }
    if !deleted.is_empty() {
        info!(logger, "deleted orphaned helper pods", "pods" => deleted.join(","));
    }

    let api = Api {
        metrics,
        scheduler: manager.clone(),
        inspector: runner,
        logs,
        storage_location,
        inspect_timeout: Duration::from_secs(60),
        logger: logger.clone(),
    };
    let announce = async {
        ctx.done().await;
        info!(logger, "received shutdown signal, shutting down", "shutdown_timeout" => cfg.shutdown_timeout);
    };
    tokio::join!(
        announce,
        serve(ctx, api, cfg.metrics_port, &logger),
        manager.run(ctx)
    );
    info!(logger, "shutdown complete");
    0
}

/// Serves the API until ctx ends. Without it the backups still run.
async fn serve(ctx: &Ctx, api: Api, port: u16, logger: &Logger) {
    let listener = match listen(port).await {
        Ok(listener) => listener,
        Err(e) => {
            error!(logger, "http server failed", "error" => format!("listen tcp :{port}: {e}"));
            return;
        }
    };
    info!(logger, "http server listening", "addr" => format!(":{port}"));
    let stop = ctx.clone();
    let server = axum::serve(listener, api.router()).with_graceful_shutdown(async move {
        stop.done().await;
    });
    let too_late = async {
        ctx.done().await;
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    tokio::select! {
        result = server.into_future() => {
            if let Err(e) = result {
                error!(logger, "http server failed", "error" => e.to_string());
            }
        }
        () = too_late => {
            error!(logger, "error shutting down http server", "error" => "requests are still running");
        }
    }
}
