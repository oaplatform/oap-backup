//! Backs up Kubernetes pods that opt in via oap/backup-* annotations: on each pod's own cron schedule it starts a pod
//! that runs the annotated command and uploads its output to FTP or S3, and prunes old backups.
//!
//! With a command (list, describe, run) it is instead a client of a running oap-backup service; see
//! [`oap_backup::cli`].

use std::process::ExitCode;

use oap_backup::cli::{self, App};
use oap_backup::config::{self, getenv};
use oap_backup::ctx::Ctx;
use oap_backup::flags::FlagError;
use oap_backup::service::{self, help, help_requested};
use oap_backup::sidecar;
use tokio_util::sync::CancellationToken;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    let code = match args.first() {
        // The service cannot start without storage flags, so this is a usage error in either role. A non-zero exit also
        // keeps a Deployment that lost its args failing visibly.
        None => {
            eprint!("{}", help());
            2
        }
        Some(_) if help_requested(&args) => {
            print!("{}", help());
            0
        }
        // Not in the help: only the service runs it, in backup pods.
        Some(command) if sidecar::is_command(command) => {
            sidecar::main(&until_signal(), &args, &getenv).await
        }
        Some(command) if cli::is_command(command) => {
            match App::new(&getenv, std::io::stdout(), std::io::stderr()) {
                Ok(mut app) => app.run(&args).await,
                Err(e) => {
                    eprintln!("oap-backup: {e}");
                    cli::EXIT_FAILED
                }
            }
        }
        Some(_) => match config::load(&args, &getenv) {
            Ok(cfg) => service::run(&until_signal(), cfg).await,
            Err(FlagError::Help) => {
                print!("{}", help());
                0
            }
            Err(e) => {
                eprintln!("oap-backup: {e}\nRun 'oap-backup --help' for usage.");
                2
            }
        },
    };
    ExitCode::from(code as u8)
}

/// A context that ends when the process is asked to stop.
fn until_signal() -> Ctx {
    let token = CancellationToken::new();
    let ctx = Ctx::from_token(token.clone());
    tokio::spawn(async move {
        stop_signal().await;
        token.cancel();
    });
    ctx
}

#[cfg(unix)]
async fn stop_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut interrupt), Ok(mut terminate)) = (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) else {
        return std::future::pending().await;
    };
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
}

#[cfg(not(unix))]
async fn stop_signal() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}
