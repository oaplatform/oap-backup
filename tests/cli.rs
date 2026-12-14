use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use k8s_openapi::api::core::v1::Pod;
use oap_backup::annotations::{self, Target};
use oap_backup::api::{Api, Inspector, LogResponse, TargetDetail, TargetList};
use oap_backup::backup::{Outcome, StoredFile, StoredFolder};
use oap_backup::cli::{self, App, EXIT_FAILED, EXIT_OK, EXIT_USAGE, StatusReport};
use oap_backup::clock::{Time, Zone};
use oap_backup::ctx::Ctx;
use oap_backup::error::{Error, Result};
use oap_backup::info;
use oap_backup::log::{Level, Logger};
use oap_backup::metrics::Metrics;
use oap_backup::progress::Tracker;
use oap_backup::runlog::Recorder;
use oap_backup::scheduler::{JobRunner, Manager, Options, Trigger};
use oap_backup::service::{help, help_requested};
use oap_backup::textfmt::json_pretty;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

mod common;
use common::kube::FakeKube;
use common::{Buffer, golden, golden_text, no_env, strings};

#[derive(Deserialize)]
struct Golden {
    kind: String,
    #[serde(default)]
    lines: usize,
    input: Value,
    json: String,
    text: String,
}

/// The tables and the JSON output are the same as those of the Go version.
#[test]
fn golden_output() {
    fn read<T: DeserializeOwned>(c: &Golden) -> T {
        serde_json::from_value(c.input.clone()).unwrap()
    }
    let now = Time::parse_rfc3339("2026-11-24T12:00:00.0000005Z").unwrap();
    let cases: Vec<Golden> = golden("cli.json");
    assert!(cases.len() >= 15);
    for (i, c) in cases.iter().enumerate() {
        let (json, text) = match c.kind.as_str() {
            "list" => {
                let list: TargetList = read(c);
                (json_pretty(&list), cli::render_list(&list, now))
            }
            "detail" => {
                let detail: TargetDetail = read(c);
                (json_pretty(&detail), cli::render_detail(&detail, now))
            }
            _ => {
                let report: StatusReport = read(c);
                (
                    json_pretty(&report),
                    cli::render_status(&report, c.lines, now, &Zone::utc()),
                )
            }
        };
        assert_eq!(text, c.text, "case {i}: {}", c.kind);
        assert_eq!(json, c.json, "case {i}: {}", c.kind);
    }
}

#[test]
fn golden_help() {
    assert_eq!(help(), golden_text("help.txt"));
    for args in [
        &["help"][..],
        &["-h"],
        &["-help"],
        &["--help"],
        &["help", "list"],
    ] {
        assert!(help_requested(&strings(args)), "{args:?}");
    }
    for args in [
        &[][..],
        &["list"],
        &["list", "-h"],
        &["--storage=s3"],
        &["--storage=s3", "--help"],
    ] {
        assert!(!help_requested(&strings(args)), "{args:?}");
    }
}

#[test]
fn commands() {
    for command in ["list", "describe", "run", "refresh", "status", "help"] {
        assert!(cli::is_command(command), "{command}");
    }
    for other in ["", "--storage=s3", "-h", "--help", "serve", "upload"] {
        assert!(!cli::is_command(other), "{other}");
    }
}

/// The backups of the service under test. Like the real ones, they log with the target attribute.
struct Jobs {
    logger: Logger,
    /// Backups wait for a permit.
    permits: Semaphore,
    error: Mutex<Option<Error>>,
}

impl Jobs {
    fn fail(&self, error: Option<&str>) {
        *self.error.lock().unwrap() = error.map(Error::new);
    }

    fn block(&self) {
        self.permits.forget_permits(usize::MAX);
    }

    fn unblock(&self) {
        self.permits.add_permits(1000);
    }
}

#[async_trait]
impl JobRunner for Jobs {
    async fn run(&self, ctx: &Ctx, t: &Target, tracker: &Tracker) -> (Outcome, Option<Error>) {
        tracker.start_upload();
        tracker.set_uploaded(3 << 19);
        let log = self
            .logger
            .with(oap_backup::attrs!["target" => t.key(), "folder" => &t.file_folder]);
        info!(log, "running backup command", "pod" => &t.pod, "command" => &t.command);
        let _ = ctx.run(self.permits.acquire()).await;
        info!(log, "prune complete", "deleted" => 0, "kept" => 1);
        match self.error.lock().unwrap().clone() {
            Some(e) => (Outcome::default(), Some(e)),
            None => (
                Outcome {
                    files: 1,
                    size: 2048,
                    ..Default::default()
                },
                None,
            ),
        }
    }
}

#[derive(Default)]
struct Folders {
    folders: HashMap<String, Vec<StoredFolder>>,
    error: Mutex<Option<Error>>,
}

#[async_trait]
impl Inspector for Folders {
    async fn inspect(&self, _: &Ctx, t: &Target) -> Result<Vec<StoredFolder>> {
        match self.error.lock().unwrap().clone() {
            Some(e) => Err(e),
            None => Ok(self.folders.get(&t.key()).cloned().unwrap_or_default()),
        }
    }
}

fn pod(name: &str, extra: &[(&str, &str)]) -> Pod {
    let folder = format!("db/{name}");
    let mut annotations = HashMap::from([
        (annotations::COMMAND, "pg_dumpall"),
        (annotations::FILE_FOLDER, folder.as_str()),
        (annotations::FILE_EXTENSION, ".sql"),
        (annotations::RETENTION_KEEP_LAST, "3"),
        (annotations::EXTERNAL_IMAGE, "postgres:17"),
        (annotations::SCHEDULE, "0 */6 * * *"),
        (annotations::COMPRESSION, "gzip"),
    ]);
    annotations.extend(extra.iter().copied());
    annotations.retain(|_, value| !value.is_empty());
    serde_json::from_value(json!({
        "metadata": {"namespace": "db", "name": name, "annotations": annotations},
        "spec": {"containers": [{"name": "main"}]},
        "status": {"phase": "Running"},
    }))
    .unwrap()
}

fn file(name: &str, size_bytes: i64, time: &str) -> StoredFile {
    let timestamp = (!time.is_empty()).then(|| Time::parse_rfc3339(time).unwrap());
    StoredFile {
        name: name.into(),
        size_bytes,
        backup: timestamp.is_some(),
        timestamp,
        modified: None,
        unfinished: false,
    }
}

fn folder(part: &str, folder: &str, files: Vec<StoredFile>) -> StoredFolder {
    StoredFolder {
        part: part.into(),
        folder: folder.into(),
        files,
    }
}

struct Env {
    kube: FakeKube,
    url: String,
    jobs: Arc<Jobs>,
    folders: Arc<Folders>,
}

async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await });
    url
}

/// Starts the real HTTP API on top of a real scheduler with three pods: db/pg-0 (single), db/parts-0 (partitioned) and
/// db/broken (invalid).
async fn env() -> Env {
    let parts = [
        (annotations::PARTS, "true"),
        (annotations::PARTS_COMMAND, "list-parts"),
        (annotations::COMMAND, "pg_dump -t {PART_ID}"),
        (annotations::COMPRESSION, "zstd"),
        (annotations::COMPRESSION_LEVEL, "19"),
    ];
    let kube = FakeKube::new([
        pod("pg-0", &[]),
        pod("parts-0", &parts),
        pod("broken", &[(annotations::FILE_FOLDER, "")]),
    ]);
    let logs = Arc::new(Recorder::default());
    let logger = Logger::new(Buffer::default(), Level::Info, Some(logs.clone()));
    let jobs = Arc::new(Jobs {
        logger: logger.clone(),
        permits: Semaphore::new(1000),
        error: Mutex::default(),
    });
    let metrics = Arc::new(Metrics::default());
    let manager = Manager::new(Options {
        client: kube.client(),
        namespace: String::new(),
        default_schedule: "@daily".into(),
        timezone: Zone::utc(),
        refresh: Duration::from_secs(60),
        max_concurrent: 2,
        shutdown_timeout: Duration::from_secs(1),
        runner: jobs.clone(),
        metrics: metrics.clone(),
        logger: logger.clone(),
    });
    manager.reconcile(&Ctx::background()).await.unwrap();

    let pg = vec![
        file("notes.txt", 10, ""),
        file(
            "backup-20261124000000.sql.gz",
            3 << 20,
            "2026-11-24T00:00:00Z",
        ),
        file("backup-20261123000000.sql.gz", 1024, "2026-11-23T00:00:00Z"),
    ];
    let p1 = vec![file(
        "backup-20261120101500.sql.zst",
        500,
        "2026-11-20T10:15:00Z",
    )];
    let folders = HashMap::from([
        ("db/pg-0".into(), vec![folder("", "db/pg-0", pg)]),
        (
            "db/parts-0".into(),
            vec![
                folder("p1", "db/parts-0/p1", p1),
                folder("p2", "db/parts-0/p2", vec![]),
            ],
        ),
    ]);
    let folders = Arc::new(Folders {
        folders,
        ..Default::default()
    });
    let api = Api {
        metrics,
        scheduler: manager,
        inspector: folders.clone(),
        logs,
        storage_location: "s3://bucket/prefix (endpoint s3.local)".into(),
        inspect_timeout: Duration::from_secs(1),
        logger,
    };
    Env {
        kube,
        url: serve(api.router()).await,
        jobs,
        folders,
    }
}

/// Executes a command and returns its exit code, stdout and stderr.
async fn run(server: &str, args: &[&str]) -> (i32, String, String) {
    let (stdout, stderr) = (Buffer::default(), Buffer::default());
    let mut app = App::new(&no_env, stdout.clone(), stderr.clone()).unwrap();
    assert_eq!(app.server, "http://localhost:9090");
    app.server = server.into();
    app.poll = Duration::from_millis(5);
    app.quiet = Duration::from_millis(20);
    let code = app.run(&strings(args)).await;
    (code, stdout.text(), stderr.text())
}

impl Env {
    async fn run(&self, args: &[&str]) -> (i32, String, String) {
        run(&self.url, args).await
    }

    /// Executes a command that must succeed, and returns its output.
    async fn ok(&self, args: &[&str]) -> String {
        let (code, out, stderr) = self.run(args).await;
        assert_eq!(code, EXIT_OK, "{args:?}: {out}{stderr}");
        out
    }

    async fn json<T: DeserializeOwned>(&self, args: &[&str]) -> T {
        let out = self.ok(args).await;
        serde_json::from_str(&out).unwrap_or_else(|e| panic!("{args:?}: {e}:\n{out}"))
    }

    /// Executes a command that must fail with this error.
    async fn fails(&self, args: &[&str], error: &str) -> String {
        let (code, out, stderr) = self.run(args).await;
        assert!(
            code == EXIT_FAILED && stderr.contains(error),
            "{args:?}: exit code {code}, {stderr}, want {error}"
        );
        out
    }

    async fn wait_idle(&self) {
        self.status_until("0 in progress").await;
    }

    async fn status_until(&self, text: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let out = self.ok(&["status"]).await;
            if out.contains(text) {
                return out;
            }
            assert!(Instant::now() < deadline, "no {text} in the status:\n{out}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

#[track_caller]
fn contains(out: &str, wants: &[&str]) {
    for want in wants {
        assert!(
            out.contains(want),
            "the output does not contain {want:?}:\n{out}"
        );
    }
}

#[track_caller]
fn lacks(out: &str, others: &[&str]) {
    for other in others {
        assert!(
            !out.contains(other),
            "the output contains {other:?}:\n{out}"
        );
    }
}

#[tokio::test]
async fn list() {
    let e = env().await;
    let out = e.ok(&["list"]).await;
    let wants = [
        "TARGET",
        "db/pg-0",
        "scheduled",
        "single",
        "0 */6 * * *",
        "db/parts-0",
        "parts",
        " in ",
    ];
    contains(&out, &wants);
    contains(
        &out,
        &["INVALID (skipped)", "db/broken", annotations::FILE_FOLDER],
    );

    let list: TargetList = e.json(&["list", "-o", "json"]).await;
    let keys: Vec<_> = list
        .targets
        .iter()
        .map(|t| (t.target.key(), t.target.parts))
        .collect();
    assert_eq!(
        keys,
        [("db/parts-0".into(), true), ("db/pg-0".into(), false)]
    );
    assert_eq!(list.invalid.len(), 1);
}

#[tokio::test]
async fn refresh() {
    let e = env().await;
    // A new pod, a fixed one and a deleted one; the service has not scanned again yet.
    e.kube.put(pod("mongo-0", &[]));
    e.kube.put(pod("broken", &[]));
    e.kube.remove("db/parts-0");
    let out = e.ok(&["list"]).await;
    contains(&out, &["db/parts-0", "INVALID"]);
    lacks(&out, &["db/mongo-0"]);

    let out = e.ok(&["refresh"]).await;
    contains(&out, &["db/mongo-0", "db/broken", "db/pg-0"]);
    lacks(&out, &["db/parts-0", "INVALID"]);
    // The service has the new list, not only this output.
    contains(&e.ok(&["list"]).await, &["db/mongo-0"]);
    let list: TargetList = e.json(&["refresh", "-o", "json"]).await;
    assert_eq!(list.targets.len(), 3);

    e.kube.lock().fail = Some((
        "/api/v1/pods".into(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "api down",
    ));
    e.fails(
        &["refresh"],
        "pods were not rescanned: listing pods: api down",
    )
    .await;
}

#[tokio::test]
async fn describe() {
    let e = env().await;
    let out = e.ok(&["describe", "db/pg-0"]).await;
    contains(
        &out,
        &[
            "Target:",
            "gzip (default level)",
            "none since oap-backup started",
            "s3://bucket/prefix",
            "db/pg-0: 2 backups, 3.0 MiB, newest 2026-11-24 00:00:00 UTC",
            "1.0 KiB",
            "not a backup file",
        ],
    );
    let out = e.ok(&["describe", "db/parts-0"]).await;
    contains(
        &out,
        &["list-parts", "pg_dump -t {PART_ID}", "zstd (level 19)"],
    );
    contains(
        &out,
        &[
            "Parts on the storage: 2 (1 backup, 500 B)",
            "Part p1",
            "db/parts-0/p2: no files",
        ],
    );

    let detail: TargetDetail = e.json(&["describe", "-o", "json", "db/pg-0"]).await;
    assert_eq!(
        (
            detail.status.target.pod.as_str(),
            detail.storage.folders[0].files.len()
        ),
        ("pg-0", 3)
    );

    // A storage failure does not hide the rest.
    *e.folders.error.lock().unwrap() = Some(Error::new("ftp is down"));
    contains(
        &e.ok(&["describe", "db/pg-0"]).await,
        &["Schedule:", "Storage could not be read: ftp is down"],
    );
    e.fails(&["describe", "db/nope"], "unknown backup target")
        .await;
}

#[tokio::test]
async fn run_backup() {
    let e = env().await;
    let out = e.ok(&["run", "db/pg-0", "--wait"]).await;
    // The log of this run, from the trigger to the last line, then the result.
    let wants = [
        "started backup of db/pg-0",
        "INFO  backup triggered trigger=manual",
        "INFO  running backup command folder=db/pg-0 pod=pg-0 command=pg_dumpall",
        "INFO  prune complete folder=db/pg-0 deleted=0 kept=1",
        "db/pg-0: ok in ",
        "1 file, 2.0 KiB uploaded",
    ];
    contains(&out, &wants);
    assert!(wants.map(|want| out.find(want)).is_sorted(), "{out}");
    lacks(&out, &["[db/pg-0]"]);

    // A second run prints only its own log.
    let out = e.ok(&["run", "db/pg-0", "--wait"]).await;
    assert_eq!(out.matches("running backup command").count(), 1, "{out}");

    let out = e.ok(&["run", "db/parts-0"]).await;
    contains(&out, &["started backup of db/parts-0", "Add --wait"]);
    lacks(&out, &["running backup command"]);
    e.wait_idle().await;

    contains(&e.ok(&["list"]).await, &["ok 0s ago"]);
    contains(
        &e.ok(&["describe", "db/pg-0"]).await,
        &["ok, ", "manual", "uploaded 1 file, 2.0 KiB"],
    );

    e.jobs.fail(Some("backup command exited with code 2"));
    let out = e
        .fails(
            &["run", "--wait", "db/pg-0"],
            "1 of 1 backups did not succeed",
        )
        .await;
    contains(
        &out,
        &[
            "db/pg-0: failed after ",
            "backup command exited with code 2",
        ],
    );
    contains(
        &e.ok(&["describe", "db/pg-0"]).await,
        &["failed, ", "Last error:", "exited with code 2"],
    );

    e.fails(&["run", "db/nope"], "unknown backup target").await;
    e.fails(&["run", "db/broken"], "unknown backup target")
        .await;
}

#[tokio::test]
async fn run_all() {
    let e = env().await;
    e.jobs.block();
    contains(
        &e.ok(&["run", "db/pg-0"]).await,
        &["started backup of db/pg-0"],
    );
    contains(&e.ok(&["list"]).await, &["running"]);
    e.fails(&["run", "db/pg-0"], "already running").await;

    // --all starts only what is not running; --timeout gives up on a stuck one.
    let args = ["run", "--all", "--wait", "--timeout", "100ms"];
    let out = e
        .fails(&args, "timed out after 100ms; still running: db/parts-0")
        .await;
    contains(
        &out,
        &[
            "started backup of db/parts-0",
            "running backup command",
            "... still running after ",
        ],
    );
    lacks(&out, &["started backup of db/pg-0"]);
    contains(&e.ok(&["run", "--all"]).await, &["No backup started"]);

    e.jobs.unblock();
    e.wait_idle().await;
    let out = e.ok(&["run", "--all", "--wait"]).await;
    contains(
        &out,
        &[
            "db/parts-0: ok in ",
            "db/pg-0: ok in ",
            "[db/pg-0]   ",
            "[db/parts-0]   ",
        ],
    );
}

#[tokio::test]
async fn status() {
    let e = env().await;
    let out = e.ok(&["status"]).await;
    contains(
        &out,
        &[
            "2 scheduled, 1 invalid, 0 in progress",
            "Next run:",
            "(schedule 0 */6 * * *)",
        ],
    );
    contains(&out, &["No backup in progress."]);
    lacks(&out, &["Last run failed"]);

    // A failed run is reported until the next successful one.
    e.jobs.fail(Some("backup command exited with code 2"));
    e.run(&["run", "db/parts-0", "--wait"]).await;
    e.jobs.fail(None);
    let out = e.ok(&["status"]).await;
    contains(
        &out,
        &[
            "Last run failed:",
            "db/parts-0, ",
            "exited with code 2",
            "No backup in progress.",
        ],
    );

    // A backup in progress: its details and the log of this run only.
    e.jobs.block();
    e.ok(&["run", "db/pg-0"]).await;
    let out = e.status_until("running backup command").await;
    contains(
        &out,
        &[
            "2 scheduled, 1 invalid, 1 in progress",
            "Backup in progress: db/pg-0",
            "running for ",
            "manual, at ",
            "1.5 MiB",
            "pg_dumpall",
            "none since oap-backup started",
            "INFO  backup triggered trigger=manual",
            "INFO  running backup command folder=db/pg-0",
        ],
    );
    lacks(&out, &["backup scheduled"]);

    let out = e.ok(&["status", "--lines", "1"]).await;
    contains(
        &out,
        &["Log (last 1 of 2 lines):", "running backup command"],
    );
    lacks(&out, &["backup triggered"]);
    let out = e.ok(&["status", "--lines=0"]).await;
    contains(&out, &["Backup in progress: db/pg-0"]);
    lacks(&out, &["Log"]);

    let report: StatusReport = e.json(&["status", "-o", "json"]).await;
    assert_eq!(
        (report.scheduled, report.invalid, report.failed.len()),
        (2, 1, 1)
    );
    assert!(report.next.is_some());
    let [backup] = report.in_progress.as_slice() else {
        panic!("{report:?}")
    };
    let run = backup.status.current_run.as_ref().unwrap();
    assert_eq!(
        (backup.status.target.key().as_str(), backup.log.len()),
        ("db/pg-0", 2)
    );
    assert!(
        run.started.is_some() && run.trigger == Trigger::Manual,
        "{run:?}"
    );
    let progress = run.progress.as_ref().unwrap();
    assert_eq!(
        (progress.uploaded_bytes, progress.files_uploaded),
        (3 << 19, 0)
    );

    e.jobs.unblock();
    e.wait_idle().await;
}

#[tokio::test]
async fn endpoints() {
    oap_backup::tls::provider();
    let e = env().await;
    let get = async |path: &str| {
        let response = reqwest::get(format!("{}{path}", e.url)).await.unwrap();
        let content_type = response
            .headers()
            .get("content-type")
            .map_or("", |v| v.to_str().unwrap())
            .to_string();
        (
            response.status().as_u16(),
            content_type,
            response.text().await.unwrap(),
        )
    };
    let (status, _, body) = get("/healthz").await;
    assert_eq!((status, body.as_str()), (200, "ok\n"));
    let (status, content_type, body) = get("/metrics").await;
    assert_eq!(
        (status, content_type.as_str()),
        (200, "text/plain; version=0.0.4; charset=utf-8")
    );
    contains(
        &body,
        &["oap_backup_targets 2\n", "oap_backup_invalid_targets 1\n"],
    );

    // Scheduling the pod is already part of its log.
    let log = async |query: &str| {
        let (status, _, body) = get(&format!("/targets/db/pg-0/log{query}")).await;
        (
            status,
            serde_json::from_str::<LogResponse>(&body).unwrap_or_default(),
        )
    };
    let (status, all) = log("").await;
    assert_eq!((status, all.lines.len(), all.next), (200, 1, 1));
    contains(&all.lines[0].text, &["backup scheduled"]);
    assert_eq!(
        log("?after=1").await,
        (
            200,
            LogResponse {
                lines: vec![],
                next: 1
            }
        )
    );
    assert_eq!(log("?after=x").await.0, 400);
    assert_eq!(get("/targets/db/nope/log").await.0, 404);
    assert_eq!(get("/run").await.0, 405, "GET must not start a backup");
}

#[tokio::test]
async fn usage_errors() {
    for args in [
        &[][..],
        &["frobnicate"],
        &["list", "extra"],
        &["list", "-o", "xml"],
        &["list", "--nope"],
        &["refresh", "now"],
        &["describe"],
        &["describe", "pg-0"],
        &["describe", "db/pg-0", "db/parts-0"],
        &["run"],
        &["run", "db/"],
        &["run", "db/pg-0", "--all"],
        &["run", "db/pg-0", "--timeout", "-1s"],
        &["status", "db/pg-0"],
        &["status", "--lines", "-1"],
        &["status", "-o", "yaml"],
    ] {
        let (code, out, stderr) = run("http://127.0.0.1:1", args).await;
        assert!(
            code == EXIT_USAGE && stderr.contains("Usage:") && out.is_empty(),
            "{args:?}: {code} {out} {stderr}"
        );
    }
    for args in [&["help"][..], &["list", "-h"]] {
        let (code, out, _) = run("http://127.0.0.1:1", args).await;
        assert_eq!((code, out.as_str()), (EXIT_OK, cli::USAGE));
    }
}

#[tokio::test]
async fn servers() {
    let e = env().await;
    // With or without a scheme, before or after the positional argument.
    let address = e.url.trim_start_matches("http://");
    for args in [
        ["describe", "db/pg-0", "--server", address],
        ["describe", "--server", &e.url, "db/pg-0"],
    ] {
        let (code, _, stderr) = run("http://127.0.0.1:1", &args).await;
        assert_eq!((code, stderr.as_str()), (EXIT_OK, ""));
    }
    let (code, _, stderr) = run("http://127.0.0.1:1", &["list"]).await;
    assert!(
        code == EXIT_FAILED && stderr.contains("cannot reach oap-backup at http://127.0.0.1:1: "),
        "{stderr}"
    );

    // Something that is not oap-backup.
    let gateway = serve(
        Router::new().fallback(|| async { (StatusCode::BAD_GATEWAY, "nope").into_response() }),
    )
    .await;
    let (code, _, stderr) = run(&gateway, &["list"]).await;
    assert!(code == EXIT_FAILED && stderr.contains("502"), "{stderr}");
    let other = serve(Router::new().fallback(|| async { "\"hello\"" })).await;
    let (code, _, stderr) = run(&other, &["list"]).await;
    assert!(
        code == EXIT_FAILED && stderr.contains("is it an oap-backup service?"),
        "{stderr}"
    );
}
