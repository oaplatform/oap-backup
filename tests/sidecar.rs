use std::collections::HashMap;
use std::fs;
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use oap_backup::annotations::Codec;
use oap_backup::config::{S3, Storage};
use oap_backup::ctx::Ctx;
use oap_backup::error::{Error, Result};
use oap_backup::pipeline::File;
use oap_backup::sidecar::{self, *};
use oap_backup::textfmt::json;
use serde::Deserialize;
use tempfile::TempDir;

mod common;
use common::{Buffer, MemStore, ftp_config, golden, no_env};

fn uploader(dir: &TempDir, store: &Arc<MemStore>, log: &Buffer) -> Uploader {
    Uploader {
        store: Some(store.clone()),
        poll: Duration::from_millis(5),
        exit_timeout: Duration::from_millis(50),
        report: Duration::from_secs(3600),
        ..Uploader::new(dir.path().to_str().unwrap(), log.clone())
    }
}

/// The pipe is an ordinary file here: what matters is the exit code.
#[tokio::test]
async fn upload() {
    let file = File {
        dir: "db/mongo".into(),
        name: "backup-1.archive".into(),
        ..Default::default()
    };
    let args = sidecar::args(&ftp_config(), &file);
    for (exit, want) in [
        ("0\n", ""),
        ("2\n", "backup command exited with code 2"),
        ("", "did not report its exit code"),
        ("0", "did not report its exit code"),
        ("x\n", r#"the exit code of the backup command is "x""#),
    ] {
        let (dir, store) = (TempDir::new().unwrap(), Arc::new(MemStore::default()));
        fs::write(dir.path().join(DUMP_PIPE), "dump-data").unwrap();
        fs::write(dir.path().join(EXIT_FILE), exit).unwrap();
        let u = uploader(&dir, &store, &Buffer::default());
        match u.run(&Ctx::background(), &args[1..], &no_env).await {
            Ok(stored) => {
                assert_eq!((want, stored.size), ("", 9), "exit file {exit:?}");
                assert_eq!(
                    store.text("db/mongo/backup-1.archive").as_deref(),
                    Some("dump-data")
                );
            }
            Err(e) => {
                assert!(
                    !want.is_empty() && e.to_string().contains(want),
                    "exit file {exit:?}: {e}"
                );
                assert!(store.paths().is_empty());
            }
        }
    }
}

fn s3_config() -> Storage {
    Storage::S3(S3 {
        endpoint: "e".into(),
        bucket: "b".into(),
        prefix: String::new(),
        region: String::new(),
        insecure: false,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        part_size: 16 << 20,
    })
}

#[test]
fn args_round_trip() {
    let (cfg, file) = (
        s3_config(),
        File {
            dir: "d".into(),
            name: "n".into(),
            codec: Codec::Zstd,
            level: 7,
        },
    );
    let args = sidecar::args(&cfg, &file);
    assert_eq!(args[0], COMMAND);
    assert!(!args.join(" ").contains("sk"), "{args:?}");
    let secrets = cfg.secrets();
    let (got, got_file) = parse_args(&args[1..], &|name| {
        secrets.get(name).cloned().unwrap_or_default()
    })
    .unwrap();
    assert_eq!(
        (got.args(), got.secrets(), got_file),
        (cfg.args(), secrets.clone(), file)
    );
}

#[tokio::test]
async fn progress() {
    let (dir, log) = (TempDir::new().unwrap(), Buffer::default());
    let u = Uploader {
        report: Duration::from_millis(1),
        ..uploader(&dir, &Arc::default(), &log)
    };
    let _ = tokio::time::timeout(
        Duration::from_millis(100),
        u.report_progress(&AtomicI64::new(5)),
    )
    .await;
    assert_eq!(
        log.text(),
        "{\"uploaded_bytes\":5}\n",
        "one line as long as nothing changes"
    );
}

/// Kubernetes cuts a longer message, which then is no JSON any more.
#[test]
fn termination_messages() {
    for text in ["x".repeat(10_000), "<\x01".repeat(5_000), "ї".repeat(5_000)] {
        let message = termination_message(Some(&Error::new(&text)), |error| UploadResult {
            error,
            ..Default::default()
        });
        let got: UploadResult = serde_json::from_str(&message).unwrap();
        assert!(
            message.len() <= MAX_MESSAGE && got.error.len() >= 100 && got.error.ends_with("..."),
            "{message}"
        );
    }
    let message = termination_message(None, |error| UploadResult {
        size_bytes: 5,
        error,
        ..Default::default()
    });
    assert_eq!(message, r#"{"size_bytes":5}"#);
}

fn job() -> PartsJob {
    let stored = |id: &str, mt: &str| StoredPart {
        id: id.into(),
        mt: mt.into(),
    };
    PartsJob {
        dir: "db/ch".into(),
        suffix: ".tar".into(),
        timeout: Duration::from_secs(60),
        parts_command: text("list"),
        command: text("dump {PART_ID}"),
        stored: vec![
            stored("a", "20261101000000"),
            stored("old", "20261001000000"),
            stored("empty", ""),
        ],
        ..Default::default()
    }
}

fn text(text: &str) -> Script {
    Script {
        text: text.into(),
        file: String::new(),
    }
}

#[derive(Deserialize)]
struct Golden {
    upload_args: Vec<String>,
    parts_args: Vec<String>,
    parts_loop: String,
    events: Vec<String>,
    message: String,
    message_long: String,
    message_ok: String,
}

/// Pods of one version must be understood by the service of another one.
#[test]
fn golden_protocol() {
    let want: Golden = golden("sidecar.json");
    let file = File {
        dir: "d".into(),
        name: "n".into(),
        codec: Codec::Zstd,
        level: 7,
    };
    assert_eq!(sidecar::args(&s3_config(), &file), want.upload_args);
    let job = PartsJob {
        codec: Codec::Zstd,
        level: 7,
        timeout: Duration::from_secs(90 * 60),
        parts_command: Script {
            text: String::new(),
            file: "/s/list".into(),
        },
        command: text("multi\nline --x=\"y\" {PART_ID}"),
        ..job()
    };
    let args: Vec<String> = parts_args(&ftp_config(), &job);
    let without_value = |arg: String| match arg.split_once('=') {
        Some((name @ ("--ftp_user" | "--ftp_folder"), _)) => format!("{name}="),
        _ => arg,
    };
    assert_eq!(
        args.into_iter().map(without_value).collect::<Vec<_>>(),
        want.parts_args
    );
    assert_eq!(parts_loop(DIR), want.parts_loop);

    for raw in want.events {
        assert_eq!(json(&serde_json::from_str::<Event>(&raw).unwrap()), raw);
    }
    let message = |text: &str| {
        let result = |error| PartsResult {
            listed: true,
            changed: 3,
            failed: 1,
            size_bytes: 9,
            error,
            ..Default::default()
        };
        termination_message(Some(&Error::new(text)), result)
    };
    assert_eq!(message("part b: boom"), want.message);
    assert_eq!(message(&"<ї\x01".repeat(3000)), want.message_long);
    let ok = termination_message(None, |error| UploadResult {
        location: "ftp:/x".into(),
        size_bytes: 5,
        error,
    });
    assert_eq!(ok, want.message_ok);
}

/// What a command leaves: its output and its exit file; nothing in there means that it was killed.
type Ran = (String, &'static str);

struct Fake {
    _dir: TempDir,
    uploader: Uploader,
    store: Arc<MemStore>,
    log: Buffer,
    /// The commands that were started.
    started: Arc<Mutex<Vec<String>>>,
}

/// Runs no commands: the files of each are there from the start.
fn fake(commands: &[(&str, &str, &'static str)]) -> Fake {
    let commands: HashMap<String, Ran> = commands
        .iter()
        .map(|(script, out, exit)| (script.to_string(), (out.to_string(), *exit)))
        .collect();
    let (dir, store, log) = (
        TempDir::new().unwrap(),
        Arc::new(MemStore::default()),
        Buffer::default(),
    );
    let started = Arc::new(Mutex::new(Vec::new()));
    let (base, list) = (dir.path().to_path_buf(), started.clone());
    let mut uploader = uploader(&dir, &store, &log);
    let (poll, exit_timeout) = (uploader.poll, uploader.exit_timeout);
    uploader.start = Some(Box::new(move |script, what| -> Result<Output> {
        let mut list = list.lock().unwrap();
        list.push(script.to_string());
        let (out, exit) = commands
            .get(script)
            .ok_or_else(|| Error::new(format!("unexpected command {script:?}")))?;
        let path = |name| {
            base.join(format!("{}{name}", list.len()))
                .to_str()
                .unwrap()
                .to_string()
        };
        fs::write(path("out"), out).unwrap();
        fs::write(path("exit"), exit).unwrap();
        let u = Uploader {
            poll,
            exit_timeout,
            ..Uploader::new("", std::io::sink())
        };
        Ok(u.output(what, path("out"), path("exit")))
    }));
    Fake {
        _dir: dir,
        uploader,
        store,
        log,
        started,
    }
}

impl Fake {
    async fn run(&self, job: &PartsJob) -> (PartsResult, String) {
        let args = parts_args(&ftp_config(), job);
        let (result, error) = self
            .uploader
            .run_parts(&Ctx::background(), &args[1..], &no_env)
            .await;
        (result, error.map(|e| e.to_string()).unwrap_or_default())
    }

    fn started(&self) -> Vec<String> {
        self.started.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn parts() {
    let f = fake(&[
        (
            "list",
            "# parts\na=SKIP\nb=20261105101500\nc=20261106000000\nd=20261107000000\n",
            "0\n",
        ),
        ("dump b", "data-b", "0\n"),
        ("dump c", "half", "3\n"),
        ("dump d", "data-dd", "0\n"),
    ]);
    let (result, error) = f.run(&job()).await;
    assert_eq!(error, "part c: backup command exited with code 3");
    let want = PartsResult {
        listed: true,
        changed: 3,
        unchanged: 1,
        gone: 2,
        uploaded: 2,
        failed: 1,
        size_bytes: 13,
        ..Default::default()
    };
    assert_eq!(result, want);
    // The part that failed does not stop the next one, and is not stored.
    assert_eq!(
        f.store.paths(),
        [
            "db/ch/b/backup-20261105101500.tar",
            "db/ch/d/backup-20261107000000.tar"
        ]
    );
    assert_eq!(
        f.store.text("db/ch/d/backup-20261107000000.tar").as_deref(),
        Some("data-dd")
    );
    assert_eq!(f.started(), ["list", "dump b", "dump c", "dump d"]);
    let want = [
        r#"{"event":"part_gone","part":"old","last_backup":"20261001000000"}"#,
        r#"{"event":"part_gone","part":"empty"}"#,
        r#"{"event":"parts_listed","changed":3,"unchanged":1,"gone":2}"#,
        r#"{"event":"part_start","part":"b","file":"backup-20261105101500.tar"}"#,
        r#"{"event":"part_done","part":"b","file":"backup-20261105101500.tar","location":"mem:backup-20261105101500.tar","size_bytes":6}"#,
        r#"{"event":"part_start","part":"c","file":"backup-20261106000000.tar"}"#,
        r#"{"event":"part_failed","part":"c","file":"backup-20261106000000.tar","error":"backup command exited with code 3"}"#,
        r#"{"event":"part_start","part":"d","file":"backup-20261107000000.tar"}"#,
        r#"{"event":"part_done","part":"d","file":"backup-20261107000000.tar","location":"mem:backup-20261107000000.tar","size_bytes":7}"#,
    ];
    assert_eq!(f.log.text().lines().collect::<Vec<_>>(), want);
}

/// Without a complete list nothing may be backed up, and no part is "gone".
#[tokio::test]
async fn bad_lists() {
    let long = "#".repeat((4 << 20) + 1);
    for (list, exit, want) in [
        (
            "b=20261105000000\n",
            "4\n",
            "parts command exited with code 4",
        ),
        (
            "b=20261105000000\n",
            "",
            "parts command ended, but the command did not report its exit code",
        ),
        ("p1\n", "0\n", "parts command output: line 1"),
        ("p1=2026-11-05\n", "0\n", "parts command output: line 1"),
        ("../p1=SKIP\n", "0\n", "parts command output: line 1"),
        (
            "p1=SKIP\np1=20261105000000\n",
            "0\n",
            "parts command output: line 2",
        ),
        (&long, "0\n", "output is larger than"),
    ] {
        let f = fake(&[("list", list, exit)]);
        let (result, error) = f.run(&job()).await;
        assert!(error.contains(want), "{error}, want {want}");
        assert_eq!(result, PartsResult::default(), "{want}");
        assert_eq!(
            (
                f.started().len(),
                f.store.paths().len(),
                f.log.text().as_str()
            ),
            (1, 0, ""),
            "{want}"
        );
    }
}

/// Nothing to do is a success.
#[tokio::test]
async fn no_changed_parts() {
    let (result, error) = fake(&[("list", "a=SKIP\n", "0\n")]).run(&job()).await;
    let want = PartsResult {
        listed: true,
        unchanged: 1,
        gone: 2,
        ..Default::default()
    };
    assert_eq!((result, error.as_str()), (want, ""));
}

/// Once the other container does not answer, the next part would wait in vain.
#[tokio::test]
async fn gives_up() {
    let list = "a=20261105000000\nb=20261105000000\nc=20261105000000\n";
    let f = fake(&[("list", list, "0\n"), ("dump a", "half", "")]);
    let (result, error) = f.run(&job()).await;
    assert!(
        error.contains("part a: the output of the backup command ended"),
        "{error}"
    );
    assert!(
        error.contains("2 more changed parts were not backed up"),
        "{error}"
    );
    assert_eq!(
        (
            result.failed,
            result.uploaded,
            f.store.paths().len(),
            f.started().len()
        ),
        (1, 0, 0, 2)
    );
}

#[tokio::test]
async fn scripts() {
    let dir = TempDir::new().unwrap();
    let script = |name: &str, text: &str| {
        let path = dir.path().join(name);
        fs::write(&path, text).unwrap();
        Script {
            text: String::new(),
            file: path.to_str().unwrap().into(),
        }
    };
    let job = PartsJob {
        parts_command: script("list", "list"),
        command: script("dump", "# {PART_ID}\ndump {PART_ID}"),
        ..job()
    };
    let f = fake(&[
        ("list", "b=20261105000000\n", "0\n"),
        ("# b\ndump b", "x", "0\n"),
    ]);
    assert_eq!(
        (f.run(&job).await.1.as_str(), f.store.paths().len()),
        ("", 1)
    );

    // Found before any command runs. The text may be a secret.
    let missing = Script {
        text: String::new(),
        file: dir.path().join("nope").to_str().unwrap().into(),
    };
    for (command, want) in [
        (
            script("all", "s3cret dump-everything"),
            "must contain {PART_ID}",
        ),
        (
            script("empty", " \n"),
            "the script of the backup command is empty",
        ),
        (missing, "reading the script of the backup command"),
    ] {
        let f = fake(&[]);
        let (_, error) = f
            .run(&PartsJob {
                command,
                ..job.clone()
            })
            .await;
        assert!(
            error.contains(want) && !error.contains("s3cret"),
            "{error}, want {want}"
        );
        assert!(f.started().is_empty());
    }
}

#[test]
fn parts_args_round_trip() {
    let job = PartsJob {
        codec: Codec::Zstd,
        level: 7,
        timeout: Duration::from_secs(90 * 60),
        parts_command: Script {
            text: String::new(),
            file: "/s/list".into(),
        },
        command: text("multi\nline --x=\"y\" {PART_ID}"),
        ..job()
    };
    let args = parts_args(&ftp_config(), &job);
    assert!(is_command(&args[0]) && args[0] != COMMAND);
    assert_eq!(parse_parts_args(&args[1..], &no_env).unwrap().1, job);
}
