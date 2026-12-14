use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use oap_backup::annotations::{Codec, Part, REF_SECRET, Ref, Target, parse_part_list};
use oap_backup::backup::{Outcome, Runner, SidecarRunner};
use oap_backup::clock::Time;
use oap_backup::ctx::Ctx;
use oap_backup::error::{Error, Kind, Result};
use oap_backup::log::{Level, Logger};
use oap_backup::metrics::{FAILURE, PART_CHANGED, PART_GONE, PART_UNCHANGED, SUCCESS};
use oap_backup::progress::{Snapshot, Tracker};
use oap_backup::scheduler::JobRunner;
use oap_backup::sidecar::*;
use oap_backup::storage::{Storage, Stored};

mod common;
use common::{Buffer, MemStore};

/// Stands for the pods: it stores dump as every file.
struct Pods {
    store: Arc<MemStore>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    dump: String,
    /// Are returned by successive runs.
    errors: Vec<Error>,
    runs: usize,
    /// What the parts command prints.
    list: Vec<Part>,
    /// The parts command prints SKIP for parts that are stored.
    skip_stored: bool,
    /// What every partitioned run got.
    stored: Vec<Vec<StoredPart>>,
    /// Parts whose backup fails, once each.
    fail_parts: BTreeSet<String>,
    backed_up: Vec<String>,
}

impl Pods {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn start(&self) -> Result<()> {
        let mut state = self.state();
        state.runs += 1;
        match state.errors.is_empty() {
            true => Ok(()),
            false => Err(state.errors.remove(0)),
        }
    }
}

#[async_trait]
impl SidecarRunner for Pods {
    async fn run(
        &self,
        _: &Ctx,
        t: &Target,
        name: &str,
        _: &Logger,
        uploaded: &(dyn Fn(i64) + Send + Sync),
    ) -> Result<Stored> {
        let dump = self.state().dump.clone();
        uploaded(dump.len() as i64 / 2);
        self.start()?;
        self.store.put(&t.file_folder, name, dump.as_bytes());
        Ok(Stored {
            location: format!("mem:{}/{name}", t.file_folder),
            size: dump.len() as i64,
        })
    }

    async fn run_parts(
        &self,
        _: &Ctx,
        t: &Target,
        stored: &[StoredPart],
        _: &Logger,
        handle: &(dyn Fn(Event) + Send + Sync),
    ) -> (PartsResult, Option<Error>) {
        self.state().stored.push(stored.to_vec());
        if let Err(e) = self.start() {
            return (PartsResult::default(), Some(e));
        }
        let mut state = self.state();
        let is_stored = |id: &str| stored.iter().any(|p| p.id == id);
        let mut result = PartsResult {
            listed: true,
            ..Default::default()
        };
        result.gone = stored
            .iter()
            .filter(|p| state.list.iter().all(|l| l.id != p.id))
            .count();
        let mut errors = Vec::new();
        for Part { id, changed } in state.list.clone() {
            let Some(at) = changed.filter(|_| !(state.skip_stored && is_stored(&id))) else {
                result.unchanged += 1;
                continue;
            };
            result.changed += 1;
            state.backed_up.push(id.clone());
            let file = t.file_name(at);
            let event = |event: &str| Event {
                event: event.into(),
                part: id.clone(),
                file: file.clone(),
                ..Default::default()
            };
            let size = state.dump.len() as i64;
            handle(event(EVENT_PART_START));
            handle(Event {
                uploaded_bytes: Some(size / 2),
                ..Default::default()
            });
            if state.fail_parts.remove(&id) {
                result.failed += 1;
                handle(Event {
                    error: "exit code 1".into(),
                    ..event(EVENT_PART_FAILED)
                });
                errors.push(Error::new(format!("part {id}: exit code 1")));
                continue;
            }
            self.store
                .put(&t.part_folder(&id), &file, state.dump.as_bytes());
            result.uploaded += 1;
            result.size_bytes += size;
            handle(Event {
                location: "mem".into(),
                size_bytes: size,
                ..event(EVENT_PART_DONE)
            });
        }
        (result, Error::join(errors))
    }
}

/// 2026-11-10 01:30:00.
fn now() -> Time {
    Time::parse_rfc3339("2026-11-10T01:30:00Z").unwrap()
}

fn hours_ago(hours: u64) -> Time {
    now() - Duration::from_secs(hours * 3600)
}

struct Env {
    store: Arc<MemStore>,
    pods: Arc<Pods>,
    runner: Runner,
    log: Buffer,
}

fn env(store: Arc<MemStore>, state: State) -> Env {
    let (pods, log) = (
        Arc::new(Pods {
            store: store.clone(),
            state: Mutex::new(state),
        }),
        Buffer::default(),
    );
    let runner = Runner {
        sidecars: pods.clone(),
        storage: store.clone(),
        metrics: Arc::default(),
        logger: Logger::new(log.clone(), Level::Debug, None),
        retries: 2,
        retry_delay: Duration::from_millis(1),
        backup_timeout: Duration::from_secs(60),
        stale_upload_age: Duration::from_secs(48 * 3600),
        now,
    };
    Env {
        store,
        pods,
        runner,
        log,
    }
}

impl Env {
    async fn run(&self, t: &Target) -> (Outcome, String) {
        let (outcome, error) = self
            .runner
            .run(&Ctx::background(), t, &Tracker::default())
            .await;
        (outcome, text(error))
    }

    fn assert_logged(&self, lines: &[&str]) {
        let log = self.log.text();
        for line in lines {
            assert!(
                log.contains(line),
                "the log does not contain {line}:\n{log}"
            );
        }
    }
}

fn text(error: Option<Error>) -> String {
    error.map(|e| e.to_string()).unwrap_or_default()
}

fn dump(dump: &str) -> State {
    State {
        dump: dump.into(),
        ..Default::default()
    }
}

fn target() -> Target {
    Target {
        namespace: "db".into(),
        pod: "pg-0".into(),
        container: "postgres".into(),
        command: "pg_dumpall".into(),
        file_folder: "postgres".into(),
        file_extension: ".sql".into(),
        retention_keep_last: 2,
        schedule: "@daily".into(),
        compression: Codec::Gzip,
        external_image: "postgres:17".into(),
        ..Default::default()
    }
}

fn parts_target() -> Target {
    Target {
        parts: true,
        parts_command: "list-parts".into(),
        command: "pg_dump -t {PART_ID}".into(),
        ..target()
    }
}

#[tokio::test]
async fn retries() {
    let errors = vec![Error::new("a"), Error::new("b")];
    let e = env(
        Arc::default(),
        State {
            errors,
            ..dump("dump-data")
        },
    );
    let tracker = Tracker::default();
    let (outcome, error) = e.runner.run(&Ctx::background(), &target(), &tracker).await;
    let name = "backup-20261110013000.sql.gz";
    let want = Outcome {
        file_name: name.into(),
        size: 9,
        location: format!("mem:postgres/{name}"),
        files: 1,
    };
    assert_eq!((outcome, error, e.pods.state().runs), (want, None, 3));
    assert_eq!(e.store.names("postgres"), [name]);
    // Failed attempts do not count.
    assert_eq!(
        tracker.snapshot(),
        Snapshot {
            uploaded_bytes: 9,
            files_uploaded: 1
        }
    );
    // status --lines and run --wait rely on these.
    e.assert_logged(&[
        r#"msg="running backup command" target=db/pg-0 folder=postgres image=postgres:17 command=pg_dumpall"#,
        r#"level=WARN msg="backup attempt failed, retrying" target=db/pg-0 folder=postgres attempt=1 of=3 retry_delay=1ms error=a"#,
        r#"msg="backup complete" target=db/pg-0 folder=postgres file=backup-20261110013000.sql.gz size="9 B""#,
    ]);
    let metrics = &e.runner.metrics;
    assert_eq!(
        metrics
            .runs
            .with_label_values(&["db", "postgres", SUCCESS])
            .get(),
        1
    );
    assert_eq!(
        metrics
            .last_size
            .with_label_values(&["db", "postgres"])
            .get(),
        9.0
    );
    assert_eq!(
        metrics
            .last_success
            .with_label_values(&["db", "postgres"])
            .get(),
        now().unix() as f64
    );
}

#[tokio::test]
async fn prunes_after_a_failure() {
    let names = [
        "backup-20261101000000.sql.gz",
        "backup-20261102000000.sql.gz",
        "backup-20261103000000.sql.gz",
    ];
    let e = env(
        MemStore::with(&[("postgres", &names)]),
        State {
            errors: vec![Error::new("boom"); 3],
            ..dump("")
        },
    );
    let (outcome, error) = e.run(&target()).await;
    assert_eq!(
        (outcome, error.as_str(), e.pods.state().runs),
        (Outcome::default(), "boom", 3)
    );
    assert_eq!(e.store.names("postgres"), names[1..]);
}

/// A shutdown does not wait for the next attempt and does not prune.
#[tokio::test]
async fn cancelled() {
    let names = ["a", "b", "c"].map(|s| format!("backup-{s}.sql.gz"));
    let names = names.each_ref().map(String::as_str);
    let e = env(
        MemStore::with(&[("postgres", &names)]),
        State {
            errors: vec![Error::new("boom"); 3],
            ..dump("")
        },
    );
    let runner = Runner {
        retry_delay: Duration::from_secs(3600),
        ..e.runner
    };
    let ctx = Ctx::background().with_timeout(Duration::from_millis(30));
    let (_, error) = runner.run(&ctx, &target(), &Tracker::default()).await;
    let error = error.unwrap();
    assert!(
        error.kind() == Kind::DeadlineExceeded && error.to_string().starts_with("boom\n"),
        "{error}"
    );
    assert_eq!(
        (e.pods.state().runs, e.store.names("postgres").len()),
        (1, 3)
    );
}

/// Backups made with another codec stay and count.
#[tokio::test]
async fn codec_changed() {
    for (codec, suffix) in [(Codec::None, ".sql"), (Codec::Zstd, ".sql.zst")] {
        let old = [
            "backup-20261101000000.sql.gz",
            "backup-20261102000000.sql.gz",
        ];
        let e = env(MemStore::with(&[("postgres", &old)]), dump("x"));
        assert_eq!(
            e.run(&Target {
                compression: codec,
                ..target()
            })
            .await
            .1,
            ""
        );
        let want = [old[1].to_string(), format!("backup-20261110013000{suffix}")];
        assert_eq!(e.store.names("postgres"), want, "{codec}");
    }
}

#[tokio::test]
async fn prune() {
    let names = [
        "backup-20261103000000.sql.gz",
        "backup-20261101000000.sql.gz",
        "backup-20261104000000.sql.gz",
        "backup-20261102000000.sql.gz",
        "notes.txt",
        "backup-20261105000000.sql",
    ];
    let e = env(
        MemStore::with(&[("postgres", &names), ("other", &["keep-me"])]),
        dump(""),
    );
    let (result, error) = e.runner.prune(&Ctx::background(), &target()).await;
    assert_eq!(error, None);
    // The uncompressed file is a backup too (made without a codec), and it is the newest one.
    assert_eq!(
        result.kept,
        ["backup-20261104000000.sql.gz", "backup-20261105000000.sql"]
    );
    assert_eq!(result.deleted.len(), 4, "{result:?}");
    assert_eq!(e.store.names("postgres"), result.kept);
    assert_eq!(
        e.store.names("other").len(),
        1,
        "other folders are not touched"
    );
    assert_eq!(
        e.runner
            .metrics
            .pruned_files
            .with_label_values(&["db", "postgres"])
            .get(),
        4
    );

    let missing = Target {
        file_folder: "nope".into(),
        ..target()
    };
    let (result, error) = e.runner.prune(&Ctx::background(), &missing).await;
    assert_eq!((result.deleted.len(), error), (0, None));
}

#[tokio::test]
async fn prune_goes_on_after_an_error() {
    let e = env(
        MemStore::with(&[("postgres", &["junk", "other-junk"])]),
        dump(""),
    );
    e.store.fail("postgres/junk");
    let (result, error) = e.runner.prune(&Ctx::background(), &target()).await;
    assert_eq!(
        (result.deleted.as_slice(), text(error).as_str()),
        (&["other-junk".into()][..], "delete junk: denied")
    );
    assert_eq!(e.store.names("postgres"), ["junk"]);
    // It does not hide the result of the backup.
    let (outcome, error) = e.run(&target()).await;
    assert_eq!(
        (outcome.files, error.as_str()),
        (1, "prune: delete junk: denied")
    );
    assert_eq!(
        e.runner
            .metrics
            .prune_failures
            .with_label_values(&["db", "postgres"])
            .get(),
        1
    );
}

#[tokio::test]
async fn prune_incomplete_uploads() {
    let (old, young) = (hours_ago(49), hours_ago(47));
    let (p1, p2) = (
        "backup-20261109000000.sql.gz.tmp",
        "backup-20261101000000.sql.gz.tmp",
    );
    let e = env(
        MemStore::with(&[("postgres/p1", &[p1]), ("postgres/p2", &[p2])]),
        dump(""),
    );
    e.store.lock().modified.extend([
        (format!("postgres/p1/{p1}"), young),
        (format!("postgres/p2/{p2}"), old),
    ]);
    let uploads = [
        ("postgres/old", old), // in the file folder
        ("postgres/young", young),
        ("postgres/p3/old", old), // a part without files
        ("postgres/p3/young", young),
        ("postgres/p3/deep/old", old),
        ("other/old", old),
    ];
    let reset =
        || e.store.lock().incomplete = uploads.map(|(path, at)| (path.to_string(), at)).into();
    let assert_only_aborted = |path: &str| {
        let left = e.store.lock().incomplete.clone();
        assert!(
            !left.contains_key(path) && left.len() == 5,
            "left {left:?}, want all but {path}"
        );
    };

    let ctx = Ctx::background();
    reset();
    assert_eq!(e.runner.prune(&ctx, &target()).await.1, None);
    assert_only_aborted("postgres/old");
    reset();
    assert_eq!(
        e.runner
            .prune_parts(&ctx, &parts_target(), &e.runner.logger)
            .await,
        None
    );
    assert_only_aborted("postgres/p3/old");
    // The folder with an upload that may still be running stays.
    let dirs = e.store.lock().dirs.clone();
    assert!(
        dirs.contains_key("postgres/p1") && !dirs.contains_key("postgres/p2"),
        "{dirs:?}"
    );

    // No permission to list uploads: only a warning.
    e.store.lock().abort_error = Some(Error::new("access denied"));
    assert_eq!(e.runner.prune(&ctx, &target()).await.1, None);
    e.assert_logged(&[r#"level=WARN msg="cannot clean up interrupted uploads""#]);
}

#[tokio::test]
async fn prune_temporary_files() {
    let names = [
        "backup-20261101000000.sql.gz",
        "backup-20261102000000.sql.gz.tmp", // interrupted upload
        "backup-20261103000000.sql.gz.tmp", // unknown age
        "backup-20261109000000.sql.gz.tmp", // may still be uploading
        "notes.txt",
    ];
    let e = env(MemStore::with(&[("postgres", &names)]), dump(""));
    let path = |i: usize| format!("postgres/{}", names[i]);
    e.store
        .lock()
        .modified
        .extend([(path(1), hours_ago(49)), (path(3), hours_ago(47))]);
    let (result, error) = e.runner.prune(&Ctx::background(), &target()).await;
    assert_eq!(
        (result.deleted.len(), result.unfinished.len(), error),
        (2, 2, None)
    );
    assert_eq!(e.store.names("postgres"), [names[0], names[2], names[3]]);
    // Warnings for the stale temporary file and the one of unknown age only.
    e.assert_logged(&[
        "level=WARN msg=\"found a temporary file of an interrupted upload, deleting it\" target=db/pg-0 \
         folder=postgres file=backup-20261102000000.sql.gz.tmp",
        "temporary file of unknown age",
    ]);
    assert_eq!(
        e.log.text().matches("level=WARN").count(),
        2,
        "{}",
        e.log.text()
    );

    // A target whose own extension is .tmp: these are its backups.
    let e = env(
        MemStore::with(&[("postgres", &["backup-20261101000000.tmp"])]),
        dump(""),
    );
    let t = Target {
        file_extension: ".tmp".into(),
        compression: Codec::None,
        ..target()
    };
    let (result, _) = e.runner.prune(&Ctx::background(), &t).await;
    assert!(
        result.deleted.is_empty() && !e.log.text().contains("level=WARN"),
        "{}",
        e.log.text()
    );
}

#[tokio::test]
async fn inspect() {
    let e = env(
        MemStore::with(&[("postgres/p2", &[]), ("postgres/not a part", &["x"])]),
        dump(""),
    );
    e.store
        .put("postgres", "backup-20261101000000.sql.gz", b"12345");
    e.store
        .put("postgres", "backup-20261102000000.sql.zst", b"123");
    e.store.put("postgres", "notes.txt", b"1");
    e.store
        .put("postgres/p1", "backup-20261103000000.sql.gz", b"12");
    let ctx = Ctx::background();

    let folders = e.runner.inspect(&ctx, &target()).await.unwrap();
    assert_eq!(
        (
            folders.len(),
            folders[0].part.as_str(),
            folders[0].folder.as_str()
        ),
        (1, "", "postgres")
    );
    let files: Vec<_> = folders[0]
        .files
        .iter()
        .map(|f| (f.name.as_str(), f.size_bytes, f.backup))
        .collect();
    // Newest backup first; the foreign file is flagged.
    let want = [
        ("notes.txt", 1, false),
        ("backup-20261102000000.sql.zst", 3, true),
        ("backup-20261101000000.sql.gz", 5, true),
    ];
    assert_eq!(files, want);
    assert_eq!(folders[0].files[0].timestamp, None);
    assert_eq!(
        folders[0].files[1].timestamp.unwrap().compact(),
        "20261102000000"
    );

    let folders = e.runner.inspect(&ctx, &parts_target()).await.unwrap();
    let parts: Vec<_> = folders
        .iter()
        .map(|f| (f.part.as_str(), f.folder.as_str(), f.files.len()))
        .collect();
    assert_eq!(parts, [("p1", "postgres/p1", 1), ("p2", "postgres/p2", 0)]);

    // Nothing on the storage yet.
    assert_eq!(
        env(Arc::default(), dump(""))
            .runner
            .inspect(&ctx, &parts_target())
            .await,
        Ok(vec![])
    );
}

#[tokio::test]
async fn inspect_unfinished() {
    let e = env(
        MemStore::with(&[("postgres", &["a.sql.tmp", "b.sql.tmp"])]),
        dump(""),
    );
    let ages = [
        ("postgres/a.sql.tmp".into(), hours_ago(1)),
        ("postgres/b.sql.tmp".into(), hours_ago(72)),
    ];
    e.store.lock().modified.extend(ages);
    let folders = e
        .runner
        .inspect(&Ctx::background(), &target())
        .await
        .unwrap();
    let got: Vec<_> = folders[0]
        .files
        .iter()
        .map(|f| (f.name.as_str(), f.unfinished))
        .collect();
    assert_eq!(got, [("b.sql.tmp", false), ("a.sql.tmp", true)]);
}

fn lists(output: &str) -> State {
    State {
        list: parse_part_list(output).unwrap(),
        ..dump("x")
    }
}

#[tokio::test]
async fn parts() {
    let store = MemStore::with(&[
        ("postgres/p1", &["backup-20261101000000.sql.gz"]),
        (
            "postgres/p2",
            &[
                "backup-20261101000000.sql.gz",
                "backup-20261102000000.sql.gz",
                "notes.txt",
            ],
        ),
        ("postgres/gone", &["backup-20261001000000.sql.gz"]),
        ("postgres/empty", &[]),
        ("postgres/not a part", &["x"]),
        ("postgres", &["root-file"]),
    ]);
    let e = env(
        store,
        lists("p1=SKIP\np2=20261105101500\np3=20261106000000"),
    );
    assert_eq!(
        e.run(&parts_target()).await,
        (
            Outcome {
                size: 2,
                files: 2,
                ..Default::default()
            },
            String::new()
        )
    );
    // Sorted, with the newest backup of each; foreign folders are no parts.
    let stored = |id: &str, mt: &str| StoredPart {
        id: id.into(),
        mt: mt.into(),
    };
    let want = vec![
        stored("empty", ""),
        stored("gone", "20261001000000"),
        stored("p1", "20261101000000"),
        stored("p2", "20261102000000"),
    ];
    assert_eq!(e.pods.state().stored, [want]);

    let want = [
        "postgres/root-file",
        "postgres/gone/backup-20261001000000.sql.gz", // unchanged and gone parts keep their backups
        "postgres/not a part/x",
        "postgres/p1/backup-20261101000000.sql.gz",
        "postgres/p2/backup-20261102000000.sql.gz", // keeps the last 2, without the stray file
        "postgres/p2/backup-20261105101500.sql.gz",
        "postgres/p3/backup-20261106000000.sql.gz",
    ];
    assert_eq!(e.store.paths(), want);
    assert!(
        !e.store.lock().dirs.contains_key("postgres/empty"),
        "an empty part folder must be removed"
    );
}

/// A retry reads the storage again, so it only has to back up what failed.
#[tokio::test]
async fn retry_after_a_part_failed() {
    let state = State {
        skip_stored: true,
        fail_parts: ["a".to_string()].into(),
        ..lists("a=20261105000000\nb=20261105000000")
    };
    let e = env(Arc::default(), state);
    assert_eq!(e.run(&parts_target()).await.1, "");
    let state = e.pods.state();
    assert_eq!(state.backed_up, ["a", "b", "a"]);
    let b = StoredPart {
        id: "b".into(),
        mt: "20261105000000".into(),
    };
    assert_eq!(state.stored, [vec![], vec![b]]);
}

#[tokio::test]
async fn parts_metrics() {
    let store = MemStore::with(&[
        ("postgres/gone", &["backup-20261001000000.sql.gz"]),
        ("postgres/empty", &[]),
    ]);
    let state = State {
        fail_parts: ["b".to_string()].into(),
        ..lists("a=20261105000000\nb=20261105000000\nc=SKIP")
    };
    let mut e = env(store, state);
    e.runner.retries = 0;
    assert_eq!(e.run(&parts_target()).await.1, "part b: exit code 1");

    let m = e.runner.metrics.clone();
    // "gone" and "empty" are stored but no longer listed.
    let assert_parts = || {
        for (state, want) in [(PART_CHANGED, 2.0), (PART_UNCHANGED, 1.0), (PART_GONE, 2.0)] {
            assert_eq!(
                m.parts.with_label_values(&["db", "postgres", state]).get(),
                want,
                "{state}"
            );
        }
    };
    assert_parts();
    for result in [SUCCESS, FAILURE] {
        assert_eq!(
            m.part_backups
                .with_label_values(&["db", "postgres", result])
                .get(),
            1,
            "{result}"
        );
    }
    // After pruning: a and gone remain, the empty folder was removed.
    assert_eq!(
        m.parts_stored.with_label_values(&["db", "postgres"]).get(),
        2.0
    );
    assert_eq!(
        m.part_folders_pruned
            .with_label_values(&["db", "postgres"])
            .get(),
        1
    );
    assert_eq!(
        m.runs.with_label_values(&["db", "postgres", FAILURE]).get(),
        1
    );

    // A run that did not get to the list says nothing about the parts.
    e.pods.state().errors = vec![Error::new("no such image")];
    assert_eq!(e.run(&parts_target()).await.1, "no such image");
    assert_parts();
}

#[tokio::test]
async fn parts_log_and_progress() {
    let state = || State {
        dump: "x".repeat(2048),
        fail_parts: ["b".to_string()].into(),
        ..lists("a=20261105000000\nb=20261105000000\nc=20261105000000")
    };
    let mut e = env(Arc::default(), state());
    e.runner.retries = 0;
    let tracker = Tracker::default();
    let t = Target {
        compression: Codec::None,
        ..parts_target()
    };
    let (_, error) = e.runner.run(&Ctx::background(), &t, &tracker).await;
    assert_eq!(text(error), "part b: exit code 1");
    // What b sent before it failed does not count.
    assert_eq!(
        tracker.snapshot(),
        Snapshot {
            uploaded_bytes: 4096,
            files_uploaded: 2
        }
    );
    e.assert_logged(&[
        r#"msg="running parts command" target=db/pg-0 folder=postgres image=postgres:17 command=list-parts"#,
        r#"msg="running backup command" target=db/pg-0 folder=postgres part=a command="pg_dump -t a" dir=postgres/a file=backup-20261105000000.sql"#,
        r#"msg="part backup complete" target=db/pg-0 folder=postgres part=a file=backup-20261105000000.sql size="2.0 KiB""#,
        r#"level=ERROR msg="part backup failed" target=db/pg-0 folder=postgres part=b error="exit code 1""#,
    ]);

    // A script only by reference.
    let e = env(Arc::default(), state());
    let command_from = Ref {
        kind: REF_SECRET.into(),
        name: "s".into(),
        field: "dump.sh".into(),
    };
    e.run(&Target {
        command: String::new(),
        command_from,
        ..t
    })
    .await;
    e.assert_logged(&[r#"part=a command="secret s/dump.sh""#]);
}

/// The fake behaves like the real storages.
#[tokio::test]
async fn mem_store_removes_empty_folders_only() {
    let store = MemStore::with(&[("a", &["x"])]);
    let storage: &dyn Storage = &*store;
    assert!(storage.remove_dir(&Ctx::background(), "a").await.is_err());
}
