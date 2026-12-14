use std::sync::Arc;
use std::time::Duration;

use oap_backup::error::Error;
use oap_backup::log::{Level, Logger};
use oap_backup::metrics::{self, Metrics};
use oap_backup::runlog::Recorder;
use oap_backup::textfmt::{duration_nanos, parse_duration, quote};
use oap_backup::{attrs, info, log, warn};
use serde::Deserialize;

mod common;
use common::{Buffer, golden, golden_text};

fn logger(max_lines: usize) -> (Logger, Buffer, Arc<Recorder>) {
    let (out, recorder) = (Buffer::default(), Arc::new(Recorder::new(max_lines)));
    (
        Logger::new(out.clone(), Level::Info, Some(recorder.clone())),
        out,
        recorder,
    )
}

#[derive(Deserialize)]
struct Case {
    value: String,
    quoted: String,
    line: String,
    text: String,
}

#[test]
fn golden_lines() {
    for case in golden::<Vec<Case>>("logs.json") {
        assert_eq!(quote(&case.value), case.quoted);
        let (logger, out, recorder) = logger(10);
        warn!(logger.with(attrs!["target" => "a/b"]), &case.value, "k" => &case.value);
        let line = out.text();
        let (time, rest) = line.split_once(' ').unwrap();
        assert_eq!(rest, case.line + "\n", "{:?}", case.value);
        // time=2026-11-10T01:30:05.250Z
        assert!(
            time.starts_with("time=2") && time.ends_with('Z') && time.len() == 29,
            "{time}"
        );
        assert_eq!(
            recorder.lines("a/b", 0).0[0].text,
            case.text,
            "{:?}",
            case.value
        );
    }
}

#[derive(Deserialize)]
struct DurationCase {
    input: String,
    #[serde(default)]
    error: String,
    nanos: i64,
    string: String,
}

#[test]
fn golden_durations() {
    for case in golden::<Vec<DurationCase>>("durations.json") {
        let (nanos, error) = match parse_duration(&case.input) {
            Ok(nanos) => (nanos, String::new()),
            Err(e) => (0, e),
        };
        assert_eq!((nanos, error), (case.nanos, case.error), "{:?}", case.input);
        assert_eq!(duration_nanos(nanos), case.string, "{:?}", case.input);
    }
}

#[test]
fn golden_metrics() {
    let m = Metrics::default();
    let labels = ["db", "pg/a"];
    m.runs
        .with_label_values(&["db", "pg/a", metrics::SUCCESS])
        .inc();
    m.runs
        .with_label_values(&["db", "pg/a", metrics::FAILURE])
        .inc_by(2);
    m.last_success.with_label_values(&labels).set(1500.0);
    m.last_size.with_label_values(&labels).set(12345.0);
    m.last_duration.with_label_values(&labels).set(1.25);
    m.pruned_files.with_label_values(&labels).inc_by(3);
    m.prune_failures.with_label_values(&labels).inc();
    m.targets.set(2);
    m.invalid_targets.set(1);
    m.parts
        .with_label_values(&["db", "pg/a", metrics::PART_CHANGED])
        .set(4.0);
    m.part_backups
        .with_label_values(&["db", "pg/a", metrics::SUCCESS])
        .inc_by(5);
    m.parts_stored.with_label_values(&labels).set(6.0);
    m.part_folders_pruned.with_label_values(&labels).inc();

    let text = m.text();
    let lines: Vec<&str> = text.lines().filter(|l| l.contains("oap_backup_")).collect();
    assert_eq!(lines.join("\n") + "\n", golden_text("metrics.txt"));
    assert_eq!(
        text.contains("process_resident_memory_bytes"),
        cfg!(target_os = "linux")
    );
}

#[test]
fn recorder() {
    let (logger, out, recorder) = logger(2000);
    info!(logger, "starting", "port" => 9090); // no target: not recorded
    info!(logger, "backup triggered", "target" => "db/a", "trigger" => "manual");
    let run = logger.with(attrs!["target" => "db/a", "folder" => "pg"]);
    info!(run, "running backup command", "command" => "pg_dump -t x", "file" => "backup-1.sql.gz");
    log!(Debug, run, "hidden"); // below the service's level
    let part = run.with(attrs!["part" => "p1"]);
    let took = Duration::from_millis(1500);
    oap_backup::error!(part, "backup failed", "error" => Error::new("exit code 2"), "took" => took, "empty" => "");
    warn!(logger, "other target", "target" => "db/b");

    let (lines, next) = recorder.lines("db/a", 0);
    assert_eq!((next, recorder.cursor("db/a")), (3, 3));
    let lines: Vec<(u64, &str, &str)> = lines
        .iter()
        .map(|l| (l.seq, l.level.name(), l.text.as_str()))
        .collect();
    assert_eq!(
        lines,
        [
            (1, "INFO", "backup triggered trigger=manual"),
            (
                2,
                "INFO",
                r#"running backup command folder=pg command="pg_dump -t x" file=backup-1.sql.gz"#
            ),
            (
                3,
                "ERROR",
                r#"backup failed folder=pg part=p1 error="exit code 2" took=1.5s empty="""#
            ),
        ]
    );

    // Only the lines after a cursor.
    let seqs = |target, after| {
        let (lines, next) = recorder.lines(target, after);
        (lines.iter().map(|l| l.seq).collect::<Vec<_>>(), next)
    };
    assert_eq!(seqs("db/a", 2), (vec![3], 3));
    assert_eq!(seqs("db/a", 3), (vec![], 3));
    assert_eq!(seqs("db/none", 0), (vec![], 0));
    assert_eq!(recorder.cursor("db/none"), 0);
    assert_eq!(seqs("db/b", 0), (vec![1], 1));

    // The service's own log has every enabled record, with target.
    let out = out.text();
    for want in [
        "msg=starting",
        "target=db/a",
        r#"command="pg_dump -t x""#,
        "part=p1",
        "target=db/b",
    ] {
        assert!(out.contains(want), "no {want} in:\n{out}");
    }
    assert_eq!(out.lines().count(), 5);
}

#[test]
fn recorder_bounds_targets() {
    let (logger, _, recorder) = logger(2000);
    for i in 0..1005 {
        info!(logger, "line", "target" => format!("ns/pod-{i}"));
    }
    let kept = (0..1005)
        .filter(|i| recorder.cursor(&format!("ns/pod-{i}")) > 0)
        .count();
    assert_eq!(kept, 1000);
    assert_eq!(
        recorder.cursor("ns/pod-1004"),
        1,
        "the newest target is kept"
    );
}

#[test]
fn recorder_keeps_newest_lines() {
    let (logger, _, recorder) = logger(3);
    let logger = logger.with(attrs!["target" => "db/a"]);
    for i in 0..10 {
        info!(logger, "line", "n" => i);
    }
    let (lines, next) = recorder.lines("db/a", 0);
    assert_eq!(
        (lines.len(), next, lines[0].seq, lines[2].text.as_str()),
        (3, 10, 8, "line n=9")
    );
    // A cursor that points at dropped lines still returns what is left.
    assert_eq!(recorder.lines("db/a", 2).0.len(), 3);
}
