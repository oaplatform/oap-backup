use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{Container, Pod, PodSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use oap_backup::annotations::*;
use oap_backup::clock::{Time, Zone};
use oap_backup::error::Result;
use oap_backup::schedule::Schedule;
use serde::Deserialize;

mod common;
use common::golden;

type Annotations = BTreeMap<String, String>;

fn pod(annotations: &Annotations, containers: &[&str]) -> Pod {
    let container = |name: &&str| Container {
        name: name.to_string(),
        ..Default::default()
    };
    Pod {
        metadata: ObjectMeta {
            namespace: Some("db".into()),
            name: Some("postgres-0".into()),
            annotations: Some(annotations.clone()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            containers: containers.iter().map(container).collect(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn valid(changes: &[(&str, &str)]) -> Annotations {
    let mut ann: Annotations = [
        (COMMAND, "pg_dumpall -U postgres"),
        (FILE_FOLDER, "postgres"),
        (FILE_EXTENSION, ".sql"),
        (RETENTION_KEEP_LAST, "7"),
        (EXTERNAL_IMAGE, "postgres:17"),
    ]
    .iter()
    .chain(changes)
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    ann.retain(|_, v| v != "<none>");
    ann
}

fn parse_valid(changes: &[(&str, &str)]) -> Result<Option<Target>> {
    parse(&pod(&valid(changes), &["postgres", "sidecar"]), "@daily")
}

fn target(changes: &[(&str, &str)]) -> Target {
    parse_valid(changes).unwrap().unwrap()
}

#[derive(Deserialize)]
struct Case {
    name: String,
    annotations: Annotations,
    containers: Vec<String>,
    ok: bool,
    #[serde(default)]
    error: String,
    target: Option<Target>,
    codec: String,
    #[serde(default)]
    suffixes: Vec<String>,
    #[serde(default)]
    file_name: String,
    #[serde(default)]
    display: Vec<String>,
}

#[test]
fn golden_targets_and_errors() {
    let at = Time::parse_compact("20261109233005").unwrap();
    for case in golden::<Vec<Case>>("annotations.json") {
        let name = &case.name;
        let containers: Vec<&str> = case.containers.iter().map(String::as_str).collect();
        match parse(&pod(&case.annotations, &containers), "@daily") {
            Err(e) => assert_eq!((case.ok, e.to_string()), (true, case.error), "{name}"),
            Ok(None) => assert!(!case.ok && case.error.is_empty(), "{name}: not a target"),
            Ok(Some(t)) => {
                assert_eq!(Some(&t), case.target.as_ref(), "{name}");
                assert_eq!(
                    t.codec().name(),
                    if case.codec.is_empty() {
                        "none"
                    } else {
                        &case.codec
                    },
                    "{name}"
                );
                assert_eq!(t.suffixes(), case.suffixes, "{name}");
                assert_eq!(t.file_name(at), case.file_name, "{name}");
                assert_eq!(
                    [t.command_display(), t.parts_command_display()],
                    case.display[..],
                    "{name}"
                );
            }
        }
    }
}

#[derive(Deserialize)]
struct ListCase {
    input: String,
    #[serde(default)]
    error: String,
    parts: Vec<String>,
}

#[test]
fn golden_part_lists() {
    for case in golden::<Vec<ListCase>>("partlists.json") {
        let (parts, error) = match parse_part_list(&case.input) {
            Ok(parts) => (parts, String::new()),
            Err(e) => (Vec::new(), e.to_string()),
        };
        let parts: Vec<String> = parts
            .iter()
            .map(|p| {
                format!(
                    "{}={}",
                    p.id,
                    p.changed.map_or("SKIP".into(), |t| t.compact())
                )
            })
            .collect();
        assert_eq!((parts, error), (case.parts, case.error), "{:?}", case.input);
    }
}

#[derive(Deserialize)]
struct ScheduleCase {
    spec: String,
    #[serde(default)]
    error: String,
    #[serde(default)]
    runs: Vec<Run>,
}

#[derive(Deserialize)]
struct Run {
    start: String,
    zone: String,
    next: Vec<String>,
}

#[test]
fn golden_schedules() {
    for case in golden::<Vec<ScheduleCase>>("schedules.json") {
        let spec = &case.spec;
        let schedule = match Schedule::parse(spec) {
            Ok(schedule) => schedule,
            Err(e) => {
                assert_eq!(e, case.error, "{spec:?}");
                continue;
            }
        };
        assert_eq!(case.error, "", "{spec:?} must be rejected");
        for run in case.runs {
            let zone = Zone::load(&run.zone).unwrap();
            let mut now = Time::parse_rfc3339(&run.start).unwrap().in_zone(&zone);
            let mut next = Vec::new();
            for _ in 0..4 {
                let Some(time) = schedule.next(now, &zone) else {
                    next.push("0001-01-01T00:00:00Z".into());
                    break;
                };
                now = time;
                next.push(now.rfc3339_nanos());
            }
            assert_eq!(
                next, run.next,
                "{spec:?} from {} in {}",
                run.start, run.zone
            );
        }
    }
}

// Go panics for a zone without a schedule.
#[test]
fn zone_without_schedule() {
    for spec in ["CRON_TZ=UTC", "TZ=Europe/Kyiv"] {
        assert_eq!(
            Schedule::parse(spec),
            Err(format!("no schedule after the time zone: {spec}"))
        );
    }
}

#[test]
fn not_annotated() {
    let ann = [("foo".to_string(), "bar".to_string())].into();
    assert_eq!(parse(&pod(&ann, &["main"]), "@daily"), Ok(None));
    assert_eq!(parse(&Pod::default(), "@daily"), Ok(None));
}

#[test]
fn pod_without_containers() {
    let error = parse(&pod(&valid(&[]), &[]), "@daily").unwrap_err();
    assert!(error.to_string().contains("no containers"), "{error}");
}

#[test]
fn defaults() {
    let want = Target {
        namespace: "db".into(),
        pod: "postgres-0".into(),
        container: "postgres".into(),
        command: "pg_dumpall -U postgres".into(),
        schedule: "@daily".into(),
        file_folder: "postgres".into(),
        file_extension: ".sql".into(),
        retention_keep_last: 7,
        external_image: "postgres:17".into(),
        ..Default::default()
    };
    assert_eq!(target(&[]), want);
    assert_eq!(want.key(), "db/postgres-0");
}

#[test]
fn file_naming() {
    let at = Time::parse_rfc3339("2026-11-10T01:30:05+02:00").unwrap();
    let t = |extension: &str, compression| Target {
        file_extension: extension.into(),
        compression,
        ..Default::default()
    };
    for (t, codec, name) in [
        (
            t(".sql", Codec::None),
            Codec::None,
            "backup-20261109233005.sql",
        ),
        (
            t(".sql", Codec::Gzip),
            Codec::Gzip,
            "backup-20261109233005.sql.gz",
        ),
        (
            t(".sql", Codec::Zstd),
            Codec::Zstd,
            "backup-20261109233005.sql.zst",
        ),
        // Output that is already compressed is stored as is, whatever the codec.
        (
            t(".archive.gz", Codec::None),
            Codec::None,
            "backup-20261109233005.archive.gz",
        ),
        (
            t(".tar.zst", Codec::Gzip),
            Codec::None,
            "backup-20261109233005.tar.zst",
        ),
    ] {
        assert_eq!((t.codec(), t.file_name(at).as_str()), (codec, name));
    }

    // Backups of another codec, or of none, are still this target's backup files.
    for codec in [Codec::None, Codec::Gzip, Codec::Zstd] {
        let t = t(".sql", codec);
        for name in ["backup-1.sql", "backup-1.sql.gz", "backup-1.sql.zst"] {
            assert!(t.is_backup_file(name), "{codec} {name}");
        }
        for name in ["backup-1.sqlite", "backup-1.tar.gz", "notes.txt"] {
            assert!(!t.is_backup_file(name), "{codec} {name}");
        }
    }
    let gz = t(".archive.gz", Codec::Zstd);
    assert!(gz.is_backup_file("backup-1.archive.gz"));
    assert!(!gz.is_backup_file("backup-1.archive.gz.zst"));
}

#[test]
fn timestamps() {
    let t = Target {
        file_extension: ".sql".into(),
        ..Default::default()
    };
    for suffix in [".sql", ".sql.gz", ".sql.zst"] {
        let time = t
            .timestamp(&format!("backup-20261105101500{suffix}"))
            .map(|t| t.rfc3339_nanos());
        assert_eq!(time.as_deref(), Some("2026-11-05T10:15:00Z"), "{suffix}");
    }
    for name in [
        "backup-20261105101500.sqlite",
        "backup-2026.sql.gz",
        "notes.txt",
        "x-20261105101500.sql.gz",
    ] {
        assert_eq!(t.timestamp(name), None, "{name}");
    }
}

#[test]
fn parts() {
    let parts = [
        (PARTS, "true"),
        (PARTS_COMMAND, "/scripts/list-parts.sh"),
        (COMMAND, "pg_dump -t {PART_ID}"),
    ];
    let t = target(&parts);
    assert!(t.parts);
    assert_eq!(t.parts_command, "/scripts/list-parts.sh");
    assert_eq!(for_part(&t.command, "p_1"), "pg_dump -t p_1");
    assert_eq!(t.part_folder("p_1"), "postgres/p_1");
    // Without oap/backup-parts=true the parts annotations are not validated.
    let t = target(&[
        (PARTS, "false"),
        (PARTS_COMMAND, "ignored"),
        (PARTS_COMMAND_FIELD, "f"),
    ]);
    assert_eq!((t.parts, t.parts_command.as_str()), (false, ""));
}

#[test]
fn command_from_config_map_or_secret() {
    for (key, kind) in [
        (COMMAND_CONFIG_MAP, REF_CONFIG_MAP),
        (COMMAND_SECRET, REF_SECRET),
    ] {
        let t = target(&[
            (COMMAND, "<none>"),
            (key, " pg-scripts "),
            (COMMAND_FIELD, " backup.sh "),
        ]);
        let want = Ref {
            kind: kind.into(),
            name: "pg-scripts".into(),
            field: "backup.sh".into(),
        };
        assert_eq!((t.command.as_str(), &t.command_from), ("", &want));
        assert_eq!(t.command_display(), format!("{kind} pg-scripts/backup.sh"));
    }
    assert_eq!(target(&[]).command_display(), "pg_dumpall -U postgres");

    for (name, changes, want) in [
        (
            "inline and ref",
            vec![(COMMAND_CONFIG_MAP, "cm"), (COMMAND_FIELD, "f")],
            "annotations oap/backup-command, oap/backup-command-configmap: only one of them may be set",
        ),
        (
            "no field",
            vec![(COMMAND, "<none>"), (COMMAND_SECRET, "s")],
            "missing required annotation oap/backup-command-field",
        ),
        (
            "field alone",
            vec![(COMMAND, "<none>"), (COMMAND_FIELD, "f")],
            "annotation oap/backup-command-field: requires",
        ),
    ] {
        let error = parse_valid(&changes).unwrap_err().to_string();
        assert!(error.contains(want), "{name}: {error}");
    }
}

#[test]
fn scripts_of_a_partitioned_target() {
    // The placeholder of a script can only be checked when the backup runs.
    let t = target(&[
        (PARTS, "true"),
        (COMMAND, "<none>"),
        (COMMAND_SECRET, "pg-secret"),
        (COMMAND_FIELD, "dump.sh"),
        (PARTS_COMMAND_CONFIG_MAP, "pg-scripts"),
        (PARTS_COMMAND_FIELD, "list.sh"),
    ]);
    assert_eq!(t.parts_command_display(), "configmap pg-scripts/list.sh");
    assert_eq!(t.command_display(), "secret pg-secret/dump.sh");
}

#[test]
fn mode() {
    for mode in ["", "sidecar", " Sidecar "] {
        assert_eq!(target(&[(MODE, mode)]), target(&[]));
    }
}
