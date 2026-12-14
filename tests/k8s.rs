use std::sync::Mutex;
use std::time::Duration;

use http::{Method, StatusCode};
use jiff::Timestamp;
use k8s_openapi::api::core::v1::{ContainerState, Event, Pod, PodStatus};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use oap_backup::annotations::{Codec, REF_CONFIG_MAP, REF_SECRET, Ref, Target};
use oap_backup::backup::SidecarRunner;
use oap_backup::config::{ENV_FTP_PASSWORD, S3, Storage};
use oap_backup::ctx::Ctx;
use oap_backup::error::Kind;
use oap_backup::k8s::*;
use oap_backup::log::{Level, Logger};
use oap_backup::sidecar::{PartsResult, StoredPart};
use oap_backup::storage::Stored;
use serde::Deserialize;
use serde_json::{Value, json};

mod common;
use common::kube::FakeKube;
use common::{Buffer, ftp_config, golden};

#[derive(Deserialize)]
struct GoldenPod {
    name: String,
    source: Pod,
    target: Target,
    storage: String,
    #[serde(default)]
    file: String,
    #[serde(default)]
    stored: Option<Vec<StoredPart>>,
    #[serde(default)]
    secret: String,
    pod: Value,
}

/// Without what means nothing to Kubernetes: null, empty lists, maps and strings.
fn normalized(v: Value) -> Value {
    let empty = |v: &Value| match v {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Array(a) => a.is_empty(),
        _ => false,
    };
    match v {
        Value::Object(map) => {
            let map = map.into_iter().map(|(k, v)| (k, normalized(v)));
            let meaningless =
                |k: &str, v: &Value| matches!(k, "resources" | "status") && *v == json!({});
            map.filter(|(k, v)| !empty(v) && !meaningless(k, v) && !(k == "divisor" && v == "0"))
                .collect()
        }
        Value::Array(list) => list.into_iter().map(normalized).collect(),
        v => v,
    }
}

fn s3_config() -> Storage {
    Storage::S3(S3 {
        endpoint: "e:9000".into(),
        bucket: "b".into(),
        prefix: "p".into(),
        region: "r".into(),
        insecure: true,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        part_size: 64 << 20,
    })
}

fn pods() -> BackupPods {
    BackupPods {
        storage: ftp_config(),
        image: "oap-backup:1".into(),
        backup_timeout: Duration::from_secs(3600),
    }
}

/// The pods are the same as those of the Go version.
#[test]
fn golden_pods() {
    let cases: Vec<GoldenPod> = golden("pods.json");
    assert!(cases.len() >= 5);
    for c in cases {
        let pods = match c.storage.as_str() {
            "s3" => BackupPods {
                storage: s3_config(),
                backup_timeout: Duration::from_secs(90 * 60),
                ..pods()
            },
            _ => pods(),
        };
        let pod = match c.target.parts {
            true => pods.parts(
                &c.source,
                &c.target,
                &c.stored.unwrap_or_default(),
                &c.secret,
            ),
            false => pods.single(&c.source, &c.target, &c.file, &c.secret),
        };
        let pod = serde_json::to_value(pod.unwrap()).unwrap();
        assert!(
            !pod.to_string().contains("s3cret-pw"),
            "{}: the pod contains the password",
            c.name
        );
        let mut pod = normalized(pod);
        for key in ["apiVersion", "kind"] {
            pod.as_object_mut().unwrap().remove(key);
        }
        assert_eq!(pod, normalized(c.pod), "{}", c.name);
    }
}

fn source_pod() -> Pod {
    let pod = json!({
        "metadata": {"namespace": "db", "name": "mongo-0"},
        "spec": {
            "nodeName": "node-1",
            "securityContext": {"fsGroup": 999},
            "containers": [
                {"name": "sidecar"},
                {"name": "mongo", "volumeMounts": [
                    {"name": "data", "mountPath": "/data/db"},
                    {"name": "data", "mountPath": "/etc/ch.xml", "subPath": "conf/ch.xml", "readOnly": true},
                    {"name": "token", "mountPath": SA_TOKEN_MOUNT_PATH},
                ]},
            ],
            "volumes": [
                {"name": "data", "persistentVolumeClaim": {"claimName": "data-mongo-0"}},
                {"name": "token", "projected": {"sources": []}},
            ],
        },
    });
    serde_json::from_value(pod).unwrap()
}

fn target() -> Target {
    Target {
        namespace: "db".into(),
        pod: "mongo-0".into(),
        container: "mongo".into(),
        external_image: "mongo:8".into(),
        command: r#"mongodump --archive -p "$MONGO_PASSWORD" $(OPTS)"#.into(),
        file_folder: "db/mongo".into(),
        file_extension: ".archive".into(),
        compression: Codec::Zstd,
        retention_keep_last: 3,
        ..Default::default()
    }
}

fn parts_target() -> Target {
    Target {
        parts: true,
        parts_command: r#"list "$PART_COUNT""#.into(),
        command: "dump {PART_ID} $X".into(),
        ..target()
    }
}

/// The command reads the source's data from the same PersistentVolumeClaim, mounted the same way on the same node.
#[test]
fn shares_the_volume_claim() {
    let source = source_pod();
    for pod in [
        pods().single(&source, &target(), "n", ""),
        pods().parts(&source, &parts_target(), &[], ""),
    ] {
        let spec = pod.unwrap().spec.unwrap();
        let volume = &spec.volumes.as_ref().unwrap()[0];
        assert_eq!(
            volume.persistent_volume_claim.as_ref().unwrap().claim_name,
            "data-mongo-0"
        );
        let mounts = |i: usize| spec.containers[i].volume_mounts.clone().unwrap();
        let of_source = source.spec.as_ref().unwrap().containers[1]
            .volume_mounts
            .clone()
            .unwrap();
        assert_eq!(mounts(0)[..2], of_source[..2]);
        assert_eq!(mounts(0).len(), 3, "the token is not mounted");
        assert!(
            mounts(1).iter().all(|m| m.name != "data"),
            "the upload container has the data mounted"
        );
        assert_eq!(spec.node_name.as_deref(), Some("node-1"));
        assert_eq!(spec.security_context.unwrap().fs_group, Some(999));
    }
}

#[test]
fn unknown_container() {
    let t = Target {
        container: "nope".into(),
        ..target()
    };
    let error = pods().single(&source_pod(), &t, "n", "").unwrap_err();
    assert_eq!(
        error.to_string(),
        r#"container "nope" not found in pod db/mongo-0"#
    );
}

/// A script is mounted into the container that reads it; nobody puts its text into the pod.
#[test]
fn scripts_are_mounted() {
    let from = |kind: &str, field: &str| Ref {
        kind: kind.into(),
        name: "scripts".into(),
        field: field.into(),
    };
    let t = Target {
        command: String::new(),
        command_from: from(REF_SECRET, "dump.sh"),
        parts_command: String::new(),
        parts_command_from: from(REF_CONFIG_MAP, "list.sh"),
        ..parts_target()
    };
    let spec = pods()
        .parts(&source_pod(), &t, &[], "")
        .unwrap()
        .spec
        .unwrap();
    let args = spec.containers[1].args.clone().unwrap();
    assert!(
        args.contains(&format!("--parts_script={PARTS_SCRIPT_DIR}/{SCRIPT_FILE}")),
        "{args:?}"
    );
    assert!(
        args.contains(&format!("--script={SCRIPT_DIR}/{SCRIPT_FILE}")),
        "{args:?}"
    );
    let volumes = serde_json::to_string(&spec.volumes).unwrap();
    assert!(
        volumes.contains("dump.sh") && volumes.contains("list.sh"),
        "{volumes}"
    );
    assert!(
        spec.containers[1].env_from.is_none(),
        "no credentials, but envFrom is set"
    );
    assert_eq!(
        spec.active_deadline_seconds, None,
        "any number of parts may take any time"
    );
}

fn sidecars(fake: &FakeKube, timeout_ms: u64) -> Sidecars {
    let helpers = Helpers {
        client: fake.client(),
        timeout: Duration::from_millis(timeout_ms),
        poll: Duration::from_millis(1),
    };
    Sidecars {
        helpers,
        pods: pods(),
    }
}

fn ended(code: i32, reason: &str, message: &str) -> Value {
    json!({"terminated": {"exitCode": code, "reason": reason, "message": message}})
}

fn running() -> Value {
    json!({"running": {}})
}

/// The status of a pod with these container states.
fn status(dump: Value, upload: Value) -> PodStatus {
    let container = |name: &str, state: Value| {
        let state: ContainerState = serde_json::from_value(state).unwrap();
        json!({"name": name, "state": state, "ready": false, "restartCount": 0, "image": "", "imageID": ""})
    };
    let statuses = [
        container(HELPER_CONTAINER, dump),
        container(UPLOAD_CONTAINER, upload),
    ];
    serde_json::from_value(json!({"containerStatuses": statuses})).unwrap()
}

#[tokio::test]
async fn run() {
    let no_such_image = json!({"waiting": {"reason": "ErrImagePull", "message": "no such image"}});
    for (dump, upload, want) in [
        (
            ended(0, "Completed", ""),
            ended(0, "Completed", r#"{"location":"ftp:/x","size_bytes":7}"#),
            "",
        ),
        (
            ended(1, "Error", ""),
            ended(
                1,
                "Error",
                r#"{"size_bytes":0,"error":"backup command exited with code 1"}"#,
            ),
            "backup command exited with code 1",
        ),
        (
            ended(137, "OOMKilled", ""),
            ended(1, "Error", r#"{"size_bytes":0,"error":"no exit code"}"#),
            "no exit code; container backup-helper: OOMKilled (exit code 137)",
        ),
        (
            running(),
            ended(137, "OOMKilled", ""),
            "container oap-backup-upload ended without a result: OOMKilled (exit code 137)",
        ),
        (no_such_image, running(), "ErrImagePull: no such image"),
    ] {
        let fake = FakeKube::new([source_pod()]);
        fake.set_status(status(dump, upload));
        let out = Buffer::default();
        let log = Logger::new(out.clone(), Level::Debug, None);
        let result = sidecars(&fake, 200)
            .run(&Ctx::background(), &target(), "n", &log, &|_| {})
            .await;
        match result {
            Ok(stored) => {
                assert_eq!(
                    (stored, want),
                    (
                        Stored {
                            location: "ftp:/x".into(),
                            size: 7
                        },
                        ""
                    )
                );
                let line = r#"msg="backup command stderr" pod=mongo-0-backup-helper line="a line of the log""#;
                assert!(out.text().contains(line), "{}", out.text());
            }
            Err(e) => assert!(
                !want.is_empty() && e.to_string().contains(want),
                "{e}, want {want}"
            ),
        }
        assert!(
            !out.text().contains("s3cret-pw"),
            "the log contains the password:\n{}",
            out.text()
        );

        // The pod is gone, and the Secret would be garbage collected.
        let cluster = fake.lock();
        assert_eq!(cluster.pods.keys().collect::<Vec<_>>(), ["db/mongo-0"]);
        let [secret] = cluster.secrets.as_slice() else {
            panic!("secrets = {:?}", cluster.secrets);
        };
        let owner = &secret.metadata.owner_references.as_ref().unwrap()[0];
        assert_eq!((owner.kind.as_str(), owner.uid.as_str()), ("Pod", "uid-1"));
        let data = secret.string_data.as_ref().unwrap();
        assert_eq!(
            data.iter().collect::<Vec<_>>(),
            [(&ENV_FTP_PASSWORD.to_string(), &"s3cret-pw".to_string())]
        );
        // Kubernetes accepts names with up to 253 characters of this kind.
        let name = secret.metadata.name.as_ref().unwrap();
        assert!(
            name.starts_with("mongo-0-backup-helper-") && name.len() == 30,
            "{name}"
        );
        // oap-backup has only the permission to create Secrets, and none for pods/exec.
        for (method, path, _) in &cluster.requests {
            assert!(
                !path.ends_with("/exec") && (!path.contains("secrets") || method == Method::POST),
                "{method} {path}"
            );
        }
    }
}

fn graceful_deletes(fake: &FakeKube) -> usize {
    let deletes = |(method, _, body): &&(Method, String, Value)| {
        method == Method::DELETE && body["gracePeriodSeconds"].is_null()
    };
    fake.lock().requests.iter().filter(deletes).count()
}

#[tokio::test]
async fn cancelled() {
    let fake = FakeKube::new([source_pod()]);
    fake.set_status(status(running(), running()));
    let ctx = Ctx::background().with_timeout(Duration::from_millis(100));
    let result = sidecars(&fake, 1000)
        .run(&ctx, &target(), "n", &Logger::discard(), &|_| {})
        .await;
    assert_eq!(result.unwrap_err().kind(), Kind::DeadlineExceeded);
    // The first delete is for a stale pod; this one leaves the upload its grace period.
    assert_eq!(
        graceful_deletes(&fake),
        1,
        "the pod was not deleted gracefully"
    );
}

#[tokio::test]
async fn run_parts() {
    let fake = FakeKube::new([source_pod()]);
    let message = r#"{"listed":true,"changed":3,"unchanged":1,"gone":0,"uploaded":2,"failed":1,"size_bytes":7,
        "error":"part b: boom"}"#;
    fake.set_status(status(
        ended(0, "Completed", ""),
        ended(1, "Error", message),
    ));
    let events = Mutex::new(Vec::new());
    let handle = |event| events.lock().unwrap().push(event);
    let (result, error) = sidecars(&fake, 1000)
        .run_parts(
            &Ctx::background(),
            &parts_target(),
            &[],
            &Logger::discard(),
            &handle,
        )
        .await;
    // What was done is known although a part failed.
    let want = PartsResult {
        listed: true,
        changed: 3,
        unchanged: 1,
        uploaded: 2,
        failed: 1,
        size_bytes: 7,
        error: "part b: boom".into(),
        ..Default::default()
    };
    assert_eq!(
        (result, error.unwrap().to_string().as_str()),
        (want, "part b: boom")
    );
    assert!(
        events.into_inner().unwrap().is_empty(),
        "a line that is no event was taken for one"
    );
}

/// E.g. after its node has gone: nothing would ever end the wait, since a partitioned backup has no deadline.
#[tokio::test]
async fn pod_deleted() {
    let fake = FakeKube::new([source_pod()]);
    fake.set_status(status(running(), running()));
    fake.lock().on_get = Some(Box::new(|pod| {
        if pod.metadata.name.as_deref() != Some("mongo-0") {
            pod.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
        }
    }));
    let (_, error) = sidecars(&fake, 1000)
        .run_parts(
            &Ctx::background(),
            &parts_target(),
            &[],
            &Logger::discard(),
            &|_| {},
        )
        .await;
    let error = error.unwrap().to_string();
    assert!(error.contains("is being deleted"), "{error}");
}

/// A pod that does not start reports why: scheduling condition, container waiting state and the newest Warning event of
/// this pod.
#[tokio::test]
async fn not_started_reason() {
    const MOUNT: &str =
        r#"MountVolume.SetUp failed for volume "initdb" : configmap "clickhouse-initdb" not found"#;
    let event = |uid: &str, message: &str, seconds: i64| -> Event {
        let at = Timestamp::from_second(1_800_000_000 + seconds).unwrap();
        serde_json::from_value(json!({
            "metadata": {"namespace": "db", "name": message.len().to_string()},
            "involvedObject": {"kind": "Pod", "namespace": "db", "name": "mongo-0-backup-helper", "uid": uid},
            "type": "Warning", "reason": "FailedMount", "message": message, "lastTimestamp": at.to_string(),
        }))
        .unwrap()
    };
    let pending = |reason: &str, message: &str| {
        let mut status = status(
            json!({"waiting": {"reason": reason, "message": message}}),
            running(),
        );
        status.phase = Some("Pending".into());
        status
    };
    let unschedulable = json!({"phase": "Pending", "conditions": [{"type": "PodScheduled", "status": "False",
        "reason": "Unschedulable", "message": "0/1 nodes are available"}]});
    let mount_error = format!("FailedMount: {MOUNT}");
    for (status, forbidden, want, not) in [
        (
            pending("ContainerCreating", ""),
            false,
            vec![
                r#"last phase="Pending""#,
                "; ContainerCreating;",
                &mount_error,
            ],
            vec!["older", "previous helper"],
        ),
        (
            pending("ImagePullBackOff", "Back-off pulling image"),
            true,
            vec![
                r#"last phase="Pending""#,
                "ImagePullBackOff: Back-off pulling image",
            ],
            vec!["FailedMount"],
        ),
        (
            serde_json::from_value(unschedulable).unwrap(),
            false,
            vec!["Unschedulable: 0/1 nodes are available"],
            vec![],
        ),
        (
            serde_json::from_value(json!({"phase": "Failed"})).unwrap(),
            false,
            vec![r#"last phase="Failed""#, "the pod failed"],
            vec![],
        ),
    ] {
        let fake = FakeKube::new([source_pod()]);
        fake.set_status(status);
        fake.lock().events = vec![
            event("uid-1", "older", -60),
            event("uid-1", MOUNT, 0),
            event("uid-0", "previous helper", 60),
        ];
        if forbidden {
            let path = "/api/v1/namespaces/db/events".into();
            fake.lock().fail = Some((path, StatusCode::FORBIDDEN, "no RBAC"));
        }
        let result = sidecars(&fake, 50)
            .run(
                &Ctx::background(),
                &target(),
                "n",
                &Logger::discard(),
                &|_| {},
            )
            .await;
        let error = result.unwrap_err().to_string();
        for want in want {
            assert!(error.contains(want), "{error}\ndoes not contain {want}");
        }
        for not in not {
            assert!(!error.contains(not), "{error}\ncontains {not}");
        }
        assert!(
            !fake.lock().pods.contains_key("db/mongo-0-backup-helper"),
            "the pod must be deleted"
        );
    }
}

#[tokio::test]
async fn secret_is_forbidden() {
    let fake = FakeKube::new([source_pod()]);
    fake.set_status(status(running(), running()));
    let path = "/api/v1/namespaces/db/secrets".into();
    fake.lock().fail = Some((path, StatusCode::FORBIDDEN, "no RBAC"));
    let result = sidecars(&fake, 50)
        .run(
            &Ctx::background(),
            &target(),
            "n",
            &Logger::discard(),
            &|_| {},
        )
        .await;
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains(r#"its role needs "create" on secrets): no RBAC"#),
        "{error}"
    );
    assert_eq!(fake.lock().pods.len(), 1);
}

#[tokio::test]
async fn cleanup_orphans() {
    let helper = |namespace: &str, containers: &[&str]| -> Pod {
        let containers: Vec<Value> = containers
            .iter()
            .map(|name| json!({"name": name}))
            .collect();
        serde_json::from_value(json!({
            "metadata": {"namespace": namespace, "name": "x-backup-helper", "labels": {MANAGED_BY_LABEL: MANAGED_BY_VALUE}},
            "spec": {"containers": containers},
        }))
        .unwrap()
    };
    let fake = FakeKube::new([
        source_pod(),
        helper("a", &[HELPER_CONTAINER, UPLOAD_CONTAINER]),
        helper("b", &[HELPER_CONTAINER]),
    ]);
    let helpers = sidecars(&fake, 1000).helpers;
    let (deleted, result) = helpers.cleanup_orphans(&Ctx::background(), "").await;
    assert_eq!(
        (deleted, result),
        (
            vec!["a/x-backup-helper".into(), "b/x-backup-helper".into()],
            Ok(())
        )
    );
    // Only an upload gets the time to clean up after itself.
    assert_eq!(graceful_deletes(&fake), 1);
    assert_eq!(
        helpers
            .delete(&Ctx::background(), "a", "x-backup-helper")
            .await,
        Ok(()),
        "a missing pod"
    );
    assert_eq!(
        fake.lock().pods.keys().collect::<Vec<_>>(),
        ["db/mongo-0"],
        "the source pod must survive"
    );
}
