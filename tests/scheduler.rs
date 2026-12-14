use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use http::StatusCode;
use k8s_openapi::api::core::v1::Pod;
use oap_backup::annotations::{self, Target};
use oap_backup::backup::Outcome;
use oap_backup::clock::{Time, Zone};
use oap_backup::ctx::Ctx;
use oap_backup::error::Error;
use oap_backup::log::{Level, Logger};
use oap_backup::metrics::Metrics;
use oap_backup::progress::{Snapshot, Tracker};
use oap_backup::scheduler::{JobRunner, Manager, Options, TargetStatus, Trigger};
use serde_json::json;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

mod common;
use common::Buffer;
use common::kube::FakeKube;

/// Runs backups that end when they get a permit.
struct Jobs {
    permits: Semaphore,
    runs: AtomicUsize,
    /// Fails every run.
    error: Mutex<Option<Error>>,
    panic: bool,
}

impl Jobs {
    fn new(permits: usize) -> Jobs {
        Jobs {
            permits: Semaphore::new(permits),
            runs: AtomicUsize::new(0),
            error: Mutex::default(),
            panic: false,
        }
    }
}

#[async_trait]
impl JobRunner for Jobs {
    async fn run(&self, ctx: &Ctx, _: &Target, tracker: &Tracker) -> (Outcome, Option<Error>) {
        tracker.start_upload();
        tracker.set_uploaded(1024);
        assert!(!self.panic, "a bug");
        if let Err(e) = ctx.run(self.permits.acquire()).await {
            return (Outcome::default(), Some(e));
        }
        self.runs.fetch_add(1, Ordering::Relaxed);
        match self.error.lock().unwrap().clone() {
            Some(e) => (Outcome::default(), Some(e)),
            None => (
                Outcome {
                    files: 2,
                    size: 300,
                    ..Default::default()
                },
                None,
            ),
        }
    }
}

fn pod(namespace: &str, name: &str, schedule: &str) -> Pod {
    let mut pod: Pod = serde_json::from_value(json!({
        "metadata": {"namespace": namespace, "name": name, "annotations": {
            annotations::COMMAND: "pg_dumpall",
            annotations::FILE_FOLDER: name,
            annotations::FILE_EXTENSION: ".sql",
            annotations::RETENTION_KEEP_LAST: "3",
            annotations::EXTERNAL_IMAGE: "postgres:17",
        }},
        "spec": {"containers": [{"name": "main"}]},
        "status": {"phase": "Running"},
    }))
    .unwrap();
    if !schedule.is_empty() {
        annotations_of(&mut pod).insert(annotations::SCHEDULE.into(), schedule.into());
    }
    pod
}

fn annotations_of(pod: &mut Pod) -> &mut BTreeMap<String, String> {
    pod.metadata.annotations.get_or_insert_default()
}

struct Env {
    kube: FakeKube,
    jobs: Arc<Jobs>,
    metrics: Arc<Metrics>,
    log: Buffer,
    manager: Arc<Manager>,
}

fn env_with(pods: Vec<Pod>, jobs: Jobs, change: impl FnOnce(&mut Options)) -> Env {
    let (kube, jobs, metrics, log) = (
        FakeKube::new(pods),
        Arc::new(jobs),
        Arc::default(),
        Buffer::default(),
    );
    let mut options = Options {
        client: kube.client(),
        namespace: String::new(),
        default_schedule: "@daily".into(),
        timezone: Zone::utc(),
        refresh: Duration::from_secs(60),
        max_concurrent: 2,
        shutdown_timeout: Duration::from_secs(1),
        runner: jobs.clone(),
        metrics: Arc::clone(&metrics),
        logger: Logger::new(log.clone(), Level::Debug, None),
    };
    change(&mut options);
    Env {
        kube,
        jobs,
        metrics,
        log,
        manager: Manager::new(options),
    }
}

fn env(pods: Vec<Pod>, jobs: Jobs) -> Env {
    env_with(pods, jobs, |_| {})
}

impl Env {
    async fn reconcile(&self) {
        self.manager.reconcile(&Ctx::background()).await.unwrap();
    }

    fn schedules(&self) -> Vec<(String, String)> {
        self.manager
            .targets()
            .into_iter()
            .map(|t| (t.target.key(), t.target.schedule))
            .collect()
    }

    /// Waits until the status of the targets is as wanted.
    async fn wait_for(
        &self,
        what: &str,
        wanted: impl Fn(&[TargetStatus]) -> bool,
    ) -> Vec<TargetStatus> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let targets = self.manager.targets();
            if wanted(&targets) {
                return targets;
            }
            assert!(Instant::now() < deadline, "{what}: {targets:?}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

#[tokio::test]
async fn reconcile() {
    let mut pending = pod("db", "pending", "");
    pending.status.get_or_insert_default().phase = Some("Pending".into());
    let mut broken = pod("db", "broken", "");
    annotations_of(&mut broken).remove(annotations::FILE_FOLDER);
    let mut plain = pod("db", "plain", "");
    plain.metadata.annotations = None;
    let e = env(
        vec![
            pod("db", "pg-0", ""),
            pod("db", "mongo-0", "*/5 * * * *"),
            pending,
            broken,
            plain,
        ],
        Jobs::new(0),
    );
    e.reconcile().await;
    assert_eq!(
        e.schedules(),
        pairs(&[("db/mongo-0", "*/5 * * * *"), ("db/pg-0", "@daily")])
    );
    assert_eq!(
        (e.metrics.targets.get(), e.metrics.invalid_targets.get()),
        (2, 1)
    );
    let invalid = e.manager.invalid();
    assert_eq!((invalid.len(), invalid[0].key.as_str()), (1, "db/broken"));
    assert!(
        invalid[0].error.contains(annotations::FILE_FOLDER),
        "{invalid:?}"
    );
    let status = e.manager.target("db/pg-0").unwrap();
    assert!(
        status.last_run.is_none() && status.next_run > Time::now() && !status.running,
        "{status:?}"
    );
    assert_eq!(
        e.manager.target("db/broken"),
        None,
        "an invalid pod must not be a target"
    );
    // Nothing has changed, so there is nothing new to log.
    let log = e.log.text();
    e.reconcile().await;
    assert_eq!(e.log.text(), log);

    // Change a schedule, delete a pod.
    e.kube
        .put(pod("db", "mongo-0", "CRON_TZ=Europe/Kyiv 0 3 * * *"));
    e.kube.remove("db/pg-0");
    e.reconcile().await;
    assert_eq!(
        e.schedules(),
        pairs(&[("db/mongo-0", "CRON_TZ=Europe/Kyiv 0 3 * * *")])
    );
    let next = e.manager.targets()[0]
        .next_run
        .in_zone(&Zone::load("Europe/Kyiv").unwrap());
    assert_eq!(next.time_of_day(), "03:00:00");
    for line in [
        "backup schedule updated\" target=db/mongo-0",
        "or invalid)\" target=db/pg-0",
    ] {
        let line = line.replace(
            "or invalid)",
            "backup unscheduled (pod gone or annotations removed/invalid)",
        );
        assert!(
            e.log.text().contains(&line),
            "the log does not contain {line}:\n{}",
            e.log.text()
        );
    }
}

#[tokio::test]
async fn listing_fails() {
    let e = env(vec![pod("db", "a", "")], Jobs::new(0));
    e.reconcile().await;
    e.kube.lock().fail = Some((
        "/api/v1/pods".into(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "api down",
    ));
    let error = e.manager.reconcile(&Ctx::background()).await.unwrap_err();
    assert_eq!(error.to_string(), "listing pods: api down");
    // The schedules from the last successful listing are kept.
    assert_eq!(e.schedules(), pairs(&[("db/a", "@daily")]));
}

#[tokio::test]
async fn one_namespace() {
    let pods = vec![pod("a", "x", ""), pod("b", "y", "")];
    let e = env_with(pods, Jobs::new(0), |o| o.namespace = "b".into());
    e.reconcile().await;
    assert_eq!(e.schedules(), pairs(&[("b/y", "@daily")]));
}

#[tokio::test]
async fn trigger() {
    let e = env(vec![pod("db", "a", ""), pod("db", "b", "")], Jobs::new(0));
    e.reconcile().await;
    assert_eq!(e.manager.trigger("db/nope"), None);
    assert_eq!(e.manager.trigger("db/a"), Some(vec!["db/a".into()]));
    // There is a slot, so it starts.
    let targets = e
        .wait_for("started", |t| {
            t[0].current_run.as_ref().unwrap().started.is_some()
        })
        .await;
    let run = targets[0].current_run.clone().unwrap();
    assert!(
        targets[0].running
            && run.trigger == Trigger::Manual
            && run.started.unwrap() >= run.triggered
    );
    let sent = |uploaded_bytes| {
        Some(Snapshot {
            uploaded_bytes,
            files_uploaded: 0,
        })
    };
    // What the backup has sent so far is part of its status.
    e.wait_for("progress", |t| {
        t[0].current_run.as_ref().unwrap().progress == sent(1024)
    })
    .await;

    // Still running: a second trigger of the same target is skipped.
    assert_eq!(e.manager.trigger("db/a"), Some(vec![]));
    assert_eq!(e.manager.trigger(""), Some(vec!["db/b".into()]));
    e.jobs.permits.add_permits(2);
    e.manager.idle().await;
    let targets = e.manager.targets();
    assert!(
        targets
            .iter()
            .all(|t| !t.running && t.current_run.is_none() && t.last_run.is_some()),
        "{targets:?}"
    );
}

#[tokio::test]
async fn shutdown_cancels_running_backups() {
    let e = env_with(vec![pod("db", "a", "")], Jobs::new(0), |o| {
        o.shutdown_timeout = Duration::from_millis(50)
    });
    let token = CancellationToken::new();
    let ctx = Ctx::from_token(token.clone());
    let run = async {
        e.wait_for("scheduled", |t| !t.is_empty()).await;
        assert_eq!(e.manager.trigger("db/a"), Some(vec!["db/a".into()]));
        token.cancel();
    };
    let both = async { tokio::join!(e.manager.run(&ctx), run) };
    tokio::time::timeout(Duration::from_secs(5), both)
        .await
        .expect("run did not return after the shutdown timeout");
    assert_eq!(
        e.manager.trigger("db/a"),
        Some(vec![]),
        "a trigger after the shutdown started a backup"
    );
    assert!(e.manager.reconcile(&Ctx::background()).await.is_err());
    assert!(
        e.log
            .text()
            .contains("backups still running after shutdown timeout, cancelling"),
        "{}",
        e.log.text()
    );
    assert_eq!(e.jobs.runs.load(Ordering::Relaxed), 0);
}

/// A shutdown waits for a backup that ends in time.
#[tokio::test]
async fn shutdown_waits() {
    let e = env(vec![pod("db", "a", "")], Jobs::new(0));
    let token = CancellationToken::new();
    let ctx = Ctx::from_token(token.clone());
    let run = async {
        e.wait_for("scheduled", |t| !t.is_empty()).await;
        e.manager.trigger("db/a").unwrap();
        token.cancel();
        tokio::time::sleep(Duration::from_millis(50)).await;
        e.jobs.permits.add_permits(1);
    };
    tokio::join!(e.manager.run(&ctx), run);
    assert_eq!(e.jobs.runs.load(Ordering::Relaxed), 1);
    assert_eq!(e.manager.targets()[0].last_run.as_ref().unwrap().error, "");
}

#[tokio::test]
async fn last_run() {
    let e = env(vec![pod("db", "a", "")], Jobs::new(9));
    e.reconcile().await;
    let run = async |trigger| {
        assert!(e.manager.start("db/a", trigger));
        e.manager.idle().await;
        e.manager.target("db/a").unwrap().last_run.unwrap()
    };
    let last = run(Trigger::Manual).await;
    assert_eq!(
        (last.seq, last.trigger, last.error.as_str()),
        (1, Trigger::Manual, "")
    );
    assert_eq!(
        (last.files, last.size_bytes, last.finished >= last.started),
        (2, 300, true)
    );

    *e.jobs.error.lock().unwrap() = Some(Error::new("boom"));
    let last = run(Trigger::Schedule).await;
    assert_eq!(
        (last.seq, last.trigger, last.error.as_str(), last.files),
        (2, Trigger::Schedule, "boom", 0)
    );

    // The record goes away with the target.
    e.kube.remove("db/a");
    e.reconcile().await;
    e.kube.put(pod("db", "a", ""));
    e.reconcile().await;
    assert_eq!(e.manager.target("db/a").unwrap().last_run, None);
}

/// A bug must not leave the target "running" forever.
#[tokio::test]
async fn panic() {
    let e = env(
        vec![pod("db", "a", "")],
        Jobs {
            panic: true,
            ..Jobs::new(0)
        },
    );
    e.reconcile().await;
    assert!(e.manager.start("db/a", Trigger::Manual));
    e.manager.idle().await;
    let status = e.manager.target("db/a").unwrap();
    assert!(
        !status.running && status.last_run.as_ref().unwrap().error.contains("a bug"),
        "{status:?}"
    );
}

#[tokio::test]
async fn queued() {
    let pods = vec![pod("db", "a", ""), pod("db", "b", "")];
    let e = env_with(pods, Jobs::new(0), |o| o.max_concurrent = 1);
    e.reconcile().await;
    assert_eq!(e.manager.trigger("").unwrap().len(), 2);
    // One of the two gets the only slot; the other one waits for it and has no progress.
    let started = |t: &&TargetStatus| t.current_run.as_ref().unwrap().started.is_some();
    let targets = e
        .wait_for("one started", |t| t.iter().filter(started).count() == 1)
        .await;
    let queued = targets.iter().find(|t| !started(t)).unwrap();
    assert_eq!(queued.current_run.as_ref().unwrap().progress, None);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(e.manager.targets().iter().filter(started).count(), 1);
    e.jobs.permits.add_permits(2);
    e.manager.idle().await;
    assert_eq!(e.jobs.runs.load(Ordering::Relaxed), 2);
}

/// The schedule starts backups, until the pod is gone.
#[tokio::test]
async fn fires() {
    let e = env(
        vec![pod("db", "a", "@every 1s"), pod("db", "b", "@daily")],
        Jobs::new(99),
    );
    e.reconcile().await;
    let ran = |n: u64| move |t: &[TargetStatus]| t[0].last_run.as_ref().is_some_and(|l| l.seq >= n);
    let targets = e.wait_for("two runs", ran(2)).await;
    assert_eq!(
        targets[0].last_run.as_ref().unwrap().trigger,
        Trigger::Schedule
    );
    assert_eq!(targets[1].last_run, None);
    e.kube.remove("db/a");
    e.reconcile().await;
    e.manager.idle().await;
    let runs = e.jobs.runs.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(e.jobs.runs.load(Ordering::Relaxed), runs);
}
