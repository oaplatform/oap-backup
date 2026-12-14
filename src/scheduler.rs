//! Keeps one timer per annotated pod, each on the pod's own schedule, and runs the backups.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use k8s_openapi::api::core::v1::Pod;
use kube::api::{Api, ListParams};
use kube::{Client, ResourceExt};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::{AbortOnDropHandle, TaskTracker};

use crate::annotations::{Target, parse};
use crate::backup::Outcome;
use crate::bail;
use crate::clock::{Time, Zone};
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::k8s::request;
use crate::log::Logger;
use crate::metrics::Metrics;
use crate::progress::{Snapshot, Tracker};
use crate::schedule::Schedule;
use crate::{error, info, warn};

/// Runs one complete backup of a target ([`crate::backup::Runner`]).
#[async_trait]
pub trait JobRunner: Send + Sync {
    /// Returns what it uploaded, also with an error, and reports through tracker how much it has sent to the storage.
    async fn run(&self, ctx: &Ctx, t: &Target, tracker: &Tracker) -> (Outcome, Option<Error>);
}

/// Why a backup run was started.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Trigger {
    Schedule,
    Manual,
}

impl Trigger {
    pub fn name(self) -> &'static str {
        match self {
            Trigger::Schedule => "schedule",
            Trigger::Manual => "manual",
        }
    }
}

/// The most recent finished run of a target since oap-backup started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRun {
    /// Numbers the runs of this process, so that two runs can be told apart even if they finish within the same clock
    /// tick.
    pub seq: u64,
    pub trigger: Trigger,
    pub started: Time,
    pub finished: Time,
    /// Is empty for a successful run.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// Together with `size_bytes` describes what the run uploaded.
    pub files: usize,
    pub size_bytes: i64,
}

/// A backup that is in progress.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentRun {
    pub trigger: Trigger,
    /// When the run was requested.
    pub triggered: Time,
    /// When the backup itself began. Is missing while the run waits for a free slot (the maximum number of backups are
    /// already running).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<Time>,
    /// How much the backup has sent to the storage so far. Is set once the run has started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<Snapshot>,
}

/// An opted-in pod that is skipped because of its annotations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvalidTarget {
    pub key: String,
    pub error: String,
}

/// A snapshot of one scheduled target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetStatus {
    pub target: Target,
    /// Is [`Time::zero`] if the schedule never fires.
    pub next_run: Time,
    pub running: bool,
    /// Is set while `running`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_run: Option<CurrentRun>,
    /// Is missing until a run of the target has finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run: Option<LastRun>,
}

/// How a [`Manager`] works.
pub struct Options {
    pub client: Client,
    /// Limits discovery; empty means all namespaces.
    pub namespace: String,
    pub default_schedule: String,
    /// The time zone of schedules without CRON_TZ.
    pub timezone: Zone,
    /// How often the pods are listed.
    pub refresh: Duration,
    pub max_concurrent: usize,
    /// How long a shutdown waits for running backups before it cancels them.
    pub shutdown_timeout: Duration,
    pub runner: Arc<dyn JobRunner>,
    pub metrics: Arc<Metrics>,
    pub logger: Logger,
}

/// Discovers annotated pods and schedules their backups.
pub struct Manager {
    options: Options,
    state: Mutex<State>,
    /// Limits the number of backups at the same time.
    slots: Semaphore,
    /// The backups that are queued or running.
    jobs: TaskTracker,
    /// Cancels them.
    cancel: CancellationToken,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<String, Entry>,
    current: HashMap<String, Job>,
    /// The errors of the pods with invalid annotations.
    invalid: BTreeMap<String, String>,
    last_runs: HashMap<String, LastRun>,
    runs: u64,
    closed: bool,
}

struct Entry {
    target: Target,
    schedule: Schedule,
    /// Starts the backups.
    _timer: AbortOnDropHandle<()>,
}

/// A backup in progress.
struct Job {
    trigger: Trigger,
    triggered: Time,
    started: Option<Time>,
    tracker: Arc<Tracker>,
}

impl Manager {
    pub fn new(options: Options) -> Arc<Manager> {
        Arc::new(Manager {
            slots: Semaphore::new(options.max_concurrent.clamp(1, Semaphore::MAX_PERMITS)),
            options,
            state: Mutex::default(),
            jobs: TaskTracker::new(),
            cancel: CancellationToken::new(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reconciles immediately and then periodically until ctx is done. On shutdown it stops scheduling, gives running
    /// backups some time to finish, then cancels them and waits for them to return.
    pub async fn run(self: &Arc<Self>, ctx: &Ctx) {
        let mut ticks = tokio::time::interval(self.options.refresh);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while ctx.run(ticks.tick()).await.is_ok() {
            let _ = self.reconcile(ctx).await; // logged; retried on the next tick
        }
        self.shutdown().await;
    }

    async fn shutdown(&self) {
        self.state().closed = true;
        self.jobs.close();
        let timeout = self.options.shutdown_timeout;
        if tokio::time::timeout(timeout, self.jobs.wait())
            .await
            .is_err()
        {
            warn!(self.options.logger, "backups still running after shutdown timeout, cancelling",
                "shutdown_timeout" => timeout);
            self.cancel.cancel();
            self.jobs.wait().await;
        }
    }

    /// Waits until no backup is queued or running (tests).
    pub async fn idle(&self) {
        while !self.jobs.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Lists pods and brings the timers in line with their annotations: new targets are added, changed ones replaced,
    /// and targets of pods that are gone (or no longer valid) removed. If listing fails, the current entries are kept
    /// and the error is returned (it is also logged). It is safe to call at any time, also while [`Manager::run`] is
    /// reconciling.
    pub async fn reconcile(self: &Arc<Self>, ctx: &Ctx) -> Result<()> {
        let Options {
            client,
            namespace,
            default_schedule,
            timezone,
            logger,
            metrics,
            ..
        } = &self.options;
        let pods: Api<Pod> = match namespace.as_str() {
            "" => Api::all(client.clone()),
            namespace => Api::namespaced(client.clone(), namespace),
        };
        let list = match request(ctx, pods.list(&ListParams::default())).await {
            Ok(list) => list,
            Err(e) => {
                if ctx.err().is_none() {
                    error!(logger, "listing pods failed, keeping current schedules", "error" => &e.error);
                }
                return Err(e.error.context("listing pods"));
            }
        };

        let mut state = self.state();
        let state = &mut *state;
        if state.closed {
            bail!("oap-backup is shutting down");
        }
        let mut seen = BTreeSet::new();
        let mut invalid = BTreeMap::new();
        let now = Time::now().in_zone(timezone);
        for pod in &list.items {
            let running = pod.status.as_ref().and_then(|s| s.phase.as_deref()) == Some("Running");
            if !running || pod.metadata.deletion_timestamp.is_some() {
                continue;
            }
            let key = format!("{}/{}", pod.namespace().unwrap_or_default(), pod.name_any());
            let parsed = parse(pod, default_schedule).and_then(|target| match target {
                Some(t) => Schedule::parse(&t.schedule)
                    .map(|s| Some((t, s)))
                    .map_err(Error::new),
                None => Ok(None),
            });
            let (t, schedule) = match parsed {
                Ok(Some(target)) => target,
                Ok(None) => continue,
                Err(e) => {
                    let error = e.to_string();
                    if state.invalid.get(&key) != Some(&error) {
                        warn!(logger, "invalid backup annotations, pod skipped", "target" => &key, "error" => &error);
                    }
                    invalid.insert(key, error);
                    continue;
                }
            };
            seen.insert(key.clone());
            let current = state.entries.get(&key);
            if current.is_some_and(|e| e.target == t) {
                continue;
            }
            let action = if current.is_some() {
                "backup schedule updated"
            } else {
                "backup scheduled"
            };
            let next = schedule.next(now, timezone).unwrap_or(Time::zero());
            info!(logger, action, "target" => &key, "container" => &t.container, "schedule" => &t.schedule,
                "next_run" => next.rfc3339_seconds(), "folder" => &t.file_folder, "extension" => &t.file_extension,
                "retention_keep_last" => t.retention_keep_last, "external_image" => &t.external_image);
            let timer = tokio::spawn(timer(
                Arc::downgrade(self),
                key.clone(),
                schedule.clone(),
                timezone.clone(),
            ));
            state.entries.insert(
                key,
                Entry {
                    target: t,
                    schedule,
                    _timer: AbortOnDropHandle::new(timer),
                },
            );
        }

        let gone: Vec<String> = state
            .entries
            .keys()
            .filter(|key| !seen.contains(*key))
            .cloned()
            .collect();
        for key in gone {
            state.entries.remove(&key);
            state.last_runs.remove(&key);
            info!(logger, "backup unscheduled (pod gone or annotations removed/invalid)", "target" => key);
        }
        state.invalid = invalid;
        metrics.targets.set(state.entries.len() as i64);
        metrics.invalid_targets.set(state.invalid.len() as i64);
        Ok(())
    }

    /// Starts an immediate backup of target (`<namespace>/<pod>`), or of every scheduled target when target is empty,
    /// and returns the keys that were started, or None if there is no such target. Targets whose previous backup is
    /// still running are skipped.
    pub fn trigger(self: &Arc<Self>, target: &str) -> Option<Vec<String>> {
        let mut keys: Vec<String> = self.state().entries.keys().cloned().collect();
        if !target.is_empty() {
            keys.retain(|key| key == target);
            if keys.is_empty() {
                return None;
            }
        }
        keys.retain(|key| self.start(key, Trigger::Manual));
        Some(keys)
    }

    /// Starts a backup of key in the background, unless the manager is shutting down, the target is gone, or it is
    /// already running. Returns whether it did.
    pub fn start(self: &Arc<Self>, key: &str, trigger: Trigger) -> bool {
        let logger = &self.options.logger;
        let mut state = self.state();
        let Some(target) = state.entries.get(key).map(|e| e.target.clone()) else {
            return false;
        };
        if state.closed {
            return false;
        }
        if state.current.contains_key(key) {
            warn!(logger, "previous backup still running, skipping", "target" => key, "trigger" => trigger.name());
            return false;
        }
        // Before the first log line: the log of a run is what is not older.
        let job = Job {
            trigger,
            triggered: Time::now(),
            started: None,
            tracker: Arc::default(),
        };
        info!(logger, "backup triggered", "target" => key, "trigger" => trigger.name());
        let tracker = job.tracker.clone();
        state.current.insert(key.into(), job);
        self.jobs
            .spawn(self.clone().run_job(target, trigger, tracker));
        true
    }

    /// Runs one backup of t and records it as the target's last run. The record and the end of the "running" state
    /// become visible together, so a client that polls a target never sees a finished run without its result.
    async fn run_job(self: Arc<Self>, t: Target, trigger: Trigger, tracker: Arc<Tracker>) {
        let key = t.key();
        let ctx = Ctx::from_token(self.cancel.clone());
        let Ok(Ok(_slot)) = ctx.run(self.slots.acquire()).await else {
            self.state().current.remove(&key);
            return;
        };
        let started = Time::now();
        if let Some(job) = self.state().current.get_mut(&key) {
            job.started = Some(started);
        }
        let runner = self.options.runner.clone();
        // A task of its own: if it panics, the target must not stay "running".
        let job = tokio::spawn(async move { runner.run(&ctx, &t, &tracker).await });
        let (outcome, error) = job.await.unwrap_or_else(|e| {
            let e = Error::new(format!("internal error: {e}"));
            error!(self.options.logger, "backup failed", "target" => &key, "error" => &e);
            (Outcome::default(), Some(e))
        });

        let mut state = self.state();
        state.current.remove(&key);
        // The target may have been unscheduled while the backup ran.
        if state.entries.contains_key(&key) {
            state.runs += 1;
            let last = LastRun {
                seq: state.runs,
                trigger,
                started,
                finished: Time::now(),
                error: error.map(|e| e.to_string()).unwrap_or_default(),
                files: outcome.files,
                size_bytes: outcome.size,
            };
            state.last_runs.insert(key, last);
        }
    }

    /// A snapshot of all scheduled targets, sorted by key.
    pub fn targets(&self) -> Vec<TargetStatus> {
        let state = self.state();
        let now = Time::now().in_zone(&self.options.timezone);
        state
            .entries
            .iter()
            .map(|(key, entry)| self.status(&state, key, entry, now))
            .collect()
    }

    /// A snapshot of the scheduled target key (`<namespace>/<pod>`).
    pub fn target(&self, key: &str) -> Option<TargetStatus> {
        let state = self.state();
        let entry = state.entries.get(key)?;
        Some(self.status(
            &state,
            key,
            entry,
            Time::now().in_zone(&self.options.timezone),
        ))
    }

    fn status(&self, state: &State, key: &str, entry: &Entry, now: Time) -> TargetStatus {
        let current = state.current.get(key).map(|job| CurrentRun {
            trigger: job.trigger,
            triggered: job.triggered,
            started: job.started,
            progress: job.started.map(|_| job.tracker.snapshot()),
        });
        TargetStatus {
            target: entry.target.clone(),
            next_run: entry
                .schedule
                .next(now, &self.options.timezone)
                .unwrap_or(Time::zero()),
            running: current.is_some(),
            current_run: current,
            last_run: state.last_runs.get(key).cloned(),
        }
    }

    /// The opted-in pods that are skipped because their annotations are invalid, as of the last reconcile, sorted by
    /// key.
    pub fn invalid(&self) -> Vec<InvalidTarget> {
        let state = self.state();
        state
            .invalid
            .iter()
            .map(|(key, error)| InvalidTarget {
                key: key.clone(),
                error: error.clone(),
            })
            .collect()
    }
}

/// Starts a backup of key whenever its schedule fires.
async fn timer(manager: Weak<Manager>, key: String, schedule: Schedule, zone: Zone) {
    /// The clock may be adjusted, and it stands still for a timer while the machine sleeps.
    const MAX_SLEEP: Duration = Duration::from_secs(60);
    let mut last = Time::now();
    while let Some(next) = schedule.next(last.in_zone(&zone), &zone) {
        loop {
            let now = Time::now();
            if now >= next {
                last = now;
                break;
            }
            tokio::time::sleep(next.since(now).min(MAX_SLEEP)).await;
        }
        let Some(manager) = manager.upgrade() else {
            return;
        };
        manager.start(&key, Trigger::Schedule);
    }
}
