//! Runs one backup of an annotated pod: the backup command and the upload of its output, in a pod of their own, and then
//! retention pruning.

mod inspect;
mod parts;
mod prune;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::annotations::Target;
use crate::clock::Time;
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::log::Logger;
use crate::metrics::{FAILURE, Metrics, SUCCESS};
use crate::progress::Tracker;
use crate::scheduler::JobRunner;
use crate::sidecar::{Event, PartsResult, StoredPart};
use crate::storage::{Storage, Stored};
use crate::{attrs, error, humanize, info, warn};

pub use inspect::{StoredFile, StoredFolder};
pub use prune::PruneResult;

/// Makes backups, each in a pod that runs the commands and uploads their output ([`crate::k8s::Sidecars`]).
#[async_trait]
pub trait SidecarRunner: Send + Sync {
    /// Stores the output of t's backup command as file name in t's folder. uploaded is called with the number of bytes
    /// sent so far, and the output of the command's stderr goes to log.
    async fn run(
        &self,
        ctx: &Ctx,
        t: &Target,
        name: &str,
        log: &Logger,
        uploaded: &(dyn Fn(i64) + Send + Sync),
    ) -> Result<Stored>;

    /// Makes a partitioned backup of t. stored are the parts on the storage, handle is called for every event. The
    /// result is also valid with an error: it then says what was done.
    async fn run_parts(
        &self,
        ctx: &Ctx,
        t: &Target,
        stored: &[StoredPart],
        log: &Logger,
        handle: &(dyn Fn(Event) + Send + Sync),
    ) -> (PartsResult, Option<Error>);
}

/// Executes backups.
pub struct Runner {
    pub sidecars: Arc<dyn SidecarRunner>,
    /// What the pods upload to; here it is read and pruned.
    pub storage: Arc<dyn Storage>,
    pub metrics: Arc<Metrics>,
    pub logger: Logger,

    pub retries: u32,
    pub retry_delay: Duration,
    pub backup_timeout: Duration,
    /// How old an unfinished upload must be for pruning to delete it. Younger ones may belong to a backup that is still
    /// running, e.g. of another target with the same folder.
    pub stale_upload_age: Duration,

    /// Returns the current time.
    pub now: fn() -> Time,
}

/// What one backup run uploaded: a single file, or for a partitioned target the files of all changed parts (`file_name`
/// and `location` are then empty and `size` is their total size).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub file_name: String,
    pub size: i64,
    pub location: String,
    /// The number of uploaded files.
    pub files: usize,
}

#[async_trait]
impl JobRunner for Runner {
    /// Performs the full pipeline for t: backup (with retries, each attempt in a new pod), then prune. Pruning runs even
    /// when the backup failed; it only ever deletes files beyond the newest ones to keep, so older good backups are not
    /// lost.
    ///
    /// A partitioned target backs up every changed part into its own folder and prunes each part folder; see
    /// `parts_attempt`.
    ///
    /// The outcome describes what the backup uploaded, also when pruning failed.
    ///
    /// tracker follows how much the run has sent to the storage. It starts again with every attempt, since a retry
    /// uploads again.
    async fn run(&self, ctx: &Ctx, t: &Target, tracker: &Tracker) -> (Outcome, Option<Error>) {
        let log = self
            .logger
            .with(attrs!["target" => t.key(), "folder" => &t.file_folder]);
        let start = (self.now)();
        let (outcome, failed) = match self.with_retries(ctx, t, &log, tracker).await {
            Ok(outcome) => (outcome, None),
            Err(e) => (Outcome::default(), Some(e)),
        };

        let labels = &[t.namespace.as_str(), &t.file_folder];
        let runs = |result| {
            self.metrics
                .runs
                .with_label_values(&[labels[0], labels[1], result])
                .inc()
        };
        let duration = (self.now)().since(start);
        self.metrics
            .last_duration
            .with_label_values(labels)
            .set(duration.as_secs_f64());
        let duration = Duration::from_millis(duration.as_millis() as u64);
        if let Some(e) = &failed {
            error!(log, "backup failed", "duration" => duration, "error" => e);
            runs(FAILURE);
        } else {
            let size = humanize::bytes(outcome.size);
            if t.parts {
                info!(log, "backup complete", "files" => outcome.files, "size" => size, "duration" => duration);
            } else {
                info!(log, "backup complete", "file" => &outcome.file_name, "size" => size,
                    "location" => &outcome.location, "duration" => duration);
            }
            runs(SUCCESS);
            self.metrics
                .last_success
                .with_label_values(labels)
                .set((self.now)().unix() as f64);
            self.metrics
                .last_size
                .with_label_values(labels)
                .set(outcome.size as f64);
        }

        if let Some(e) = ctx.err() {
            return (outcome, Error::join(failed.into_iter().chain([e])));
        }
        let ctx = ctx.with_timeout(self.backup_timeout);
        let pruned = match t.parts {
            true => self.prune_parts(&ctx, t, &log).await,
            false => self.prune(&ctx, t).await.1,
        };
        let prune_failed = pruned.map(|e| {
            error!(log, "prune failed", "error" => &e);
            self.metrics.prune_failures.with_label_values(labels).inc();
            e.context("prune")
        });
        (outcome, Error::join(failed.into_iter().chain(prune_failed)))
    }
}

impl Runner {
    /// Makes attempts until one succeeds, at most retries + 1 of them, some time apart. Stops early when ctx is done.
    async fn with_retries(
        &self,
        ctx: &Ctx,
        t: &Target,
        log: &Logger,
        tracker: &Tracker,
    ) -> Result<Outcome> {
        let mut attempt = 0;
        loop {
            tracker.reset();
            let result = match t.parts {
                true => self.parts_attempt(ctx, t, log, tracker).await,
                false => self.attempt(ctx, t, log, tracker).await,
            };
            let error = match result {
                Err(e) if attempt < self.retries && ctx.err().is_none() => e,
                result => return result,
            };
            attempt += 1;
            warn!(log, "backup attempt failed, retrying", "attempt" => attempt, "of" => self.retries + 1,
                "retry_delay" => self.retry_delay, "error" => &error);
            if let Err(e) = ctx.sleep(self.retry_delay).await {
                return Err(Error::join([error, e]).expect("two errors"));
            }
        }
    }

    /// Runs one backup, bounded by the backup timeout: a pod runs the backup command and uploads its output by itself.
    async fn attempt(
        &self,
        ctx: &Ctx,
        t: &Target,
        log: &Logger,
        tracker: &Tracker,
    ) -> Result<Outcome> {
        let ctx = ctx.with_timeout(self.backup_timeout);
        let name = t.file_name((self.now)());
        // A script is logged only by reference: it may contain secrets.
        info!(log, "running backup command", "image" => &t.external_image, "command" => t.command_display(),
            "dir" => &t.file_folder, "file" => &name);
        tracker.start_upload();
        let Stored { location, size } = self
            .sidecars
            .run(&ctx, t, &name, log, &|total| tracker.set_uploaded(total))
            .await?;
        tracker.file_done(size);
        Ok(Outcome {
            file_name: name,
            size,
            location,
            files: 1,
        })
    }
}
