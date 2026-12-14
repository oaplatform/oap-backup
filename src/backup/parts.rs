use super::{Outcome, Runner};
use crate::annotations::{Target, for_part, valid_part_id};
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::log::Logger;
use crate::metrics::{FAILURE, PART_CHANGED, PART_GONE, PART_UNCHANGED, SUCCESS};
use crate::progress::Tracker;
use crate::sidecar::{
    EVENT_GONE, EVENT_LISTED, EVENT_PART_DONE, EVENT_PART_FAILED, EVENT_PART_START, Event,
    StoredPart,
};
use crate::{error, humanize, info, warn};

impl Runner {
    /// The folders of the parts of t on the storage, sorted.
    pub(super) async fn part_ids(&self, ctx: &Ctx, t: &Target) -> Result<Vec<String>> {
        let ids = self.storage.list_dirs(ctx, &t.file_folder).await;
        let mut ids = ids.map_err(|e| e.context("listing part folders"))?;
        ids.sort();
        Ok(ids)
    }

    /// Reads the part folders of t from the storage, sorted by id. Folders whose name is not a valid part id are not
    /// parts and are ignored.
    async fn stored_parts(&self, ctx: &Ctx, t: &Target, log: &Logger) -> Result<Vec<StoredPart>> {
        let mut parts = Vec::new();
        for id in self.part_ids(ctx, t).await? {
            if !valid_part_id(&id) {
                warn!(log, "ignoring folder that is not a valid part id", "name" => id);
                continue;
            }
            let names = self.storage.list(ctx, &t.part_folder(&id)).await;
            let names = names.map_err(|e| e.context(format!("listing part {id}")))?;
            let newest = names.iter().filter_map(|name| t.timestamp(name)).max();
            parts.push(StoredPart {
                id,
                mt: newest.map(|at| at.compact()).unwrap_or_default(),
            });
        }
        Ok(parts)
    }

    /// Runs one partitioned backup:
    ///
    ///  1. reads the stored parts and their newest backup timestamps;
    ///  2. creates a pod that gets them in `PART<X>_ID` / `PART<X>_MT`;
    ///  3. the pod runs the parts command, which prints `<part>=<YYYYMMDDHHMMSS>` for every new or changed part and
    ///     `<part>=SKIP` for every unchanged one (a stored part it does not print no longer exists);
    ///  4. for every changed part the pod runs the backup command, with `{PART_ID}` replaced, and uploads its output to
    ///     `<file-folder>/<part>/backup-<that timestamp><suffix>`.
    ///
    /// Step 1, listing the parts and every part backup are limited to the backup timeout each. A failed part does not
    /// stop the others, but fails the attempt. A retry starts from step 1, so parts that were already uploaded are
    /// reported to the parts command with their new timestamp.
    pub(super) async fn parts_attempt(
        &self,
        ctx: &Ctx,
        t: &Target,
        log: &Logger,
        tracker: &Tracker,
    ) -> Result<Outcome> {
        let stored = self
            .stored_parts(&ctx.with_timeout(self.backup_timeout), t, log)
            .await?;
        // Scripts are logged only by reference: they may contain secrets.
        info!(log, "running parts command", "image" => &t.external_image, "command" => t.parts_command_display(),
            "stored_parts" => stored.len());
        let handle = |event| part_event(t, event, tracker, log);
        let (result, error) = self.sidecars.run_parts(ctx, t, &stored, log, &handle).await;
        if result.listed {
            let labels = |last| [t.namespace.as_str(), &t.file_folder, last];
            for (state, n) in [
                (PART_CHANGED, result.changed),
                (PART_UNCHANGED, result.unchanged),
                (PART_GONE, result.gone),
            ] {
                self.metrics
                    .parts
                    .with_label_values(&labels(state))
                    .set(n as f64);
            }
            for (outcome, n) in [(SUCCESS, result.uploaded), (FAILURE, result.failed)] {
                self.metrics
                    .part_backups
                    .with_label_values(&labels(outcome))
                    .inc_by(n as u64);
            }
        }
        match error {
            Some(e) => Err(e),
            None => Ok(Outcome {
                size: result.size_bytes,
                files: result.uploaded,
                ..Default::default()
            }),
        }
    }

    /// Applies t's retention to every part folder on the storage and removes the folders that end up empty. Folders that
    /// are not valid part ids and files directly in `<file-folder>` are left alone. An error in one part does not stop
    /// the others.
    pub async fn prune_parts(&self, ctx: &Ctx, t: &Target, log: &Logger) -> Option<Error> {
        let mut ids = match self.part_ids(ctx, t).await {
            Ok(ids) => ids,
            Err(e) => return Some(e),
        };
        ids.retain(|id| valid_part_id(id));

        // Covers parts whose only content is an unfinished upload: they do not show up as folders.
        let of_part = |path: &str| {
            path.split_once('/')
                .is_some_and(|(id, name)| valid_part_id(id) && !name.contains('/'))
        };
        self.abort_incomplete(ctx, t, &of_part, log).await;

        let mut errors = Vec::new();
        let mut stored = ids.len();
        for id in ids {
            let dir = t.part_folder(&id);
            let (result, error) = self.prune_dir(ctx, t, &dir).await;
            if let Some(e) = error {
                errors.push(e.context(format!("part {id}")));
                continue;
            }
            if !result.kept.is_empty() || !result.unfinished.is_empty() {
                continue;
            }
            if let Err(e) = self.storage.remove_dir(ctx, &dir).await {
                errors.push(e.context(format!("part {id}: removing empty folder")));
                continue;
            }
            stored -= 1;
            info!(log, "removed empty part folder", "part" => id);
            self.metrics
                .part_folders_pruned
                .with_label_values(&[&t.namespace, &t.file_folder])
                .inc();
        }
        self.metrics
            .parts_stored
            .with_label_values(&[&t.namespace, &t.file_folder])
            .set(stored as f64);
        Error::join(errors)
    }
}

/// Logs what the pod of a partitioned backup reports and follows its progress.
fn part_event(t: &Target, e: Event, tracker: &Tracker, log: &Logger) {
    if let Some(n) = e.uploaded_bytes {
        tracker.set_uploaded(n);
        return;
    }
    match e.event.as_str() {
        EVENT_GONE => {
            info!(log, "part no longer exists, not backed up", "part" => e.part, "last_backup" => e.last_backup);
        }
        EVENT_LISTED => {
            info!(log, "parts listed", "changed" => e.changed, "unchanged" => e.unchanged, "gone" => e.gone);
        }
        EVENT_PART_START => {
            tracker.start_upload();
            info!(log, "running backup command", "part" => &e.part,
                "command" => for_part(&t.command_display(), &e.part), "dir" => t.part_folder(&e.part), "file" => e.file);
        }
        EVENT_PART_DONE => {
            tracker.file_done(e.size_bytes);
            info!(log, "part backup complete", "part" => e.part, "file" => e.file,
                "size" => humanize::bytes(e.size_bytes), "location" => e.location);
        }
        EVENT_PART_FAILED => {
            error!(log, "part backup failed", "part" => e.part, "error" => e.error)
        }
        _ => {}
    }
}
