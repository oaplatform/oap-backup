use super::Runner;
use crate::annotations::Target;
use crate::ctx::Ctx;
use crate::error::Error;
use crate::log::Logger;
use crate::storage::{File, TEMP_SUFFIX};
use crate::{attrs, info, warn};

/// What pruning deleted and kept.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PruneResult {
    pub deleted: Vec<String>,
    /// The backups that remain.
    pub kept: Vec<String>,
    /// Temporary files that remain because their upload may still be running.
    pub unfinished: Vec<String>,
}

/// Whether name is the temporary file of an unfinished upload, and not a backup of t.
pub(super) fn is_temporary(t: &Target, name: &str) -> bool {
    name.ends_with(TEMP_SUFFIX) && !t.is_backup_file(name)
}

impl Runner {
    /// Applies retention to `<file-folder>`:
    ///
    ///  - deletes every file that does not end with one of the target's backup suffixes (stale or foreign files).
    ///    Backups made with another compression codec count as backups;
    ///  - of the temporary files of unfinished uploads, and of S3 multipart uploads, it deletes only those that are old
    ///    enough;
    ///  - deletes the oldest backups until at most `retention_keep_last` remain. The fixed-width UTC timestamp in the
    ///    file names makes lexicographic order chronological.
    ///
    /// A missing folder is not an error. Deletion errors do not stop pruning of the remaining files; they are returned
    /// joined.
    pub async fn prune(&self, ctx: &Ctx, t: &Target) -> (PruneResult, Option<Error>) {
        let result = self.prune_dir(ctx, t, &t.file_folder).await;
        let log = self
            .logger
            .with(attrs!["target" => t.key(), "folder" => &t.file_folder]);
        let not_in_subfolder = |path: &str| !path.contains('/');
        self.abort_incomplete(ctx, t, &not_in_subfolder, &log).await;
        result
    }

    /// Drops the abandoned uploads to t's folder that are not files and whose path is selected by matches. Failing to do
    /// so is only logged: the storage may not support it or not allow it, and they are no backups.
    pub(super) async fn abort_incomplete(
        &self,
        ctx: &Ctx,
        t: &Target,
        matches: &(dyn for<'a> Fn(&'a str) -> bool + Send + Sync),
        log: &Logger,
    ) {
        let before = (self.now)() - self.stale_upload_age;
        let (aborted, result) = self
            .storage
            .abort_incomplete(ctx, &t.file_folder, before, matches)
            .await;
        for path in &aborted {
            warn!(log, "deleted the data of an interrupted upload", "file" => path);
        }
        if let Err(e) = result {
            warn!(log, "cannot clean up interrupted uploads", "error" => e);
        }
        self.count_pruned(t, aborted.len());
    }

    fn count_pruned(&self, t: &Target, n: usize) {
        if n > 0 {
            self.metrics
                .pruned_files
                .with_label_values(&[&t.namespace, &t.file_folder])
                .inc_by(n as u64);
        }
    }

    /// Whether the temporary file f is old enough to belong to an upload that was interrupted. A file of unknown age is
    /// not.
    pub(super) fn is_stale(&self, f: &File) -> bool {
        f.modified
            .is_some_and(|at| at < (self.now)() - self.stale_upload_age)
    }

    /// Applies t's retention to the files of the storage folder dir: `<file-folder>` itself, or one part folder of a
    /// partitioned target.
    pub(super) async fn prune_dir(
        &self,
        ctx: &Ctx,
        t: &Target,
        dir: &str,
    ) -> (PruneResult, Option<Error>) {
        let log = self
            .logger
            .with(attrs!["target" => t.key(), "folder" => dir]);
        let mut result = PruneResult::default();
        let files = match self.storage.list_files(ctx, dir).await {
            Ok(files) => files,
            Err(e) => return (result, Some(e)),
        };

        let mut delete = Vec::new();
        for f in files {
            if t.is_backup_file(&f.name) {
                result.kept.push(f.name);
            } else if !is_temporary(t, &f.name) {
                let reason = format!("not a backup file (suffix {})", t.suffixes().join(" or "));
                delete.push((f.name, reason));
            } else if let Some(modified) = f.modified.filter(|_| self.is_stale(&f)) {
                // Left behind by an upload that did not finish (its pod was killed, the connection broke): worth a
                // warning, since a backup did not make it to the storage.
                warn!(log, "found a temporary file of an interrupted upload, deleting it",
                    "file" => &f.name, "modified" => modified);
                delete.push((f.name, "temporary file of an interrupted upload".into()));
            } else {
                if f.modified.is_none() {
                    warn!(log, "found a temporary file of unknown age, keeping it: the storage does not report when \
                        it was modified", "file" => &f.name);
                }
                result.unfinished.push(f.name);
            }
        }
        result.kept.sort();
        let excess = result.kept.len().saturating_sub(t.retention_keep_last);
        let oldest = result.kept.drain(..excess);
        delete.extend(oldest.map(|name| {
            (
                name,
                format!("retention_keep_last={}", t.retention_keep_last),
            )
        }));

        let mut errors = Vec::new();
        for (name, reason) in delete {
            match self.storage.delete(ctx, dir, &name).await {
                Ok(()) => {
                    info!(log, "pruned file", "file" => &name, "reason" => reason);
                    result.deleted.push(name);
                }
                Err(e) => errors.push(e.context(format!("delete {name}"))),
            }
        }
        self.count_pruned(t, result.deleted.len());
        info!(log, "prune complete", "deleted" => result.deleted.len(), "kept" => result.kept.len());
        (result, Error::join(errors))
    }
}
