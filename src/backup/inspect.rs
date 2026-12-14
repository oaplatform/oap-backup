use serde::{Deserialize, Serialize};

use super::Runner;
use super::prune::is_temporary;
use crate::annotations::{Target, valid_part_id};
use crate::clock::Time;
use crate::ctx::Ctx;
use crate::error::Result;

/// One file in a backup folder on the storage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredFile {
    pub name: String,
    pub size_bytes: i64,
    /// Is missing if the storage does not tell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified: Option<Time>,
    /// Is false for a file that is not a backup of the target; the next retention pruning deletes it, unless
    /// `unfinished` is set.
    pub backup: bool,
    /// Marks the temporary file of an upload that may still be running. Retention pruning deletes it only when it is old
    /// enough.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unfinished: bool,
    /// The time in the backup's file name, if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<Time>,
}

/// One backup folder: the target's file folder, or one part folder of a partitioned target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredFolder {
    /// The part id; empty for a target that is not partitioned.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub part: String,
    /// The path below the storage root.
    pub folder: String,
    /// Sorted by name, newest backup first.
    pub files: Vec<StoredFile>,
}

impl Runner {
    /// Reads what the storage holds for t: the files of its folder, or for a partitioned target the files of every part
    /// folder (sorted by part id; folders that are not valid part ids are not parts and are left out). It changes
    /// nothing.
    pub async fn inspect(&self, ctx: &Ctx, t: &Target) -> Result<Vec<StoredFolder>> {
        if !t.parts {
            return Ok(vec![
                self.inspect_folder(ctx, t, "", t.file_folder.clone())
                    .await?,
            ]);
        }
        let mut folders = Vec::new();
        for id in self
            .part_ids(ctx, t)
            .await?
            .iter()
            .filter(|id| valid_part_id(id))
        {
            let folder = self.inspect_folder(ctx, t, id, t.part_folder(id)).await;
            folders.push(folder.map_err(|e| e.context(format!("part {id}")))?);
        }
        Ok(folders)
    }

    async fn inspect_folder(
        &self,
        ctx: &Ctx,
        t: &Target,
        part: &str,
        folder: String,
    ) -> Result<StoredFolder> {
        let files = self.storage.list_files(ctx, &folder).await?;
        let mut files: Vec<StoredFile> = files
            .into_iter()
            .map(|f| StoredFile {
                backup: t.is_backup_file(&f.name),
                unfinished: is_temporary(t, &f.name) && !self.is_stale(&f),
                timestamp: t.timestamp(&f.name),
                name: f.name,
                size_bytes: f.size,
                modified: f.modified,
            })
            .collect();
        // Fixed-width timestamps: reverse name order is newest first.
        files.sort_by(|a, b| b.name.cmp(&a.name));
        Ok(StoredFolder {
            part: part.into(),
            folder,
            files,
        })
    }
}
