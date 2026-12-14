//! What several tests need.
#![allow(dead_code)] // every test file uses another part of it

pub mod kube;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use oap_backup::bail;
use oap_backup::clock::Time;
use oap_backup::config;
use oap_backup::ctx::Ctx;
use oap_backup::error::{Error, Result};
use oap_backup::storage::{Body, File, Progress, Storage, Stored};
use serde::de::DeserializeOwned;

/// A file of tests/golden: the output of the Go version of oap-backup for the same input.
pub fn golden_text(name: &str) -> String {
    let path = format!("{}/tests/golden/{name}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{path}: {e}"))
        .replace("\r\n", "\n")
}

pub fn golden<T: DeserializeOwned>(name: &str) -> T {
    serde_json::from_str(&golden_text(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

pub fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|s| s.to_string()).collect()
}

/// The environment without variables.
pub fn no_env(_: &str) -> String {
    String::new()
}

/// Keeps what is written to it.
#[derive(Clone, Default)]
pub struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Buffer {
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

pub fn ftp_config() -> config::Storage {
    config::Storage::Ftp(config::Ftp {
        addr: "ftp:21".into(),
        user: "u$er".into(),
        password: "s3cret-pw".into(),
        folder: "/".into(),
        tls: false,
        timeout: Duration::from_secs(1),
    })
}

/// A storage in memory. It keeps complete files only.
#[derive(Default)]
pub struct MemStore(Mutex<Files>);

#[derive(Default)]
pub struct Files {
    /// The content by folder and name.
    pub dirs: BTreeMap<String, BTreeMap<String, Vec<u8>>>,
    /// By `<dir>/<name>`; the age of other files is unknown.
    pub modified: BTreeMap<String, Time>,
    /// Unfinished multipart uploads: start time by path.
    pub incomplete: BTreeMap<String, Time>,
    /// The paths whose upload fails after the first bytes, and the files that cannot be deleted.
    pub fail: BTreeSet<String>,
    /// Why unfinished uploads cannot be listed.
    pub abort_error: Option<Error>,
}

impl MemStore {
    /// A storage with empty files in folders.
    pub fn with(dirs: &[(&str, &[&str])]) -> Arc<MemStore> {
        let store = MemStore::default();
        for (dir, names) in dirs {
            let files = names
                .iter()
                .map(|name| (name.to_string(), Vec::new()))
                .collect();
            store.lock().dirs.insert(dir.to_string(), files);
        }
        Arc::new(store)
    }

    pub fn lock(&self) -> MutexGuard<'_, Files> {
        self.0.lock().unwrap()
    }

    pub fn fail(&self, path: &str) {
        self.lock().fail.insert(path.into());
    }

    /// All files as `<dir>/<name>`.
    pub fn paths(&self) -> Vec<String> {
        let files = self.lock();
        files
            .dirs
            .iter()
            .flat_map(|(dir, files)| files.keys().map(move |name| format!("{dir}/{name}")))
            .collect()
    }

    pub fn names(&self, dir: &str) -> Vec<String> {
        self.lock()
            .dirs
            .get(dir)
            .map(|files| files.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn data(&self, path: &str) -> Option<Vec<u8>> {
        let (dir, name) = path.rsplit_once('/').unwrap();
        self.lock().dirs.get(dir)?.get(name).cloned()
    }

    pub fn text(&self, path: &str) -> Option<String> {
        self.data(path).map(|data| String::from_utf8(data).unwrap())
    }

    pub fn put(&self, dir: &str, name: &str, data: &[u8]) {
        self.lock()
            .dirs
            .entry(dir.into())
            .or_default()
            .insert(name.into(), data.into());
    }
}

#[async_trait]
impl Storage for MemStore {
    async fn upload(
        &self,
        ctx: &Ctx,
        dir: &str,
        name: &str,
        mut body: Body,
        progress: &Progress,
    ) -> Result<Stored> {
        let path = format!("{dir}/{name}");
        let fails = self.lock().fail.contains(&path);
        if fails {
            ctx.run(body.next()).await??;
            bail!("disk full");
        }
        let mut data = Vec::new();
        while let Some(chunk) = ctx.run(body.next()).await?? {
            progress(chunk.len() as i64);
            data.extend_from_slice(&chunk);
        }
        self.put(dir, name, &data);
        Ok(Stored {
            location: format!("mem:{name}"),
            size: data.len() as i64,
        })
    }

    async fn list(&self, _: &Ctx, dir: &str) -> Result<Vec<String>> {
        Ok(self.names(dir))
    }

    async fn list_files(&self, _: &Ctx, dir: &str) -> Result<Vec<File>> {
        let files = self.lock();
        let of_dir = files.dirs.get(dir).into_iter().flatten();
        let file = |(name, data): (&String, &Vec<u8>)| File {
            name: name.clone(),
            size: data.len() as i64,
            modified: files.modified.get(&format!("{dir}/{name}")).copied(),
        };
        Ok(of_dir.map(file).collect())
    }

    async fn delete(&self, _: &Ctx, dir: &str, name: &str) -> Result<()> {
        let mut files = self.lock();
        if files.fail.contains(&format!("{dir}/{name}")) {
            bail!("denied");
        }
        files.dirs.entry(dir.into()).or_default().remove(name);
        Ok(())
    }

    /// Like FTP, this also returns empty folders.
    async fn list_dirs(&self, _: &Ctx, dir: &str) -> Result<Vec<String>> {
        let files = self.lock();
        let below = files
            .dirs
            .keys()
            .filter_map(|d| d.strip_prefix(dir)?.strip_prefix('/'));
        Ok(below
            .filter(|name| !name.contains('/'))
            .map(String::from)
            .collect())
    }

    async fn remove_dir(&self, _: &Ctx, dir: &str) -> Result<()> {
        match self.lock().dirs.remove(dir) {
            Some(files) if !files.is_empty() => bail!("directory not empty"),
            _ => Ok(()),
        }
    }

    async fn abort_incomplete(
        &self,
        _: &Ctx,
        dir: &str,
        before: Time,
        matches: &(dyn for<'a> Fn(&'a str) -> bool + Send + Sync),
    ) -> (Vec<String>, Result<()>) {
        let mut files = self.lock();
        let mut aborted = Vec::new();
        files.incomplete.retain(|path, started| {
            let below = path.strip_prefix(dir).and_then(|p| p.strip_prefix('/'));
            match below.filter(|path| *started < before && matches(path)) {
                Some(path) => aborted.push(path.to_string()),
                None => return true,
            }
            false
        });
        (aborted, files.abort_error.clone().map_or(Ok(()), Err))
    }
}
