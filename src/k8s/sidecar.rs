use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{AsyncBufRead, AsyncBufReadExt, future};
use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMapVolumeSource, Container, ContainerStateTerminated, EmptyDirVolumeSource,
    EnvFromSource, EnvVar, KeyToPath, Pod, PodSpec, Secret, SecretEnvSource, SecretVolumeSource,
    SecurityContext, Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use kube::ResourceExt;
use kube::api::{Api, LogParams, ObjectMeta, PostParams};
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use super::helper::{phase, reason_text, terminated_text};
use super::{
    HELPER_CONTAINER, Helpers, MANAGED_BY_LABEL, MANAGED_BY_VALUE, build_helper_pod,
    helper_pod_name, request,
};
use crate::annotations::{REF_SECRET, Ref, Target};
use crate::backup::SidecarRunner;
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::log::Logger;
use crate::pipeline::File;
use crate::sidecar::{
    self, DIR, DUMP_PIPE, EXIT_FILE, Event, NEXT_PIPE, PartsJob, PartsResult, Script, StoredPart,
    UploadResult, parts_args, parts_loop,
};
use crate::storage::Stored;
use crate::{bail, config, error, info, warn};

/// The container that uploads the output of the backup command, which runs in [`HELPER_CONTAINER`].
pub const UPLOAD_CONTAINER: &str = "oap-backup-upload";
const PREPARE_CONTAINER: &str = "oap-backup-prepare";

const PIPE_VOLUME: &str = "oap-backup-pipe";
const SCRIPT_VOLUME: &str = "oap-backup-script";
pub const SCRIPT_DIR: &str = "/oap-backup-script";
pub const SCRIPT_FILE: &str = "script";
/// For the parts command of a partitioned backup, if it is a script.
const PARTS_SCRIPT_VOLUME: &str = "oap-backup-parts-script";
pub const PARTS_SCRIPT_DIR: &str = "/oap-backup-parts-script";

/// Runs oap-backup's own containers: the user of its image.
const SIDECAR_USER: i64 = 65532;
/// How many seconds an upload that is stopped may take to remove what it has already sent.
const SIDECAR_GRACE: i64 = 30;

/// The script of the container with the backup command. `$1` is the command, or the path of its script. For a
/// partitioned backup see [`parts_loop`].
fn dump_script(is_file: bool) -> String {
    let command = match is_file {
        false => r#"sh -c "$1""#,
        // An empty script would be an empty backup.
        true => {
            r#"{ if [ -s "$1" ]; then sh "$1"; else echo "the script of the backup command is empty" >&2; false; fi; }"#
        }
    };
    format!(
        "{command} </dev/null >{DIR}/{DUMP_PIPE}\nrc=$?\necho \"$rc\" >{DIR}/{EXIT_FILE}\nexit \"$rc\""
    )
}

/// Describes the pods that make the backups.
#[derive(Clone, Debug)]
pub struct BackupPods {
    pub storage: config::Storage,
    /// The image of oap-backup itself.
    pub image: String,
    pub backup_timeout: Duration,
}

/// The positions of the containers in a pod.
const DUMP: usize = 0;
const UPLOAD: usize = 1;

impl BackupPods {
    /// The pod that backs up t, whose source pod is source, as file name. secret names the Secret with the storage
    /// credentials; empty if there are none.
    pub fn single(&self, source: &Pod, t: &Target, name: &str, secret: &str) -> Result<Pod> {
        let file = File {
            dir: t.file_folder.clone(),
            name: name.into(),
            codec: t.codec(),
            level: t.compression_level,
        };
        let prepare = format!(
            "mkfifo -m 666 {DIR}/{DUMP_PIPE} && : >{DIR}/{EXIT_FILE} && chmod 666 {DIR}/{EXIT_FILE}"
        );
        let (metadata, mut spec) = self.base(
            source,
            t,
            secret,
            Vec::new(),
            &prepare,
            &sidecar::args(&self.storage, &file),
        )?;
        let is_script = !t.command_from.is_none();
        let command = match is_script {
            false => t.command.clone(),
            // Mounted, so that the script does not show up in the pod spec.
            true => mount_script(&mut spec, DUMP, &t.command_from, SCRIPT_VOLUME, SCRIPT_DIR),
        };
        spec.containers[DUMP].command = Some(literal(&[
            "sh",
            "-c",
            &dump_script(is_script),
            "oap-backup",
            &command,
        ]));
        // Sidecars::run deletes the pod in time; the deadline is for the case that oap-backup is gone and does not
        // come back.
        spec.active_deadline_seconds =
            Some((self.backup_timeout + Duration::from_secs(60)).as_secs() as i64);
        Ok(Pod {
            metadata,
            spec: Some(spec),
            status: None,
        })
    }

    /// The pod for a partitioned backup of t. stored are the parts on the storage; the parts command gets them in its
    /// environment.
    ///
    /// The upload container is in charge: it gets both commands and has the other container run them. It also keeps to
    /// the backup timeout. The pod has no deadline, since nobody knows how many parts there are.
    pub fn parts(
        &self,
        source: &Pod,
        t: &Target,
        stored: &[StoredPart],
        secret: &str,
    ) -> Result<Pod> {
        let script = |text: &str, from: &Ref, dir: &str| match from.is_none() {
            true => Script {
                text: text.into(),
                file: String::new(),
            },
            false => Script {
                text: String::new(),
                file: format!("{dir}/{SCRIPT_FILE}"),
            },
        };
        let job = PartsJob {
            dir: t.file_folder.clone(),
            suffix: t.suffix(),
            codec: t.codec(),
            level: t.compression_level,
            timeout: self.backup_timeout,
            parts_command: script(&t.parts_command, &t.parts_command_from, PARTS_SCRIPT_DIR),
            command: script(&t.command, &t.command_from, SCRIPT_DIR),
            stored: stored.to_vec(),
        };
        let prepare = format!("mkfifo -m 666 {DIR}/{NEXT_PIPE}");
        let (metadata, mut spec) = self.base(
            source,
            t,
            secret,
            parts_env(stored),
            &prepare,
            &parts_args(&self.storage, &job),
        )?;
        spec.containers[DUMP].command = Some(literal(&["sh", "-c", &parts_loop(DIR)]));
        if !t.parts_command_from.is_none() {
            mount_script(
                &mut spec,
                UPLOAD,
                &t.parts_command_from,
                PARTS_SCRIPT_VOLUME,
                PARTS_SCRIPT_DIR,
            );
        }
        if !t.command_from.is_none() {
            mount_script(
                &mut spec,
                UPLOAD,
                &t.command_from,
                SCRIPT_VOLUME,
                SCRIPT_DIR,
            );
        }
        Ok(Pod {
            metadata,
            spec: Some(spec),
            status: None,
        })
    }

    /// A helper pod for t with the upload container, which runs args, as the second one. The first one still needs a
    /// command; env is added to its environment. prepare runs before both.
    fn base(
        &self,
        source: &Pod,
        t: &Target,
        secret: &str,
        env: Vec<EnvVar>,
        prepare: &str,
        args: &[String],
    ) -> Result<(ObjectMeta, PodSpec)> {
        let Pod { metadata, spec, .. } =
            build_helper_pod(source, &t.container, &t.external_image, env)?;
        let mut spec = spec.unwrap_or_default();
        spec.volumes.get_or_insert_default().push(Volume {
            name: PIPE_VOLUME.into(),
            empty_dir: Some(EmptyDirVolumeSource::default()),
            ..Default::default()
        });
        let pipe_mount = VolumeMount {
            name: PIPE_VOLUME.into(),
            mount_path: DIR.into(),
            ..Default::default()
        };
        spec.containers[DUMP]
            .volume_mounts
            .get_or_insert_default()
            .push(pipe_mount.clone());

        let own_container = |name: &str| Container {
            name: name.into(),
            image: Some(self.image.clone()),
            volume_mounts: Some(vec![pipe_mount.clone()]),
            security_context: Some(SecurityContext {
                run_as_user: Some(SIDECAR_USER),
                run_as_non_root: Some(true),
                allow_privilege_escalation: Some(false),
                read_only_root_filesystem: Some(true),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".into()]),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let credentials = || EnvFromSource {
            secret_ref: Some(SecretEnvSource {
                name: secret.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        spec.containers.push(Container {
            command: Some(vec!["/oap-backup".into()]),
            args: Some(literal(args)),
            env_from: (!secret.is_empty()).then(|| vec![credentials()]),
            ..own_container(UPLOAD_CONTAINER)
        });
        spec.init_containers = Some(vec![Container {
            command: Some(vec!["sh".into(), "-c".into(), prepare.into()]),
            ..own_container(PREPARE_CONTAINER)
        }]);
        spec.termination_grace_period_seconds = Some(SIDECAR_GRACE);
        Ok((metadata, spec))
    }
}

/// Describes the stored parts to the parts command: `PART_COUNT`, and `PART<X>_ID` / `PART<X>_MT` for X in
/// [0, PART_COUNT).
fn parts_env(stored: &[StoredPart]) -> Vec<EnvVar> {
    let var = |name: String, value: &str| EnvVar {
        name,
        value: Some(value.into()),
        ..Default::default()
    };
    let mut env = vec![var("PART_COUNT".into(), &stored.len().to_string())];
    for (i, part) in stored.iter().enumerate() {
        env.push(var(format!("PART{i}_ID"), &part.id));
        env.push(var(format!("PART{i}_MT"), &part.mt));
    }
    env
}

/// Protects args from Kubernetes, which expands `$(VAR)` in a container's command and turns `$$` into `$`.
fn literal<S: AsRef<str>>(args: &[S]) -> Vec<String> {
    args.iter()
        .map(|arg| arg.as_ref().replace('$', "$$"))
        .collect()
}

/// Mounts the script that from points at into a container, as volume name below dir, and returns its path.
fn mount_script(spec: &mut PodSpec, container: usize, from: &Ref, name: &str, dir: &str) -> String {
    let items = Some(vec![KeyToPath {
        key: from.field.clone(),
        path: SCRIPT_FILE.into(),
        ..Default::default()
    }]);
    let mut volume = Volume {
        name: name.into(),
        ..Default::default()
    };
    if from.kind == REF_SECRET {
        volume.secret = Some(SecretVolumeSource {
            secret_name: Some(from.name.clone()),
            items,
            ..Default::default()
        });
    } else {
        volume.config_map = Some(ConfigMapVolumeSource {
            name: from.name.clone(),
            items,
            ..Default::default()
        });
    }
    spec.volumes.get_or_insert_default().push(volume);
    spec.containers[container]
        .volume_mounts
        .get_or_insert_default()
        .push(VolumeMount {
            name: name.into(),
            mount_path: dir.into(),
            read_only: Some(true),
            ..Default::default()
        });
    format!("{dir}/{SCRIPT_FILE}")
}

/// Runs backups: each in a helper pod with a second container that uploads the output of the backup command. The dump
/// does not pass through the Kubernetes API or this process.
#[derive(Clone)]
pub struct Sidecars {
    pub helpers: Helpers,
    pub pods: BackupPods,
}

#[async_trait]
impl SidecarRunner for Sidecars {
    async fn run(
        &self,
        ctx: &Ctx,
        t: &Target,
        name: &str,
        log: &Logger,
        uploaded: &(dyn Fn(i64) + Send + Sync),
    ) -> Result<Stored> {
        let build = |source: &Pod, secret: &str| self.pods.single(source, t, name, secret);
        let handle = |event: Event| {
            if let Some(n) = event.uploaded_bytes {
                uploaded(n);
            }
        };
        let ended = self.run_pod(ctx, t, log, &build, &handle).await?;
        let (result, error) = ended.result(|r: &UploadResult| &r.error);
        error.map_or(
            Ok(Stored {
                location: result.location,
                size: result.size_bytes,
            }),
            Err,
        )
    }

    async fn run_parts(
        &self,
        ctx: &Ctx,
        t: &Target,
        stored: &[StoredPart],
        log: &Logger,
        handle: &(dyn Fn(Event) + Send + Sync),
    ) -> (PartsResult, Option<Error>) {
        let build = |source: &Pod, secret: &str| self.pods.parts(source, t, stored, secret);
        match self.run_pod(ctx, t, log, &build, handle).await {
            Ok(ended) => ended.result(|r: &PartsResult| &r.error),
            Err(e) => (PartsResult::default(), Some(e)),
        }
    }
}

/// Builds the pod for a source pod and the name of the Secret with the storage credentials.
type Build<'a> = &'a (dyn Fn(&Pod, &str) -> Result<Pod> + Send + Sync);

impl Sidecars {
    /// Creates the pod that build returns for t's source pod, and waits until its upload container has ended. The pod,
    /// and with it the Secret, is always deleted; if an upload is still running then, it removes what it has sent.
    async fn run_pod(
        &self,
        ctx: &Ctx,
        t: &Target,
        log: &Logger,
        build: Build<'_>,
        handle: &(dyn Fn(Event) + Send + Sync),
    ) -> Result<EndedPod> {
        let pods = self.helpers.pods(&t.namespace);
        let source = request(ctx, pods.get(&t.pod))
            .await
            .map_err(|e| e.error.context("reading source pod"))?;
        let credentials = self.pods.storage.secrets();
        let mut secret = String::new();
        if !credentials.is_empty() {
            // A name of its own for every attempt: the Secret of the previous one may not have been garbage collected
            // yet.
            let mut name = helper_pod_name(&t.pod);
            name.truncate(240);
            let random: String = (0..8).map(|_| fastrand::lowercase()).collect();
            secret = format!("{}-{random}", name.trim_end_matches(['-', '.']));
        }
        let manifest = build(&source, &secret)?;
        let name = manifest.name_any();
        let removed = self.helpers.delete_and_wait(ctx, &t.namespace, &name).await;
        removed.map_err(|e| e.context(format!("removing stale helper pod {name}")))?;
        let created = request(ctx, pods.create(&PostParams::default(), &manifest)).await;
        let pod = created.map_err(|e| e.error.context(format!("creating sidecar pod {name}")))?;
        info!(log, "created sidecar pod", "helper_pod" => &name, "image" => &t.external_image);

        let ended = self
            .follow_pod(ctx, &pod, &secret, credentials, log, handle)
            .await;

        // Also after a timeout or shutdown.
        let cleanup = Ctx::background().with_timeout(Duration::from_secs(30));
        match self.helpers.delete_pod(&cleanup, &pod).await {
            Ok(()) => info!(log, "deleted sidecar pod", "helper_pod" => &name),
            Err(e) => {
                error!(log, "deleting sidecar pod failed", "helper_pod" => &name, "error" => e)
            }
        }
        ended
    }

    async fn follow_pod(
        &self,
        ctx: &Ctx,
        pod: &Pod,
        secret: &str,
        credentials: BTreeMap<String, String>,
        log: &Logger,
        handle: &(dyn Fn(Event) + Send + Sync),
    ) -> Result<EndedPod> {
        if !secret.is_empty() {
            // After the pod, which then owns it: Kubernetes deletes the Secret with the pod, so oap-backup needs no
            // permission to read or delete Secrets. The upload container starts once the Secret exists.
            self.create_secret(ctx, pod, secret, credentials).await?;
        }
        self.helpers.wait_started(ctx, pod).await?;

        let name = pod.name_any();
        let stderr =
            |line: &str| info!(log, "backup command stderr", "pod" => &name, "line" => line);
        let events = |line: &str| match serde_json::from_str::<Event>(line) {
            Ok(event) if event.uploaded_bytes.is_some() || !event.event.is_empty() => handle(event),
            _ => info!(log, "upload container log", "pod" => &name, "line" => line),
        };
        let mut logs = std::pin::pin!(future::join(
            self.follow(ctx, pod, HELPER_CONTAINER, log, &stderr),
            self.follow(ctx, pod, UPLOAD_CONTAINER, log, &events),
        ));
        let mut uploaded = std::pin::pin!(self.wait_uploaded(ctx, pod));
        tokio::select! {
            ended = &mut uploaded => {
                // The containers have ended, so their logs end too.
                let _ = ctx.run(tokio::time::timeout(Duration::from_secs(5), logs)).await;
                ended
            }
            _ = &mut logs => uploaded.await,
        }
    }

    /// Creates the Secret name with data, owned by pod.
    async fn create_secret(
        &self,
        ctx: &Ctx,
        pod: &Pod,
        name: &str,
        data: BTreeMap<String, String>,
    ) -> Result<()> {
        let namespace = pod.namespace().unwrap_or_default();
        let secret = Secret {
            metadata: ObjectMeta {
                name: Some(name.into()),
                namespace: Some(namespace.clone()),
                labels: Some(BTreeMap::from([(
                    MANAGED_BY_LABEL.into(),
                    MANAGED_BY_VALUE.into(),
                )])),
                owner_references: Some(vec![OwnerReference {
                    api_version: "v1".into(),
                    kind: "Pod".into(),
                    name: pod.name_any(),
                    uid: pod.uid().unwrap_or_default(),
                    ..Default::default()
                }]),
                ..Default::default()
            },
            type_: Some("Opaque".into()),
            string_data: Some(data),
            ..Default::default()
        };
        let secrets: Api<Secret> = Api::namespaced(self.helpers.client.clone(), &namespace);
        match request(ctx, secrets.create(&PostParams::default(), &secret)).await {
            Ok(_) => Ok(()),
            Err(e) if e.forbidden => Err(e.error.context(
                "oap-backup is not allowed to create the Secret with the storage credentials (its role needs \
                 \"create\" on secrets)",
            )),
            Err(e) => Err(e.error.context("creating the Secret with the storage credentials")),
        }
    }

    /// Waits until the upload container has ended.
    async fn wait_uploaded(&self, ctx: &Ctx, pod: &Pod) -> Result<EndedPod> {
        let mut ended = None;
        let mut dump_failed = None;
        let watched = self.helpers.watch_pod(ctx, pod, |p| {
            let dump = terminated(&p, HELPER_CONTAINER);
            if let Some(upload) = terminated(&p, UPLOAD_CONTAINER) {
                ended = Some(EndedPod {
                    upload: upload.clone(),
                    dump: dump.cloned(),
                });
                return Ok(true);
            }
            if let Some(dump) = dump.filter(|d| d.exit_code != 0)
                && dump_failed.get_or_insert_with(Instant::now).elapsed() > DUMP_FAILED_GRACE
            {
                bail!("container {HELPER_CONTAINER}: {}", terminated_text(dump));
            }
            let name = p.name_any();
            if phase(&p) == "Failed" {
                // E.g. evicted: the containers may have no status at all.
                let status = p.status.unwrap_or_default();
                let reason = reason_text(
                    &status.reason.unwrap_or_default(),
                    &status.message.unwrap_or_default(),
                );
                bail!("sidecar pod {name} failed: {reason}");
            }
            if p.metadata.deletion_timestamp.is_some() {
                // E.g. its node is gone: the containers will never report that they have ended.
                bail!("sidecar pod {name} is being deleted");
            }
            Ok(false)
        });
        match watched.await {
            Ok(()) => ended.ok_or_else(|| Error::new("the upload container has not ended")),
            Err(e) if ctx.err().is_some() => Err(e.context(format!(
                "the backup in sidecar pod {} did not finish",
                pod.name_any()
            ))),
            Err(e) => Err(e),
        }
    }

    /// Passes the log lines of a container to handle until the log ends. The log is informational: a backup does not
    /// fail without it.
    async fn follow(
        &self,
        ctx: &Ctx,
        pod: &Pod,
        container: &str,
        log: &Logger,
        handle: &(dyn Fn(&str) + Send + Sync),
    ) {
        let pods = self.helpers.pods(&pod.namespace().unwrap_or_default());
        let params = LogParams {
            container: Some(container.into()),
            follow: true,
            ..Default::default()
        };
        let name = pod.name_any();
        let read = async {
            match pods.log_stream(&name, &params).await {
                Ok(stream) => {
                    if let Err(e) = read_lines(stream, handle).await {
                        warn!(log, "reading the log of the sidecar pod failed",
                            "container" => container, "error" => Error::chain(&e));
                    }
                }
                Err(e) => {
                    let error = super::RequestError::from(e).error;
                    warn!(log, "cannot read the log of the sidecar pod (the role needs \"get\" on pods/log)",
                        "container" => container, "error" => error);
                }
            }
        };
        let _ = ctx.run(read).await;
    }
}

/// How long the upload container may take to notice and report that the backup command's container has failed.
const DUMP_FAILED_GRACE: Duration = Duration::from_secs(60);

/// A pod whose upload container has ended.
struct EndedPod {
    upload: ContainerStateTerminated,
    /// The state of the other container, None if it is still running.
    dump: Option<ContainerStateTerminated>,
}

impl EndedPod {
    /// Reads the termination message of the upload container. text returns the error text in it, which is returned as an
    /// error.
    fn result<T: DeserializeOwned + Default>(
        self,
        text: impl Fn(&T) -> &String,
    ) -> (T, Option<Error>) {
        let message = self.upload.message.as_deref().unwrap_or_default();
        let (result, mut error) = match serde_json::from_str::<T>(message) {
            Err(_) => {
                let why = terminated_text(&self.upload);
                let error = Error::new(format!(
                    "container {UPLOAD_CONTAINER} ended without a result: {why}"
                ));
                (T::default(), Some(error))
            }
            Ok(result) if !text(&result).is_empty() => {
                let error = Error::new(text(&result).clone());
                (result, Some(error))
            }
            Ok(result) if self.upload.exit_code != 0 => {
                let error = Error::new(format!(
                    "container {UPLOAD_CONTAINER}: {}",
                    terminated_text(&self.upload)
                ));
                (result, Some(error))
            }
            Ok(result) => (result, None),
        };
        // E.g. OOMKilled: the upload container cannot know.
        if let Some(dump) = self
            .dump
            .filter(|d| d.exit_code != 0 && d.reason.as_deref() != Some("Error"))
        {
            error = error.map(|e| {
                let text = format!(
                    "{e}; container {HELPER_CONTAINER}: {}",
                    terminated_text(&dump)
                );
                e.with_text(text)
            });
        }
        (result, error)
    }
}

fn terminated<'a>(pod: &'a Pod, container: &str) -> Option<&'a ContainerStateTerminated> {
    let statuses = pod.status.as_ref()?.container_statuses.as_ref()?;
    statuses
        .iter()
        .find(|s| s.name == container)?
        .state
        .as_ref()?
        .terminated
        .as_ref()
}

/// Where longer lines of a container's log are split.
const MAX_LOG_LINE: usize = 16 << 10;

async fn read_lines(
    stream: impl AsyncBufRead,
    handle: &(dyn Fn(&str) + Send + Sync),
) -> std::io::Result<()> {
    let mut stream = std::pin::pin!(stream);
    let mut line = Vec::new();
    let finish = |line: &mut Vec<u8>| {
        let text = String::from_utf8_lossy(line);
        let text = text.trim_end_matches('\r');
        if !text.is_empty() {
            handle(text);
        }
        line.clear();
    };
    loop {
        let data = match stream.fill_buf().await {
            Ok(data) if !data.is_empty() => data,
            end => {
                finish(&mut line);
                return end.map(|_| ());
            }
        };
        let data = &data[..data.len().min(MAX_LOG_LINE - line.len())];
        let end = data.iter().position(|b| *b == b'\n');
        let len = end.unwrap_or(data.len());
        line.extend_from_slice(&data[..len]);
        stream.as_mut().consume(len + usize::from(end.is_some()));
        if end.is_some() || line.len() == MAX_LOG_LINE {
            finish(&mut line);
        }
    }
}
