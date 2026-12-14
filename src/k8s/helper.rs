use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use jiff::Timestamp;
use k8s_openapi::api::core::v1::{
    Container, ContainerStateTerminated, EnvVar, Event, PersistentVolumeClaimVolumeSource, Pod,
    PodSpec, Volume,
};
use kube::api::{Api, DeleteParams, ListParams, ObjectMeta};
use kube::{Client, ResourceExt};

use super::{UPLOAD_CONTAINER, request};
use crate::bail;
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::textfmt::{duration, quote};

pub const MANAGED_BY_LABEL: &str = "app.kubernetes.io/managed-by";
pub const MANAGED_BY_VALUE: &str = "oap-backup";
const SOURCE_POD_ANNOTATION: &str = "oap/backup-source-pod";
/// The container that runs the backup command.
pub const HELPER_CONTAINER: &str = "backup-helper";
const HELPER_NAME_SUFFIX: &str = "-backup-helper";
pub const SA_TOKEN_MOUNT_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// The name of the helper pod for a source pod.
pub fn helper_pod_name(pod: &str) -> String {
    let mut name = format!("{pod}{HELPER_NAME_SUFFIX}");
    name.truncate(253);
    name
}

/// The value if there is something in it: Kubernetes does not distinguish an empty list from none.
pub(super) fn non_empty<T>(v: Vec<T>) -> Option<Vec<T>> {
    (!v.is_empty()).then_some(v)
}

/// Builds a pod with one container, [`HELPER_CONTAINER`], that has image and the same volumes and volume mounts as the
/// container of source, so a backup command can read the source's data with tools the source image does not ship. The
/// caller sets the container's command.
///
/// The helper is pinned to the source pod's node (and tolerates its taints), so ReadWriteOnce / local
/// PersistentVolumes and hostPath volumes resolve to the same data. Generic ephemeral volumes are rewritten to
/// reference the source pod's existing PVC instead of provisioning a new one. The service account token is neither
/// mounted nor copied.
///
/// The helper container also gets the source container's env and envFrom, so the backup command sees the same
/// configuration and credentials (see [`helper_env`]), followed by env, which therefore wins on a name clash.
pub fn build_helper_pod(
    source: &Pod,
    container: &str,
    image: &str,
    env: Vec<EnvVar>,
) -> Result<Pod> {
    let (namespace, pod_name) = (source.namespace().unwrap_or_default(), source.name_any());
    let no_spec = PodSpec::default();
    let spec = source.spec.as_ref().unwrap_or(&no_spec);
    let Some(from) = spec.containers.iter().find(|c| c.name == container) else {
        bail!(
            "container {} not found in pod {namespace}/{pod_name}",
            quote(container)
        );
    };

    let is_token = |path: &str| {
        path.strip_prefix(SA_TOKEN_MOUNT_PATH)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    let mounts: Vec<_> = from
        .volume_mounts
        .iter()
        .flatten()
        .filter(|m| !is_token(&m.mount_path))
        .cloned()
        .collect();
    let used: HashSet<&str> = mounts.iter().map(|m| m.name.as_str()).collect();
    let volumes = spec
        .volumes
        .iter()
        .flatten()
        .filter(|v| used.contains(v.name.as_str()));
    let volumes = volumes.map(|v| match v.ephemeral {
        Some(_) => Volume {
            name: v.name.clone(),
            persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
                claim_name: format!("{pod_name}-{}", v.name),
                ..Default::default()
            }),
            ..Default::default()
        },
        None => v.clone(),
    });
    let volumes = non_empty(volumes.collect());

    Ok(Pod {
        metadata: ObjectMeta {
            name: Some(helper_pod_name(&pod_name)),
            namespace: Some(namespace),
            labels: Some(BTreeMap::from([(
                MANAGED_BY_LABEL.into(),
                MANAGED_BY_VALUE.into(),
            )])),
            annotations: Some(BTreeMap::from([(SOURCE_POD_ANNOTATION.into(), pod_name)])),
            ..Default::default()
        },
        spec: Some(PodSpec {
            containers: vec![Container {
                name: HELPER_CONTAINER.into(),
                image: Some(image.into()),
                env: non_empty(helper_env(from).chain(env).collect()),
                env_from: from.env_from.clone(),
                volume_mounts: non_empty(mounts),
                ..Default::default()
            }],
            volumes,
            restart_policy: Some("Never".into()),
            node_name: spec.node_name.clone(),
            tolerations: spec.tolerations.clone(),
            image_pull_secrets: spec.image_pull_secrets.clone(),
            automount_service_account_token: Some(false),
            security_context: spec.security_context.clone(),
            ..Default::default()
        }),
        status: None,
    })
}

/// Copies the source container's env for the helper container. Values taken from the pod (fieldRef) resolve against the
/// helper pod, so e.g. metadata.name yields the helper's name. A resourceFieldRef names a container: one that points at
/// the source container is redirected to the helper container (which has no resources set, so node allocatable
/// applies), and one that points at another container is dropped, because that container does not exist in the helper
/// pod.
fn helper_env(source: &Container) -> impl Iterator<Item = EnvVar> {
    source.env.iter().flatten().cloned().filter_map(|mut env| {
        let resource = env
            .value_from
            .as_mut()
            .and_then(|v| v.resource_field_ref.as_mut());
        if let Some(container) = resource
            .and_then(|r| r.container_name.as_mut())
            .filter(|name| !name.is_empty())
        {
            if *container != source.name {
                return None;
            }
            *container = HELPER_CONTAINER.into();
        }
        Some(env)
    })
}

/// Watches and deletes helper pods.
#[derive(Clone)]
pub struct Helpers {
    pub client: Client,
    /// How long a pod may take to start, or to disappear.
    pub timeout: Duration,
    pub poll: Duration,
}

/// The joined reason and message of something in Kubernetes.
pub(super) fn reason_text(reason: &str, message: &str) -> String {
    match (reason.trim(), message.trim()) {
        (reason, "") => reason.into(),
        ("", message) => message.into(),
        (reason, message) => format!("{reason}: {message}"),
    }
}

fn text(s: &Option<String>) -> &str {
    s.as_deref().unwrap_or_default()
}

pub(super) fn terminated_text(t: &ContainerStateTerminated) -> String {
    reason_text(
        &format!("{} (exit code {})", text(&t.reason), t.exit_code),
        text(&t.message),
    )
}

/// The phase of a pod, e.g. `Pending`.
pub(super) fn phase(pod: &Pod) -> &str {
    pod.status.as_ref().map_or("", |s| text(&s.phase))
}

fn event_time(event: &Event) -> Timestamp {
    let time = event.last_timestamp.as_ref().map(|t| t.0);
    time.or_else(|| event.event_time.as_ref().map(|t| t.0))
        .or_else(|| event.first_timestamp.as_ref().map(|t| t.0))
        .or_else(|| event.metadata.creation_timestamp.as_ref().map(|t| t.0))
        .unwrap_or(Timestamp::MIN)
}

impl Helpers {
    pub(super) fn pods(&self, namespace: &str) -> Api<Pod> {
        Api::namespaced(self.client.clone(), namespace)
    }

    /// Explains, best effort, why helper pod name (last seen as pod) is not running: an unsatisfied PodScheduled
    /// condition, the container's waiting or terminated state, and the newest Warning event of the pod (e.g.
    /// FailedMount for a ConfigMap volume that no longer exists). Failing to list events (e.g. no RBAC for it) only
    /// leaves that part out.
    pub(super) async fn not_running_reason(
        &self,
        ctx: &Ctx,
        namespace: &str,
        name: &str,
        pod: Option<&Pod>,
    ) -> String {
        let mut reasons = Vec::new();
        if let Some(status) = pod.and_then(|p| p.status.as_ref()) {
            for c in status.conditions.iter().flatten() {
                if c.type_ == "PodScheduled" && c.status == "False" {
                    reasons.push(reason_text(text(&c.reason), text(&c.message)));
                }
            }
            let init = status
                .init_container_statuses
                .as_deref()
                .unwrap_or_default();
            for c in init
                .iter()
                .chain(status.container_statuses.iter().flatten())
            {
                let Some(state) = &c.state else {
                    continue;
                };
                if let Some(waiting) = &state.waiting {
                    reasons.push(reason_text(text(&waiting.reason), text(&waiting.message)));
                } else if let Some(t) = &state.terminated
                    // An init container that has finished is no reason.
                    && (t.exit_code != 0 || init.is_empty())
                {
                    reasons.push(terminated_text(t));
                }
            }
        }
        let uid = pod
            .and_then(|p| p.metadata.uid.as_deref())
            .unwrap_or_default();
        if let Some(event) = self.last_warning(ctx, namespace, name, uid).await {
            reasons.push(reason_text(text(&event.reason), text(&event.message)));
        }
        reasons.retain(|r| !r.is_empty());
        reasons.join("; ")
    }

    /// The newest Warning event of helper pod name. If uid is known, events of earlier helpers with the same name
    /// (previous attempts) are skipped.
    async fn last_warning(
        &self,
        ctx: &Ctx,
        namespace: &str,
        name: &str,
        uid: &str,
    ) -> Option<Event> {
        let events: Api<Event> = Api::namespaced(self.client.clone(), namespace);
        let params = ListParams::default().fields(&format!(
            "involvedObject.kind=Pod,involvedObject.name={name}"
        ));
        let list = request(ctx, events.list(&params)).await.ok()?;
        let of_pod = |event: &Event| {
            let object = &event.involved_object;
            let event_uid = text(&object.uid);
            text(&event.type_) == "Warning"
                && text(&object.kind) == "Pod"
                && text(&object.name) == name
                && (uid.is_empty() || event_uid.is_empty() || event_uid == uid)
        };
        list.items.into_iter().filter(of_pod).max_by_key(event_time)
    }

    /// Deletes a helper pod immediately; a missing pod is not an error.
    pub async fn delete(&self, ctx: &Ctx, namespace: &str, name: &str) -> Result<()> {
        self.delete_with(
            ctx,
            namespace,
            name,
            &DeleteParams::default().grace_period(0),
        )
        .await
    }

    async fn delete_with(
        &self,
        ctx: &Ctx,
        namespace: &str,
        name: &str,
        params: &DeleteParams,
    ) -> Result<()> {
        match request(ctx, self.pods(namespace).delete(name, params)).await {
            Err(e) if !e.not_found => Err(e.into()),
            _ => Ok(()),
        }
    }

    /// Deletes pod: one with an upload within its termination grace period, so that an upload that is still running can
    /// clean up after itself, and one without (made by an older version) immediately.
    pub(super) async fn delete_pod(&self, ctx: &Ctx, pod: &Pod) -> Result<()> {
        let (namespace, name) = (pod.namespace().unwrap_or_default(), pod.name_any());
        if pod
            .spec
            .iter()
            .flat_map(|s| &s.containers)
            .any(|c| c.name == UPLOAD_CONTAINER)
        {
            return self
                .delete_with(ctx, &namespace, &name, &DeleteParams::default())
                .await;
        }
        self.delete(ctx, &namespace, &name).await
    }

    pub(super) async fn delete_and_wait(
        &self,
        ctx: &Ctx,
        namespace: &str,
        name: &str,
    ) -> Result<()> {
        self.delete(ctx, namespace, name).await?;
        let ctx = ctx.with_timeout(self.timeout);
        loop {
            match request(&ctx, self.pods(namespace).get(name)).await {
                Err(e) if e.not_found => return Ok(()),
                Err(e) => return Err(e.into()),
                Ok(_) => ctx.sleep(self.poll).await?,
            }
        }
    }

    /// Deletes every helper pod (in namespace, or all namespaces when empty) left behind by a previous oap-backup
    /// process, e.g. after a crash. Returns the deleted pods as `<namespace>/<name>`; they are also valid with an
    /// error.
    pub async fn cleanup_orphans(&self, ctx: &Ctx, namespace: &str) -> (Vec<String>, Result<()>) {
        let pods: Api<Pod> = match namespace {
            "" => Api::all(self.client.clone()),
            _ => self.pods(namespace),
        };
        let params =
            ListParams::default().labels(&format!("{MANAGED_BY_LABEL}={MANAGED_BY_VALUE}"));
        let mut deleted = Vec::new();
        let list = match request(ctx, pods.list(&params)).await {
            Ok(list) => list,
            Err(e) => return (deleted, Err(e.into())),
        };
        for pod in list.items {
            let name = format!("{}/{}", pod.namespace().unwrap_or_default(), pod.name_any());
            if let Err(e) = self.delete_pod(ctx, &pod).await {
                return (
                    deleted,
                    Err(e.context(format!("deleting helper pod {name}"))),
                );
            }
            deleted.push(name);
        }
        (deleted, Ok(()))
    }

    /// Waits until every container of pod has started (and possibly already ended), at most the timeout. The error says
    /// why one did not.
    pub(super) async fn wait_started(&self, ctx: &Ctx, pod: &Pod) -> Result<()> {
        let mut last = None;
        let ctx = ctx.with_timeout(self.timeout);
        let started = self.watch_pod(&ctx, pod, |p| {
            let statuses = p
                .status
                .as_ref()
                .and_then(|s| s.container_statuses.as_deref())
                .unwrap_or_default();
            let started = |s: &k8s_openapi::api::core::v1::ContainerStatus| {
                s.state
                    .as_ref()
                    .is_some_and(|s| s.running.is_some() || s.terminated.is_some())
            };
            let all = p.spec.as_ref().map_or(0, |s| s.containers.len());
            let done = statuses.len() >= all && statuses.iter().all(started);
            let failed = !done && phase(&p) == "Failed";
            last = Some(p);
            match failed {
                true => Err(Error::new("the pod failed")),
                false => Ok(done),
            }
        });
        let Err(error) = started.await else {
            return Ok(());
        };
        let name = pod.name_any();
        let mut detail = format!("last phase={}", quote(last.as_ref().map_or("", phase)));
        // Also after a shutdown has begun.
        let why = Ctx::background().with_timeout(Duration::from_secs(30));
        let reason = self
            .not_running_reason(
                &why,
                &pod.namespace().unwrap_or_default(),
                &name,
                last.as_ref(),
            )
            .await;
        if !reason.is_empty() {
            detail = format!("{detail}; {reason}");
        }
        Err(error.context(format!(
            "sidecar pod {name} did not start within {} ({detail})",
            duration(self.timeout)
        )))
    }

    /// Polls pod until done returns true or an error, ctx ends, or the pod is gone. Failing to read the pod for a short
    /// time is tolerated.
    pub(super) async fn watch_pod(
        &self,
        ctx: &Ctx,
        pod: &Pod,
        mut done: impl FnMut(Pod) -> Result<bool>,
    ) -> Result<()> {
        const MAX_FAILURES: u32 = 30;
        let (pods, name) = (
            self.pods(&pod.namespace().unwrap_or_default()),
            pod.name_any(),
        );
        let mut failures = 0;
        loop {
            match request(ctx, pods.get(&name)).await {
                Ok(p) if p.metadata.uid != pod.metadata.uid => bail!("pod {name} was deleted"),
                Ok(p) => {
                    failures = 0;
                    if done(p)? {
                        return Ok(());
                    }
                }
                Err(e) if e.not_found => bail!("pod {name} was deleted"),
                Err(e) => {
                    failures += 1;
                    if failures >= MAX_FAILURES && ctx.err().is_none() {
                        return Err(e.error.context(format!("reading pod {name}")));
                    }
                }
            }
            ctx.sleep(self.poll).await?;
        }
    }
}
