//! The HTTP API of the service: metrics, health, the scheduled targets and manual runs. The CLI ([`crate::cli`]) is its
//! client.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};

use crate::annotations::Target;
use crate::backup::{Runner, StoredFolder};
use crate::ctx::Ctx;
use crate::error::Result;
use crate::log::Logger;
use crate::metrics::Metrics;
use crate::runlog::{Line, Recorder};
use crate::scheduler::{InvalidTarget, Manager, TargetStatus};
use crate::textfmt::{json_pretty, quote};
use crate::{info, warn};

/// The response of `GET /targets`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetList {
    /// The scheduled pods, sorted by key.
    pub targets: Vec<TargetStatus>,
    /// The opted-in pods skipped because of their annotations.
    pub invalid: Vec<InvalidTarget>,
}

/// The response of `GET /targets/{namespace}/{pod}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetDetail {
    #[serde(flatten)]
    pub status: TargetStatus,
    pub storage: StorageContent,
}

/// What the backup storage holds for one target.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageContent {
    /// Describes the storage root.
    pub location: String,
    /// The target's folder, or one entry per part folder.
    pub folders: Vec<StoredFolder>,
    /// Is set when the storage could not be read; `folders` is then empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

/// The response of `POST /run`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunResponse {
    pub started: Vec<String>,
    /// For every started target, the log cursor from just before its backup was triggered: `GET .../log?after=<cursor>`
    /// returns the log of this run from its first line.
    #[serde(default)]
    pub log_after: BTreeMap<String, u64>,
}

/// The response of `GET /targets/{namespace}/{pod}/log`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogResponse {
    /// The recorded lines after the requested cursor, oldest first.
    pub lines: Vec<Line>,
    /// The cursor to pass as `after` to get only newer lines.
    pub next: u64,
}

/// The body of every response that is not a success.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub error: String,
}

/// Reads a target's files from the storage.
#[async_trait]
pub trait Inspector: Send + Sync {
    async fn inspect(&self, ctx: &Ctx, t: &Target) -> Result<Vec<StoredFolder>>;
}

#[async_trait]
impl Inspector for Runner {
    async fn inspect(&self, ctx: &Ctx, t: &Target) -> Result<Vec<StoredFolder>> {
        Runner::inspect(self, ctx, t).await
    }
}

/// What the API serves.
pub struct Api {
    pub metrics: Arc<Metrics>,
    pub scheduler: Arc<Manager>,
    pub inspector: Arc<dyn Inspector>,
    pub logs: Arc<Recorder>,
    /// Describes the storage root, for display.
    pub storage_location: String,
    /// Bounds reading the storage, or listing the pods again, for one request.
    pub inspect_timeout: Duration,
    pub logger: Logger,
}

impl Api {
    /// The API's routes.
    pub fn router(self) -> Router {
        Router::new()
            .route("/metrics", get(metrics))
            .route("/healthz", get(|| async { "ok\n" }))
            .route("/targets", get(list_targets))
            .route("/targets/{namespace}/{pod}", get(describe_target))
            .route("/targets/{namespace}/{pod}/log", get(target_log))
            .route("/run", post(run))
            .route("/refresh", post(refresh))
            .with_state(Arc::new(self))
    }
}

type Params = Query<HashMap<String, String>>;

async fn metrics(State(api): State<Arc<Api>>) -> impl IntoResponse {
    (
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        api.metrics.text(),
    )
}

async fn list_targets(State(api): State<Arc<Api>>) -> Response {
    let list = TargetList {
        targets: api.scheduler.targets(),
        invalid: api.scheduler.invalid(),
    };
    respond(StatusCode::OK, &list)
}

/// Lists the pods now instead of waiting for the next periodic reconcile, and returns the resulting targets.
async fn refresh(State(api): State<Arc<Api>>) -> Response {
    let ctx = Ctx::background().with_timeout(api.inspect_timeout);
    if let Err(e) = api.scheduler.reconcile(&ctx).await {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("pods were not rescanned: {e}"),
        );
    }
    info!(api.logger, "manual refresh requested");
    list_targets(State(api)).await
}

async fn describe_target(
    State(api): State<Arc<Api>>,
    Path((namespace, pod)): Path<(String, String)>,
) -> Response {
    let key = format!("{namespace}/{pod}");
    let Some(status) = api.scheduler.target(&key) else {
        return unknown_target(&key);
    };
    let mut storage = StorageContent {
        location: api.storage_location.clone(),
        ..Default::default()
    };
    let ctx = Ctx::background().with_timeout(api.inspect_timeout);
    match api.inspector.inspect(&ctx, &status.target).await {
        Ok(folders) => storage.folders = folders,
        Err(e) => {
            // The rest of the description is still worth returning.
            warn!(api.logger, "reading backup storage failed", "target" => key, "error" => &e);
            storage.error = e.to_string();
        }
    }
    respond(StatusCode::OK, &TargetDetail { status, storage })
}

/// Returns the recent log lines of one target, recorded since oap-backup started: its backup runs, schedule changes and
/// prunes.
async fn target_log(
    State(api): State<Arc<Api>>,
    Path((namespace, pod)): Path<(String, String)>,
    Query(params): Params,
) -> Response {
    let key = format!("{namespace}/{pod}");
    if api.scheduler.target(&key).is_none() {
        return unknown_target(&key);
    }
    let after = match params.get("after").map_or("", String::as_str) {
        "" => 0,
        raw => match raw.parse::<u64>() {
            Ok(after) => after,
            Err(_) => {
                let error = format!("after={}: must be a non-negative integer", quote(raw));
                return fail(StatusCode::BAD_REQUEST, error);
            }
        },
    };
    let (lines, next) = api.logs.lines(&key, after);
    respond(StatusCode::OK, &LogResponse { lines, next })
}

async fn run(State(api): State<Arc<Api>>, Query(params): Params) -> Response {
    let target = params.get("target").map_or("", String::as_str);
    // The cursors are taken before the trigger, so that the log of the run includes its very first line.
    let keys = match target {
        "" => api
            .scheduler
            .targets()
            .iter()
            .map(|t| t.target.key())
            .collect(),
        _ => vec![target.to_string()],
    };
    let mut log_after: BTreeMap<String, u64> = keys
        .into_iter()
        .map(|key| (key.clone(), api.logs.cursor(&key)))
        .collect();
    let Some(started) = api.scheduler.trigger(target) else {
        return unknown_target(target);
    };
    if !target.is_empty() && started.is_empty() {
        let error = format!(
            "backup of {} was not started: it is already running, or oap-backup is shutting down",
            quote(target)
        );
        return fail(StatusCode::CONFLICT, error);
    }
    let requested = if target.is_empty() { "<all>" } else { target };
    info!(api.logger, "manual backup requested", "requested" => requested, "started" => started.join(","));
    log_after.retain(|key, _| started.contains(key));
    respond(StatusCode::ACCEPTED, &RunResponse { started, log_after })
}

fn unknown_target(key: &str) -> Response {
    let error = format!(
        "unknown backup target: {} (not a running pod with valid oap/backup-* annotations)",
        quote(key)
    );
    fail(StatusCode::NOT_FOUND, error)
}

fn fail(status: StatusCode, error: String) -> Response {
    respond(status, &ErrorResponse { error })
}

fn respond(status: StatusCode, value: &impl Serialize) -> Response {
    (
        status,
        [(CONTENT_TYPE, "application/json")],
        json_pretty(value),
    )
        .into_response()
}
