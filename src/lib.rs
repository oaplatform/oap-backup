//! Backs up Kubernetes pods that opt in with `oap/backup-*` annotations: on each pod's own cron schedule the service
//! starts a pod that runs the annotated command and uploads its output to FTP or S3, and prunes old backups.

pub mod annotations;
pub mod api;
pub mod backup;
pub mod cli;
pub mod clock;
pub mod config;
pub mod ctx;
pub mod error;
pub mod flags;
pub mod humanize;
pub mod k8s;
pub mod log;
pub mod metrics;
pub mod pipeline;
pub mod progress;
pub mod runlog;
pub mod schedule;
pub mod scheduler;
pub mod service;
pub mod sidecar;
pub mod storage;
pub mod textfmt;
pub mod tls;
