//! The Prometheus metrics exported by oap-backup.

use prometheus::{GaugeVec, IntCounterVec, IntGauge, Opts, Registry, TextEncoder};

/// Values of the label `result`.
pub const SUCCESS: &str = "success";
pub const FAILURE: &str = "failure";

/// Values of the label `state`.
pub const PART_CHANGED: &str = "changed";
pub const PART_UNCHANGED: &str = "unchanged";
pub const PART_GONE: &str = "gone";

/// All metrics. Per-backup series are labelled by namespace and file folder, which (unlike pod names) stay stable when a
/// pod is recreated.
#[derive(Debug)]
pub struct Metrics {
    registry: Registry,

    pub runs: IntCounterVec,
    pub last_success: GaugeVec,
    pub last_size: GaugeVec,
    pub last_duration: GaugeVec,
    pub pruned_files: IntCounterVec,
    pub prune_failures: IntCounterVec,
    pub targets: IntGauge,
    pub invalid_targets: IntGauge,

    // Partitioned backups. Series are per target, not per part: a part id label would create one series per part and
    // target.
    pub parts: GaugeVec,
    pub part_backups: IntCounterVec,
    pub parts_stored: GaugeVec,
    pub part_folders_pruned: IntCounterVec,
}

const LABELS: &[&str] = &["namespace", "folder"];
const WITH_RESULT: &[&str] = &["namespace", "folder", "result"];
const WITH_STATE: &[&str] = &["namespace", "folder", "state"];

impl Default for Metrics {
    fn default() -> Metrics {
        Metrics::new().expect("the metrics have valid and distinct names")
    }
}

impl Metrics {
    fn new() -> prometheus::Result<Metrics> {
        let registry = Registry::new();
        let counter = |name: &str, help: &str, labels: &[&str]| {
            let c = IntCounterVec::new(Opts::new(name, help), labels)?;
            registry.register(Box::new(c.clone()))?;
            prometheus::Result::Ok(c)
        };
        let gauge = |name: &str, help: &str, labels: &[&str]| {
            let g = GaugeVec::new(Opts::new(name, help), labels)?;
            registry.register(Box::new(g.clone()))?;
            prometheus::Result::Ok(g)
        };
        let plain_gauge = |name: &str, help: &str| {
            let g = IntGauge::new(name, help)?;
            registry.register(Box::new(g.clone()))?;
            prometheus::Result::Ok(g)
        };
        // Memory, CPU and open files of this process; only Linux has them.
        #[cfg(target_os = "linux")]
        registry.register(Box::new(
            prometheus::process_collector::ProcessCollector::for_self(),
        ))?;

        Ok(Metrics {
            runs: counter(
                "oap_backup_runs_total",
                "Backup runs (after retries) by result.",
                WITH_RESULT,
            )?,
            last_success: gauge(
                "oap_backup_last_success_timestamp_seconds",
                "Unix time of the last successful backup.",
                LABELS,
            )?,
            last_size: gauge(
                "oap_backup_last_size_bytes",
                "Size of the last successfully uploaded backup file.",
                LABELS,
            )?,
            last_duration: gauge(
                "oap_backup_last_duration_seconds",
                "Duration of the last backup run, successful or not, including retries.",
                LABELS,
            )?,
            pruned_files: counter(
                "oap_backup_pruned_files_total",
                "Files deleted from the backup storage by retention pruning.",
                LABELS,
            )?,
            prune_failures: counter(
                "oap_backup_prune_failures_total",
                "Failed retention pruning runs.",
                LABELS,
            )?,
            targets: plain_gauge(
                "oap_backup_targets",
                "Pods with valid backup annotations currently scheduled.",
            )?,
            invalid_targets: plain_gauge(
                "oap_backup_invalid_targets",
                "Pods with oap/backup-command whose annotations are invalid (skipped).",
            )?,
            parts: gauge(
                "oap_backup_parts",
                "Parts of a partitioned backup by state, as of the last parts listing: changed (to back up), \
                 unchanged (SKIP) or gone (stored but no longer listed).",
                WITH_STATE,
            )?,
            part_backups: counter(
                "oap_backup_part_backups_total",
                "Backups of single parts of a partitioned backup by result, counting every attempt.",
                WITH_RESULT,
            )?,
            parts_stored: gauge(
                "oap_backup_parts_stored",
                "Part folders of a partitioned backup on the storage after the last retention pruning.",
                LABELS,
            )?,
            part_folders_pruned: counter(
                "oap_backup_part_folders_pruned_total",
                "Empty part folders removed from the storage by retention pruning.",
                LABELS,
            )?,
            registry,
        })
    }

    /// All metrics in the Prometheus text format.
    pub fn text(&self) -> String {
        TextEncoder::new()
            .encode_to_string(&self.registry.gather())
            .unwrap_or_default()
    }
}
