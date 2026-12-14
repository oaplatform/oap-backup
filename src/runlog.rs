//! Keeps the most recent log lines of every backup target in memory, so that a client (`oap-backup run --wait`) can
//! follow a backup without access to the service's own log. The lines come from [`crate::log`].

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};

use crate::clock::Time;
use crate::log::Level;

/// How many lines are kept per target.
pub const DEFAULT_MAX_LINES: usize = 2000;

/// The number of targets with recorded lines. Pods come and go (a Deployment's pods get new names), so the target that
/// has been silent the longest is dropped when the limit is reached.
const MAX_TARGETS: usize = 1000;

/// One recorded log line of a target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    /// Numbers the lines of one target, starting at 1.
    pub seq: u64,
    pub time: Time,
    pub level: Level,
    /// The message followed by its key=value attributes.
    pub text: String,
}

/// Collects the lines.
#[derive(Debug)]
pub struct Recorder {
    max_lines: usize,
    logs: Mutex<HashMap<String, TargetLog>>,
}

#[derive(Debug, Default)]
struct TargetLog {
    /// The number of the newest line ever recorded.
    last: u64,
    lines: VecDeque<Line>,
}

impl Default for Recorder {
    fn default() -> Recorder {
        Recorder::new(DEFAULT_MAX_LINES)
    }
}

impl Recorder {
    /// Keeps the newest max_lines lines per target.
    pub fn new(max_lines: usize) -> Recorder {
        Recorder {
            max_lines,
            logs: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, TargetLog>> {
        self.logs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The number of the newest line of target, or 0 if it has none. Pass it to [`Recorder::lines`] to get only the
    /// lines recorded later.
    pub fn cursor(&self, target: &str) -> u64 {
        self.lock().get(target).map_or(0, |l| l.last)
    }

    /// The lines of target numbered higher than `after`, oldest first, and the cursor for the next call. Lines that
    /// were already dropped are skipped.
    pub fn lines(&self, target: &str, after: u64) -> (Vec<Line>, u64) {
        match self.lock().get(target) {
            Some(l) => (
                l.lines
                    .iter()
                    .filter(|line| line.seq > after)
                    .cloned()
                    .collect(),
                l.last,
            ),
            None => (Vec::new(), 0),
        }
    }

    pub fn add(&self, target: &str, time: Time, level: Level, text: String) {
        let mut logs = self.lock();
        if !logs.contains_key(target) && logs.len() >= MAX_TARGETS {
            let silent = logs
                .iter()
                .min_by_key(|(_, l)| l.lines.back().map(|line| line.time));
            if let Some(silent) = silent.map(|(target, _)| target.clone()) {
                logs.remove(&silent);
            }
        }
        let log = logs.entry(target.into()).or_default();
        log.last += 1;
        log.lines.push_back(Line {
            seq: log.last,
            time,
            level,
            text,
        });
        if log.lines.len() > self.max_lines {
            log.lines.pop_front();
        }
    }
}
