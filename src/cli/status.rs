use std::fmt::Write;

use reqwest::Method;
use serde::{Deserialize, Serialize};

use super::render::{ago, command_rows, compression, last_run, one_line, plural};
use super::{App, Options, Result, format_log_line, parse, short_duration, target_path};
use crate::api::{LogResponse, TargetList};
use crate::clock::{Time, Zone};
use crate::humanize;
use crate::runlog::Line;
use crate::scheduler::TargetStatus;
use crate::textfmt::Table;

/// The output of `oap-backup status -o json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReport {
    // Numbers of the detected pods.
    pub scheduled: usize,
    pub invalid: usize,
    /// The backups that are running or queued right now.
    pub in_progress: Vec<InProgress>,
    /// The targets whose last finished run failed.
    pub failed: Vec<TargetStatus>,
    /// The target with the earliest scheduled run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<TargetStatus>,
}

/// One backup in progress with the log of its current run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InProgress {
    #[serde(flatten)]
    pub status: TargetStatus,
    /// The lines the service recorded since the run was triggered (the newest ones, if the run logged more than the
    /// service keeps).
    pub log: Vec<Line>,
}

impl App {
    pub(super) async fn status(&mut self, args: &[String]) -> Result<()> {
        let mut f = self.flags_with_output();
        f.int("lines", 15, "");
        if !parse(&mut f, args)?.is_empty() {
            usage!("status takes no arguments");
        }
        let o = Options::new(&f)?;
        let Ok(lines) = usize::try_from(f.get_int("lines")) else {
            usage!("--lines must not be negative");
        };

        let list: TargetList = self.call(&o.server, Method::GET, "/targets").await?;
        let mut report = StatusReport {
            scheduled: list.targets.len(),
            invalid: list.invalid.len(),
            ..Default::default()
        };
        report.next = list.targets.iter().min_by_key(|t| t.next_run).cloned();
        for t in list.targets {
            if t.last_run.as_ref().is_some_and(|l| !l.error.is_empty()) {
                report.failed.push(t.clone());
            }
            if t.running {
                report.in_progress.push(InProgress {
                    log: self.run_log(&o.server, &t).await,
                    status: t,
                });
            }
        }
        let zone = self.zone.clone();
        self.output(&o, &report, || {
            render_status(&report, lines, Time::now(), &zone)
        });
        Ok(())
    }

    /// The log lines of t's current run. A log that cannot be read is empty: the status is still worth showing.
    async fn run_log(&self, server: &str, t: &TargetStatus) -> Vec<Line> {
        let path = format!("{}/log", target_path(&t.target.key()));
        match (
            self.call::<LogResponse>(server, Method::GET, &path).await,
            &t.current_run,
        ) {
            (Ok(log), Some(run)) => log
                .lines
                .into_iter()
                .filter(|line| line.time >= run.triggered)
                .collect(),
            _ => Vec::new(),
        }
    }
}

/// The output of `status`, with at most the given number of log lines for a backup, whose times are in zone.
pub fn render_status(r: &StatusReport, lines: usize, now: Time, zone: &Zone) -> String {
    let mut table = Table::default();
    let counts = format!(
        "{} scheduled, {} invalid, {} in progress",
        r.scheduled,
        r.invalid,
        r.in_progress.len()
    );
    table.row(["Backups:".into(), counts]);
    if let Some(next) = &r.next {
        let (key, wait) = (next.target.key(), short_duration(next.next_run.since(now)));
        table.row([
            "Next run:".into(),
            format!("{key} in {wait} (schedule {})", next.target.schedule),
        ]);
    }
    let mut label = "Last run failed:";
    for t in &r.failed {
        if let Some(last) = &t.last_run {
            let text = format!(
                "{}, {} ago: {}",
                t.target.key(),
                ago(last, now),
                one_line(&last.error)
            );
            table.row([label.into(), text]);
            label = "";
        }
    }
    let mut out = table.to_string();
    if r.in_progress.is_empty() {
        out.push_str("\nNo backup in progress.\n");
    }
    for p in &r.in_progress {
        let _ = write!(
            out,
            "\nBackup in progress: {}\n{}",
            p.status.target.key(),
            in_progress(p, lines, now, zone)
        );
    }
    out
}

fn in_progress(p: &InProgress, lines: usize, now: Time, zone: &Zone) -> String {
    let t = &p.status.target;
    let mut table = Table::default();
    let mut row = |name: &str, value: String| table.row([format!("  {name}:"), value]);
    match &p.status.current_run {
        None => row("State", "running".into()),
        Some(run) => {
            let state = match run.started {
                Some(started) => format!("running for {}", short_duration(now.since(started))),
                None => format!(
                    "queued for {}, waiting for a free slot (--max_concurrent of the service)",
                    short_duration(now.since(run.triggered))
                ),
            };
            row("State", state);
            row(
                "Trigger",
                format!("{}, at {}", run.trigger.name(), run.triggered.display()),
            );
            if let Some(progress) = &run.progress {
                let mut uploaded = humanize::bytes(progress.uploaded_bytes);
                if progress.files_uploaded > 0 {
                    let _ = write!(
                        uploaded,
                        " ({} done)",
                        plural(progress.files_uploaded as usize, "file")
                    );
                }
                row("Uploaded", uploaded);
            }
        }
    }
    command_rows(t, &mut row);
    row("Folder", t.file_folder.clone());
    row("Compression", compression(t));
    row("Previous run", last_run(p.status.last_run.as_ref(), now));

    let mut out = table.to_string();
    if lines == 0 {
        return out;
    }
    let shown = &p.log[p.log.len().saturating_sub(lines)..];
    if shown.is_empty() {
        out.push_str("  Log: no lines yet\n");
    } else if shown.len() < p.log.len() {
        let _ = writeln!(
            out,
            "  Log (last {} of {}):",
            shown.len(),
            plural(p.log.len(), "line")
        );
    } else {
        out.push_str("  Log:\n");
    }
    for line in shown {
        let _ = writeln!(out, "    {}", format_log_line(line, zone));
    }
    out
}
