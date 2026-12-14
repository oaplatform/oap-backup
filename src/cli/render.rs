use std::fmt::Write;
use std::time::Duration;

use crate::annotations::{Codec, Target};
use crate::api::{TargetDetail, TargetList};
use crate::backup::StoredFolder;
use crate::clock::{Time, Zone};
use crate::humanize;
use crate::runlog::Line;
use crate::scheduler::{LastRun, TargetStatus};
use crate::textfmt::Table;

/// The output of `list` and `refresh`.
pub fn render_list(list: &TargetList, now: Time) -> String {
    let mut out = String::new();
    if !list.targets.is_empty() {
        let mut table = Table::default();
        table.row([
            "TARGET", "STATUS", "MODE", "SCHEDULE", "NEXT RUN", "LAST RUN", "FOLDER",
        ]);
        for t in &list.targets {
            let last = t.last_run.as_ref().map_or("-".into(), |l| {
                format!("{} {} ago", ok_or_failed(l), ago(l, now))
            });
            table.row([
                t.target.key(),
                status(t).into(),
                mode(&t.target).into(),
                t.target.schedule.clone(),
                format!("in {}", short_duration(t.next_run.since(now))),
                last,
                t.target.file_folder.clone(),
            ]);
        }
        out = table.to_string();
    }
    if !list.invalid.is_empty() {
        if !out.is_empty() {
            out.push('\n');
        }
        let mut table = Table::default();
        table.row(["INVALID (skipped)", "ERROR"]);
        for t in &list.invalid {
            table.row([&t.key, &t.error]);
        }
        out.push_str(&table.to_string());
    }
    if out.is_empty() {
        return "No pods with the oap/backup-command annotation were found.\n".into();
    }
    out
}

/// The output of `describe`.
pub fn render_detail(d: &TargetDetail, now: Time) -> String {
    let t = &d.status.target;
    let mut table = Table::default();
    let mut row = |name: &str, value: String| table.row([format!("{name}:"), value]);
    row("Target", t.key());
    row("Status", status(&d.status).into());
    command_rows(t, &mut row);
    row("Schedule", t.schedule.clone());
    let next = d.status.next_run;
    row(
        "Next run",
        format!(
            "{} (in {})",
            next.display(),
            short_duration(next.since(now))
        ),
    );
    row("Folder", t.file_folder.clone());
    row("Extension", t.file_extension.clone());
    row("Compression", compression(t));
    row("Keep last", t.retention_keep_last.to_string());
    let last = d.status.last_run.as_ref();
    row("Last run", last_run(last, now));
    if let Some(last) = last.filter(|l| !l.error.is_empty()) {
        row("Last error", one_line(&last.error));
    }
    row("Storage", d.storage.location.clone());

    let content = match d.storage.folders.as_slice() {
        _ if !d.storage.error.is_empty() => {
            format!("Storage could not be read: {}\n", d.storage.error)
        }
        folders if t.parts => render_parts(folders),
        [folder, ..] => render_folder(folder),
        [] => String::new(),
    };
    format!("{table}\n{content}")
}

/// The rows about what is run and where.
pub(super) fn command_rows(t: &Target, row: &mut impl FnMut(&str, String)) {
    row("Mode", mode(t).into());
    row("Container", t.container.clone());
    row("Image", t.external_image.clone());
    if t.parts {
        row("Parts command", one_line(&t.parts_command_display()));
    }
    row("Command", one_line(&t.command_display()));
}

fn render_parts(folders: &[StoredFolder]) -> String {
    if folders.is_empty() {
        return "No parts on the storage yet.\n".into();
    }
    let summaries: Vec<Summary> = folders.iter().map(summarize).collect();
    let mut out = format!(
        "Parts on the storage: {} ({}, {})\n",
        folders.len(),
        plural(summaries.iter().map(|s| s.backups).sum(), "backup"),
        humanize::bytes(summaries.iter().map(|s| s.size).sum())
    );
    for folder in folders {
        let _ = write!(out, "\nPart {}\n{}", folder.part, render_folder(folder));
    }
    out
}

/// The files of one folder, newest first.
fn render_folder(f: &StoredFolder) -> String {
    if f.files.is_empty() {
        return format!("{}: no files\n", f.folder);
    }
    let Summary {
        backups,
        size,
        newest,
    } = summarize(f);
    let mut out = format!(
        "{}: {}, {}",
        f.folder,
        plural(backups, "backup"),
        humanize::bytes(size)
    );
    if let Some(newest) = newest {
        let _ = write!(out, ", newest {}", newest.in_zone(&Zone::utc()).display());
    }
    let mut table = Table::with_min_width(2);
    table.row(["  FILE", "BACKUP TIME", "SIZE", "NOTE"]);
    for file in &f.files {
        let note = match (file.unfinished, file.backup) {
            (true, _) => "unfinished upload: deleted if it stays unfinished",
            (false, false) => "not a backup file: the next run deletes it",
            (false, true) => "",
        };
        table.row([
            format!("  {}", file.name),
            file.timestamp
                .map_or("-".into(), |t| t.in_zone(&Zone::utc()).display()),
            humanize::bytes(file.size_bytes),
            note.into(),
        ]);
    }
    let _ = write!(out, "\n{table}");
    out
}

/// The backup files of a folder.
struct Summary {
    backups: usize,
    size: i64,
    newest: Option<Time>,
}

fn summarize(f: &StoredFolder) -> Summary {
    let backups = || f.files.iter().filter(|file| file.backup);
    Summary {
        backups: backups().count(),
        size: backups().map(|file| file.size_bytes).sum(),
        newest: backups().filter_map(|file| file.timestamp).max(),
    }
}

fn status(t: &TargetStatus) -> &'static str {
    if t.running { "running" } else { "scheduled" }
}

fn mode(t: &Target) -> &'static str {
    if t.parts { "parts" } else { "single" }
}

pub(super) fn compression(t: &Target) -> String {
    match t.codec() {
        Codec::None if t.precompressed() => {
            "none (the command output is already compressed)".into()
        }
        Codec::None => "none".into(),
        codec if t.compression_level == 0 => format!("{codec} (default level)"),
        codec => format!("{codec} (level {})", t.compression_level),
    }
}

fn ok_or_failed(l: &LastRun) -> &'static str {
    if l.error.is_empty() { "ok" } else { "failed" }
}

/// How long ago the run has finished.
pub(super) fn ago(l: &LastRun, now: Time) -> String {
    short_duration(now.since(l.finished))
}

pub(super) fn last_run(l: Option<&LastRun>, now: Time) -> String {
    let Some(l) = l else {
        return "none since oap-backup started".into();
    };
    format!(
        "{}, {} ago ({}, started {}, took {}, uploaded {})",
        ok_or_failed(l),
        ago(l, now),
        l.trigger.name(),
        l.started.display(),
        took(l),
        uploaded(l)
    )
}

/// Says how a run has ended, and whether it succeeded.
pub(super) fn result(l: &LastRun) -> (String, bool) {
    if l.error.is_empty() {
        return (format!("ok in {}, {} uploaded", took(l), uploaded(l)), true);
    }
    (format!("failed after {}: {}", took(l), l.error), false)
}

fn took(l: &LastRun) -> String {
    short_duration(l.finished.since(l.started))
}

fn uploaded(l: &LastRun) -> String {
    match l.files {
        0 => "nothing".into(),
        files => format!(
            "{}, {}",
            plural(files, "file"),
            humanize::bytes(l.size_bytes)
        ),
    }
}

/// d with at most two units: 42s, 5m10s, 3h12m, 2d5h.
pub fn short_duration(d: Duration) -> String {
    let seconds = d.as_secs() + u64::from(d.subsec_millis() >= 500);
    let (minutes, hours, days) = (seconds / 60, seconds / 3600, seconds / 86400);
    if days > 0 {
        format!("{days}d{}h", hours % 24)
    } else if hours > 0 {
        format!("{hours}h{}m", minutes % 60)
    } else if minutes > 0 {
        format!("{minutes}m{}s", seconds % 60)
    } else {
        format!("{seconds}s")
    }
}

pub(super) fn plural(n: usize, noun: &str) -> String {
    match n {
        1 => format!("1 {noun}"),
        _ => format!("{n} {noun}s"),
    }
}

/// Keeps a command or error of several lines on one row.
pub(super) fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// One recorded log line, with the time in zone.
pub fn format_log_line(line: &Line, zone: &Zone) -> String {
    let time = line.time.in_zone(zone).time_of_day();
    format!("{time} {:<5} {}", line.level.name(), line.text)
        .trim_end_matches(' ')
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        for (ms, want) in [
            (0, "0s"),
            (400, "0s"),
            (42_000, "42s"),
            (310_000, "5m10s"),
            ((3 * 60 + 12) * 60_000, "3h12m"),
            ((53 * 60 + 59) * 60_000, "2d5h"),
            (3_600_000, "1h0m"),
            (86_400_000 - 500, "1d0h"),
            (59_600, "1m0s"),
        ] {
            assert_eq!(short_duration(Duration::from_millis(ms)), want, "{ms} ms");
        }
    }

    #[test]
    fn compressions() {
        let text = |extension: &str, codec, compression_level| {
            compression(&Target {
                file_extension: extension.into(),
                compression: codec,
                compression_level,
                ..Default::default()
            })
        };
        assert_eq!(text(".sql", Codec::None, 0), "none");
        assert_eq!(
            text(".tar.gz", Codec::Zstd, 0),
            "none (the command output is already compressed)"
        );
        assert_eq!(text(".sql", Codec::Gzip, 0), "gzip (default level)");
        assert_eq!(text(".sql", Codec::Zstd, 19), "zstd (level 19)");
    }

    #[test]
    fn words() {
        assert_eq!(
            [0, 1, 2].map(|n| plural(n, "file")),
            ["0 files", "1 file", "2 files"]
        );
        let script = "cd /srv\n  for d in */; do\n\techo $d\ndone\n";
        assert_eq!(one_line(script), "cd /srv for d in */; do echo $d done");
    }
}
