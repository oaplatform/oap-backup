//! Cron schedules: 5 fields, descriptors (`@daily`, `@every 6h`) and an optional `CRON_TZ=<zone>` prefix. The syntax,
//! the error texts and the behaviour around daylight saving changes are those of the Go library robfig/cron v3, which
//! oap-backup used before, so that existing schedules keep their meaning.

use jiff::civil::{DateTime, date};
use jiff::tz::Offset;

use crate::clock::{Time, Zone};
use crate::textfmt::{parse_duration, parse_int};

#[derive(Clone, Debug, PartialEq)]
pub enum Schedule {
    Cron(Cron),
    /// A fixed interval in seconds.
    Every(i64),
}

/// The allowed values of every field as a bit set.
#[derive(Clone, Debug, PartialEq)]
pub struct Cron {
    minute: u64,
    hour: u64,
    day: u64,
    month: u64,
    weekday: u64,
    /// Without one the schedule runs in the zone given to [`Schedule::next`].
    zone: Option<Zone>,
}

struct Bounds {
    min: u64,
    max: u64,
    names: &'static [&'static str],
}

const MINUTES: Bounds = Bounds {
    min: 0,
    max: 59,
    names: &[],
};
const HOURS: Bounds = Bounds {
    min: 0,
    max: 23,
    names: &[],
};
const DAYS: Bounds = Bounds {
    min: 1,
    max: 31,
    names: &[],
};
const MONTHS: Bounds = Bounds {
    min: 1,
    max: 12,
    names: &[
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ],
};
const WEEKDAYS: Bounds = Bounds {
    min: 0,
    max: 6,
    names: &["sun", "mon", "tue", "wed", "thu", "fri", "sat"],
};

/// Set if the field was a star: it then does not restrict the day.
const STAR: u64 = 1 << 63;

impl Schedule {
    pub fn parse(spec: &str) -> Result<Schedule, String> {
        if spec.is_empty() {
            return Err("empty spec string".into());
        }
        let (mut spec, mut zone) = (spec, None);
        if let Some(rest) = spec
            .strip_prefix("TZ=")
            .or_else(|| spec.strip_prefix("CRON_TZ="))
        {
            let (name, rest) = rest
                .split_once(' ')
                .ok_or_else(|| format!("no schedule after the time zone: {spec}"))?;
            zone =
                Some(Zone::load(name).map_err(|e| format!("provided bad location {name}: {e}"))?);
            spec = rest.trim();
        }
        if spec.starts_with('@') {
            return descriptor(spec, zone);
        }
        let fields: Vec<&str> = spec.split_whitespace().collect();
        let [minute, hour, day, month, weekday] = fields[..] else {
            return Err(format!(
                "expected exactly 5 fields, found {}: [{}]",
                fields.len(),
                fields.join(" ")
            ));
        };
        Ok(Schedule::Cron(Cron {
            minute: field(minute, &MINUTES)?,
            hour: field(hour, &HOURS)?,
            day: field(day, &DAYS)?,
            month: field(month, &MONTHS)?,
            weekday: field(weekday, &WEEKDAYS)?,
            zone,
        }))
    }

    /// The first time after now, shown in `zone`, or None if there is none within five years.
    pub fn next(&self, now: Time, zone: &Zone) -> Option<Time> {
        let unix = match self {
            Schedule::Every(seconds) => now.unix().saturating_add(*seconds),
            Schedule::Cron(cron) => cron.next(now.unix(), cron.zone.as_ref().unwrap_or(zone))?,
        };
        Some(Time::from_unix(unix).in_zone(zone))
    }
}

fn descriptor(spec: &str, zone: Option<Zone>) -> Result<Schedule, String> {
    let all = |b: &Bounds| bits(b.min, b.max, 1) | STAR;
    let first = |b: &Bounds| 1 << b.min;
    let mut cron = Cron {
        minute: first(&MINUTES),
        hour: first(&HOURS),
        day: all(&DAYS),
        month: all(&MONTHS),
        weekday: all(&WEEKDAYS),
        zone,
    };
    match spec {
        "@yearly" | "@annually" => (cron.day, cron.month) = (first(&DAYS), first(&MONTHS)),
        "@monthly" => cron.day = first(&DAYS),
        "@weekly" => cron.weekday = first(&WEEKDAYS),
        "@daily" | "@midnight" => {}
        "@hourly" => cron.hour = all(&HOURS),
        _ => {
            let Some(interval) = spec.strip_prefix("@every ") else {
                return Err(format!("unrecognized descriptor: {spec}"));
            };
            let nanos = parse_duration(interval)
                .map_err(|e| format!("failed to parse duration {spec}: {e}"))?;
            return Ok(Schedule::Every((nanos / 1_000_000_000).max(1)));
        }
    }
    Ok(Schedule::Cron(cron))
}

/// Parses a comma-separated list of ranges.
fn field(text: &str, bounds: &Bounds) -> Result<u64, String> {
    let mut set = 0;
    for expr in text.split(',').filter(|e| !e.is_empty()) {
        set |= range(expr, bounds)?;
    }
    Ok(set)
}

/// Parses `number | number "-" number [ "/" number ]`.
fn range(expr: &str, bounds: &Bounds) -> Result<u64, String> {
    let parts: Vec<&str> = expr.split('/').collect();
    let ends: Vec<&str> = parts[0].split('-').collect();
    let (min, max) = (bounds.min, bounds.max);
    let (start, mut end, mut star) = match ends[..] {
        ["*" | "?", ..] => (min, max, STAR),
        [one] => {
            let n = number_or_name(one, bounds)?;
            (n, n, 0)
        }
        [from, to] => (
            number_or_name(from, bounds)?,
            number_or_name(to, bounds)?,
            0,
        ),
        [from, ..] => {
            number_or_name(from, bounds)?;
            return Err(format!("too many hyphens: {expr}"));
        }
        [] => unreachable!("split returns at least one part"),
    };
    let step = match parts[..] {
        [_] => 1,
        [_, step] => {
            let step = number(step)?;
            // "N/step" means "N-max/step".
            if ends.len() == 1 {
                end = max;
            }
            if step > 1 {
                star = 0;
            }
            step
        }
        _ => return Err(format!("too many slashes: {expr}")),
    };

    if start < min {
        return Err(format!(
            "beginning of range ({start}) below minimum ({min}): {expr}"
        ));
    }
    if end > max {
        return Err(format!(
            "end of range ({end}) above maximum ({max}): {expr}"
        ));
    }
    if start > end {
        return Err(format!(
            "beginning of range ({start}) beyond end of range ({end}): {expr}"
        ));
    }
    if step == 0 {
        return Err(format!("step of range should be a positive number: {expr}"));
    }
    Ok(bits(start, end, step) | star)
}

fn number_or_name(text: &str, bounds: &Bounds) -> Result<u64, String> {
    match bounds
        .names
        .iter()
        .position(|n| n.eq_ignore_ascii_case(text))
    {
        Some(i) => Ok(i as u64 + bounds.min),
        None => number(text),
    }
}

fn number(text: &str) -> Result<u64, String> {
    let n = parse_int(text).map_err(|e| format!("failed to parse int from {text}: {e}"))?;
    u64::try_from(n).map_err(|_| format!("negative number ({n}) not allowed: {text}"))
}

fn bits(min: u64, max: u64, step: u64) -> u64 {
    let mut set = 0;
    let mut i = min;
    while i <= max {
        set |= 1 << i;
        i = i.saturating_add(step);
    }
    set
}

const MINUTE: i64 = 60;
const HOUR: i64 = 3600;
const DAY: i64 = 86_400;

/// The wall clock of a zone at a Unix time.
fn wall(unix: i64, zone: &Zone) -> DateTime {
    let local = unix + i64::from(zone.offset(unix));
    Offset::UTC.to_datetime(jiff::Timestamp::from_second(local).unwrap_or_default())
}

/// The seconds since midnight.
fn time_of_day(w: &DateTime) -> i64 {
    i64::from(w.hour()) * HOUR + i64::from(w.minute()) * MINUTE + i64::from(w.second())
}

/// The Unix time of a wall clock time, given as if it were UTC. Around a change of the offset, where that time exists
/// twice or not at all, this picks the same one as Go's time.Date.
fn unix_of(local: i64, zone: &Zone) -> i64 {
    let guess = local - i64::from(zone.offset(local));
    local - i64::from(zone.offset(guess))
}

/// Midnight of the first day of a month, as if it were UTC.
fn first_of_month(year: i16, month: i8) -> i64 {
    date(year, month, 1)
        .duration_since(date(1970, 1, 1))
        .as_secs()
}

/// Midnight of the day of w, as if it were UTC.
fn midnight(w: &DateTime) -> i64 {
    first_of_month(w.year(), w.month()) + i64::from(w.day() - 1) * DAY
}

impl Cron {
    fn day_matches(&self, w: &DateTime) -> bool {
        let day = self.day & (1 << w.day()) != 0;
        let weekday = self.weekday & (1 << w.weekday().to_sunday_zero_offset()) != 0;
        if (self.day | self.weekday) & STAR != 0 {
            day && weekday
        } else {
            day || weekday
        }
    }

    /// Goes from the biggest field to the smallest one. A field that does not match is increased until it does; when
    /// it wraps around, the bigger fields have to be checked again.
    fn next(&self, now: i64, zone: &Zone) -> Option<i64> {
        let mut t = now + 1;
        // Whether a field has been increased: the smaller ones then start from their minimum.
        let mut added = false;
        let year_limit = wall(t, zone).year() + 5;

        'wrap: loop {
            let mut w = wall(t, zone);
            if w.year() > year_limit {
                return None;
            }
            while self.month & (1 << w.month()) == 0 {
                if !added {
                    added = true;
                    t = unix_of(first_of_month(w.year(), w.month()), zone);
                    w = wall(t, zone);
                }
                let (year, month) = match w.month() {
                    12 => (w.year() + 1, 1),
                    m => (w.year(), m + 1),
                };
                let day = i64::from(w.day() - 1) * DAY;
                t = unix_of(first_of_month(year, month) + day + time_of_day(&w), zone);
                w = wall(t, zone);
                if w.month() == 1 {
                    continue 'wrap;
                }
            }
            while !self.day_matches(&w) {
                if !added {
                    added = true;
                    t = unix_of(midnight(&w), zone);
                    w = wall(t, zone);
                }
                t = unix_of(midnight(&w) + DAY + time_of_day(&w), zone);
                w = wall(t, zone);
                // Where midnight does not exist or exists twice, the hour is not 0 any more.
                let hour = i64::from(w.hour());
                if hour != 0 {
                    t += if hour > 12 { 24 - hour } else { -hour } * HOUR;
                    w = wall(t, zone);
                }
                if w.day() == 1 {
                    continue 'wrap;
                }
            }
            while self.hour & (1 << w.hour()) == 0 {
                if !added {
                    added = true;
                    t = unix_of(midnight(&w) + i64::from(w.hour()) * HOUR, zone);
                }
                t += HOUR;
                w = wall(t, zone);
                if w.hour() == 0 {
                    continue 'wrap;
                }
            }
            while self.minute & (1 << w.minute()) == 0 {
                if !added {
                    added = true;
                    t -= t.rem_euclid(MINUTE);
                }
                t += MINUTE;
                w = wall(t, zone);
                if w.minute() == 0 {
                    continue 'wrap;
                }
            }
            while w.second() != 0 {
                added = true;
                t += 1;
                w = wall(t, zone);
                if w.second() == 0 {
                    continue 'wrap;
                }
            }
            return Some(t);
        }
    }
}
