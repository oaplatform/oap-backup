//! Points in time and time zones.

use std::cmp::Ordering;
use std::ops::{Add, Sub};
use std::sync::LazyLock;
use std::time::{Duration, SystemTime};

use jiff::tz::{Offset, TimeZone, TimeZoneDatabase};
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

/// A time zone by its IANA name. The database is part of the binary.
#[derive(Clone, Debug, PartialEq)]
pub struct Zone {
    name: String,
    tz: TimeZone,
}

static DATABASE: LazyLock<TimeZoneDatabase> = LazyLock::new(TimeZoneDatabase::bundled);

impl Zone {
    pub fn utc() -> Zone {
        Zone {
            name: "UTC".into(),
            tz: TimeZone::UTC,
        }
    }

    pub fn load(name: &str) -> Result<Zone, String> {
        let tz = match name {
            "" | "UTC" => return Ok(Zone::utc()),
            "Local" => TimeZone::system(),
            _ => DATABASE
                .get(name)
                .map_err(|_| format!("unknown time zone {name}"))?,
        };
        Ok(Zone {
            name: name.into(),
            tz,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The offset from UTC in seconds at a Unix time.
    pub fn offset(&self, unix: i64) -> i32 {
        Timestamp::from_second(unix).map_or(0, |at| self.tz.to_offset(at).seconds())
    }
}

/// A point in time with the UTC offset it is shown in.
#[derive(Clone, Copy, Debug)]
pub struct Time {
    at: Timestamp,
    /// In seconds.
    offset: i32,
}

impl PartialEq for Time {
    fn eq(&self, other: &Time) -> bool {
        self.at == other.at
    }
}

impl Eq for Time {}

impl PartialOrd for Time {
    fn partial_cmp(&self, other: &Time) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Time {
    fn cmp(&self, other: &Time) -> Ordering {
        self.at.cmp(&other.at)
    }
}

/// The Unix time of 0001-01-01T00:00:00Z.
const ZERO: i64 = -62_135_596_800;

impl Add<Duration> for Time {
    type Output = Time;

    fn add(self, d: Duration) -> Time {
        let d = SignedDuration::try_from(d).unwrap_or(SignedDuration::MAX);
        Time {
            at: self.at.checked_add(d).unwrap_or(Timestamp::MAX),
            ..self
        }
    }
}

impl Sub<Duration> for Time {
    type Output = Time;

    fn sub(self, d: Duration) -> Time {
        let d = SignedDuration::try_from(d).unwrap_or(SignedDuration::MAX);
        Time {
            at: self.at.checked_sub(d).unwrap_or(Timestamp::MIN),
            ..self
        }
    }
}

impl Time {
    pub fn now() -> Time {
        Timestamp::now().into()
    }

    /// The time that stands for "never": January 1 of the year 1.
    pub fn zero() -> Time {
        Time::from_unix(ZERO)
    }

    pub fn is_zero(&self) -> bool {
        *self == Time::zero()
    }

    pub fn from_unix(unix: i64) -> Time {
        let limit = if unix < 0 {
            Timestamp::MIN
        } else {
            Timestamp::MAX
        };
        Timestamp::from_second(unix).unwrap_or(limit).into()
    }

    /// The same point in time, shown in zone.
    pub fn in_zone(self, zone: &Zone) -> Time {
        Time {
            at: self.at,
            offset: zone.offset(self.unix()),
        }
    }

    /// The Unix time, rounded down to a second.
    pub fn unix(&self) -> i64 {
        self.at.as_second() - i64::from(self.at.subsec_nanosecond() < 0)
    }

    /// The nanoseconds since the last full second.
    fn nanos(&self) -> i32 {
        self.at.subsec_nanosecond().rem_euclid(1_000_000_000)
    }

    /// The time since earlier; zero if that is later than self.
    pub fn since(&self, earlier: Time) -> Duration {
        Duration::try_from(self.at.duration_since(earlier.at)).unwrap_or_default()
    }

    fn civil(&self) -> jiff::civil::DateTime {
        Offset::from_seconds(self.offset)
            .unwrap_or(Offset::UTC)
            .to_datetime(self.at)
    }

    /// `2026-11-05<separator>10:15:00`
    fn date_time(&self, separator: char) -> String {
        let t = self.civil();
        format!(
            "{:04}-{:02}-{:02}{separator}{:02}:{:02}:{:02}",
            t.year(),
            t.month(),
            t.day(),
            t.hour(),
            t.minute(),
            t.second()
        )
    }

    /// `+02<separator>00`
    fn offset_text(&self, separator: &str) -> String {
        let sign = if self.offset < 0 { '-' } else { '+' };
        let minutes = self.offset.abs() / 60;
        format!("{sign}{:02}{separator}{:02}", minutes / 60, minutes % 60)
    }

    fn rfc3339(&self, fraction: &str) -> String {
        let zone = if self.offset == 0 {
            "Z".into()
        } else {
            self.offset_text(":")
        };
        let dot = if fraction.is_empty() { "" } else { "." };
        format!("{}{dot}{fraction}{zone}", self.date_time('T'))
    }

    /// `2026-11-05T10:15:00Z`
    pub fn rfc3339_seconds(&self) -> String {
        self.rfc3339("")
    }

    /// `2026-11-05T10:15:00.000Z`
    pub fn rfc3339_millis(&self) -> String {
        self.rfc3339(&format!("{:03}", self.nanos() / 1_000_000))
    }

    /// RFC 3339 with as many decimals as needed.
    pub fn rfc3339_nanos(&self) -> String {
        self.rfc3339(format!("{:09}", self.nanos()).trim_end_matches('0'))
    }

    pub fn parse_rfc3339(text: &str) -> Result<Time, String> {
        let invalid = |e: jiff::Error| format!("invalid time {}: {e}", crate::textfmt::quote(text));
        let at: Timestamp = text.parse().map_err(invalid)?;
        let offset = match text.ends_with(['Z', 'z']) {
            true => 0,
            false => jiff::fmt::temporal::Pieces::parse(text)
                .map_err(invalid)?
                .to_numeric_offset()
                .map_or(0, Offset::seconds),
        };
        Ok(Time { at, offset })
    }

    /// For people: `2026-11-24 12:00:00 UTC`.
    pub fn display(&self) -> String {
        let zone = if self.offset == 0 {
            "UTC".into()
        } else {
            self.offset_text("")
        };
        format!("{} {zone}", self.date_time(' '))
    }

    /// E.g. `12:00:00`.
    pub fn time_of_day(&self) -> String {
        self.date_time(' ').split_off(11)
    }

    /// The UTC timestamp in backup file names, `YYYYMMDDHHMMSS`. It is fixed-width, so the lexicographic order of file
    /// names is chronological.
    pub fn compact(&self) -> String {
        Time::from(self.at)
            .date_time(' ')
            .replace(['-', ':', ' '], "")
    }

    /// The inverse of [`Time::compact`].
    pub fn parse_compact(raw: &str) -> Option<Time> {
        if raw.len() != 14 || !raw.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let year = raw[..4].parse().ok()?;
        let two = |from: usize| raw[from..from + 2].parse::<i8>().ok();
        let t = jiff::civil::DateTime::new(year, two(4)?, two(6)?, two(8)?, two(10)?, two(12)?, 0)
            .ok()?;
        Offset::UTC.to_timestamp(t).ok().map(Time::from)
    }
}

impl From<Timestamp> for Time {
    fn from(at: Timestamp) -> Time {
        Time { at, offset: 0 }
    }
}

impl From<SystemTime> for Time {
    fn from(t: SystemTime) -> Time {
        Timestamp::try_from(t).unwrap_or_default().into()
    }
}

impl Serialize for Time {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.rfc3339_nanos())
    }
}

impl<'de> Deserialize<'de> for Time {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Time, D::Error> {
        Time::parse_rfc3339(&String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}
