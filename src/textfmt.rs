//! Texts in the formats that the users of oap-backup know: durations such as `1h30m0s`, quoted strings, aligned
//! tables and JSON.

use std::fmt::{self, Write as _};
use std::time::Duration;

use serde::Serialize;

const SECOND: u64 = 1_000_000_000;

/// A duration as `1h0m0s`, `1.5s`, `300ms`.
pub fn duration(d: Duration) -> String {
    duration_nanos(i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

pub fn duration_nanos(nanos: i64) -> String {
    if nanos == 0 {
        return "0s".into();
    }
    let sign = if nanos < 0 { "-" } else { "" };
    let n = nanos.unsigned_abs();
    if n < SECOND {
        let (unit, suffix) = match n {
            0..1_000 => (1, "ns"),
            1_000..1_000_000 => (1_000, "µs"),
            _ => (1_000_000, "ms"),
        };
        return format!("{sign}{}{suffix}", fraction(n, unit));
    }
    let minutes = n / (60 * SECOND);
    let seconds = fraction(n % (60 * SECOND), SECOND);
    match (minutes / 60, minutes % 60) {
        (0, 0) => format!("{sign}{seconds}s"),
        (0, m) => format!("{sign}{m}m{seconds}s"),
        (h, m) => format!("{sign}{h}h{m}m{seconds}s"),
    }
}

/// n / unit as a decimal without trailing zeros; unit is a power of ten.
fn fraction(n: u64, unit: u64) -> String {
    let (whole, rest) = (n / unit, n % unit);
    if rest == 0 {
        return whole.to_string();
    }
    let width = unit.ilog10() as usize;
    let digits = format!("{rest:0width$}");
    format!("{whole}.{}", digits.trim_end_matches('0'))
}

/// Parses a duration such as `90m`, `1.5h` or `1h30m` into nanoseconds.
pub fn parse_duration(text: &str) -> Result<i64, String> {
    let invalid = || format!("time: invalid duration {}", quote(text));
    let (negative, mut s) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(invalid());
    }
    let digits = |s: &str| s.bytes().take_while(u8::is_ascii_digit).count();
    let mut total: u64 = 0;
    while !s.is_empty() {
        let (whole, rest) = s.split_at(digits(s));
        s = rest;
        let mut decimals = "";
        if let Some(rest) = s.strip_prefix('.') {
            (decimals, s) = rest.split_at(digits(rest));
        }
        if whole.is_empty() && decimals.is_empty() {
            return Err(invalid());
        }
        let end = s
            .find(|c: char| c == '.' || c.is_ascii_digit())
            .unwrap_or(s.len());
        let (unit_text, rest) = s.split_at(end);
        s = rest;
        let unit: u64 = match unit_text {
            "" => return Err(format!("time: missing unit in duration {}", quote(text))),
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => SECOND,
            "m" => 60 * SECOND,
            "h" => 3600 * SECOND,
            _ => {
                return Err(format!(
                    "time: unknown unit {} in duration {}",
                    quote(unit_text),
                    quote(text)
                ));
            }
        };
        let whole = match whole {
            "" => 0,
            _ => whole.parse::<u64>().map_err(|_| invalid())?,
        };
        let mut scale = unit as f64;
        let mut part = 0.0;
        for digit in decimals.bytes() {
            scale /= 10.0;
            part += f64::from(digit - b'0') * scale;
        }
        total = whole
            .checked_mul(unit)
            .and_then(|v| v.checked_add(part.round() as u64))
            .and_then(|v| v.checked_add(total))
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or_else(invalid)?;
    }
    let total = total as i64;
    Ok(if negative { -total } else { total })
}

/// Parses a decimal integer with an optional sign.
pub fn parse_int(text: &str) -> Result<i64, String> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let reason = if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        "invalid syntax"
    } else {
        match text.parse() {
            Ok(n) => return Ok(n),
            Err(_) => "value out of range",
        }
    };
    Err(format!("strconv.Atoi: parsing {}: {reason}", quote(text)))
}

/// Whether c is shown as it is in a quoted string.
fn printable(c: char) -> bool {
    if c.is_ascii() {
        return (' '..='~').contains(&c);
    }
    // escape_debug also escapes combining characters. The common ones (accents, emoji variations) can be shown.
    matches!(c, '\u{300}'..='\u{36f}' | '\u{fe00}'..='\u{fe0f}')
        || !c.is_whitespace() && c.escape_debug().next() == Some(c)
}

/// s in double quotes, with everything that is not printable escaped.
pub fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x07' => out.push_str("\\a"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\x0b' => out.push_str("\\v"),
            _ if printable(c) => out.push(c),
            _ if c.is_ascii() => out.push_str(&format!("\\x{:02x}", c as u32)),
            _ if (c as u32) < 0x1_0000 => out.push_str(&format!("\\u{:04x}", c as u32)),
            _ => out.push_str(&format!("\\U{:08x}", c as u32)),
        }
    }
    out.push('"');
    out
}

/// Whether a value in the log has to be quoted.
pub fn needs_quoting(s: &str) -> bool {
    s.is_empty()
        || s.chars()
            .any(|c| matches!(c, ' ' | '=' | '"') || !printable(c))
}

/// value as JSON on one line. `<`, `>` and `&` are escaped.
pub fn json(value: &impl Serialize) -> String {
    escape_html(serde_json::to_string(value))
}

/// value as indented JSON, with a newline in the end.
pub fn json_pretty(value: &impl Serialize) -> String {
    escape_html(serde_json::to_string_pretty(value)) + "\n"
}

fn escape_html(json: serde_json::Result<String>) -> String {
    let json = json.expect("the types have string keys and no serializer that fails");
    let mut out = String::with_capacity(json.len());
    // Only strings contain these characters, so they can be replaced anywhere.
    for c in json.chars() {
        match c {
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", c as u32))
            }
            _ => out.push(c),
        }
    }
    out
}

/// Lines whose cells are aligned in columns, two spaces apart. The last cell of a line is not padded.
#[derive(Debug, Default)]
pub struct Table {
    min_width: usize,
    rows: Vec<Vec<String>>,
}

impl Table {
    /// Columns are at least this wide, the gap included.
    pub fn with_min_width(min_width: usize) -> Table {
        Table {
            min_width,
            rows: Vec::new(),
        }
    }

    pub fn row<S: Into<String>>(&mut self, cells: impl IntoIterator<Item = S>) {
        self.rows.push(cells.into_iter().map(Into::into).collect());
    }
}

impl fmt::Display for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut widths: Vec<usize> = Vec::new();
        for row in &self.rows {
            for (i, cell) in row.iter().take(row.len().saturating_sub(1)).enumerate() {
                if i == widths.len() {
                    widths.push(self.min_width);
                }
                widths[i] = widths[i].max(cell.chars().count() + 2);
            }
        }
        for row in &self.rows {
            for (i, cell) in row.iter().enumerate() {
                if i + 1 == row.len() {
                    f.write_str(cell)?;
                } else {
                    write!(f, "{cell:<width$}", width = widths[i])?;
                }
            }
            f.write_char('\n')?;
        }
        Ok(())
    }
}
