//! The log: one line per record, `time=… level=… msg=… key=value …`, on stderr. A record that carries the attribute
//! `target` (a backup target, `<namespace>/<pod>`) is also kept in a [`Recorder`].

use std::fmt;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::clock::Time;
use crate::error::Error;
use crate::runlog::Recorder;
use crate::textfmt::{duration, needs_quoting, quote};

/// The attribute that assigns a record to a backup target.
pub const TARGET: &str = "target";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    pub fn name(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }

    /// Parses the value of --loglevel.
    pub fn parse(name: &str) -> Option<Level> {
        match name.to_lowercase().as_str() {
            "debug" => Some(Level::Debug),
            "info" | "" => Some(Level::Info),
            "warn" | "warning" => Some(Level::Warn),
            "error" => Some(Level::Error),
            _ => None,
        }
    }
}

/// The value of an attribute.
#[derive(Clone, Debug)]
pub enum Value {
    Text(String),
    Time(Time),
}

impl Value {
    /// For the log itself.
    fn log_text(&self) -> String {
        match self {
            Value::Text(s) if needs_quoting(s) => quote(s),
            Value::Text(s) => s.clone(),
            Value::Time(t) => t.rfc3339_millis(),
        }
    }

    /// For the lines of a target, which are for people: only values that would be ambiguous are quoted.
    fn line_text(&self) -> String {
        match self {
            Value::Text(s) if s.is_empty() || s.contains([' ', '\t', '\n', '"', '=']) => quote(s),
            Value::Text(s) => s.clone(),
            Value::Time(t) => t.rfc3339_seconds(),
        }
    }
}

macro_rules! value_from {
    ($($type:ty),*) => {$(
        impl From<$type> for Value {
            fn from(v: $type) -> Value {
                Value::Text(v.to_string())
            }
        }
    )*};
}
value_from!(
    &str, &String, bool, i32, i64, u16, u32, u64, usize, &Error, Error
);

impl From<String> for Value {
    fn from(v: String) -> Value {
        Value::Text(v)
    }
}

impl From<Duration> for Value {
    fn from(v: Duration) -> Value {
        Value::Text(duration(v))
    }
}

impl From<Time> for Value {
    fn from(v: Time) -> Value {
        Value::Time(v)
    }
}

pub type Attrs = Vec<(&'static str, Value)>;

/// Writes records. A clone made with [`Logger::with`] adds its attributes to every record.
#[derive(Clone)]
pub struct Logger {
    out: Arc<Mutex<Box<dyn Write + Send>>>,
    level: Level,
    recorder: Option<Arc<Recorder>>,
    attrs: Attrs,
}

impl fmt::Debug for Logger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Logger({:?})", self.level)
    }
}

impl Logger {
    pub fn new(
        out: impl Write + Send + 'static,
        level: Level,
        recorder: Option<Arc<Recorder>>,
    ) -> Logger {
        Logger {
            out: Arc::new(Mutex::new(Box::new(out))),
            level,
            recorder,
            attrs: Vec::new(),
        }
    }

    /// Drops everything.
    pub fn discard() -> Logger {
        Logger::new(std::io::sink(), Level::Error, None)
    }

    pub fn with(&self, attrs: Attrs) -> Logger {
        let mut logger = self.clone();
        logger.attrs.extend(attrs);
        logger
    }

    pub fn log(&self, level: Level, message: &str, attrs: Attrs) {
        if level < self.level {
            return;
        }
        let now = Time::now();
        let message_value = Value::from(message);
        let mut line = format!(
            "time={} level={} msg={}",
            now.rfc3339_millis(),
            level.name(),
            message_value.log_text()
        );
        let mut text = message.to_string();
        let mut target = None;
        for (key, value) in self.attrs.iter().chain(&attrs) {
            line.push_str(&format!(" {key}={}", value.log_text()));
            match value {
                Value::Text(v) if *key == TARGET => target = Some(v),
                _ => text.push_str(&format!(" {key}={}", value.line_text())),
            }
        }
        line.push('\n');
        if let (Some(recorder), Some(target)) = (&self.recorder, target) {
            recorder.add(target, now, level, text);
        }
        // There is nowhere to report that the log cannot be written.
        let _ = self
            .out
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_all(line.as_bytes());
    }
}

/// `info!(logger, "message", "key" => value, …)`
#[macro_export]
macro_rules! info {
    ($($args:tt)*) => { $crate::log!(Info, $($args)*) };
}

#[macro_export]
macro_rules! warn {
    ($($args:tt)*) => { $crate::log!(Warn, $($args)*) };
}

#[macro_export]
macro_rules! error {
    ($($args:tt)*) => { $crate::log!(Error, $($args)*) };
}

#[macro_export]
macro_rules! log {
    ($level:ident, $logger:expr, $message:expr $(, $key:expr => $value:expr)* $(,)?) => {
        $logger.log($crate::log::Level::$level, $message, $crate::attrs![$($key => $value),*])
    };
}

/// The attributes of a log record: `attrs!["key" => value, …]`.
#[macro_export]
macro_rules! attrs {
    ($($key:expr => $value:expr),* $(,)?) => {
        vec![$(($key, $crate::log::Value::from($value))),*]
    };
}
