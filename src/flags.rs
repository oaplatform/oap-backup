//! Command-line flags: `--name=value`, `--name value`, and the same with one dash.

use std::fmt;

use crate::textfmt::{self, Table, quote};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlagError {
    /// `-h` or `--help`.
    Help,
    Invalid(String),
}

impl fmt::Display for FlagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FlagError::Help => f.write_str("flag: help requested"),
            FlagError::Invalid(text) => f.write_str(text),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Value {
    String(String),
    Bool(bool),
    Int(i64),
    /// Nanoseconds. It may be negative.
    Duration(i64),
    /// A string flag that can be given more than once.
    List(Vec<String>),
}

#[derive(Debug)]
struct Flag {
    name: &'static str,
    /// What the value is, in the usage.
    unit: &'static str,
    usage: &'static str,
    value: Value,
}

/// The flags of one command. The getters panic for a flag that is not defined with that type.
#[derive(Debug, Default)]
pub struct Flags(Vec<Flag>);

impl Flags {
    pub fn string(&mut self, name: &'static str, default: &str, usage: &'static str) {
        self.0.push(Flag {
            name,
            unit: "string",
            usage,
            value: Value::String(default.into()),
        });
    }

    pub fn bool(&mut self, name: &'static str, usage: &'static str) {
        self.0.push(Flag {
            name,
            unit: "",
            usage,
            value: Value::Bool(false),
        });
    }

    pub fn int(&mut self, name: &'static str, default: i64, usage: &'static str) {
        self.0.push(Flag {
            name,
            unit: "int",
            usage,
            value: Value::Int(default),
        });
    }

    pub fn duration(&mut self, name: &'static str, seconds: i64, usage: &'static str) {
        self.0.push(Flag {
            name,
            unit: "duration",
            usage,
            value: Value::Duration(seconds * 1_000_000_000),
        });
    }

    pub fn list(&mut self, name: &'static str, usage: &'static str) {
        self.0.push(Flag {
            name,
            unit: "string",
            usage,
            value: Value::List(Vec::new()),
        });
    }

    /// Names the value of the flag defined last, in the usage.
    pub fn unit(&mut self, unit: &'static str) {
        if let Some(flag) = self.0.last_mut() {
            flag.unit = unit;
        }
    }

    fn value(&self, name: &str) -> &Value {
        match self.0.iter().find(|f| f.name == name) {
            Some(flag) => &flag.value,
            None => panic!("flag --{name} is not defined"),
        }
    }

    pub fn get_string(&self, name: &str) -> String {
        match self.value(name) {
            Value::String(v) => v.clone(),
            v => panic!("--{name} is {v:?}"),
        }
    }

    pub fn get_bool(&self, name: &str) -> bool {
        match self.value(name) {
            Value::Bool(v) => *v,
            v => panic!("--{name} is {v:?}"),
        }
    }

    pub fn get_int(&self, name: &str) -> i64 {
        match self.value(name) {
            Value::Int(v) => *v,
            v => panic!("--{name} is {v:?}"),
        }
    }

    /// In nanoseconds.
    pub fn get_duration(&self, name: &str) -> i64 {
        match self.value(name) {
            Value::Duration(v) => *v,
            v => panic!("--{name} is {v:?}"),
        }
    }

    pub fn get_list(&self, name: &str) -> Vec<String> {
        match self.value(name) {
            Value::List(v) => v.clone(),
            v => panic!("--{name} is {v:?}"),
        }
    }

    /// Parses flags up to the first argument that is none, or `--`, and returns the arguments from there.
    pub fn parse<'a>(&mut self, mut args: &'a [String]) -> Result<&'a [String], FlagError> {
        while let Some((arg, rest)) = args.split_first() {
            if arg.len() < 2 || !arg.starts_with('-') {
                break;
            }
            args = rest;
            if arg == "--" {
                break;
            }
            let body = arg.strip_prefix("--").unwrap_or(&arg[1..]);
            if body.is_empty() || body.starts_with(['-', '=']) {
                return Err(FlagError::Invalid(format!("bad flag syntax: {arg}")));
            }
            let (name, mut value) = match body.split_once('=') {
                Some((name, value)) => (name, Some(value)),
                None => (body, None),
            };
            let Some(flag) = self.0.iter_mut().find(|f| f.name == name) else {
                return Err(match name {
                    "h" | "help" => FlagError::Help,
                    _ => FlagError::Invalid(format!("flag provided but not defined: -{name}")),
                });
            };
            if value.is_none() && !matches!(flag.value, Value::Bool(_)) {
                let Some((next, rest)) = args.split_first() else {
                    return Err(FlagError::Invalid(format!(
                        "flag needs an argument: -{name}"
                    )));
                };
                value = Some(next);
                args = rest;
            }
            let text = value.unwrap_or("true");
            let invalid = || {
                FlagError::Invalid(format!(
                    "invalid value {} for flag -{name}: parse error",
                    quote(text)
                ))
            };
            match &mut flag.value {
                Value::String(v) => *v = text.into(),
                Value::List(v) => v.push(text.into()),
                Value::Int(v) => *v = parse_int(text).ok_or_else(invalid)?,
                Value::Duration(v) => *v = textfmt::parse_duration(text).map_err(|_| invalid())?,
                Value::Bool(v) => {
                    *v = parse_bool(text).ok_or_else(|| {
                        FlagError::Invalid(format!(
                            "invalid boolean value {} for -{name}: parse error",
                            quote(text)
                        ))
                    })?;
                }
            }
        }
        Ok(args)
    }

    /// The flags, one per line with type, description and default, sorted by name.
    pub fn usage(&self) -> String {
        let mut flags: Vec<&Flag> = self.0.iter().collect();
        flags.sort_by_key(|f| f.name);
        let mut table = Table::default();
        for f in flags {
            let mut name = format!("  --{}", f.name);
            if !f.unit.is_empty() {
                name = format!("{name} {}", f.unit);
            }
            let default = match &f.value {
                Value::String(v) => v.clone(),
                Value::Int(v) => v.to_string(),
                Value::Duration(v) => textfmt::duration_nanos(*v),
                Value::Bool(_) | Value::List(_) => String::new(),
            };
            let usage = match default.as_str() {
                "" => f.usage.to_string(),
                _ => format!("{} (default {default})", f.usage),
            };
            table.row([name, usage]);
        }
        table.to_string()
    }
}

pub fn parse_bool(text: &str) -> Option<bool> {
    match text {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

/// Parses an integer, also as 0x, 0o or 0b.
fn parse_int(text: &str) -> Option<i64> {
    let (sign, digits) = match text.as_bytes().first()? {
        b'-' => ("-", &text[1..]),
        b'+' => ("", &text[1..]),
        _ => ("", text),
    };
    let (radix, digits) = match digits.get(..2) {
        Some("0x" | "0X") => (16, &digits[2..]),
        Some("0o" | "0O") => (8, &digits[2..]),
        Some("0b" | "0B") => (2, &digits[2..]),
        _ => (10, digits),
    };
    if !digits.starts_with(|c: char| c.is_ascii_alphanumeric()) {
        return None;
    }
    i64::from_str_radix(&format!("{sign}{digits}"), radix).ok()
}
