//! The error of everything that only needs a text for people.

use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Other,
    /// The context was cancelled.
    Canceled,
    /// The context reached its deadline.
    DeadlineExceeded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    text: String,
    kind: Kind,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn new(text: impl Into<String>) -> Error {
        Error {
            text: text.into(),
            kind: Kind::Other,
        }
    }

    pub fn canceled() -> Error {
        Error {
            text: "context canceled".into(),
            kind: Kind::Canceled,
        }
    }

    pub fn deadline_exceeded() -> Error {
        Error {
            text: "context deadline exceeded".into(),
            kind: Kind::DeadlineExceeded,
        }
    }

    pub fn kind(&self) -> Kind {
        self.kind
    }

    /// Puts `prefix: ` before the text and keeps the kind.
    pub fn context(self, prefix: impl fmt::Display) -> Error {
        Error {
            text: format!("{prefix}: {}", self.text),
            kind: self.kind,
        }
    }

    /// Replaces the text and keeps the kind.
    pub fn with_text(self, text: impl Into<String>) -> Error {
        Error {
            text: text.into(),
            kind: self.kind,
        }
    }

    /// All errors as one, a line each. The kind is the one of the first error that has any.
    pub fn join(errors: impl IntoIterator<Item = Error>) -> Option<Error> {
        errors.into_iter().reduce(|a, b| Error {
            text: format!("{}\n{}", a.text, b.text),
            kind: if a.kind == Kind::Other {
                b.kind
            } else {
                a.kind
            },
        })
    }

    /// The texts of `error` and of everything that caused it.
    pub fn chain(error: &(dyn std::error::Error + 'static)) -> Error {
        let mut text = error.to_string();
        let mut source = error.source();
        while let Some(cause) = source {
            let cause_text = cause.to_string();
            if !text.contains(&cause_text) {
                text = format!("{text}: {cause_text}");
            }
            source = cause.source();
        }
        Error::new(text)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl std::error::Error for Error {}

/// `bail!("...")` returns an [`Error`] with the formatted text.
#[macro_export]
macro_rules! bail {
    ($($arg:tt)*) => {
        return Err($crate::error::Error::new(format!($($arg)*)).into())
    };
}
