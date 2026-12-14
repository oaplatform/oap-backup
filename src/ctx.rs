//! Cancellation and deadlines. A future that is simply dropped cannot clean up after itself (delete a pod, remove a
//! half-uploaded file), so everything that has to takes a [`Ctx`] and stops by itself.

use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::error::{Error, Result};

#[derive(Clone, Debug)]
pub struct Ctx {
    token: CancellationToken,
    deadline: Option<Instant>,
}

impl Ctx {
    /// A context that never ends.
    pub fn background() -> Ctx {
        Ctx::from_token(CancellationToken::new())
    }

    pub fn from_token(token: CancellationToken) -> Ctx {
        Ctx {
            token,
            deadline: None,
        }
    }

    /// The same context, which also ends `timeout` from now.
    pub fn with_timeout(&self, timeout: Duration) -> Ctx {
        let deadline = Instant::now().checked_add(timeout);
        Ctx {
            token: self.token.clone(),
            deadline: match (self.deadline, deadline) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
        }
    }

    /// A child that also ends when the guard is dropped.
    pub fn with_cancel(&self) -> (Ctx, DropGuard) {
        let token = self.token.child_token();
        let child = Ctx {
            token: token.clone(),
            deadline: self.deadline,
        };
        (child, token.drop_guard())
    }

    /// Why the context has ended, or None.
    pub fn err(&self) -> Option<Error> {
        if self.token.is_cancelled() {
            return Some(Error::canceled());
        }
        match self.deadline {
            Some(deadline) if Instant::now() >= deadline => Some(Error::deadline_exceeded()),
            _ => None,
        }
    }

    /// Waits until the context ends and returns why.
    pub async fn done(&self) -> Error {
        match self.deadline {
            Some(deadline) => tokio::select! {
                biased;
                () = self.token.cancelled() => Error::canceled(),
                () = tokio::time::sleep_until(deadline) => Error::deadline_exceeded(),
            },
            None => {
                self.token.cancelled().await;
                Error::canceled()
            }
        }
    }

    /// Runs `future`, dropping it when the context ends.
    pub async fn run<F: Future>(&self, future: F) -> Result<F::Output> {
        tokio::select! {
            biased;
            error = self.done() => Err(error),
            output = future => Ok(output),
        }
    }

    pub async fn sleep(&self, duration: Duration) -> Result<()> {
        self.run(tokio::time::sleep(duration)).await
    }
}
