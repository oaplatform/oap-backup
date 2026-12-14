//! How much data a running backup has sent to the backup storage.

use std::sync::{Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};

/// The progress of a backup at one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Snapshot {
    /// Everything the current attempt has sent to the storage: the finished files plus the sent part of the file that
    /// is uploading now. It is the size of the stored data, after compression.
    pub uploaded_bytes: i64,
    /// The files the current attempt has finished.
    pub files_uploaded: i64,
}

/// Collects the progress of one backup run.
#[derive(Debug, Default)]
pub struct Tracker(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    /// The size of the files finished by the current attempt.
    done: i64,
    files: i64,
    /// Belongs to the file that is uploading now. Its size is not known until it is done: the backup is still being
    /// made.
    sent: i64,
}

impl Tracker {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts a new attempt: all counters go back to zero.
    pub fn reset(&self) {
        *self.lock() = State::default();
    }

    /// Begins the upload of a file. What a previous, unfinished upload sent is dropped.
    pub fn start_upload(&self) {
        self.lock().sent = 0;
    }

    /// Records that n bytes of the current file have been sent in total. A store may resend data after an error, so
    /// the count can be too high until [`Tracker::file_done`] corrects it.
    pub fn set_uploaded(&self, n: i64) {
        self.lock().sent = n;
    }

    /// Marks the current file as completely uploaded.
    pub fn file_done(&self, size: i64) {
        let mut s = self.lock();
        s.done += size;
        s.files += 1;
        s.sent = 0;
    }

    pub fn snapshot(&self) -> Snapshot {
        let s = self.lock();
        Snapshot {
            uploaded_bytes: s.done + s.sent,
            files_uploaded: s.files,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker() {
        let t = Tracker::default();
        let want = |step: &str, uploaded_bytes, files_uploaded| {
            assert_eq!(
                t.snapshot(),
                Snapshot {
                    uploaded_bytes,
                    files_uploaded
                },
                "{step}"
            );
        };
        want("new", 0, 0);
        t.start_upload();
        want("upload started", 0, 0);
        t.set_uploaded(400);
        want("uploading", 400, 0);
        // A store that resends data pushes the count over the file size, which file_done corrects.
        t.set_uploaded(1300);
        want("resent", 1300, 0);
        t.file_done(1000);
        want("file done", 1000, 1);
        // A second file adds to the total.
        t.start_upload();
        t.set_uploaded(10);
        t.set_uploaded(20);
        want("second file", 1020, 1);
        t.file_done(50);
        want("second file done", 1050, 2);
        // A failed upload: the next file does not inherit its partial count.
        t.start_upload();
        t.set_uploaded(100);
        want("third file", 1150, 2);
        t.start_upload();
        want("after a failed file", 1050, 2);
        t.reset();
        want("reset", 0, 0);
    }
}
