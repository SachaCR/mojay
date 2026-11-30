//! Inter-process file locks, using `flock`.
//!
//! POSIX `fcntl` locks are never used: they are released as soon as the
//! process closes *any* descriptor on the file. A `flock` lock
//! belongs to the open file description: it is released when
//! *that* descriptor is closed, or by the OS if the process dies.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use rustix::fs::{FlockOperation, flock};
use rustix::io::Errno;

use crate::error::Result;

/// An exclusive lock, held for as long as the value lives.
#[derive(Debug)]
pub(crate) struct FileLock {
    file: File,
}

/// Result of an attempt to lock a file that must already exist.
#[derive(Debug)]
pub(crate) enum Probe {
    /// The file does not exist (or no longer exists).
    Missing,
    /// Someone holds the lock.
    Held,
    /// Nobody was holding it: it is now ours.
    Acquired(FileLock),
}

impl FileLock {
    /// Tries to take the exclusive lock on `path` (created if needed), without waiting.
    /// Returns `None` if someone else holds it, including in this process.
    pub(crate) fn try_exclusive(path: &Path) -> Result<Option<Self>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        Self::try_lock(file)
    }

    /// Like [`try_exclusive`](Self::try_exclusive), but never creates the
    /// file: used to find out whether a file's owner is still alive.
    pub(crate) fn probe(path: &Path) -> Result<Probe> {
        let file = match OpenOptions::new().read(true).write(true).open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Probe::Missing),
            Err(e) => return Err(e.into()),
        };
        Ok(match Self::try_lock(file)? {
            Some(lock) => Probe::Acquired(lock),
            None => Probe::Held,
        })
    }

    fn try_lock(file: File) -> Result<Option<Self>> {
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(Some(Self { file })),
            Err(Errno::WOULDBLOCK) => Ok(None),
            Err(errno) => Err(io::Error::from(errno).into()),
        }
    }
}

/// A shared lock, held for as long as the value lives: any number of holders
/// at once, but never alongside an exclusive [`FileLock`] on the same file.
/// It marks a topic as in use (see `topic.lock`).
#[derive(Debug)]
pub(crate) struct SharedLock {
    file: File,
}

/// How many times [`SharedLock::try_shared`] starts over when the file was
/// replaced while it took the lock: each time takes a whole deletion and
/// re-creation by another process.
const SHARED_LOCK_ATTEMPTS: u32 = 3;

impl SharedLock {
    /// Tries to take a shared lock on `path`, which must exist, without waiting.
    ///
    /// Returns `None` if the file does not exist, or if an exclusive lock is
    /// held on it. Once locked, the file must still be the one at `path`
    /// (same inode): otherwise it was deleted, maybe re-created, between
    /// opening and locking it, and the attempt starts over.
    pub(crate) fn try_shared(path: &Path) -> Result<Option<Self>> {
        for _ in 0..SHARED_LOCK_ATTEMPTS {
            let file = match OpenOptions::new().read(true).open(path) {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            match flock(&file, FlockOperation::NonBlockingLockShared) {
                Ok(()) => {}
                Err(Errno::WOULDBLOCK) => return Ok(None),
                Err(errno) => return Err(io::Error::from(errno).into()),
            }
            let lock = Self { file };
            if lock.is_still_at(path)? {
                return Ok(Some(lock));
            }
        }
        Ok(None)
    }

    fn is_still_at(&self, path: &Path) -> Result<bool> {
        let ours = self.file.metadata()?;
        match fs::metadata(path) {
            Ok(current) => Ok(current.dev() == ours.dev() && current.ino() == ours.ino()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}

impl Drop for SharedLock {
    /// Unlocks explicitly, for the same reason as [`FileLock`].
    fn drop(&mut self) {
        let _ = flock(&self.file, FlockOperation::Unlock);
    }
}

/// A lock file kept open, locked and unlocked many times: one partition's
/// write lock, taken for each batch of messages.
///
/// Each value opens its own file description, so two values exclude each
/// other even within one process.
#[derive(Debug)]
pub(crate) struct WriteLock {
    file: File,
}

/// The lock is held for as long as the guard lives.
#[derive(Debug)]
pub(crate) struct WriteGuard<'a> {
    file: &'a File,
}

impl WriteLock {
    /// Opens (and creates if needed) the lock file at `path`, without locking it.
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        Ok(Self { file })
    }

    /// Waits until the lock is free, then takes it.
    pub(crate) fn acquire(&self) -> Result<WriteGuard<'_>> {
        loop {
            match flock(&self.file, FlockOperation::LockExclusive) {
                Ok(()) => return Ok(WriteGuard { file: &self.file }),
                // Interrupted by a signal: wait again.
                Err(Errno::INTR) => {}
                Err(errno) => return Err(io::Error::from(errno).into()),
            }
        }
    }
}

impl Drop for WriteGuard<'_> {
    /// Unlocks explicitly, for the same reason as [`FileLock`].
    fn drop(&mut self) {
        let _ = flock(self.file, FlockOperation::Unlock);
    }
}

impl Drop for FileLock {
    /// Explicitly unlocks before closing the file.
    ///
    /// Closing the descriptor is not enough: if another thread has just spawned
    /// a subprocess (`fork`), the child shares the same open file
    /// description until its `exec`, and the lock would survive until then. `LOCK_UN`
    /// releases the lock for all copies at once.
    fn drop(&mut self) {
        // A failure here has no remedy: closing the file, right
        // afterwards, releases the lock in the common case.
        let _ = flock(&self.file, FlockOperation::Unlock);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_is_exclusive_until_dropped() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("writer.lock");
        let first = FileLock::try_exclusive(&path).unwrap();
        assert!(first.is_some());
        assert!(FileLock::try_exclusive(&path).unwrap().is_none());
        drop(first);
        assert!(FileLock::try_exclusive(&path).unwrap().is_some());
    }

    #[test]
    fn write_lock_excludes_other_holders_until_the_guard_is_dropped() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("write.lock");
        let first = WriteLock::open(&path).unwrap();
        let second = WriteLock::open(&path).unwrap();

        let guard = first.acquire().unwrap();
        assert!(FileLock::try_exclusive(&path).unwrap().is_none());
        drop(guard);
        let guard = second.acquire().unwrap();
        assert!(FileLock::try_exclusive(&path).unwrap().is_none());
        drop(guard);
        // Locked and unlocked again: the same lock file is reusable.
        drop(first.acquire().unwrap());
        assert!(FileLock::try_exclusive(&path).unwrap().is_some());
    }

    #[test]
    fn shared_locks_coexist_and_exclude_an_exclusive_one() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("topic.lock");
        assert!(
            SharedLock::try_shared(&path).unwrap().is_none(),
            "missing file"
        );
        fs::write(&path, b"").unwrap();

        let first = SharedLock::try_shared(&path).unwrap().unwrap();
        let second = SharedLock::try_shared(&path).unwrap().unwrap();
        assert!(FileLock::try_exclusive(&path).unwrap().is_none());
        drop(first);
        assert!(FileLock::try_exclusive(&path).unwrap().is_none());
        drop(second);

        let exclusive = FileLock::try_exclusive(&path).unwrap().unwrap();
        assert!(SharedLock::try_shared(&path).unwrap().is_none());
        drop(exclusive);
        assert!(SharedLock::try_shared(&path).unwrap().is_some());
    }

    #[test]
    fn a_shared_lock_is_refused_on_a_replaced_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("topic.lock");
        fs::write(&path, b"").unwrap();
        let lock = SharedLock::try_shared(&path).unwrap().unwrap();
        assert!(lock.is_still_at(&path).unwrap());

        fs::remove_file(&path).unwrap();
        assert!(!lock.is_still_at(&path).unwrap(), "deleted");
        fs::write(&path, b"").unwrap();
        assert!(
            !lock.is_still_at(&path).unwrap(),
            "re-created: another inode"
        );
    }

    #[test]
    fn probe_tells_missing_held_and_free_apart() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("member.lock");
        assert!(matches!(FileLock::probe(&path).unwrap(), Probe::Missing));
        assert!(!path.exists(), "the probe never creates the file");

        let held = FileLock::try_exclusive(&path).unwrap().unwrap();
        assert!(matches!(FileLock::probe(&path).unwrap(), Probe::Held));
        drop(held);
        assert!(matches!(
            FileLock::probe(&path).unwrap(),
            Probe::Acquired(_)
        ));
    }
}
