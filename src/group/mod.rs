//! Serverless consumer groups: the file system acts as the coordinator.
//!
//! ```text
//! groups/<group>/
//!   members/<id>.lock             # flock held = live member
//!   partitions/<topic>-<p>.lock   # flock held = partition owned by a member
//!   offsets.lock                  # flock held while a member writes a commit
//!   offsets/<topic>               # the group's committed offsets, all partitions
//! ```
//!
//! Every consumer belongs to a group; a standalone consumer is the only member
//! of the group named after it.
//!
//! The live members share the partitions (see [`Consumer`]):
//! the member of rank r among N live members owns ⌊P / N⌋ of them, plus one if
//! r < P mod N.

mod config;
mod consumer;
mod describe;
mod membership;
mod offsets;
mod quota;
mod reset;
mod session;

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

pub use config::{ConsumerConfig, StartFrom};
pub use consumer::{Consumer, ConsumerRecord, RebalanceEvent};
pub use describe::CommittedOffset;
pub(crate) use describe::committed_offsets;
pub(crate) use reset::reset_offsets;
pub use reset::{OffsetChange, ResetTo};

use crate::durable::sync_dir;
use crate::error::Result;
use crate::lock::WriteLock;
use crate::topic::validate_name;

/// The paths of a group.
#[derive(Debug, Clone)]
struct GroupPaths {
    dir: PathBuf,
}

impl GroupPaths {
    /// The directory of group `name`, created if needed.
    fn open(groups_dir: &Path, name: &str) -> Result<Self> {
        validate_name(name)?;
        let dir = groups_dir.join(name);
        fs::create_dir_all(dir.join("partitions"))?;
        fs::create_dir_all(dir.join("offsets"))?;
        Ok(Self { dir })
    }

    fn partition_lock(&self, topic: &str, partition: u32) -> PathBuf {
        self.dir
            .join("partitions")
            .join(format!("{topic}-{partition}.lock"))
    }

    fn committed_offsets(&self, topic: &str) -> PathBuf {
        self.dir.join("offsets").join(topic)
    }

    fn offsets_lock(&self) -> PathBuf {
        self.dir.join("offsets.lock")
    }
}

/// Removes everything groups keep about a deleted topic: their committed
/// offsets and their partition lock files. Otherwise a topic recreated
/// under the same name would resume at the old offsets.
///
/// Each group is changed under its `offsets.lock`, like a commit. No member
/// holds a partition of the topic: it would have the topic open.
pub(crate) fn forget_topic(groups_dir: &Path, topic: &str) -> Result<()> {
    let entries = match fs::read_dir(groups_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            forget_topic_in_group(&GroupPaths { dir: entry.path() }, topic)?;
        }
    }
    Ok(())
}

fn forget_topic_in_group(paths: &GroupPaths, topic: &str) -> Result<()> {
    let lock = WriteLock::open(&paths.offsets_lock())?;
    let _guard = lock.acquire()?;
    if remove_if_present(&paths.committed_offsets(topic))? {
        sync_dir(&paths.dir.join("offsets"))?;
    }
    let partitions_dir = paths.dir.join("partitions");
    let entries = match fs::read_dir(&partitions_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let mut removed = false;
    for entry in entries {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| is_partition_lock_of(name, topic))
        {
            removed |= remove_if_present(&entry.path())?;
        }
    }
    if removed {
        sync_dir(&partitions_dir)?;
    }
    Ok(())
}

/// `<topic>-<partition>.lock`. Topic names may contain "-": "a-1-0.lock" is
/// partition 0 of "a-1", not a partition of "a".
fn is_partition_lock_of(file_name: &str, topic: &str) -> bool {
    file_name
        .strip_suffix(".lock")
        .and_then(|stem| stem.rsplit_once('-'))
        .is_some_and(|(name, partition)| {
            name == topic && !partition.is_empty() && partition.bytes().all(|b| b.is_ascii_digit())
        })
}

/// Removes a file; `false` if it was already gone.
fn remove_if_present(path: &Path) -> Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::is_partition_lock_of;

    #[test]
    fn partition_lock_names_are_matched_exactly() {
        assert!(is_partition_lock_of("a-0.lock", "a"));
        assert!(is_partition_lock_of("a-12.lock", "a"));
        assert!(is_partition_lock_of("a-1-0.lock", "a-1"));
        assert!(
            !is_partition_lock_of("a-1-0.lock", "a"),
            "partition 0 of a-1"
        );
        assert!(!is_partition_lock_of("ab-0.lock", "a"));
        assert!(!is_partition_lock_of("a-.lock", "a"));
        assert!(!is_partition_lock_of("a-0", "a"));
    }
}
