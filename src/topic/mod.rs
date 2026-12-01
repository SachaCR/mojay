//! Topics: one directory per topic, with its partitions, its metadata and
//! the state its writers and readers share.
//!
//! ```text
//! topics/<topic>/
//!   meta.toml          # format, number of partitions and log configuration
//!   topic.lock         # shared flock held by each open producer and reader
//!   partitions.state   # per partition: read limit and writer state, shared via mmap
//!   p0/ p1/ ...        # one PartitionLog per partition
//!     write.lock       # flock taken by a writer while it writes a batch
//!     flush.lock       # flock taken while flushing to disk (group commit)
//! ```
//!
//! - [`Producer`]: a writer. Any number of them, in any process: they take
//!   turns on each partition through its write lock.
//! - [`TopicReader`]: a reader that never waits for a lock, as many as you like.
//!
//! Both hold a shared lock on `topic.lock` while they are open: deleting a
//! topic takes it exclusively, so it is refused while the topic is in use.

mod background_sync;
mod broadcast;
mod describe;
mod producer;
mod reader;

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) use describe::describe;
pub use describe::{PartitionDescription, SegmentDescription, TopicDescription};
pub use producer::Producer;
pub use reader::TopicReader;

use crate::durable::{sync_dir, write_atomic};
use crate::error::{Error, Result, corrupt};
use crate::lock::{FileLock, SharedLock, WriteLock};
use crate::log::{FsyncPolicy, LogConfig, Retention};
use crate::meta::{self, Meta, Value};
use crate::partition_state;

const META_FILE: &str = "meta.toml";
/// In the topics directory: held while creating or deleting a topic. Its
/// name starts with ".", which no topic name can.
const ADMIN_LOCK_FILE: &str = ".admin.lock";
/// Prefix of a topic directory being deleted (renamed before removal).
const DELETING_PREFIX: &str = ".deleting-";
const STATE_FILE: &str = "partitions.state";
const WRITE_LOCK_FILE: &str = "write.lock";
/// Taken by `Always` producers while flushing to disk (group commit).
const FLUSH_LOCK_FILE: &str = "flush.lock";
/// Shared by each open producer and reader; exclusive to delete the topic.
pub(crate) const USE_LOCK_FILE: &str = "topic.lock";
/// Version 3: `topic.lock`. Version 2: several writers per topic,
/// `partitions.state` instead of `read_limits`.
const META_FORMAT_VERSION: u64 = 3;
const MAX_PARTITIONS: u32 = 10_000;
/// Same as Kafka: beyond this, some file systems reject the name.
const MAX_NAME_LEN: usize = 249;

/// Configuration of a topic, fixed at creation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicConfig {
    /// Number of partitions. Fixed: adding some would change the partition of every key.
    pub partitions: u32,
    /// Log configuration of each partition.
    pub log: LogConfig,
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self {
            partitions: 1,
            log: LogConfig::default(),
        }
    }
}

impl TopicConfig {
    fn validate(&self) -> Result<()> {
        if !(1..=MAX_PARTITIONS).contains(&self.partitions) {
            return Err(Error::InvalidConfig(format!(
                "the number of partitions must be between 1 and {MAX_PARTITIONS}"
            )));
        }
        self.log.validate()
    }
}

fn partition_dir(topic_dir: &Path, partition: u32) -> PathBuf {
    topic_dir.join(format!("p{partition}"))
}

/// Checks that a topic or group name is usable as a directory name, everywhere.
pub(crate) fn validate_name(name: &str) -> Result<()> {
    let invalid = |reason: &str| Error::InvalidName {
        name: name.to_string(),
        reason: reason.to_string(),
    };
    if name.is_empty() || name.len() > MAX_NAME_LEN {
        return Err(invalid("between 1 and 249 characters"));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(invalid(
            "only a-z, A-Z, 0-9, \".\", \"_\" and \"-\" are allowed",
        ));
    }
    if name.starts_with('.') {
        // Names starting with "." are reserved for temporary creation directories.
        return Err(invalid("cannot start with \".\""));
    }
    Ok(())
}

/// The lock that serializes creations and deletions of topics, in all
/// processes. Take it with [`WriteLock::acquire`]: each holds it a few
/// milliseconds.
pub(crate) fn admin_lock(topics_dir: &Path) -> Result<WriteLock> {
    WriteLock::open(&topics_dir.join(ADMIN_LOCK_FILE))
}

/// A topic renamed out of the way, its files not yet removed.
#[derive(Debug)]
pub(crate) struct Deletion {
    topic: String,
    dir: PathBuf,
}

impl Deletion {
    /// The name of the deleted topic.
    pub(crate) fn topic(&self) -> &str {
        &self.topic
    }

    /// Removes the renamed directory and everything in it.
    pub(crate) fn finish(self) -> Result<()> {
        match fs::remove_dir_all(&self.dir) {
            Ok(()) => Ok(()),
            // Finished by another process meanwhile.
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

/// Makes a topic disappear: refused while it is in use, then renamed to a
/// `.deleting-*` directory, ignored by the listing. Its name is free again.
///
/// Call under the [`admin_lock`]. The caller removes what refers to the topic
/// (committed offsets), then calls [`Deletion::finish`].
pub(crate) fn begin_delete(topics_dir: &Path, name: &str) -> Result<Deletion> {
    validate_name(name)?;
    let dir = topics_dir.join(name);
    if !dir.is_dir() {
        return Err(Error::UnknownTopic(name.to_string()));
    }
    // Created if missing: a topic of an older format has none.
    let Some(_exclusive) = FileLock::try_exclusive(&dir.join(USE_LOCK_FILE))? else {
        return Err(Error::TopicInUse(name.to_string()));
    };
    let deleting = topics_dir.join(format!(
        "{DELETING_PREFIX}{name}-{}-{}",
        std::process::id(),
        unique_nanos()
    ));
    fs::rename(&dir, &deleting)?;
    sync_dir(topics_dir)?;
    Ok(Deletion {
        topic: name.to_string(),
        dir: deleting,
    })
}

/// The deletions interrupted by a crash, after their rename: they still have
/// to be finished. Call under the [`admin_lock`].
pub(crate) fn interrupted_deletions(topics_dir: &Path) -> Result<Vec<Deletion>> {
    let mut deletions = Vec::new();
    for entry in fs::read_dir(topics_dir)? {
        let entry = entry?;
        let Ok(file_name) = entry.file_name().into_string() else {
            continue;
        };
        // `.deleting-<topic>-<pid>-<nanos>`: the topic name may contain "-".
        let Some(rest) = file_name.strip_prefix(DELETING_PREFIX) else {
            continue;
        };
        let mut parts = rest.rsplitn(3, '-');
        let (Some(_nanos), Some(_pid), Some(topic)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if validate_name(topic).is_ok() && entry.file_type()?.is_dir() {
            deletions.push(Deletion {
                topic: topic.to_string(),
                dir: entry.path(),
            });
        }
    }
    Ok(deletions)
}

fn unique_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

/// Creates a topic atomically: it appears complete, or not at all.
///
/// Everything is prepared in a temporary directory, made durable, then renamed.
pub(crate) fn create(topics_dir: &Path, name: &str, config: &TopicConfig) -> Result<()> {
    validate_name(name)?;
    config.validate()?;
    let final_dir = topics_dir.join(name);
    if final_dir.exists() {
        return Err(Error::TopicExists(name.to_string()));
    }

    let tmp = topics_dir.join(format!(
        ".creating-{name}-{}-{}",
        std::process::id(),
        unique_nanos()
    ));
    let result = prepare(&tmp, config).and_then(|()| match fs::rename(&tmp, &final_dir) {
        Ok(()) => sync_dir(topics_dir),
        // Another process created the same topic in the meantime.
        Err(e) if final_dir.exists() || e.kind() == io::ErrorKind::DirectoryNotEmpty => {
            Err(Error::TopicExists(name.to_string()))
        }
        Err(e) => Err(e.into()),
    });
    if result.is_err() {
        // Best-effort cleanup: a "."-prefixed leftover is ignored by the topic listing.
        let _ = fs::remove_dir_all(&tmp);
    }
    result
}

/// Fills the temporary directory of a new topic.
fn prepare(dir: &Path, config: &TopicConfig) -> Result<()> {
    fs::create_dir(dir)?;
    write_atomic(&dir.join(META_FILE), encode_config(config).as_bytes())?;
    fs::File::create(dir.join(USE_LOCK_FILE))?;
    partition_state::create(&dir.join(STATE_FILE), config.partitions)?;
    for partition in 0..config.partitions {
        fs::create_dir(partition_dir(dir, partition))?;
    }
    sync_dir(dir)
}

fn encode_config(config: &TopicConfig) -> String {
    let (fsync, interval_ms) = match config.log.fsync {
        FsyncPolicy::Always => ("always", None),
        FsyncPolicy::Interval(d) => ("interval", Some(d.as_millis() as u64)),
        FsyncPolicy::Never => ("never", None),
    };
    let mut entries = vec![
        ("format_version", Value::Int(META_FORMAT_VERSION)),
        ("partitions", Value::Int(u64::from(config.partitions))),
        (
            "segment_max_bytes",
            Value::Int(config.log.segment_max_bytes),
        ),
        (
            "index_interval_bytes",
            Value::Int(config.log.index_interval_bytes),
        ),
        ("fsync", Value::Str(fsync.to_string())),
        (
            "max_message_bytes",
            Value::Int(config.log.max_message_bytes),
        ),
    ];
    if let Some(ms) = interval_ms {
        entries.push(("fsync_interval_ms", Value::Int(ms)));
    }
    // Optional keys: a meta.toml without them means "no retention".
    if let Some(bytes) = config.log.retention.max_bytes {
        entries.push(("retention_bytes", Value::Int(bytes)));
    }
    if let Some(age) = config.log.retention.max_age {
        entries.push(("retention_ms", Value::Int(age.as_millis() as u64)));
    }
    meta::format("Mojay topic metadata. Do not edit by hand.", &entries)
}

/// Marks the topic as in use for as long as the lock lives: it cannot be
/// deleted meanwhile.
///
/// A topic being deleted, or already deleted, is unknown. A topic of an older
/// format has no `topic.lock`: its format is reported instead.
fn lock_in_use(topic_dir: &Path, name: &str) -> Result<SharedLock> {
    match SharedLock::try_shared(&topic_dir.join(USE_LOCK_FILE))? {
        Some(lock) => Ok(lock),
        None => match load_config(topic_dir) {
            Err(error @ Error::Corrupt { .. }) => Err(error),
            _ => Err(Error::UnknownTopic(name.to_string())),
        },
    }
}

/// Reads the configuration of an existing topic.
fn load_config(topic_dir: &Path) -> Result<TopicConfig> {
    let path = topic_dir.join(META_FILE);
    let text = fs::read_to_string(&path)?;
    let meta = Meta::parse(&path, &text)?;
    meta.only(&[
        "format_version",
        "partitions",
        "segment_max_bytes",
        "index_interval_bytes",
        "fsync",
        "fsync_interval_ms",
        "retention_bytes",
        "retention_ms",
        "max_message_bytes",
    ])?;
    let version = meta.int("format_version")?;
    if version == 1 {
        // No migration: the project is young, and a v1 topic only allows one writer.
        return Err(corrupt(
            &path,
            "topic created by an older Mojay (format version 1, single writer): recreate it",
        ));
    }
    if version == 2 {
        // No migration either: an older Mojay could still use a v2 topic
        // without taking `topic.lock`. It can be deleted, then recreated.
        return Err(corrupt(
            &path,
            "topic created by an older Mojay (format version 2, no topic.lock): delete and recreate it",
        ));
    }
    if version != META_FORMAT_VERSION {
        return Err(corrupt(
            &path,
            format!("unsupported format version {version}"),
        ));
    }
    let fsync = match meta.str("fsync")? {
        "always" => FsyncPolicy::Always,
        "never" => FsyncPolicy::Never,
        "interval" => FsyncPolicy::Interval(Duration::from_millis(meta.int("fsync_interval_ms")?)),
        other => {
            return Err(corrupt(&path, format!("unknown fsync policy \"{other}\"")));
        }
    };
    let partitions = u32::try_from(meta.int("partitions")?)
        .map_err(|_| corrupt(&path, "number of partitions too large"))?;
    let config = TopicConfig {
        partitions,
        log: LogConfig {
            segment_max_bytes: meta.int("segment_max_bytes")?,
            index_interval_bytes: meta.int("index_interval_bytes")?,
            fsync,
            // Optional: topics created before the limit existed get the default.
            max_message_bytes: meta
                .opt_int("max_message_bytes")?
                .unwrap_or(LogConfig::default().max_message_bytes),
            retention: Retention {
                max_bytes: meta.opt_int("retention_bytes")?,
                max_age: meta.opt_int("retention_ms")?.map(Duration::from_millis),
            },
        },
    };
    config
        .validate()
        .map_err(|e| corrupt(&path, e.to_string()))?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_survives_a_roundtrip_through_meta_toml() {
        let dir = tempfile::TempDir::new().unwrap();
        for fsync in [
            FsyncPolicy::Always,
            FsyncPolicy::Never,
            FsyncPolicy::Interval(Duration::from_millis(250)),
        ] {
            let config = TopicConfig {
                partitions: 7,
                log: LogConfig {
                    segment_max_bytes: 1 << 20,
                    index_interval_bytes: 512,
                    fsync,
                    max_message_bytes: 4 << 20,
                    retention: Retention {
                        max_bytes: Some(1 << 30),
                        max_age: Some(Duration::from_secs(3600)),
                    },
                },
            };
            fs::write(dir.path().join(META_FILE), encode_config(&config)).unwrap();
            assert_eq!(load_config(dir.path()).unwrap(), config);
        }
    }

    #[test]
    fn a_topic_without_a_message_size_limit_gets_the_default() {
        let dir = tempfile::TempDir::new().unwrap();
        let text = encode_config(&TopicConfig::default());
        let without: String = text
            .lines()
            .filter(|line| !line.starts_with("max_message_bytes"))
            .map(|line| format!("{line}\n"))
            .collect();
        assert_ne!(without, text, "the key was written");
        fs::write(dir.path().join(META_FILE), without).unwrap();
        assert_eq!(
            load_config(dir.path()).unwrap().log.max_message_bytes,
            LogConfig::default().max_message_bytes
        );
    }

    #[test]
    fn names_are_checked() {
        for ok in ["orders", "orders.v2", "a_b-c", "X1"] {
            validate_name(ok).unwrap();
        }
        let too_long = "a".repeat(250);
        for bad in ["", ".hidden", "..", "a/b", "é", "a b", too_long.as_str()] {
            assert!(validate_name(bad).is_err(), "{bad:?} should be rejected");
        }
    }
}
