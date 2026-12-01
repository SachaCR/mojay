//! Broadcasts: one message to every partition of a topic, finished by the
//! next producer if its author dies on the way (see the design note,
//! "Diffusion vers toutes les partitions").
//!
//! ```text
//! topics/<topic>/broadcasts/
//!   <id>.lock     # flock held by whoever runs the broadcast
//!   <id>.intent   # the message and the partitions already served
//! ```
//!
//! The lock lives in its own file: the intent is replaced atomically at each
//! update, which gives it a new inode, and a `flock` belongs to the old one.
//!
//! Intent layout, little-endian: format version (`u16`), number of
//! partitions (`u32`), a bitmap of the partitions served (one bit each,
//! rounded up to bytes), the message as a log record (`record::encode`,
//! with its own CRC), then the CRC32C (`u32`) of everything before it.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::durable::{sync_dir, write_atomic};
use crate::error::{Result, corrupt};
use crate::lock::{FileLock, Probe};
use crate::record::{self, Message, ReadOutcome};

/// The folder of a topic's broadcasts.
pub(super) const BROADCASTS_DIR: &str = "broadcasts";
const LOCK_SUFFIX: &str = ".lock";
const INTENT_SUFFIX: &str = ".intent";
const VERSION: u16 = 1;
const VERSION_SIZE: usize = 2;
const COUNT_SIZE: usize = 4;
const CRC_SIZE: usize = 4;

/// Distinguishes broadcasts started in the same process in the same nanosecond.
static NEXT_LOCAL_ID: AtomicU64 = AtomicU64::new(0);

/// A broadcast this producer runs, or finishes for a dead one: it holds its
/// lock for as long as the value lives.
#[derive(Debug)]
pub(super) struct Broadcast {
    dir: PathBuf,
    id: String,
    message: Message,
    served: Vec<bool>,
    _lock: FileLock,
}

impl Broadcast {
    /// Starts a broadcast of `message` to `partitions` partitions: takes its
    /// lock, then writes its intent, with no partition served. The message
    /// must carry its timestamp, so that every copy has the same.
    pub(super) fn start(topic_dir: &Path, partitions: u32, message: &Message) -> Result<Self> {
        let dir = topic_dir.join(BROADCASTS_DIR);
        fs::create_dir_all(&dir)?;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let id = format!(
            "{nanos:024}-{}-{}",
            std::process::id(),
            NEXT_LOCAL_ID.fetch_add(1, Ordering::Relaxed)
        );
        // Locked under a temporary name, then renamed: nobody ever sees the
        // lock file unlocked and takes it for a dead broadcaster's.
        let joining = dir.join(format!(".{id}{LOCK_SUFFIX}"));
        let lock = FileLock::try_exclusive(&joining)?
            .ok_or_else(|| io::Error::other(format!("broadcast lock {id} already held")))?;
        fs::rename(&joining, dir.join(format!("{id}{LOCK_SUFFIX}")))?;
        sync_dir(&dir)?;
        let broadcast = Self {
            dir,
            id,
            message: message.clone(),
            served: vec![false; partitions as usize],
            _lock: lock,
        };
        broadcast.save()?;
        Ok(broadcast)
    }

    /// The broadcasts of the topic whose author died (lock free), now held
    /// by this producer. Leftovers of dead producers are removed: lock files
    /// without an intent (a crash while finishing), and temporary files (a
    /// crash while starting a broadcast or updating its intent).
    ///
    /// Returns [`Error::Corrupt`](crate::Error::Corrupt) for an unreadable
    /// intent: it is left in place, and nothing is sent.
    pub(super) fn claim_abandoned(topic_dir: &Path, partitions: u32) -> Result<Vec<Self>> {
        let dir = topic_dir.join(BROADCASTS_DIR);
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut names = Vec::new();
        for entry in entries {
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        // Temporary files first: once this producer holds a dead
        // broadcast's lock, its temporary files would look like a live one's.
        for name in names.iter().filter(|name| name.starts_with('.')) {
            remove_if_owner_died(&dir, name)?;
        }
        let mut claimed = Vec::new();
        for name in &names {
            if let Some(id) = name.strip_suffix(LOCK_SUFFIX)
                && !id.starts_with('.')
                && let Some(broadcast) = Self::claim(&dir, id, partitions)?
            {
                claimed.push(broadcast);
            }
        }
        Ok(claimed)
    }

    /// Takes the broadcast `id` if its author is gone.
    fn claim(dir: &Path, id: &str, partitions: u32) -> Result<Option<Self>> {
        let lock_path = dir.join(format!("{id}{LOCK_SUFFIX}"));
        let lock = match FileLock::probe(&lock_path)? {
            Probe::Held | Probe::Missing => return Ok(None),
            Probe::Acquired(lock) => lock,
        };
        let intent_path = dir.join(format!("{id}{INTENT_SUFFIX}"));
        let bytes = match fs::read(&intent_path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // Finished, but its lock file was not removed yet.
                remove_if_present(&lock_path)?;
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        };
        let (message, served) = decode(&intent_path, &bytes, partitions)?;
        Ok(Some(Self {
            dir: dir.to_path_buf(),
            id: id.to_string(),
            message,
            served,
            _lock: lock,
        }))
    }

    /// The message to send to every partition.
    pub(super) fn message(&self) -> &Message {
        &self.message
    }

    /// The partitions that have not been served yet, in order.
    pub(super) fn pending(&self) -> Vec<u32> {
        (0u32..)
            .zip(&self.served)
            .filter(|(_, served)| !**served)
            .map(|(partition, _)| partition)
            .collect()
    }

    /// Records that `partition` received its copy. Done right after the
    /// copy is written: a crash in between serves that partition again.
    pub(super) fn mark_served(&mut self, partition: u32) -> Result<()> {
        self.served[partition as usize] = true;
        self.save()
    }

    /// Every partition was served: removes the intent, then the lock file.
    pub(super) fn finish(self) -> Result<()> {
        remove_if_present(&self.intent_path())?;
        remove_if_present(&self.dir.join(format!("{}{LOCK_SUFFIX}", self.id)))?;
        sync_dir(&self.dir)
    }

    fn intent_path(&self) -> PathBuf {
        self.dir.join(format!("{}{INTENT_SUFFIX}", self.id))
    }

    fn save(&self) -> Result<()> {
        write_atomic(&self.intent_path(), &encode(&self.message, &self.served))
    }
}

fn encode(message: &Message, served: &[bool]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    // At most MAX_PARTITIONS (checked at topic creation): fits in a u32.
    bytes.extend_from_slice(&(served.len() as u32).to_le_bytes());
    let mut bitmap = vec![0u8; served.len().div_ceil(8)];
    for (i, _) in served.iter().enumerate().filter(|(_, served)| **served) {
        bitmap[i / 8] |= 1 << (i % 8);
    }
    bytes.extend_from_slice(&bitmap);
    // The timestamp is fixed when the broadcast starts (`Some`).
    let timestamp = message.timestamp.unwrap_or_default();
    record::encode(message, 0, timestamp, &mut bytes);
    let crc = crc32c::crc32c(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes
}

/// Bytes read from disk are never trusted: lengths, CRCs and the number of
/// partitions are checked before use.
fn decode(path: &Path, bytes: &[u8], partitions: u32) -> Result<(Message, Vec<bool>)> {
    let Some((content, crc)) = bytes.split_at_checked(bytes.len().saturating_sub(CRC_SIZE)) else {
        return Err(corrupt(path, "truncated broadcast intent"));
    };
    if crc.len() != CRC_SIZE
        || crc32c::crc32c(content) != u32::from_le_bytes(crc.try_into().unwrap_or_default())
    {
        return Err(corrupt(path, "invalid CRC"));
    }
    let header = VERSION_SIZE + COUNT_SIZE;
    if content.len() < header {
        return Err(corrupt(path, "truncated broadcast intent"));
    }
    let version = u16::from_le_bytes([content[0], content[1]]);
    if version != VERSION {
        return Err(corrupt(path, format!("unsupported version {version}")));
    }
    let count = u32::from_le_bytes([content[2], content[3], content[4], content[5]]);
    if count != partitions {
        return Err(corrupt(
            path,
            format!("{count} partitions, but the topic has {partitions}"),
        ));
    }
    let bitmap_len = (count as usize).div_ceil(8);
    let Some(bitmap) = content.get(header..header + bitmap_len) else {
        return Err(corrupt(path, "truncated broadcast intent"));
    };
    let served = (0..count as usize)
        .map(|i| bitmap[i / 8] & (1 << (i % 8)) != 0)
        .collect();
    let mut rest = &content[header + bitmap_len..];
    let record = match record::read_record(&mut rest)? {
        ReadOutcome::Record(record, _) if rest.is_empty() => record,
        ReadOutcome::Record(..) => return Err(corrupt(path, "trailing bytes")),
        ReadOutcome::End | ReadOutcome::Incomplete => {
            return Err(corrupt(path, "truncated message"));
        }
        ReadOutcome::Corrupt(reason) => return Err(corrupt(path, reason)),
    };
    let message = Message {
        key: record.key,
        value: record.value,
        headers: record.headers,
        timestamp: Some(record.timestamp),
    };
    Ok((message, served))
}

/// A temporary file: `.<id>.lock` (a lock being created, locked by its
/// owner) or `.<id>.intent.tmp-<pid>` (an intent being replaced, see
/// `durable::write_atomic`). Removed if its owner is gone.
fn remove_if_owner_died(dir: &Path, name: &str) -> Result<()> {
    let path = dir.join(name);
    if name.ends_with(LOCK_SUFFIX) {
        // Locked by its owner from the start: free means dead.
        if let Probe::Acquired(_dead) = FileLock::probe(&path)? {
            remove_if_present(&path)?;
        }
        return Ok(());
    }
    let Some((id, _)) = name
        .strip_prefix('.')
        .and_then(|rest| rest.split_once(INTENT_SUFFIX))
    else {
        return Ok(()); // Not ours: left alone.
    };
    let lock = dir.join(format!("{id}{LOCK_SUFFIX}"));
    if !matches!(FileLock::probe(&lock)?, Probe::Held) {
        remove_if_present(&path)?;
    }
    Ok(())
}

fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Longer than the producer's `BROADCAST_CHECK_INTERVAL` (1 s).
    const BROADCAST_CHECK: Duration = Duration::from_secs(1);

    fn message() -> Message {
        Message::new("k", "reload")
            .header("source", "test")
            .timestamp(1_700_000_000_000)
    }

    use crate::{Db, Error, TopicConfig};

    /// A topic "t" with 3 partitions, its folder, and a database.
    fn topic() -> (tempfile::TempDir, Db, PathBuf) {
        let dir = tempfile::TempDir::new().unwrap();
        let db = Db::open(dir.path()).unwrap();
        // No fsync: these tests check crash logic, not durability, and
        // spare the disk for the timing-sensitive tests running alongside.
        let config = TopicConfig {
            partitions: 3,
            log: crate::LogConfig {
                fsync: crate::FsyncPolicy::Never,
                ..crate::LogConfig::default()
            },
        };
        db.create_topic("t", config).unwrap();
        let topic_dir = dir.path().join("topics/t");
        (dir, db, topic_dir)
    }

    /// How many copies of `message` each partition holds.
    fn copies(db: &Db) -> Vec<usize> {
        let mut reader = db.reader("t").unwrap();
        (0..3)
            .map(|p| {
                reader
                    .read(p, 0, usize::MAX)
                    .unwrap()
                    .iter()
                    .filter(|r| r.value == message().value)
                    .count()
            })
            .collect()
    }

    fn files_left(topic_dir: &Path) -> usize {
        fs::read_dir(topic_dir.join(BROADCASTS_DIR)).map_or(0, Iterator::count)
    }

    // Each crash test builds the state a crash leaves on disk at one step,
    // then drops the broadcast: its lock is released, as when a process
    // dies. Every step is durable before the next, so the files are exactly
    // those of a real crash.

    #[test]
    fn a_crash_right_after_the_intent_is_finished_by_the_next_producer() {
        let (_dir, db, topic_dir) = topic();
        drop(Broadcast::start(&topic_dir, 3, &message()).unwrap());
        drop(db.producer("t").unwrap());
        assert_eq!(copies(&db), vec![1, 1, 1]);
        assert_eq!(files_left(&topic_dir), 0);
    }

    #[test]
    fn a_crash_after_a_copy_serves_only_the_partitions_not_recorded() {
        let (_dir, db, topic_dir) = topic();
        let mut producer = db.producer("t").unwrap();
        let mut broadcast = Broadcast::start(&topic_dir, 3, &message()).unwrap();
        producer.send_to(0, &message()).unwrap();
        broadcast.mark_served(0).unwrap();
        // Partition 1's copy is written, then the crash comes before it is
        // recorded: it is the one partition served twice.
        producer.send_to(1, &message()).unwrap();
        drop(broadcast);
        drop(producer);

        drop(db.producer("t").unwrap());
        assert_eq!(copies(&db), vec![1, 2, 1]);
        assert_eq!(files_left(&topic_dir), 0);
    }

    #[test]
    fn a_live_broadcast_is_left_alone() {
        let (_dir, db, topic_dir) = topic();
        let running = Broadcast::start(&topic_dir, 3, &message()).unwrap();
        drop(db.producer("t").unwrap());
        assert_eq!(copies(&db), vec![0, 0, 0], "not taken over");
        assert_eq!(files_left(&topic_dir), 2);
        drop(running);
    }

    #[test]
    fn a_long_lived_producer_finishes_abandoned_broadcasts_while_sending() {
        let (_dir, db, topic_dir) = topic();
        let mut producer = db.producer("t").unwrap();
        drop(Broadcast::start(&topic_dir, 3, &message()).unwrap());
        std::thread::sleep(BROADCAST_CHECK + Duration::from_millis(100));
        producer.send_to(0, &Message::with_value("other")).unwrap();
        assert_eq!(copies(&db), vec![1, 1, 1]);
    }

    #[test]
    fn a_damaged_intent_stops_the_producer_and_sends_nothing() {
        let (_dir, db, topic_dir) = topic();
        let broadcast = Broadcast::start(&topic_dir, 3, &message()).unwrap();
        let intent = broadcast.intent_path();
        drop(broadcast);
        fs::write(&intent, b"garbage").unwrap();
        assert!(matches!(db.producer("t"), Err(Error::Corrupt { .. })));
        assert_eq!(copies(&db), vec![0, 0, 0]);
    }

    #[test]
    fn temporary_files_of_dead_broadcasters_are_removed_live_ones_kept() {
        let (_dir, _db, topic_dir) = topic();
        let dir = topic_dir.join(BROADCASTS_DIR);
        fs::create_dir_all(&dir).unwrap();
        // Dead: killed while starting (lock being created), and while
        // updating an intent (its broadcast's lock is free).
        drop(FileLock::try_exclusive(&dir.join(".dead.lock")).unwrap());
        let dead = Broadcast::start(&topic_dir, 3, &message()).unwrap();
        let dead_tmp = format!(".{}.intent.tmp-1", dead.id);
        fs::write(dir.join(&dead_tmp), b"half").unwrap();
        drop(dead);
        // Live: a lock still being created, a broadcast still running.
        let _creating = FileLock::try_exclusive(&dir.join(".live.lock")).unwrap();
        let live = Broadcast::start(&topic_dir, 3, &message()).unwrap();
        let live_tmp = format!(".{}.intent.tmp-2", live.id);
        fs::write(dir.join(&live_tmp), b"half").unwrap();

        let claimed = Broadcast::claim_abandoned(&topic_dir, 3).unwrap();
        assert_eq!(claimed.len(), 1, "the dead broadcast");
        assert!(!dir.join(".dead.lock").exists());
        assert!(!dir.join(&dead_tmp).exists());
        assert!(dir.join(".live.lock").exists());
        assert!(dir.join(&live_tmp).exists());
        drop(live);
    }

    #[test]
    fn an_intent_survives_a_roundtrip() {
        let path = Path::new("x.intent");
        for served in [vec![false; 3], vec![true, false, true], vec![true; 17]] {
            let bytes = encode(&message(), &served);
            let partitions = served.len() as u32;
            assert_eq!(
                decode(path, &bytes, partitions).unwrap(),
                (message(), served)
            );
        }
    }

    #[test]
    fn a_damaged_intent_is_refused() {
        let path = Path::new("x.intent");
        let bytes = encode(&message(), &[false, true, false]);
        for cut in 0..bytes.len() {
            assert!(decode(path, &bytes[..cut], 3).is_err(), "cut at {cut}");
        }
        for at in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x40;
            assert!(decode(path, &damaged, 3).is_err(), "byte {at} changed");
        }
        assert!(decode(path, &bytes, 4).is_err(), "other partition count");
    }

    #[test]
    fn a_held_broadcast_is_not_claimed_a_released_one_is() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut running = Broadcast::start(dir.path(), 3, &message()).unwrap();
        running.mark_served(1).unwrap();
        assert!(
            Broadcast::claim_abandoned(dir.path(), 3)
                .unwrap()
                .is_empty()
        );

        // Its author dies: its lock is released, the files stay.
        drop(running);
        let claimed = Broadcast::claim_abandoned(dir.path(), 3).unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].pending(), vec![0, 2]);
        assert_eq!(claimed[0].message(), &message());
        // Claimed: nobody else can take it meanwhile.
        assert!(
            Broadcast::claim_abandoned(dir.path(), 3)
                .unwrap()
                .is_empty()
        );

        claimed.into_iter().next().unwrap().finish().unwrap();
        assert!(
            Broadcast::claim_abandoned(dir.path(), 3)
                .unwrap()
                .is_empty()
        );
        let left: Vec<_> = fs::read_dir(dir.path().join(BROADCASTS_DIR))
            .unwrap()
            .collect();
        assert!(left.is_empty(), "both files removed");
    }

    #[test]
    fn a_lock_file_without_an_intent_is_removed() {
        let dir = tempfile::TempDir::new().unwrap();
        let broadcast = Broadcast::start(dir.path(), 2, &message()).unwrap();
        // A crash between removing the intent and removing the lock file.
        fs::remove_file(broadcast.intent_path()).unwrap();
        drop(broadcast);
        assert!(
            Broadcast::claim_abandoned(dir.path(), 2)
                .unwrap()
                .is_empty()
        );
        let left: Vec<_> = fs::read_dir(dir.path().join(BROADCASTS_DIR))
            .unwrap()
            .collect();
        assert!(left.is_empty());
    }
}
