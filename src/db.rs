//! The entry point: a Mojay data directory.
//!
//! ```text
//! data/
//!   mojay.toml     # format version
//!   topics/<topic>/...
//!   groups/<group>/...
//! ```

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::durable::write_atomic;
use crate::error::{Error, Result, corrupt};
use crate::group::{self, CommittedOffset, Consumer, ConsumerConfig, OffsetChange, ResetTo};
use crate::meta::{self, Meta, Value};
use crate::topic::{self, Producer, TopicConfig, TopicDescription, TopicReader};

const META_FILE: &str = "mojay.toml";
const TOPICS_DIR: &str = "topics";
const GROUPS_DIR: &str = "groups";
/// Version 2: one committed offsets file per group and topic, not per partition.
const FORMAT_VERSION: u64 = 2;

/// A Mojay data directory, the equivalent of an SQLite database file.
///
/// Several processes can open the same directory at the same time.
#[derive(Debug, Clone)]
pub struct Db {
    root: PathBuf,
}

impl Db {
    /// Opens the data directory `path`, creating it if needed.
    ///
    /// Returns [`Error::Corrupt`] if the directory was created by a version of
    /// Mojay whose format is not supported.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let root = path.as_ref().to_path_buf();
        fs::create_dir_all(root.join(TOPICS_DIR))?;
        fs::create_dir_all(root.join(GROUPS_DIR))?;
        let meta_path = root.join(META_FILE);
        match fs::read_to_string(&meta_path) {
            Ok(text) => check_format(&meta_path, &text)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let entries = [("format_version", Value::Int(FORMAT_VERSION))];
                let text = meta::format("Mojay data directory.", &entries);
                write_atomic(&meta_path, text.as_bytes())?;
            }
            Err(e) => return Err(e.into()),
        }
        Ok(Self { root })
    }

    /// Creates a topic. Returns [`Error::TopicExists`] if it already exists.
    pub fn create_topic(&self, name: &str, config: TopicConfig) -> Result<()> {
        let admin = topic::admin_lock(&self.topics_dir())?;
        let _guard = admin.acquire()?;
        // A topic deleted under this name must be fully forgotten first.
        self.finish_interrupted_deletions()?;
        topic::create(&self.topics_dir(), name, &config)
    }

    /// Deletes a topic: its messages, and the offsets committed for it by
    /// every group. A topic recreated under the same name starts empty, and
    /// groups start it from [`ConsumerConfig::start_from`].
    ///
    /// # Errors
    ///
    /// - [`Error::TopicInUse`] while a producer, reader or consumer has the
    ///   topic open, in this process or another: close them first. Nothing
    ///   is deleted.
    /// - [`Error::UnknownTopic`] if it does not exist.
    /// - [`Error::Io`] on a file system error. If it happens after the topic
    ///   disappeared, the next `create_topic` or `delete_topic` finishes the
    ///   deletion.
    pub fn delete_topic(&self, name: &str) -> Result<()> {
        let admin = topic::admin_lock(&self.topics_dir())?;
        let _guard = admin.acquire()?;
        self.finish_interrupted_deletions()?;
        let deletion = topic::begin_delete(&self.topics_dir(), name)?;
        self.finish_deletion(deletion)
    }

    /// The topic names, sorted.
    pub fn list_topics(&self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(self.topics_dir())? {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            // Directories starting with "." are in-progress or interrupted creations.
            if !name.starts_with('.') && entry.file_type()?.is_dir() {
                names.push(name);
            }
        }
        names.sort();
        Ok(names)
    }

    /// Opens a writer on a topic. Any number of producers, in this process
    /// or others, can write to the same topic: they take turns on each
    /// partition, one batch at a time.
    pub fn producer(&self, topic: &str) -> Result<Producer> {
        Producer::open(&self.existing_topic_dir(topic)?, topic)
    }

    /// Opens a reader on a topic. There is no limit on the number of readers.
    pub fn reader(&self, topic: &str) -> Result<TopicReader> {
        TopicReader::open(&self.existing_topic_dir(topic)?, topic)
    }

    /// Opens a consumer in group `group`, subscribed to `topics`.
    ///
    /// A standalone consumer is the only member of a group named after it. It resumes
    /// each partition at the offset committed by the group, or according to
    /// [`ConsumerConfig::start_from`] if there is none.
    pub fn consumer(
        &self,
        group: &str,
        topics: &[&str],
        config: ConsumerConfig,
    ) -> Result<Consumer> {
        let readers = topics
            .iter()
            .map(|topic| self.reader(topic))
            .collect::<Result<_>>()?;
        Consumer::open(&self.root.join(GROUPS_DIR), group, readers, config)
    }

    /// Describes a topic: configuration, readable offsets and segments of each
    /// partition. Modifies nothing.
    pub fn describe_topic(&self, topic: &str) -> Result<TopicDescription> {
        topic::describe(&self.existing_topic_dir(topic)?, topic)
    }

    /// The offsets committed for `topic` by all groups. Modifies nothing.
    pub fn committed_offsets(&self, topic: &str) -> Result<Vec<CommittedOffset>> {
        let partitions = self.describe_topic(topic)?.config.partitions;
        group::committed_offsets(&self.root.join(GROUPS_DIR), topic, partitions)
    }

    /// Deletions interrupted by a crash: the topic is gone, but committed
    /// offsets and files may remain. Under the admin lock.
    fn finish_interrupted_deletions(&self) -> Result<()> {
        for deletion in topic::interrupted_deletions(&self.topics_dir())? {
            self.finish_deletion(deletion)?;
        }
        Ok(())
    }

    /// Forgets the committed offsets first: if a crash interrupts the
    /// deletion, the `.deleting-*` directory left behind marks it unfinished.
    fn finish_deletion(&self, deletion: topic::Deletion) -> Result<()> {
        group::forget_topic(&self.root.join(GROUPS_DIR), deletion.topic())?;
        deletion.finish()
    }

    /// What [`reset_offsets`](Self::reset_offsets) would do, without changing
    /// anything: each partition's committed offset before and after.
    ///
    /// # Errors
    ///
    /// The same as [`reset_offsets`](Self::reset_offsets).
    pub fn preview_offset_reset(
        &self,
        group: &str,
        topic: &str,
        partition: Option<u32>,
        to: ResetTo,
    ) -> Result<Vec<OffsetChange>> {
        let reader = self.reader(topic)?;
        group::reset_offsets(
            &self.root.join(GROUPS_DIR),
            group,
            &reader,
            partition,
            to,
            false,
        )
    }

    /// Sets the committed offsets of `group` for `topic` (all partitions, or
    /// only `partition`), and returns each partition's offset before and
    /// after. Like `kafka-consumer-groups --reset-offsets`: the group's
    /// consumers then resume from there.
    ///
    /// The group must be stopped: a live member would overwrite the new
    /// offsets at its next commit. A member starting during the reset may
    /// still read the previous offsets.
    ///
    /// # Errors
    ///
    /// - [`Error::GroupActive`] while a member of the group is alive, in any
    ///   process. Nothing is changed.
    /// - [`Error::OffsetOutOfRange`] for [`ResetTo::Offset`] beyond a read limit.
    /// - [`Error::UnknownTopic`], [`Error::UnknownPartition`],
    ///   [`Error::InvalidName`] for the group name.
    /// - [`Error::Corrupt`] if the group's offsets file is damaged,
    ///   [`Error::Io`] on a file system error.
    pub fn reset_offsets(
        &self,
        group: &str,
        topic: &str,
        partition: Option<u32>,
        to: ResetTo,
    ) -> Result<Vec<OffsetChange>> {
        let reader = self.reader(topic)?;
        group::reset_offsets(
            &self.root.join(GROUPS_DIR),
            group,
            &reader,
            partition,
            to,
            true,
        )
    }

    fn topics_dir(&self) -> PathBuf {
        self.root.join(TOPICS_DIR)
    }

    fn existing_topic_dir(&self, name: &str) -> Result<PathBuf> {
        topic::validate_name(name)?;
        let dir = self.topics_dir().join(name);
        if !dir.is_dir() {
            return Err(Error::UnknownTopic(name.to_string()));
        }
        Ok(dir)
    }
}

fn check_format(path: &Path, text: &str) -> Result<()> {
    let meta = Meta::parse(path, text)?;
    meta.only(&["format_version"])?;
    let version = meta.int("format_version")?;
    if version != FORMAT_VERSION {
        return Err(corrupt(
            path,
            format!("unsupported format version {version} (expected {FORMAT_VERSION})"),
        ));
    }
    Ok(())
}
