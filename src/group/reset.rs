//! Resetting a group's committed offsets for a topic, while the group is
//! stopped: the equivalent of `kafka-consumer-groups --reset-offsets`.

use std::path::Path;

use super::membership::has_live_members;
use super::{GroupPaths, offsets};
use crate::error::{Error, Result};
use crate::lock::WriteLock;
use crate::topic::{TopicReader, validate_name};

/// Where [`Db::reset_offsets`](crate::Db::reset_offsets) moves a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetTo {
    /// The first available offset of each partition: the group reads
    /// everything still kept again.
    Earliest,
    /// The read limit of each partition: the group only reads messages
    /// written from now on.
    Latest,
    /// This offset, in each partition concerned. It must not be beyond the
    /// read limit; an offset deleted by retention is handled by the group's
    /// [`ConsumerConfig::start_from`](crate::ConsumerConfig::start_from).
    Offset(u64),
}

/// A partition's committed offset, before and after a reset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetChange {
    /// The partition of the topic.
    pub partition: u32,
    /// The committed offset before the reset, if the group had one.
    pub before: Option<u64>,
    /// The committed offset after the reset.
    pub after: u64,
}

/// Computes the new committed offsets of `group` for the topic of `reader`
/// (all partitions, or only `partition`), and writes them if `apply`.
///
/// Refused while the group has a live member: it would overwrite them at its
/// next commit. Writing happens under the group's `offsets.lock`, like a
/// commit, and keeps the other partitions' entries.
pub(crate) fn reset_offsets(
    groups_dir: &Path,
    group: &str,
    reader: &TopicReader,
    partition: Option<u32>,
    to: ResetTo,
    apply: bool,
) -> Result<Vec<OffsetChange>> {
    validate_name(group)?;
    let partitions = selected_partitions(reader, partition)?;
    if !apply {
        let paths = GroupPaths {
            dir: groups_dir.join(group),
        };
        refuse_if_active(&paths, group)?;
        let before = offsets::read(
            &paths.committed_offsets(reader.topic()),
            reader.partitions(),
        )?;
        return plan(reader, &partitions, &before, to);
    }
    let paths = GroupPaths::open(groups_dir, group)?;
    let lock = WriteLock::open(&paths.offsets_lock())?;
    let _guard = lock.acquire()?;
    refuse_if_active(&paths, group)?;
    let path = paths.committed_offsets(reader.topic());
    let before = offsets::read(&path, reader.partitions())?;
    let changes = plan(reader, &partitions, &before, to)?;
    let entries: Vec<(u32, u64)> = changes.iter().map(|c| (c.partition, c.after)).collect();
    offsets::update(&path, reader.partitions(), &entries)?;
    Ok(changes)
}

fn selected_partitions(reader: &TopicReader, partition: Option<u32>) -> Result<Vec<u32>> {
    let partitions = reader.partitions();
    match partition {
        None => Ok((0..partitions).collect()),
        Some(p) if p < partitions => Ok(vec![p]),
        Some(p) => Err(Error::UnknownPartition {
            partition: p,
            partitions,
        }),
    }
}

fn refuse_if_active(paths: &GroupPaths, group: &str) -> Result<()> {
    if has_live_members(&paths.dir)? {
        return Err(Error::GroupActive(group.to_string()));
    }
    Ok(())
}

fn plan(
    reader: &TopicReader,
    partitions: &[u32],
    before: &[Option<u64>],
    to: ResetTo,
) -> Result<Vec<OffsetChange>> {
    partitions
        .iter()
        .map(|&partition| {
            let after = match to {
                ResetTo::Earliest => reader.start_offset(partition)?,
                ResetTo::Latest => reader.read_limit(partition)?,
                ResetTo::Offset(offset) => {
                    let end = reader.read_limit(partition)?;
                    if offset > end {
                        return Err(Error::OffsetOutOfRange {
                            offset,
                            start: reader.start_offset(partition)?,
                            end,
                        });
                    }
                    offset
                }
            };
            Ok(OffsetChange {
                partition,
                before: before.get(partition as usize).copied().flatten(),
                after,
            })
        })
        .collect()
}
