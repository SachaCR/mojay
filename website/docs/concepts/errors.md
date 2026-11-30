---
sidebar_position: 8
title: Errors
description: The variants of mojay::Error and the Node.js error codes, what they mean and what to do.
---

Every fallible function in the Rust crate returns `mojay::Result<T>`, an alias
for `Result<T, mojay::Error>`. `mojay::Error` implements `std::error::Error`, so
`?` works in functions that return `Box<dyn std::error::Error>` too. In Node.js,
the same errors are thrown (or reject the Promise) as `Error` objects with a
stable `code`.

## Rust: `mojay::Error`

| Variant | Node.js code | Meaning | What to do |
| --- | --- | --- | --- |
| `TopicExists(name)` | `MOJAY_TOPIC_EXISTS` | `create_topic` on a topic that already exists. | Ignore it if you create topics at start-up: the topic is there. Its configuration is the one it was created with. |
| `UnknownTopic(name)` | `MOJAY_UNKNOWN_TOPIC` | The topic does not exist (`producer`, `reader`, `consumer`, `describe_topic`…). | Create it first, or wait for the process that creates it. |
| `TopicInUse(name)` | `MOJAY_TOPIC_IN_USE` | `delete_topic` while a producer, a reader or a consumer has the topic open, in this process or another. Nothing was deleted. | Close them first, then delete again. |
| `UnknownPartition { partition, partitions }` | `MOJAY_UNKNOWN_PARTITION` | A partition number the topic does not have. | Use a number below `partitions`. |
| `PartitionNotAssigned { topic, partition }` | `MOJAY_PARTITION_NOT_ASSIGNED` | `seek` on a partition this consumer does not own: another member of its group owns it, or it does not read that topic. | Check `assignment()` first. |
| `GroupActive(group)` | `MOJAY_GROUP_ACTIVE` | `reset_offsets` while a member of the group is alive, in any process. Nothing was changed. | Stop the group's consumers, then reset again. |
| `RemovedFromGroup(group)` | `MOJAY_REMOVED_FROM_GROUP` | `commit` after the consumer left its group for not calling `poll` within `max_poll_interval`. Its partitions belong to other members; nothing was committed. | Call `poll`: it joins the group again. The messages since the last commit will be read again. |
| `InvalidName { name, reason }` | `MOJAY_INVALID_NAME` | A topic or group name that is empty, longer than 249 characters, starts with `.`, or has characters other than ASCII letters, digits, `.`, `_` and `-`. | Fix the name. |
| `InvalidConfig(reason)` | `MOJAY_INVALID_CONFIG` | A configuration Mojay refuses: partitions outside 1 to 10,000, a segment size out of range, an `fsync` interval of zero, a consumer with no topic or the same topic twice. | Fix the configuration. The message says what is wrong. |
| `RecordTooLarge { size, max }` | `MOJAY_RECORD_TOO_LARGE` | An encoded message larger than the topic's `max_message_bytes` (1 MiB by default, up to 16 MiB). Nothing was written. | Split the message, store large payloads elsewhere and send a reference, or raise the topic's `max_message_bytes` (and Kafka's `max.message.bytes`). |
| `InvalidRecord(reason)` | `MOJAY_INVALID_RECORD` | A message that cannot be encoded: more than 65,535 headers, or a header key longer than 65,535 bytes. Nothing was written. | Fix the message. |
| `OffsetOutOfRange { offset, start, end }` | `MOJAY_OFFSET_OUT_OF_RANGE` | `TopicReader::read` at an offset before the start of the partition (deleted by retention) or beyond its read limit. | Read from `start`, or wait for new messages if you are at `end`. Consumers handle this case themselves. |
| `Corrupt { path, reason }` | `MOJAY_CORRUPT` | Data on disk that Mojay cannot use and must not repair on its own. See below. | Inspect the file named in `path`. Do not delete files by hand before you understand the cause. |
| `Io(io::Error)` | `MOJAY_IO` | An error from the file system: full disk, permissions, too many open files… | Check the underlying error. With the `Interval` policy, a background `fsync` failure is returned by the producer's next call. |
| `WorkerStopped` | — | Rust async API only (`async` feature): the helper thread of an `AsyncProducer` or `AsyncConsumer` stopped after a panic, a bug in Mojay. | Drop it and open a new one, and please report the bug. |

### `Corrupt` in more detail

Mojay repairs on its own only what an interrupted write can leave behind: the
incomplete end of a partition's active segment. Anything else that looks wrong
is reported as `Error::Corrupt` instead of being repaired silently, because
"repairing" it could mean throwing away data. It is raised, for example, for:

- a damaged **sealed** segment (a bad checksum, or an unreadable header);
- segments whose offsets do not follow each other;
- an unreadable record **before** the read limit;
- a damaged committed offset file in a group;
- a `mojay.toml` or `meta.toml` that cannot be read, or a format version this
  version of Mojay does not support. In particular, topics created by an older
  Mojay with format version 1 (single writer) are refused: recreate them.

`mojay dump` shows what a segment file contains, record by record, and where it
stops being readable, without modifying anything. See [Command line](../getting-started/cli.md#dump)
and [Recovery](../how-it-works/recovery.md).

### Matching on errors

```rust
use mojay::{Error, TopicConfig};

match db.create_topic("orders", TopicConfig::default()) {
    Ok(()) | Err(Error::TopicExists(_)) => {}
    Err(Error::InvalidName { name, reason }) => eprintln!("bad topic name {name}: {reason}"),
    Err(error) => return Err(error.into()),
}
```

## Node.js error codes

Every error has a `code` property. Use it in your code: `error.message` is meant
for humans and may change.

| Code | Cause |
| --- | --- |
| `MOJAY_TOPIC_EXISTS` | `createTopic` on a topic that already exists. |
| `MOJAY_UNKNOWN_TOPIC` | No such topic. |
| `MOJAY_TOPIC_IN_USE` | `deleteTopic` while a producer or consumer has the topic open. |
| `MOJAY_UNKNOWN_PARTITION` | No such partition. |
| `MOJAY_PARTITION_NOT_ASSIGNED` | `seek` on a partition this consumer does not own. |
| `MOJAY_GROUP_ACTIVE` | `resetOffsets` while one of the group's consumers is open. |
| `MOJAY_REMOVED_FROM_GROUP` | `commit` after the consumer left its group for not calling `poll` within `maxPollIntervalMs`. |
| `MOJAY_INVALID_NAME` | Invalid topic or group name. |
| `MOJAY_INVALID_CONFIG` | Configuration refused by Mojay (0 partitions, segment too small, `fsync: 0`…). |
| `MOJAY_INVALID_ARGUMENT` | An option with a value the binding does not accept, such as `fsync: 'sometimes'`, `startFrom: 'middle'` or a negative `retentionBytes`. |
| `MOJAY_RECORD_TOO_LARGE` | Message larger than the topic's limit (1 MiB by default). |
| `MOJAY_INVALID_RECORD` | Message that cannot be encoded (header key too long…). |
| `MOJAY_OFFSET_OUT_OF_RANGE` | Offset outside the partition's bounds. |
| `MOJAY_CORRUPT` | Unreadable data on disk. |
| `MOJAY_IO` | File system error. |
| `MOJAY_CLOSED` | A method called on a producer or consumer after `close()`. |

`MOJAY_INVALID_ARGUMENT` and `MOJAY_CLOSED` only exist in Node.js; every other
code matches a `mojay::Error` variant above.

```js
try {
  db.createTopic('orders', { partitions: 3 })
} catch (error) {
  if (error.code !== 'MOJAY_TOPIC_EXISTS') throw error
}
```
