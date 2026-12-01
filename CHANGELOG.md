# Changelog

All notable changes to Mojay are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Until 1.0, a minor version (0.x)
may change the API or the disk format; a changed disk format is refused with a
clear error, never misread.

Note each visible change under "Unreleased" as it lands: the Release workflow
turns that section into the section of the new version.

## [Unreleased]

## [0.3.0] - 2026-12-01

### Library (`mojay` crate)

- **Added `Producer::send_to_all`** (and on `AsyncProducer`): sends a message
  to every partition, so that every member of a consumer group sees it. Not
  atomic, but always completed: the broadcast's progress is kept in
  `topics/<t>/broadcasts/`, and if the producer dies on the way, the next one
  to open the topic sends it to the remaining partitions. A crash can leave
  two copies on one partition (at-least-once).

### Command line

- **`mojay produce --all-partitions`**.

### Node.js binding

- **`producer.sendToAll(message)`**.

## [0.2.0] - 2026-11-30

### Library (`mojay` crate)

- **Changed: a consumer that doesn't call `poll` for 5 minutes leaves its
  group**, like Kafka's `max.poll.interval.ms`: a watchdog thread hands its
  partitions over to the other members, without committing. Set
  `ConsumerConfig::max_poll_interval` to change it, or to `None` for the
  previous behavior. A `commit` before the next `poll` fails with the new
  `Error::RemovedFromGroup`; that `poll` joins the group again.
- **Changed: a `poll` that receives new partitions returns right away, empty,
  without reading them.** The caller can check `take_rebalance_events()` and
  `seek` the new partitions before their first message is returned, like in
  Kafka's assignment callback. Previously, they were read in that same
  `poll`, so a `seek` only applied from the next one.

- **Added `Db::delete_topic`**: deletes a topic, its messages and the offsets
  every group committed for it, so a topic recreated under the same name
  starts empty. It is refused with the new `Error::TopicInUse` while a
  producer, reader or consumer has the topic open, in any process. A deletion
  interrupted by a crash is finished by the next topic creation or deletion.
- **Changed disk format (topic format 3)**: each topic has a `topic.lock`,
  held (shared) by every open producer and reader, which a deletion needs
  exclusively. Older versions don't take it, so they refuse format 3 topics,
  and this version refuses format 2 topics with `Error::Corrupt`: delete and
  recreate them (`delete_topic` works on them). Stop older processes first.
- **New error variant `Error::TopicInUse`**: an exhaustive `match` on
  `mojay::Error` needs a new arm.
- **Changed: a topic refuses messages larger than 1 MiB by default**, like
  Kafka's default `max.message.bytes`, so a prototype never relies on
  messages a default Kafka broker would refuse. The new
  `LogConfig::max_message_bytes` raises it, up to 16 MiB (`MAX_RECORD_SIZE`,
  the previous limit for every topic). Code that builds a `LogConfig` by
  listing every field needs the new one, or `..LogConfig::default()`.
- **Added `Consumer::seek`, `seek_to_beginning` and `seek_to_end`** (and the
  same on `AsyncConsumer`), like Kafka's: they move the position of an owned
  partition; nothing is saved before the next commit. An offset beyond the
  read limit is refused with `Error::OffsetOutOfRange`, a partition the
  consumer does not own with the new `Error::PartitionNotAssigned`.
- **Added `Db::reset_offsets` and `Db::preview_offset_reset`**: move a stopped
  group's committed offsets to the earliest offset, the latest, or a given
  one, like `kafka-consumer-groups --reset-offsets`. Refused with the new
  `Error::GroupActive` while a member of the group is alive.

### Command line

- **`mojay delete-topic <name>`**. It asks for confirmation (the default
  answer is no); `--yes` skips the question, and is required without a
  terminal (scripts, CI).
- **`mojay create-topic --max-message-size <size>`** (1 MiB by default), and
  `mojay describe` shows the limit.
- **`mojay reset-offsets`**: shows how a stopped group's committed offsets
  would move (`--to-earliest`, `--to-latest`, `--to-offset`), and applies it
  with `--execute`, like Kafka's tool.

### Node.js binding

- **`db.deleteTopic(name)`**, and the error code `MOJAY_TOPIC_IN_USE`.
- **Consumer option `maxPollIntervalMs`** (5 minutes by default), and the
  error code `MOJAY_REMOVED_FROM_GROUP`.
- **`consumer.seek`, `seekToBeginning` and `seekToEnd`**, and the error code
  `MOJAY_PARTITION_NOT_ASSIGNED`.
- **`createTopic` option `maxMessageBytes`** (1 MiB by default).
- **`db.resetOffsets(group, topic, { to, partition })`** and
  **`db.previewOffsetReset(...)`**, and the error code `MOJAY_GROUP_ACTIVE`.

## [0.1.3] - 2026-11-27

### Library (`mojay` crate)

- **Async API, behind the new `async` feature**: `AsyncProducer` and
  `AsyncConsumer`, the async versions of `Producer` and `Consumer`. Each runs
  its sync counterpart on a dedicated thread, in call order: file I/O, locks,
  `fsync` and the wait of `poll` never block the async runtime. Only tokio's
  channels are used, so any runtime works. `AsyncConsumer::poll` is cancel
  safe: messages read by a cancelled `poll` are returned by the next one, and
  no commit skips them.
- **New error variant `Error::WorkerStopped`**, for a stopped helper thread of
  the async API. It exists with or without the feature; an exhaustive `match`
  on `mojay::Error` needs a new arm.

## [0.1.2] - 2026-11-24

### Library (`mojay` crate)

- **Changed disk format (data folder format 2)**: a group's committed offsets
  are now one file per topic, `groups/<g>/offsets/<topic>`, instead of one file
  per partition. A commit costs two `fsync` per topic whatever the number of
  partitions: with 8 partitions on macOS, delivery p99 drops from about 42 ms
  to under 2 ms (`never`, 10,000 msg/s, auto-commit every second). A data
  folder created by 0.1.x is refused with `Error::Corrupt`; recreate it.

### Benchmarks

- A realistic suite (`--suite realistic`): JSON events with keys and headers,
  8 partitions, producer and consumer processes, backlog catch-up, soak with
  retention, reopen after a crash. CSV output with `--csv`. A matching
  Node.js benchmark: `npm run bench` in `bindings/node`.

## [0.1.1] - 2026-11-23

### Node.js (`@mojay-dev/node` npm package)

- Published by the release workflow through npm trusted publishing: each
  version now carries a provenance attestation linking it to the GitHub
  Actions run and the commit it was built from.

## [0.1.0] - 2026-11-23

The first version: Kafka's model in a local folder, with no server.

### Library (`mojay` crate)

- Topics with a fixed number of partitions; a message goes to an explicit
  partition, to the partition of its key (murmur2, like Kafka), or round-robin.
- Append-only segments with a sparse index, rotated by size, recovered after a
  crash: only an interrupted write at the end of the active segment is cut;
  damage anywhere else is reported as `Error::Corrupt`.
- `fsync` policies: `Always` (default), `Interval` and `Never`. With `Always`,
  concurrent writers share flushes (group commit).
- Any number of producers, in any process on the machine, on the same topic
  and partition, coordinated with `flock`.
- Consumer groups without a coordinator: members share the partitions,
  rebalance when one joins, leaves or crashes, and commit offsets. A lone
  consumer is a group of one.
- Retention by size and by age, deleting whole sealed segments.
- `TopicReader` for raw reads without a group.
- macOS and Linux; Rust 1.88 or later.

### Command line (`mojay-cli` crate)

- `mojay create-topic`, `topics`, `describe`, `produce`, `tail` and `dump`.

### Node.js (`@mojay-dev/node` npm package)

Published on npm shortly after the crates, from the same code. npm refused the
plain name `mojay`, hence the scope.

- The library from Node.js, with Promises and TypeScript definitions; each
  producer and consumer runs on its own thread.
- Prebuilt binaries for macOS (arm64, x64) and Linux with glibc 2.35 or later
  (x64, arm64).

[0.3.0]: https://github.com/SachaCR/mojay/releases/tag/v0.3.0
[0.2.0]: https://github.com/SachaCR/mojay/releases/tag/v0.2.0
[0.1.3]: https://github.com/SachaCR/mojay/releases/tag/v0.1.3
[0.1.2]: https://github.com/SachaCR/mojay/releases/tag/v0.1.2
[0.1.1]: https://github.com/SachaCR/mojay/releases/tag/v0.1.1
[0.1.0]: https://github.com/SachaCR/mojay/releases/tag/v0.1.0
