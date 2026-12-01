# Mojay for Node.js

Topics, partitions and consumer groups in a local folder, with no server:
the SQLite of Kafka, from Node.js.

```js
const { Db } = require('@mojay-dev/node')

const db = Db.open('./data')
db.createTopic('orders', { partitions: 3 })

const producer = db.producer('orders')
await producer.send({ key: 'client-42', value: JSON.stringify({ total: 129.9 }) })

const consumer = db.consumer('billing', ['orders'], { autoCommitMs: 1000 })
for (const record of await consumer.poll(1000)) {
  console.log(record.partition, record.offset, JSON.parse(record.value.toString()))
}
await Promise.all([producer.close(), consumer.close()])
```

The binding is written with [napi-rs](https://napi.rs): it calls the Rust
library directly, with no server or service to run. The TypeScript definitions
(`index.d.ts`) are generated from the Rust code.

## Installation

```bash
npm install @mojay-dev/node
```

The package ships prebuilt binaries for macOS (arm64, x64) and Linux with
glibc 2.35 or later (x64, arm64), so installing it needs neither Rust nor a
compiler. Windows and Alpine (musl) are not supported.

## Building from source

You need Rust (`rustup`) and Node.js 18 or later. From `bindings/node`:

```bash
npm install
```

```bash
npm run build
```

`npm run build` compiles for **the architecture of the Node that runs the
command**. An x64 Node on an arm64 Mac (under Rosetta, common with nvm) needs
the matching Rust target; the script detects it and prints the command to run:

```bash
rustup target add x86_64-apple-darwin
```

To test: `npm run build:debug`, then `npm test`. For a complete example:
`node examples/quickstart.mjs`.

## API

### `Db`

| Method | Purpose |
| --- | --- |
| `Db.open(path)` | Opens a data folder, creating it if needed. Several processes can open the same one. |
| `db.createTopic(name, options?)` | Creates a topic (see below). |
| `db.deleteTopic(name)` | Deletes a topic, its messages and the offsets groups committed for it. Refused (`MOJAY_TOPIC_IN_USE`) while a producer or consumer, in any process, has it open. |
| `db.resetOffsets(group, topic, { to, partition? })` | Moves a stopped group's committed offsets: `to` is `'earliest'`, `'latest'` or an offset. Returns `[{ partition, before, after }]` (`before` is absent if nothing was committed). Throws `MOJAY_GROUP_ACTIVE` while one of the group's consumers is open, in any process. |
| `db.previewOffsetReset(group, topic, { to, partition? })` | The same result, without changing anything. |
| `db.listTopics()` | Topic names, sorted. |
| `db.describeTopic(name)` | For each partition: `startOffset`, `readLimit`, `segments`, `sizeBytes`. |
| `db.producer(topic)` | A writer on the topic. Any number of producers, in any process, can write to the same topic and partition. |
| `db.consumer(group, topics, options?)` | A member of the `group` group. |

`createTopic` options, all optional:

| Option | Default | Effect |
| --- | --- | --- |
| `partitions` | `1` | Number of partitions, fixed at creation. |
| `segmentBytes` | 64 MiB | Size of a segment before moving to the next one. |
| `fsync` | `'always'` | `'always'`: each message is on disk before it becomes readable. `'never'`: left to the OS. A number: one fsync every N ms. |
| `maxMessageBytes` | 1 MiB | Largest message accepted, in bytes, up to 16 MiB. The same default as Kafka. |
| `retentionBytes` | none | Maximum size of **one partition**; beyond it, the oldest segments are deleted. |
| `retentionMs` | none | Maximum age of a segment, since its last write. |

### `Producer`

| Method | Purpose |
| --- | --- |
| `send(message)` | Sends a message. `Promise<{ partition, offset }>`. |
| `sendToAll(message)` | Sends the message to every partition (each member of a group sees it). Resolves to its offset in each. Completed by the next producer if this one dies; a crash can leave two copies on one partition. |
| `flush()` | Forces everything sent so far onto disk. |
| `close()` | Finishes pending sends, then closes the producer's files. |

A message is `{ key?, value?, headers?, partition?, timestamp? }`. Key, value
and headers accept a `string` (encoded as UTF-8) or a `Buffer`. The key picks
the partition (murmur2, like Kafka): messages with the same key stay together,
in order. Without a `value`, the message is a tombstone.

### `Consumer`

| Method | Purpose |
| --- | --- |
| `poll(timeoutMs)` | Waits at most `timeoutMs` for messages. `Promise<ConsumerRecord[]>`, empty if nothing arrived in time. A `poll` that receives new partitions returns at once, empty, so you can `seek` them (see `rebalanceEvents()`) before their first message. |
| `commit()` | Commits the position of each owned partition. |
| `seek(topic, partition, offset)` | Moves the position of an owned partition: the next `poll` starts at `offset`. Nothing is saved before the next commit. |
| `seekToBeginning(topic, partition)`, `seekToEnd(topic, partition)` | The same, to the first available offset or to the end (only new messages). |
| `assignment()` | The owned partitions: `[{ topic, partition }]`. |
| `rebalanceEvents()` | Partitions received (`'assigned'`) or given up (`'revoked'`) since the last call. |
| `close()` | Leaves the group: commits if auto-commit is on, then hands the partitions back. |

Options: `startFrom` (`'earliest'` by default, or `'latest'`), `autoCommitMs`
(automatic commit at most every N ms; without it, call `commit()` yourself),
`maxPollBytes`, `maxPollIntervalMs` (300000 by default: a consumer that doesn't
call `poll` for longer leaves its group, like Kafka's `max.poll.interval.ms`).

A read message (`ConsumerRecord`) has `topic`, `partition`, `offset`,
`timestamp` (ms), and `key`, `value`, `headers` as `Buffer`s.

The live members of a group share its partitions, whether they run in the same
process or in several. Delivery is *at-least-once*: after a crash, messages
since the last commit are read again.

## Behavior

- **Nothing blocks Node.** Each producer and each consumer has its own thread.
  `poll` waits and `fsync` calls happen there, without occupying the event loop
  or Node's thread pool (the one used by `fs` and `crypto`).
- **Call order is preserved.** Calls on the same producer or consumer run one at
  a time, in order, even without awaiting each Promise:
  `Promise.all(messages.map((m) => producer.send(m)))` writes the messages in
  array order.
- **Several writers.** Producers in the same process or in several take turns
  on each partition, one message (or batch) at a time: every message gets its
  own offset, and each producer's messages keep their order. Messages from
  different producers interleave in time.
- **Offsets are `number`s.** Exact up to 2^53 messages per partition.
- **Close explicitly.** `close()` releases locks and files immediately. A
  forgotten object is closed when the garbage collector collects it, but with
  no guaranteed delay: a topic would stay locked until then.

## Errors

Every error is an `Error` with a stable `code`, like Node's own errors:

```js
try {
  db.producer('orders')
} catch (error) {
  if (error.code === 'MOJAY_UNKNOWN_TOPIC') console.log('create the topic first')
}
```

| Code | Cause |
| --- | --- |
| `MOJAY_TOPIC_EXISTS` | `createTopic` on a topic that already exists. |
| `MOJAY_UNKNOWN_TOPIC` | No such topic. |
| `MOJAY_GROUP_ACTIVE` | `resetOffsets` while one of the group's consumers is open: close them first. |
| `MOJAY_REMOVED_FROM_GROUP` | `commit` after the consumer left its group for not calling `poll` within `maxPollIntervalMs`. The next `poll` joins it again. |
| `MOJAY_PARTITION_NOT_ASSIGNED` | `seek` on a partition this consumer does not own. |
| `MOJAY_TOPIC_IN_USE` | `deleteTopic` while a producer or consumer has the topic open: close them first. |
| `MOJAY_UNKNOWN_PARTITION` | No such partition. |
| `MOJAY_INVALID_NAME` | Invalid topic or group name (letters, digits, `.`, `_`, `-`). |
| `MOJAY_INVALID_CONFIG` | Configuration refused (0 partitions, segment too small…). |
| `MOJAY_INVALID_ARGUMENT` | Unknown option or invalid value (`fsync: 'sometimes'`, negative number…). |
| `MOJAY_RECORD_TOO_LARGE` | Message larger than the topic's limit (`maxMessageBytes`, 1 MiB by default). |
| `MOJAY_INVALID_RECORD` | Message that cannot be encoded (header key too long…). |
| `MOJAY_OFFSET_OUT_OF_RANGE` | Offset outside the partition's bounds. |
| `MOJAY_CORRUPT` | Unreadable data on disk. |
| `MOJAY_IO` | File system error. |
| `MOJAY_CLOSED` | Method called after `close()`. |

Rely on `error.code` in your code: messages (`error.message`) are meant for
humans and may change.

## Platforms

macOS and Linux, x64 and arm64, like the library. Windows is not supported in V1.
