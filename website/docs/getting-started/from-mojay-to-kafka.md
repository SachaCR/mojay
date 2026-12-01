---
sidebar_position: 4
title: From Mojay to Kafka
description: Keep Kafka behind your own interface, prototype and test with Mojay, then switch to Kafka in production.
---

Mojay is first made to **prototype Kafka-style applications without a
broker**. The idea is simple: your application doesn't talk to Mojay or Kafka
directly, but to a small interface of its own. Mojay implements it during
development and in tests; Kafka implements it in production.

Mojay doesn't speak the Kafka protocol and has its own API, and that's fine:
the interface hides the API. What matters is that Mojay **behaves** like Kafka
where your code can tell the difference: partitioning by key, ordering,
consumer groups, committed offsets, at-least-once delivery. The last section
lists where the two still differ.

## The pattern

1. **Describe what the application needs**, in its own words: "publish an order
   event", "give me the next order events", "these are processed". Not
   "producer", "partition" or "offset".
2. **Write a Mojay adapter** that implements that interface. Use it on your
   machine and in your tests: every test gets a real log in a temporary folder,
   with nothing to start.
3. **Write a Kafka adapter** with your Kafka client, for production.

The application only depends on the interface, so switching is a matter of
choosing which adapter to build at start-up. This is the *ports and adapters*
(hexagonal) architecture: the interface is the port, Mojay and Kafka are
adapters.

## In Rust

The example uses the async API (`cargo add mojay --features async`), because
Kafka clients are usually async too: both adapters then fit the same traits.

```rust
use std::error::Error;
use std::time::Duration;

use mojay::{AsyncConsumer, AsyncProducer, ConsumerConfig, Db, Message, TopicConfig};

type BoxError = Box<dyn Error + Send + Sync>;

/// Publishes order events. Nothing here is specific to Mojay or Kafka.
trait OrderEvents {
    async fn publish(&mut self, order_id: &str, event: &[u8]) -> Result<(), BoxError>;
}

/// Reads order events as a member of a consumer group.
trait OrderEventStream {
    /// The next events; empty if none arrived in time.
    async fn next_batch(&mut self) -> Result<Vec<Vec<u8>>, BoxError>;
    /// Marks every event returned so far as processed.
    async fn processed(&mut self) -> Result<(), BoxError>;
}

// --- The Mojay adapters -------------------------------------------------

struct MojayOrderEvents(AsyncProducer);

impl OrderEvents for MojayOrderEvents {
    async fn publish(&mut self, order_id: &str, event: &[u8]) -> Result<(), BoxError> {
        // The order id is the key: all events of an order stay in order.
        self.0.send(Message::new(order_id, event)).await?;
        Ok(())
    }
}

struct MojayOrderEventStream(AsyncConsumer);

impl OrderEventStream for MojayOrderEventStream {
    async fn next_batch(&mut self) -> Result<Vec<Vec<u8>>, BoxError> {
        let records = self.0.poll(Duration::from_millis(500)).await?;
        Ok(records.into_iter().filter_map(|r| r.value).collect())
    }

    async fn processed(&mut self) -> Result<(), BoxError> {
        Ok(self.0.commit().await?)
    }
}

// --- The application: it only knows the traits --------------------------

async fn handle_orders(events: &mut impl OrderEventStream) -> Result<usize, BoxError> {
    let mut handled = 0;
    loop {
        let batch = events.next_batch().await?;
        if batch.is_empty() {
            return Ok(handled);
        }
        handled += batch.len();
        events.processed().await?;
    }
}

fn main() -> Result<(), BoxError> {
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(run())
}

async fn run() -> Result<(), BoxError> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    db.create_topic("orders", TopicConfig { partitions: 3, ..Default::default() })?;

    let mut publisher = MojayOrderEvents(AsyncProducer::open(&db, "orders").await?);
    publisher.publish("order-1", b"created").await?;
    publisher.publish("order-1", b"paid").await?;
    publisher.publish("order-2", b"created").await?;

    let consumer = AsyncConsumer::open(&db, "billing", &["orders"], ConsumerConfig::default()).await?;
    let mut stream = MojayOrderEventStream(consumer);
    assert_eq!(handle_orders(&mut stream).await?, 3);
    println!("handled 3 events");
    Ok(())
}
```

`handle_orders` never mentions Mojay: a `KafkaOrderEventStream` implementing
the same trait plugs in without changing it. The example creates its data
folder with `tempfile`, as a test would, and starts a tokio runtime (crate
`tokio` with the `rt` feature); `#[tokio::main]` works just as well.

## In TypeScript

The same pattern with the Node.js package:

```ts
import { Db } from '@mojay-dev/node'

// The application's own interfaces: nothing here is specific to Mojay or Kafka.
interface OrderEvents {
  publish(orderId: string, event: string): Promise<void>
  close(): Promise<void>
}

interface OrderEventStream {
  /** The next events; empty if none arrived in time. */
  nextBatch(): Promise<string[]>
  /** Marks every event returned so far as processed. */
  processed(): Promise<void>
  close(): Promise<void>
}

// The Mojay adapters.
function mojayOrderEvents(db: Db, topic: string): OrderEvents {
  const producer = db.producer(topic)
  return {
    // The order id is the key: all events of an order stay in order.
    publish: async (orderId, event) => { await producer.send({ key: orderId, value: event }) },
    close: () => producer.close(),
  }
}

function mojayOrderEventStream(db: Db, group: string, topic: string): OrderEventStream {
  const consumer = db.consumer(group, [topic])
  return {
    nextBatch: async () => (await consumer.poll(500)).map((r) => r.value.toString()),
    processed: () => consumer.commit(),
    close: () => consumer.close(),
  }
}

// The application: it only knows the interfaces.
async function handleOrders(events: OrderEventStream): Promise<number> {
  let handled = 0
  for (;;) {
    const batch = await events.nextBatch()
    if (batch.length === 0) return handled
    handled += batch.length
    await events.processed()
  }
}
```

## Writing the Kafka adapter

The names below are the standard Kafka client settings; how you set them
depends on your client library.

| Mojay | Kafka client |
| --- | --- |
| `Db::open(folder)` | `bootstrap.servers` |
| `db.create_topic(name, config)` | The admin client, or the broker's automatic topic creation |
| `producer.send(Message::new(key, value))` | Produce a record with a key and a value to the topic |
| `producer.send_to_all(message)` | A loop sending to each partition, or a transaction |
| Message headers | Record headers |
| The consumer's group name | `group.id` |
| `ConsumerConfig::start_from` | `auto.offset.reset` |
| `ConsumerConfig::auto_commit` | `enable.auto.commit` and `auto.commit.interval.ms` |
| `ConsumerConfig::max_poll_interval` | `max.poll.interval.ms` |
| The topic's `max_message_bytes` | The topic's `max.message.bytes` (and the producer's `max.request.size`) |
| `consumer.poll(timeout)` | The client's poll, or receive, call |
| `consumer.commit()` | Commit the consumer's offsets |
| `consumer.seek(topic, partition, offset)`, `seek_to_beginning`, `seek_to_end` | `seek`, `seekToBeginning`, `seekToEnd` |
| `db.reset_offsets(group, topic, partition, to)`, `mojay reset-offsets` | `kafka-consumer-groups --reset-offsets` |
| `take_rebalance_events()` after a `poll` (a `poll` that receives partitions returns before reading them) | A rebalance listener (callbacks), called inside `poll` |

**Two defaults differ, so set them explicitly in the Kafka adapter:**

- **Where a new group starts.** Mojay starts from the beginning
  (`StartFrom::Earliest`); Kafka's `auto.offset.reset` is `latest` by default,
  so a new group only sees new messages.
- **Committing.** Mojay commits only when you call `commit()`, unless you set
  `auto_commit`; Kafka clients usually enable `enable.auto.commit` by default.

## What to check before switching

Mojay behaves like Kafka for:

- **Partitioning by key**: the same murmur2 hash as Kafka's default
  partitioner. With the same partition count, a key lands in the same
  partition in both.
- **Ordering** within a partition, and no ordering across partitions.
- **Consumer groups**: members share the partitions, and rebalance when one
  joins, leaves or crashes.
- **Committed offsets**: a committed offset is the next one the group will
  read, as in Kafka.
- **At-least-once delivery**: after a crash, messages processed since the last
  commit are read again. Your code must handle duplicates in both.

It differs on:

| Topic | Mojay | Kafka |
| --- | --- | --- |
| Machines | One machine, one disk, no replication | A cluster, with replicas |
| Largest message | 1 MiB by default, up to 16 MiB per topic (`max_message_bytes`) | About 1 MB by default (`max.message.bytes`), configurable |
| A member that stops polling | Leaves the group after `max_poll_interval` (5 min by default), from inside its own process: a frozen process keeps its partitions | Removed from the group after `max.poll.interval.ms` (5 min by default) |
| Rebalances | During `poll`, at most every 200 ms | Coordinated by the broker |
| Delivery latency | A few milliseconds under load, up to 50 ms after a quiet period | Depends on the cluster and the client settings |
| Partition count | Fixed at creation | Can be increased (which moves keys to other partitions) |
| Deleting a topic | Refused while it's in use | Accepted; clients get errors afterwards |
| Not supported | Transactions, exactly-once, compaction, compression | Supported |

Message sizes behave the same by default: Mojay refuses messages larger than
1 MiB, as a default Kafka broker does. If you raise `max_message_bytes` on a
Mojay topic, raise `max.message.bytes` on the Kafka topic too.

## Related pages

- [Getting started with Rust](./rust.md), including the async API
- [Getting started with Node.js](./nodejs.md)
- [Consumers and groups](../concepts/consumers-and-groups.md)
- [Topics and partitions](../concepts/topics-and-partitions.md)
