//! The per-topic message size limit, `max_message_bytes`: 1 MiB by default,
//! like Kafka's default `max.message.bytes`.

#[allow(dead_code)]
mod common;

use common::{ALL, new_db};
use mojay::{Db, Error, LogConfig, MAX_RECORD_SIZE, Message, TopicConfig};

/// Encoded size of a message with only a value: the value plus this overhead.
const OVERHEAD: usize = 35;
const DEFAULT_LIMIT: usize = 1024 * 1024;

fn topic(db: &Db, max_message_bytes: Option<u64>) {
    let mut log = LogConfig::default();
    if let Some(max) = max_message_bytes {
        log.max_message_bytes = max;
    }
    db.create_topic("t", TopicConfig { partitions: 1, log })
        .unwrap();
}

/// A message whose encoded size is exactly `size`.
fn message_of(size: usize) -> Message {
    Message::with_value(vec![b'x'; size - OVERHEAD])
}

fn assert_too_large(result: mojay::Result<u64>, size: usize, max: usize) {
    assert!(
        matches!(result, Err(Error::RecordTooLarge { size: s, max: m }) if s == size && m == max),
        "{result:?}"
    );
}

#[test]
fn the_default_limit_is_one_mebibyte_like_kafka() {
    assert_eq!(LogConfig::default().max_message_bytes, DEFAULT_LIMIT as u64);
    let (_dir, db) = new_db();
    topic(&db, None);
    let mut producer = db.producer("t").unwrap();

    assert_eq!(producer.send_to(0, &message_of(DEFAULT_LIMIT)).unwrap(), 0);
    assert_too_large(
        producer.send_to(0, &message_of(DEFAULT_LIMIT + 1)),
        DEFAULT_LIMIT + 1,
        DEFAULT_LIMIT,
    );
    // Refused before anything was written: the producer goes on.
    assert_eq!(producer.send_to(0, &message_of(100)).unwrap(), 1);
    let records = db.reader("t").unwrap().read(0, 0, ALL).unwrap();
    assert_eq!(records.len(), 2);
}

#[test]
fn a_topic_can_accept_larger_messages() {
    let (_dir, db) = new_db();
    topic(&db, Some(4 << 20));
    let mut producer = db.producer("t").unwrap();
    let large = message_of(2 << 20);
    producer.send_to(0, &large).unwrap();
    assert_too_large(
        producer.send_to(0, &message_of((4 << 20) + 1)),
        (4 << 20) + 1,
        4 << 20,
    );

    let records = db.reader("t").unwrap().read(0, 0, ALL).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].value, large.value);
}

#[test]
fn a_batch_with_one_message_too_large_writes_nothing() {
    let (_dir, db) = new_db();
    topic(&db, None);
    let mut producer = db.producer("t").unwrap();
    let batch = vec![
        message_of(100),
        message_of(DEFAULT_LIMIT + 1),
        message_of(100),
    ];
    assert!(matches!(
        producer.send_batch_to(0, &batch),
        Err(Error::RecordTooLarge { .. })
    ));
    assert_eq!(db.reader("t").unwrap().read_limit(0).unwrap(), 0);
}

#[test]
fn the_limit_must_fit_the_format() {
    let (_dir, db) = new_db();
    for max in [0, OVERHEAD as u64 - 1, MAX_RECORD_SIZE as u64 + 1] {
        let log = LogConfig {
            max_message_bytes: max,
            ..LogConfig::default()
        };
        let result = db.create_topic("t", TopicConfig { partitions: 1, log });
        assert!(
            matches!(result, Err(Error::InvalidConfig(_))),
            "{max}: {result:?}"
        );
    }
    // The bounds themselves are accepted.
    topic(&db, Some(MAX_RECORD_SIZE as u64));
    db.create_topic(
        "smallest",
        TopicConfig {
            partitions: 1,
            log: LogConfig {
                max_message_bytes: OVERHEAD as u64,
                ..LogConfig::default()
            },
        },
    )
    .unwrap();
    let mut producer = db.producer("smallest").unwrap();
    producer.send_to(0, &Message::default()).unwrap();
}

#[test]
fn the_limit_is_kept_with_the_topic() {
    let (_dir, db) = new_db();
    topic(&db, Some(4096));
    assert_eq!(
        db.describe_topic("t").unwrap().config.log.max_message_bytes,
        4096
    );
    // Another producer, opened later, applies the same limit.
    let mut producer = db.producer("t").unwrap();
    assert_too_large(producer.send_to(0, &message_of(4097)), 4097, 4096);
}
