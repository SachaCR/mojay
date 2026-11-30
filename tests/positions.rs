//! Moving a consumer's position: `seek`, `seek_to_beginning`, `seek_to_end`,
//! and resetting a stopped group's committed offsets.
//!
//! Multi-process tests rerun this same test binary in a child process
//! (see `child_process`), which plays a given scenario.

#[allow(dead_code)]
mod common;

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::Child;
use std::thread;
use std::time::Duration;

use common::{config, message, new_db, spawn_child};
use std::time::Instant;

use mojay::{ConsumerConfig, Db, Error, FsyncPolicy, OffsetChange, RebalanceEvent, ResetTo};

/// Messages in the single partition of topic "t".
const COUNT: u64 = 10;
const POLL: Duration = Duration::from_millis(200);
/// A child that holds a consumer exits on its own after this long.
const CHILD_TIMEOUT: Duration = Duration::from_secs(30);
const READY: &str = "READY";

/// Topic "t": one partition holding `COUNT` messages, offsets 0..COUNT.
fn topic(db: &Db) {
    db.create_topic("t", config(1, 1 << 20, FsyncPolicy::Never))
        .unwrap();
    let mut producer = db.producer("t").unwrap();
    for i in 0..COUNT {
        producer.send_to(0, &message(i)).unwrap();
    }
}

/// The offsets the next polls return, until one returns nothing.
fn offsets_read(consumer: &mut mojay::Consumer) -> Vec<u64> {
    let mut offsets = Vec::new();
    loop {
        let records = consumer.poll(POLL).unwrap();
        if records.is_empty() {
            return offsets;
        }
        offsets.extend(records.iter().map(|r| r.offset));
    }
}

fn consumer(db: &Db) -> mojay::Consumer {
    db.consumer("g", &["t"], ConsumerConfig::default()).unwrap()
}

// ---------------------------------------------------------------------------
// seek

#[test]
fn seek_moves_the_position_backwards_and_forwards() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut consumer = consumer(&db);
    assert_eq!(offsets_read(&mut consumer), (0..COUNT).collect::<Vec<_>>());

    consumer.seek("t", 0, 3).unwrap();
    assert_eq!(consumer.position("t", 0), Some(3));
    assert_eq!(offsets_read(&mut consumer), (3..COUNT).collect::<Vec<_>>());

    consumer.seek("t", 0, 8).unwrap();
    assert_eq!(offsets_read(&mut consumer), vec![8, 9]);
}

#[test]
fn seek_to_beginning_and_end() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut consumer = consumer(&db);
    consumer.seek_to_end("t", 0).unwrap();
    assert!(offsets_read(&mut consumer).is_empty());

    // Only messages written after the seek are read.
    db.producer("t")
        .unwrap()
        .send_to(0, &message(COUNT))
        .unwrap();
    assert_eq!(offsets_read(&mut consumer), vec![COUNT]);

    consumer.seek_to_beginning("t", 0).unwrap();
    assert_eq!(offsets_read(&mut consumer).len(), COUNT as usize + 1);
}

#[test]
fn seek_beyond_the_read_limit_is_refused() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut consumer = consumer(&db);
    consumer.seek("t", 0, 4).unwrap();

    let result = consumer.seek("t", 0, COUNT + 1);
    assert!(
        matches!(result, Err(Error::OffsetOutOfRange { offset, start: 0, end }) if offset == COUNT + 1 && end == COUNT),
        "{result:?}"
    );
    assert_eq!(consumer.position("t", 0), Some(4), "position unchanged");
    // The read limit itself is the end: accepted.
    consumer.seek("t", 0, COUNT).unwrap();
}

#[test]
fn seek_on_a_partition_not_owned_is_refused() {
    let (_dir, db) = new_db();
    topic(&db);
    db.create_topic("other", config(1, 1 << 20, FsyncPolicy::Never))
        .unwrap();
    let mut consumer = consumer(&db);

    for (topic, partition) in [("t", 1), ("other", 0)] {
        let result = consumer.seek(topic, partition, 0);
        assert!(
            matches!(&result, Err(Error::PartitionNotAssigned { topic: t, partition: p }) if t == topic && *p == partition),
            "{result:?}"
        );
        assert!(consumer.seek_to_beginning(topic, partition).is_err());
        assert!(consumer.seek_to_end(topic, partition).is_err());
    }
}

#[test]
fn a_seek_is_saved_only_by_a_commit() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut consumer = consumer(&db);
    assert_eq!(offsets_read(&mut consumer).len(), COUNT as usize);
    consumer.commit().unwrap();

    // Not committed: forgotten when the consumer closes.
    consumer.seek("t", 0, 2).unwrap();
    drop(consumer);
    let mut consumer = self::consumer(&db);
    assert!(offsets_read(&mut consumer).is_empty());

    // Committed: the group replays from there.
    consumer.seek("t", 0, 2).unwrap();
    consumer.commit().unwrap();
    drop(consumer);
    let mut consumer = self::consumer(&db);
    assert_eq!(offsets_read(&mut consumer), (2..COUNT).collect::<Vec<_>>());
}

#[cfg(feature = "async")]
#[test]
fn async_seek_takes_effect_before_the_next_poll() {
    let (_dir, db) = new_db();
    topic(&db);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut consumer = mojay::AsyncConsumer::open(&db, "g", &["t"], ConsumerConfig::default())
            .await
            .unwrap();
        consumer.seek("t", 0, 7).await.unwrap();
        let records = consumer.poll(POLL).await.unwrap();
        assert_eq!(records.first().map(|r| r.offset), Some(7));

        consumer.seek_to_beginning("t", 0).await.unwrap();
        assert_eq!(
            consumer.poll(POLL).await.unwrap().first().map(|r| r.offset),
            Some(0)
        );
        consumer.seek_to_end("t", 0).await.unwrap();
        assert!(consumer.poll(POLL).await.unwrap().is_empty());
        assert!(matches!(
            consumer.seek("t", 3, 0).await,
            Err(Error::PartitionNotAssigned { .. })
        ));
        consumer.close().await.unwrap();
    });
}

/// Longer than the delay between two rebalances of a member (200 ms).
const REBALANCE_DUE: Duration = Duration::from_millis(250);

/// Topic "t2": 2 partitions holding `COUNT` messages each.
fn two_partitions(db: &Db) {
    db.create_topic("t2", config(2, 1 << 20, FsyncPolicy::Never))
        .unwrap();
    let mut producer = db.producer("t2").unwrap();
    for i in 0..COUNT {
        producer.send_to(0, &message(i)).unwrap();
        producer.send_to(1, &message(i)).unwrap();
    }
}

/// Member `a` owns both partitions of "t2" and member `b` none, then `a`
/// hands partition 1 over: `b`'s next rebalance takes it.
fn hand_partition_1_over(db: &Db) -> (mojay::Consumer, mojay::Consumer) {
    let mut a = db
        .consumer("g", &["t2"], ConsumerConfig::default())
        .unwrap();
    let b = db
        .consumer("g", &["t2"], ConsumerConfig::default())
        .unwrap();
    assert_eq!(a.assignment().len(), 2);
    assert!(b.assignment().is_empty(), "a holds both partitions");
    thread::sleep(REBALANCE_DUE);
    a.poll(Duration::ZERO).unwrap();
    assert_eq!(a.assignment(), vec![("t2".to_string(), 0)]);
    thread::sleep(REBALANCE_DUE);
    (a, b)
}

#[test]
fn a_poll_that_receives_partitions_returns_before_reading_them() {
    let (_dir, db) = new_db();
    two_partitions(&db);
    let (_a, mut b) = hand_partition_1_over(&db);

    // Messages are waiting on partition 1, yet this poll returns at once,
    // empty: the consumer can seek the new partition first.
    let started = Instant::now();
    assert!(b.poll(Duration::from_secs(10)).unwrap().is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "returned at once"
    );
    assert_eq!(
        b.take_rebalance_events(),
        vec![RebalanceEvent::Assigned {
            topic: "t2".to_string(),
            partition: 1
        }]
    );

    b.seek("t2", 1, 7).unwrap();
    let records = b.poll(POLL).unwrap();
    assert_eq!(
        records.first().map(|r| (r.partition, r.offset)),
        Some((1, 7))
    );
}

#[cfg(feature = "async")]
#[test]
fn an_async_poll_that_receives_partitions_returns_before_reading_them() {
    let (_dir, db) = new_db();
    two_partitions(&db);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut a = db
            .consumer("g", &["t2"], ConsumerConfig::default())
            .unwrap();
        let mut b = mojay::AsyncConsumer::open(&db, "g", &["t2"], ConsumerConfig::default())
            .await
            .unwrap();
        assert!(
            b.assignment().await.unwrap().is_empty(),
            "a holds both partitions"
        );
        thread::sleep(REBALANCE_DUE);
        a.poll(Duration::ZERO).unwrap();
        thread::sleep(REBALANCE_DUE);

        let started = Instant::now();
        assert!(b.poll(Duration::from_secs(10)).await.unwrap().is_empty());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "returned at once"
        );
        assert_eq!(b.assignment().await.unwrap(), vec![("t2".to_string(), 1)]);
        b.seek("t2", 1, 7).await.unwrap();
        let records = b.poll(POLL).await.unwrap();
        assert_eq!(
            records.first().map(|r| (r.partition, r.offset)),
            Some((1, 7))
        );
        b.close().await.unwrap();
    });
}

// ---------------------------------------------------------------------------
// Resetting a stopped group's offsets

#[test]
fn child_process() {
    let Some((scenario, db)) = common::child_scenario() else {
        return;
    };
    assert_eq!(scenario, "member", "unknown scenario");
    let member = consumer(&db);
    println!("{READY}");
    thread::sleep(CHILD_TIMEOUT);
    drop(member);
}

/// A member of group "g" in another process, alive until killed.
fn member_in_child(dir: &Path) -> Child {
    let mut child = spawn_child("member", dir);
    let stdout = child.stdout.take().unwrap();
    // The child exits after CHILD_TIMEOUT, closing its output: this cannot
    // wait forever. The test harness output may precede READY on its line.
    let ready = BufReader::new(stdout)
        .lines()
        .any(|line| line.unwrap().contains(READY));
    assert!(ready, "the member exited before joining");
    child
}

#[test]
fn reset_moves_a_stopped_group() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut member = consumer(&db);
    assert_eq!(offsets_read(&mut member).len(), COUNT as usize);
    member.commit().unwrap();
    drop(member);

    let change = |before, after| {
        vec![OffsetChange {
            partition: 0,
            before,
            after,
        }]
    };
    assert_eq!(
        db.reset_offsets("g", "t", None, ResetTo::Offset(4))
            .unwrap(),
        change(Some(COUNT), 4)
    );
    assert_eq!(
        offsets_read(&mut consumer(&db)),
        (4..COUNT).collect::<Vec<_>>()
    );

    assert_eq!(
        db.reset_offsets("g", "t", Some(0), ResetTo::Earliest)
            .unwrap(),
        change(Some(4), 0)
    );
    assert_eq!(db.committed_offsets("t").unwrap()[0].offset, 0);
    assert_eq!(
        db.reset_offsets("g", "t", None, ResetTo::Latest).unwrap(),
        change(Some(0), COUNT)
    );
    assert!(offsets_read(&mut consumer(&db)).is_empty());
}

#[test]
fn preview_changes_nothing() {
    let (dir, db) = new_db();
    topic(&db);
    let preview = db
        .preview_offset_reset("never-ran", "t", None, ResetTo::Offset(6))
        .unwrap();
    assert_eq!(
        preview,
        vec![OffsetChange {
            partition: 0,
            before: None,
            after: 6
        }]
    );
    assert!(db.committed_offsets("t").unwrap().is_empty());
    assert!(
        !dir.path().join("groups/never-ran").exists(),
        "no folder created"
    );

    // A group that never ran can be reset: it starts from there.
    db.reset_offsets("never-ran", "t", None, ResetTo::Offset(6))
        .unwrap();
    let mut consumer = db
        .consumer("never-ran", &["t"], ConsumerConfig::default())
        .unwrap();
    assert_eq!(offsets_read(&mut consumer), (6..COUNT).collect::<Vec<_>>());
}

#[test]
fn reset_keeps_the_other_partitions() {
    let (_dir, db) = new_db();
    db.create_topic("t", config(2, 1 << 20, FsyncPolicy::Never))
        .unwrap();
    let mut producer = db.producer("t").unwrap();
    for i in 0..4 {
        producer.send_to(i % 2, &message(u64::from(i))).unwrap();
    }
    let mut member = consumer(&db);
    while !member.poll(POLL).unwrap().is_empty() {}
    member.commit().unwrap();
    drop(member);

    db.reset_offsets("g", "t", Some(1), ResetTo::Earliest)
        .unwrap();
    let committed: Vec<(u32, u64)> = db
        .committed_offsets("t")
        .unwrap()
        .iter()
        .map(|c| (c.partition, c.offset))
        .collect();
    assert_eq!(committed, vec![(0, 2), (1, 0)]);
}

#[test]
fn reset_refuses_invalid_requests() {
    let (_dir, db) = new_db();
    topic(&db);
    assert!(matches!(
        db.reset_offsets("g", "t", None, ResetTo::Offset(COUNT + 1)),
        Err(Error::OffsetOutOfRange { .. })
    ));
    assert!(matches!(
        db.reset_offsets("g", "t", Some(5), ResetTo::Earliest),
        Err(Error::UnknownPartition {
            partition: 5,
            partitions: 1
        })
    ));
    assert!(matches!(
        db.reset_offsets("g", "missing", None, ResetTo::Earliest),
        Err(Error::UnknownTopic(_))
    ));
    assert!(matches!(
        db.reset_offsets("../g", "t", None, ResetTo::Earliest),
        Err(Error::InvalidName { .. })
    ));
    assert!(
        db.committed_offsets("t").unwrap().is_empty(),
        "nothing written"
    );
}

#[test]
fn reset_is_refused_while_the_group_has_a_live_member() {
    let (dir, db) = new_db();
    topic(&db);

    // In this process.
    let member = consumer(&db);
    for result in [
        db.reset_offsets("g", "t", None, ResetTo::Earliest),
        db.preview_offset_reset("g", "t", None, ResetTo::Earliest),
    ] {
        assert!(
            matches!(&result, Err(Error::GroupActive(g)) if g == "g"),
            "{result:?}"
        );
    }
    drop(member);

    // In another process, until it dies.
    let mut child = member_in_child(dir.path());
    assert!(matches!(
        db.reset_offsets("g", "t", None, ResetTo::Earliest),
        Err(Error::GroupActive(_))
    ));
    child.kill().unwrap();
    child.wait().unwrap();
    db.reset_offsets("g", "t", None, ResetTo::Earliest).unwrap();
}
