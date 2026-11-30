//! A member that stops calling `poll` for longer than `max_poll_interval`
//! leaves its group, like a Kafka consumer after `max.poll.interval.ms`.
//!
//! The tests never sleep a fixed time then check: they wait, with generous
//! deadlines, for what the other members can observe.
//!
//! Multi-process tests rerun this same test binary in a child process
//! (see `child_process`), which plays a given scenario.

#[allow(dead_code)]
mod common;

use std::io::{BufRead, BufReader};
use std::thread;
use std::time::{Duration, Instant};

use common::{config, message, new_db, spawn_child, wait_until};
use mojay::{Consumer, ConsumerConfig, Db, Error, FsyncPolicy, RebalanceEvent, ResetTo};

/// Messages in each of the 2 partitions of topic "t".
const COUNT: u64 = 20;
const STUCK_AFTER: Duration = Duration::from_millis(200);
/// Generous: the whole hand-over normally takes well under a second.
const DEADLINE: Duration = Duration::from_secs(10);
const SHORT: Duration = Duration::from_millis(50);
/// A stuck child exits on its own after this long.
const CHILD_TIMEOUT: Duration = Duration::from_secs(30);
const READY: &str = "READY";

fn topic(db: &Db) {
    db.create_topic("t", config(2, 1 << 20, FsyncPolicy::Never))
        .unwrap();
    let mut producer = db.producer("t").unwrap();
    for i in 0..COUNT {
        producer.send_to(0, &message(i)).unwrap();
        producer.send_to(1, &message(i)).unwrap();
    }
}

fn watched() -> ConsumerConfig {
    ConsumerConfig {
        max_poll_interval: Some(STUCK_AFTER),
        ..ConsumerConfig::default()
    }
}

fn unwatched() -> ConsumerConfig {
    ConsumerConfig {
        max_poll_interval: None,
        ..ConsumerConfig::default()
    }
}

/// Polls `consumer` until it owns `partitions` partitions, or fails.
fn poll_until_owning(consumer: &mut Consumer, partitions: usize) {
    let deadline = Instant::now() + DEADLINE;
    while consumer.assignment().len() != partitions {
        assert!(
            Instant::now() < deadline,
            "never got {partitions} partitions"
        );
        consumer.poll(SHORT).unwrap();
    }
}

/// Reads until a poll returns nothing, and returns how many messages.
fn read_all(consumer: &mut Consumer) -> u64 {
    let mut read = 0;
    loop {
        let records = consumer.poll(Duration::from_millis(300)).unwrap();
        if records.is_empty() {
            return read;
        }
        read += records.len() as u64;
    }
}

/// Waits until group "g" has no live member (nothing else can observe a
/// lone member leaving).
fn wait_until_group_is_empty(db: &Db) {
    wait_until(DEADLINE, || {
        !matches!(
            db.preview_offset_reset("g", "t", None, ResetTo::Earliest),
            Err(Error::GroupActive(_))
        )
    });
}

#[test]
fn child_process() {
    let Some((scenario, db)) = common::child_scenario() else {
        return;
    };
    assert_eq!(scenario, "stuck", "unknown scenario");
    // Takes every partition, reads once, then never polls again: stuck in
    // the middle of processing, while its process lives on.
    let mut consumer = db.consumer("g", &["t"], watched()).unwrap();
    assert_eq!(consumer.assignment().len(), 2);
    assert!(!consumer.poll(SHORT).unwrap().is_empty());
    println!("{READY}");
    thread::sleep(CHILD_TIMEOUT);
}

#[test]
fn a_member_stuck_in_another_process_hands_its_partitions_over() {
    let (dir, db) = new_db();
    topic(&db);
    let mut child = spawn_child("stuck", dir.path());
    let stdout = child.stdout.take().unwrap();
    // The child exits after CHILD_TIMEOUT, closing its output.
    let ready = BufReader::new(stdout)
        .lines()
        .any(|line| line.unwrap().contains(READY));
    assert!(ready, "the stuck member never started");

    let mut other = db.consumer("g", &["t"], unwatched()).unwrap();
    poll_until_owning(&mut other, 2);
    // Nothing was committed by the stuck member: everything is read again.
    assert_eq!(read_all(&mut other), 2 * COUNT);

    child.kill().unwrap();
    child.wait().unwrap();
}

#[test]
fn nothing_is_committed_on_the_way_out() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut stuck = db
        .consumer(
            "g",
            &["t"],
            ConsumerConfig {
                auto_commit: Some(Duration::ZERO),
                ..watched()
            },
        )
        .unwrap();
    // The automatic commit at the start of this poll saves offset 0, then
    // the poll returns messages that the stuck member never finishes.
    assert!(!stuck.poll(SHORT).unwrap().is_empty());
    let committed = |db: &Db| -> Vec<u64> {
        db.committed_offsets("t")
            .unwrap()
            .iter()
            .map(|c| c.offset)
            .collect()
    };
    wait_until_group_is_empty(&db);
    assert_eq!(
        committed(&db),
        vec![0, 0],
        "nothing committed on the way out"
    );

    // Not even on drop, despite the automatic commit.
    drop(stuck);
    assert_eq!(committed(&db), vec![0, 0], "nothing committed on drop");
}

#[test]
fn a_stuck_member_cannot_commit_then_rejoins_at_its_next_poll() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut stuck = db.consumer("g", &["t"], watched()).unwrap();
    let mut other = db.consumer("g", &["t"], unwatched()).unwrap();
    assert_eq!(stuck.assignment().len(), 2);
    stuck.take_rebalance_events();

    poll_until_owning(&mut other, 2);
    let result = stuck.commit();
    assert!(
        matches!(&result, Err(Error::RemovedFromGroup(g)) if g == "g"),
        "{result:?}"
    );
    assert!(
        db.committed_offsets("t").unwrap().is_empty(),
        "nothing written"
    );

    // Its next poll: the partitions it lost, then it joins again and the
    // two members share the partitions.
    stuck.poll(SHORT).unwrap();
    let revoked = |partition| RebalanceEvent::Revoked {
        topic: "t".into(),
        partition,
    };
    let events = stuck.take_rebalance_events();
    assert_eq!(events[..2], [revoked(0), revoked(1)], "{events:?}");
    let deadline = Instant::now() + DEADLINE;
    while stuck.assignment().len() != 1 || other.assignment().len() != 1 {
        assert!(Instant::now() < deadline, "the members never shared");
        stuck.poll(SHORT).unwrap();
        other.poll(SHORT).unwrap();
    }
    stuck.commit().unwrap();
}

#[test]
fn committing_without_polling_still_counts_as_stuck() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut stuck = db.consumer("g", &["t"], watched()).unwrap();
    let deadline = Instant::now() + DEADLINE;
    loop {
        assert!(Instant::now() < deadline, "never left the group");
        match stuck.commit() {
            Ok(()) => thread::sleep(SHORT),
            Err(Error::RemovedFromGroup(_)) => break,
            Err(error) => panic!("{error}"),
        }
    }
    let mut other = db.consumer("g", &["t"], unwatched()).unwrap();
    poll_until_owning(&mut other, 2);
}

#[test]
fn time_spent_inside_poll_does_not_count() {
    let (_dir, db) = new_db();
    db.create_topic("t", config(2, 1 << 20, FsyncPolicy::Never))
        .unwrap();
    let mut patient = db.consumer("g", &["t"], watched()).unwrap();
    // Nothing to read: the poll waits four times the limit.
    assert!(patient.poll(4 * STUCK_AFTER).unwrap().is_empty());
    patient.commit().unwrap();
    assert_eq!(patient.assignment().len(), 2);
}

#[test]
fn without_a_limit_a_member_keeps_its_partitions() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut idle = db.consumer("g", &["t"], unwatched()).unwrap();
    thread::sleep(4 * STUCK_AFTER);
    idle.commit().unwrap();
    assert_eq!(idle.assignment().len(), 2);
    assert!(matches!(
        db.preview_offset_reset("g", "t", None, ResetTo::Earliest),
        Err(Error::GroupActive(_))
    ));
}

#[test]
fn the_default_limit_is_five_minutes_and_must_be_positive() {
    assert_eq!(
        ConsumerConfig::default().max_poll_interval,
        Some(Duration::from_secs(300))
    );
    let (_dir, db) = new_db();
    topic(&db);
    let zero = ConsumerConfig {
        max_poll_interval: Some(Duration::ZERO),
        ..ConsumerConfig::default()
    };
    assert!(matches!(
        db.consumer("g", &["t"], zero),
        Err(Error::InvalidConfig(_))
    ));
}

#[cfg(feature = "async")]
#[test]
fn an_async_consumer_that_stops_polling_leaves_its_group() {
    let (_dir, db) = new_db();
    topic(&db);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut stuck = mojay::AsyncConsumer::open(&db, "g", &["t"], watched())
            .await
            .unwrap();
        let mut other = db.consumer("g", &["t"], unwatched()).unwrap();
        poll_until_owning(&mut other, 2);
        assert!(matches!(
            stuck.commit().await,
            Err(Error::RemovedFromGroup(_))
        ));
        stuck.close().await.unwrap();
    });
}
