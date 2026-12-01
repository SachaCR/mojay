//! Broadcasts: one message to every partition (`Producer::send_to_all`),
//! completed by the next producer if the broadcaster dies on the way.
//!
//! Multi-process tests rerun this same test binary in a child process
//! (see `child_process`), which plays a given scenario.

#[allow(dead_code)]
mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::thread;
use std::time::Duration;

use common::{ALL, config, new_db, spawn_child};
use mojay::{ConsumerConfig, Db, Error, FsyncPolicy, LogConfig, Message, TopicConfig};

const PARTITIONS: u32 = 4;
const READY: &str = "READY";

fn topic(db: &Db) {
    db.create_topic("t", config(PARTITIONS, 1 << 20, FsyncPolicy::Never))
        .unwrap();
}

/// The values in each partition, in order.
fn values(db: &Db) -> Vec<Vec<String>> {
    let mut reader = db.reader("t").unwrap();
    (0..PARTITIONS)
        .map(|p| {
            reader
                .read(p, 0, ALL)
                .unwrap()
                .into_iter()
                .map(|r| String::from_utf8(r.value.unwrap()).unwrap())
                .collect()
        })
        .collect()
}

/// The files left in the topic's broadcasts folder.
fn broadcast_files(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir.join("topics/t/broadcasts")).map_or(Vec::new(), |entries| {
        entries
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect()
    })
}

#[test]
fn child_process() {
    let Some((scenario, db)) = common::child_scenario() else {
        return;
    };
    // `broadcast_forever:<run>`: broadcasts "<run>-<i>" for i = 0, 1, …
    // until killed. READY after the first one.
    let run = scenario
        .strip_prefix("broadcast_forever:")
        .unwrap_or_else(|| panic!("unknown scenario: {scenario}"));
    let mut producer = db.producer("t").unwrap();
    for i in 0..u64::MAX {
        producer
            .send_to_all(&Message::with_value(format!("{run}-{i}")))
            .unwrap();
        if i == 0 {
            println!("{READY}");
        }
    }
}

#[test]
fn a_broadcast_reaches_every_partition_once() {
    let (dir, db) = new_db();
    topic(&db);
    let mut producer = db.producer("t").unwrap();
    producer.send_to(2, &Message::with_value("before")).unwrap();

    let offsets = producer
        .send_to_all(&Message::with_value("reload"))
        .unwrap();
    assert_eq!(offsets, vec![0, 0, 1, 0]);
    for (partition, values) in values(&db).iter().enumerate() {
        assert_eq!(values.last().unwrap(), "reload", "partition {partition}");
        assert_eq!(values.iter().filter(|v| *v == "reload").count(), 1);
    }
    assert!(broadcast_files(dir.path()).is_empty());
}

#[test]
fn every_member_of_a_group_sees_a_broadcast() {
    let (_dir, db) = new_db();
    topic(&db);
    let mut members: Vec<_> = (0..PARTITIONS)
        .map(|_| db.consumer("g", &["t"], ConsumerConfig::default()).unwrap())
        .collect();
    // Let the members share the partitions: one each.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while members.iter().any(|m| m.assignment().len() != 1) {
        assert!(std::time::Instant::now() < deadline, "never balanced");
        for member in &mut members {
            member.poll(Duration::from_millis(20)).unwrap();
        }
    }

    db.producer("t")
        .unwrap()
        .send_to_all(&Message::with_value("reload"))
        .unwrap();
    for member in &mut members {
        let records = member.poll(Duration::from_secs(5)).unwrap();
        let values: Vec<_> = records.iter().map(|r| r.value.clone()).collect();
        assert_eq!(values, vec![Some(b"reload".to_vec())]);
    }
}

#[test]
fn a_refused_message_writes_nothing() {
    let (dir, db) = new_db();
    let log = LogConfig {
        max_message_bytes: 100,
        ..LogConfig::default()
    };
    db.create_topic(
        "t",
        TopicConfig {
            partitions: PARTITIONS,
            log,
        },
    )
    .unwrap();
    let mut producer = db.producer("t").unwrap();
    let result = producer.send_to_all(&Message::with_value(vec![0u8; 200]));
    assert!(
        matches!(result, Err(Error::RecordTooLarge { .. })),
        "{result:?}"
    );
    assert!(values(&db).iter().all(Vec::is_empty));
    assert!(broadcast_files(dir.path()).is_empty(), "no intent either");
}

#[cfg(feature = "async")]
#[test]
fn an_async_broadcast_reaches_every_partition() {
    let (_dir, db) = new_db();
    topic(&db);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut producer = mojay::AsyncProducer::open(&db, "t").await.unwrap();
        let offsets = producer
            .send_to_all(Message::with_value("reload"))
            .await
            .unwrap();
        assert_eq!(offsets.len(), PARTITIONS as usize);
        producer.close().await.unwrap();
    });
    assert!(values(&db).iter().all(|v| v == &vec!["reload".to_string()]));
}

#[test]
fn broadcasts_cut_short_by_a_killed_producer_are_completed() {
    let (dir, db) = new_db();
    topic(&db);
    // Killed after different delays, to stop it at different steps.
    for (run, delay_ms) in [0u64, 1, 3, 7, 15].into_iter().enumerate() {
        let mut child = spawn_child(&format!("broadcast_forever:{run}"), dir.path());
        let stdout = child.stdout.take().unwrap();
        let mut lines = BufReader::new(stdout).lines();
        // The test harness output may precede READY on its line.
        assert!(
            lines.any(|line| line.unwrap().contains(READY)),
            "the broadcaster exited before its first broadcast"
        );
        thread::sleep(Duration::from_millis(delay_ms));
        child.kill().unwrap();
        child.wait().unwrap();

        // The next producer completes what the dead one started.
        drop(db.producer("t").unwrap());
        let left = broadcast_files(dir.path());
        assert!(left.is_empty(), "run {run}: files left: {left:?}");
        let partitions = values(&db);
        let everywhere: BTreeSet<&String> = partitions.iter().flatten().collect();
        for (partition, values) in partitions.iter().enumerate() {
            let mut counts: BTreeMap<&String, usize> = BTreeMap::new();
            for value in values {
                *counts.entry(value).or_default() += 1;
            }
            assert_eq!(
                counts.keys().copied().collect::<BTreeSet<_>>(),
                everywhere,
                "run {run}: partition {partition} misses a broadcast"
            );
            // At most one extra copy per crash, on the partition in flight.
            assert!(
                counts.values().all(|&n| n <= 2),
                "run {run}: partition {partition}: {counts:?}"
            );
        }
    }
}
