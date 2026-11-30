//! Topic deletion tests: refused while in use (in this process or another),
//! groups forgetting the deleted topic, interrupted deletions, older formats.
//!
//! Multi-process tests rerun this same test binary in a child process
//! (see `child_process`), which plays a given scenario.

#[allow(dead_code)]
mod common;

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::Child;
use std::thread;
use std::time::{Duration, Instant};

use common::{config, message, new_db, spawn_child};
use mojay::{ConsumerConfig, Db, Error, FsyncPolicy, TopicConfig};

const COUNT: u64 = 10;
const POLL: Duration = Duration::from_millis(200);
/// A child that holds a topic exits on its own after this long: a failing
/// test never leaves it running.
const CHILD_TIMEOUT: Duration = Duration::from_secs(30);
/// Printed by a child once it holds the topic.
const READY: &str = "READY";

/// Topic `name` with 2 partitions holding `count` messages.
fn topic_with_messages(db: &Db, name: &str, count: u64) {
    db.create_topic(name, config(2, 1 << 20, FsyncPolicy::Never))
        .unwrap();
    let mut producer = db.producer(name).unwrap();
    for i in 0..count {
        producer.send(&message(i)).unwrap();
    }
}

/// Reads and commits everything group `group` has not read yet in `topic`,
/// and returns the offsets read, sorted.
fn read_and_commit(db: &Db, group: &str, topic: &str) -> Vec<(u32, u64)> {
    let mut consumer = db
        .consumer(group, &[topic], ConsumerConfig::default())
        .unwrap();
    let mut read = Vec::new();
    loop {
        let records = consumer.poll(POLL).unwrap();
        if records.is_empty() {
            break;
        }
        read.extend(records.iter().map(|r| (r.partition, r.offset)));
    }
    consumer.commit().unwrap();
    read.sort_unstable();
    read
}

fn assert_in_use(result: mojay::Result<()>) {
    assert!(
        matches!(&result, Err(Error::TopicInUse(name)) if name == "t"),
        "{result:?}"
    );
}

#[test]
fn child_process() {
    let Some((scenario, db)) = common::child_scenario() else {
        return;
    };
    // `hold:<what>`: open topic "t", print READY, and keep it open until
    // killed by the parent (or CHILD_TIMEOUT).
    let what = scenario
        .strip_prefix("hold:")
        .unwrap_or_else(|| panic!("unknown scenario: {scenario}"));
    let held: Box<dyn std::any::Any> = match what {
        "producer" => Box::new(db.producer("t").unwrap()),
        "reader" => Box::new(db.reader("t").unwrap()),
        "consumer" => Box::new(db.consumer("g", &["t"], ConsumerConfig::default()).unwrap()),
        other => panic!("unknown thing to hold: {other}"),
    };
    println!("{READY}");
    thread::sleep(CHILD_TIMEOUT);
    drop(held);
}

/// Starts a child that holds topic "t" open, and waits until it does.
fn hold_in_child(what: &str, dir: &Path) -> Child {
    let mut child = spawn_child(&format!("hold:{what}"), dir);
    let stdout = child.stdout.take().unwrap();
    // The child exits after CHILD_TIMEOUT, closing its output: this cannot
    // wait forever. The test harness output may precede READY on its line.
    let ready = BufReader::new(stdout)
        .lines()
        .any(|line| line.unwrap().contains(READY));
    assert!(ready, "the child exited before holding the topic ({what})");
    child
}

#[test]
fn deleting_a_topic_removes_it_and_frees_its_name() {
    let (dir, db) = new_db();
    topic_with_messages(&db, "t", COUNT);
    db.delete_topic("t").unwrap();

    assert!(db.list_topics().unwrap().is_empty());
    assert!(!dir.path().join("topics/t").exists());
    let leftovers: Vec<_> = fs::read_dir(dir.path().join("topics"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .filter(|name| name.to_string_lossy().starts_with(".deleting-"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    assert!(matches!(db.reader("t"), Err(Error::UnknownTopic(_))));
    assert!(matches!(db.producer("t"), Err(Error::UnknownTopic(_))));

    // The name is free: a new, empty topic.
    db.create_topic("t", TopicConfig::default()).unwrap();
    assert_eq!(db.reader("t").unwrap().read_limit(0).unwrap(), 0);
}

#[test]
fn deleting_an_unknown_or_invalid_topic_is_an_error() {
    let (_dir, db) = new_db();
    assert!(
        matches!(db.delete_topic("missing"), Err(Error::UnknownTopic(name)) if name == "missing")
    );
    assert!(matches!(
        db.delete_topic("../x"),
        Err(Error::InvalidName { .. })
    ));
}

#[test]
fn deletion_is_refused_while_the_topic_is_open_in_this_process() {
    let (_dir, db) = new_db();
    topic_with_messages(&db, "t", COUNT);

    let producer = db.producer("t").unwrap();
    assert_in_use(db.delete_topic("t"));
    drop(producer);

    let reader = db.reader("t").unwrap();
    let second_reader = db.reader("t").unwrap();
    assert_in_use(db.delete_topic("t"));
    drop(reader);
    assert_in_use(db.delete_topic("t"));
    drop(second_reader);

    let consumer = db.consumer("g", &["t"], ConsumerConfig::default()).unwrap();
    assert_in_use(db.delete_topic("t"));
    drop(consumer);

    // Nothing was deleted by the refusals.
    assert_eq!(read_and_commit(&db, "check", "t").len(), COUNT as usize);
    db.delete_topic("t").unwrap();
}

#[test]
fn deletion_is_refused_while_another_process_has_the_topic_open() {
    for what in ["producer", "reader", "consumer"] {
        let (dir, db) = new_db();
        topic_with_messages(&db, "t", COUNT);
        let mut child = hold_in_child(what, dir.path());

        assert_in_use(db.delete_topic("t"));
        assert!(db.list_topics().unwrap().contains(&"t".to_string()));

        // A process that dies loses its locks: the topic can be deleted.
        child.kill().unwrap();
        child.wait().unwrap();
        db.delete_topic("t").unwrap();
        assert!(db.list_topics().unwrap().is_empty(), "held by a {what}");
    }
}

#[test]
fn groups_forget_a_deleted_topic() {
    let (dir, db) = new_db();
    topic_with_messages(&db, "t", COUNT);
    // A topic whose name starts like the other one: kept intact.
    topic_with_messages(&db, "t-1", COUNT);
    assert_eq!(read_and_commit(&db, "g", "t").len(), COUNT as usize);
    assert_eq!(read_and_commit(&db, "g", "t-1").len(), COUNT as usize);

    db.delete_topic("t").unwrap();

    let group = dir.path().join("groups/g");
    assert!(!group.join("offsets/t").exists());
    assert!(group.join("offsets/t-1").exists());
    let mut locks: Vec<String> = fs::read_dir(group.join("partitions"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    locks.sort();
    assert_eq!(locks, ["t-1-0.lock", "t-1-1.lock"]);
    assert_eq!(db.committed_offsets("t-1").unwrap().len(), 2);

    // Recreated under the same name: the group reads it from the start,
    // instead of resuming at the old offsets (5 per partition), which the
    // read limit would clamp, skipping these messages.
    topic_with_messages(&db, "t", 3);
    assert_eq!(read_and_commit(&db, "g", "t").len(), 3);
}

/// What a crash right after the rename leaves: the topic is gone, but its
/// `.deleting-*` directory and the groups' offsets remain.
fn interrupt_deletion_after_rename(dir: &Path, db: &Db) {
    topic_with_messages(db, "t", COUNT);
    assert_eq!(read_and_commit(db, "g", "t").len(), COUNT as usize);
    fs::rename(
        dir.join("topics/t"),
        dir.join("topics/.deleting-t-12345-67890"),
    )
    .unwrap();
    assert!(db.list_topics().unwrap().is_empty());
    assert!(dir.join("groups/g/offsets/t").exists());
}

#[test]
fn create_finishes_an_interrupted_deletion_first() {
    let (dir, db) = new_db();
    interrupt_deletion_after_rename(dir.path(), &db);

    topic_with_messages(&db, "t", 3);
    assert!(!dir.path().join("topics/.deleting-t-12345-67890").exists());
    assert_eq!(read_and_commit(&db, "g", "t").len(), 3, "no stale offsets");
}

#[test]
fn delete_finishes_an_interrupted_deletion_first() {
    let (dir, db) = new_db();
    interrupt_deletion_after_rename(dir.path(), &db);
    topic_with_messages(&db, "other", 1);

    db.delete_topic("other").unwrap();
    assert!(!dir.path().join("topics/.deleting-t-12345-67890").exists());
    assert!(!dir.path().join("groups/g/offsets/t").exists());
}

#[test]
fn topic_of_format_2_is_refused_but_can_be_deleted() {
    let (dir, db) = new_db();
    topic_with_messages(&db, "t", COUNT);
    // What Mojay 0.1.x created: format 2, no topic.lock.
    let topic = dir.path().join("topics/t");
    let meta = fs::read_to_string(topic.join("meta.toml")).unwrap();
    fs::write(
        topic.join("meta.toml"),
        meta.replace("format_version = 3", "format_version = 2"),
    )
    .unwrap();
    fs::remove_file(topic.join("topic.lock")).unwrap();

    for error in [db.producer("t").err(), db.reader("t").err()] {
        let error = error.expect("a format 2 topic must be refused");
        assert!(matches!(error, Error::Corrupt { .. }), "{error}");
        assert!(error.to_string().contains("format version 2"), "{error}");
    }
    db.delete_topic("t").unwrap();
    topic_with_messages(&db, "t", 3);
    assert_eq!(read_and_commit(&db, "g", "t").len(), 3);
}

#[test]
fn a_topic_deleted_while_waiting_is_never_half_seen() {
    // Creations and deletions in a loop, next to readers opening the topic:
    // a reader opens a complete topic, or gets UnknownTopic (or TopicInUse
    // for the deleter), never an I/O error on a half-deleted directory.
    let (_dir, db) = new_db();
    let deadline = Instant::now() + Duration::from_secs(2);
    let deleter = thread::spawn({
        let db = db.clone();
        move || {
            while Instant::now() < deadline {
                match db.create_topic("t", TopicConfig::default()) {
                    Ok(()) | Err(Error::TopicExists(_)) => {}
                    Err(e) => panic!("create: {e}"),
                }
                match db.delete_topic("t") {
                    Ok(()) | Err(Error::TopicInUse(_) | Error::UnknownTopic(_)) => {}
                    Err(e) => panic!("delete: {e}"),
                }
            }
        }
    });
    let mut opened = 0;
    while Instant::now() < deadline {
        match db.reader("t") {
            Ok(reader) => {
                assert_eq!(reader.partitions(), 1);
                opened += 1;
            }
            Err(Error::UnknownTopic(_)) => {}
            Err(e) => panic!("open: {e}"),
        }
    }
    deleter.join().unwrap();
    assert!(opened > 0, "the reader never saw the topic");
}
