use super::*;
use std::path::PathBuf;
use std::sync::Barrier;

struct TestRoot(PathBuf);
impl TestRoot {
    fn new(suffix: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("v17-storage-{}-{suffix}", std::process::id()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&root).unwrap();
        Self(fs::canonicalize(root).unwrap())
    }
}
impl Drop for TestRoot {
    fn drop(&mut self) {
        // Only the exclusively created synthetic test directory.
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn limits() -> BatchLimits {
    BatchLimits::new(16, 64, 128, 2048).unwrap()
}

fn identity(id: &[u8]) -> StorageIdentity {
    StorageIdentity::new(id, b"fixture-format", 128).unwrap()
}

fn directory(root: &TestRoot, name: &str) -> GroupDirectory {
    GroupDirectory::new(&root.0, std::ffi::OsStr::new(name)).unwrap()
}

#[test]
fn recovery_requires_a_regular_canonical_wal_even_when_empty() {
    let root = TestRoot::new("recovery-wal");
    for name in [
        "LOG",
        "0.log",
        "000000.log",
        "1.log",
        "0000001.log",
        "18446744073709551616.log",
    ] {
        fs::write(root.0.join(name), b"not a WAL").unwrap();
    }
    fs::create_dir(root.0.join("000002.log")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("LOG", root.0.join("000003.log")).unwrap();
    assert!(matches!(
        wal::Wal::newest(&root.0),
        Err(GroupError::MissingWal)
    ));
    for (name, number) in [("000001.log", 1), ("1000000.log", 1_000_000)] {
        let wal = root.0.join(name);
        fs::write(&wal, b"").unwrap();
        assert_eq!(wal::Wal::newest(&root.0).unwrap().number, number);
        fs::remove_file(wal).unwrap();
    }
}

#[test]
fn manifest_rollover_preserves_closed_wal_evidence() {
    let root = TestRoot::new("wal-manifest-rollover");
    let dir = directory(&root, "group");
    let owner = identity(b"group");
    drop(GroupDb::create_new(&dir, &owner, limits()).unwrap());
    // As in the pinned upstream DBWALTest, force frequent MANIFEST
    // rollover without transferring a large data set.
    let mut opts = options(false)
        .get_options_from_string("max_manifest_space_amp_pct=0")
        .unwrap();
    opts.set_max_manifest_file_size(1);
    let native = DB::open_cf(&opts, dir.path(), Family::NAMES).unwrap();
    let db = GroupDb::from_db(native, owner.clone(), dir.clone(), limits()).unwrap();
    let current = dir.path().join("CURRENT");
    let initial = fs::read(&current).unwrap();
    for n in 0..8 {
        let mut batch = AtomicBatch::new(limits());
        batch.put(Family::State, b"data", &[n]).unwrap();
        batch.put(Family::Auxiliary, b"receipt", &[n]).unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        if n != 7 {
            db.0.db
                .flush_cf(family(&db.0.db, Family::State).unwrap())
                .unwrap();
        }
    }
    drop(db);
    assert_ne!(fs::read(&current).unwrap(), initial);
    let newest = wal::Wal::newest(dir.path()).unwrap().number;
    let active = dir.path().join(format!("{newest:06}.log"));
    let held = root.0.join("held-wal");
    fs::rename(&active, &held).unwrap();
    assert!(wal::Wal::newest(dir.path()).unwrap().number < newest);
    assert!(matches!(
        GroupDb::open_existing(&dir, &owner, limits()),
        Err(GroupError::MissingWal)
    ));
    fs::rename(held, active).unwrap();
    let db = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
    assert_eq!(db.read(Family::State, b"data").unwrap().unwrap(), [7]);
    assert_eq!(
        db.read(Family::Auxiliary, b"receipt").unwrap().unwrap(),
        [7]
    );
}

#[test]
fn changed_manifest_selection_or_length_invalidates_read_only_check() {
    let root = TestRoot::new("manifest-selection");
    let dir = directory(&root, "group");
    drop(GroupDb::create_new(&dir, &identity(b"group"), limits()).unwrap());
    let current = dir.path().join("CURRENT");
    let original = fs::read_to_string(&current).unwrap();
    let manifest = wal::manifest::Manifest::open(dir.path()).unwrap();
    fs::write(&current, b"MANIFEST-18446744073709551615\n").unwrap();
    assert!(manifest.max_closed_wal(dir.path()).is_err());

    fs::write(current, &original).unwrap();
    let manifest = wal::manifest::Manifest::open(dir.path()).unwrap();
    let file = dir.path().join(original.trim_end());
    let length = fs::metadata(&file).unwrap().len();
    fs::OpenOptions::new()
        .write(true)
        .open(file)
        .unwrap()
        .set_len(length + 1)
        .unwrap();
    assert!(manifest.max_closed_wal(dir.path()).is_err());
}

#[test]
fn damaged_manifest_checksum_fails_before_writable_recovery() {
    let root = TestRoot::new("manifest-checksum");
    let dir = directory(&root, "group");
    let owner = identity(b"group");
    drop(GroupDb::create_new(&dir, &owner, limits()).unwrap());
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim_end());
    let mut bytes = fs::read(&manifest).unwrap();
    let before = wal::inventory(dir.path()).unwrap();
    bytes[0] ^= 0x80;
    fs::write(&manifest, &bytes).unwrap();
    let Err(error) = GroupDb::open_existing(&dir, &owner, limits()) else {
        panic!("accepted a corrupted MANIFEST checksum")
    };
    assert!(error.to_string().contains("checksum mismatch"), "{error}");
    assert_eq!(fs::read(&manifest).unwrap(), bytes);
    assert_eq!(wal::inventory(dir.path()).unwrap(), before);
}

#[test]
fn failed_wal_prefix_rollback_restores_only_grown_numeric_wals() {
    use std::io::Write as _;
    let root = TestRoot::new("wal-rollback");
    let committed = b"exact-committed-wal-prefix";
    let wal = root.0.join("000003.log");
    fs::write(&wal, committed).unwrap();
    fs::write(root.0.join("LOG"), b"diagnostic-log").unwrap();
    fs::write(root.0.join("MANIFEST-000001"), b"manifest").unwrap();
    let before = wal::inventory(&root.0).unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].number, 3);
    assert_eq!(before[0].len, committed.len() as u64);

    // Model a short/partial WAL write plus a rotation file created during
    // the failed call. Diagnostics must never be truncated.
    let mut file = fs::OpenOptions::new().append(true).open(&wal).unwrap();
    file.write_all(b"torn-unacknowledged-tail").unwrap();
    file.sync_all().unwrap();
    let rotated = root.0.join("000004.log");
    fs::write(&rotated, b"torn-new-wal").unwrap();
    let mut log = fs::OpenOptions::new()
        .append(true)
        .open(root.0.join("LOG"))
        .unwrap();
    log.write_all(b"-grown").unwrap();
    log.sync_all().unwrap();

    wal::rollback(&root.0, &before).unwrap();
    assert_eq!(fs::read(&wal).unwrap(), committed);
    assert_eq!(fs::read(&rotated).unwrap(), b"");
    assert_eq!(
        fs::read(root.0.join("LOG")).unwrap(),
        b"diagnostic-log-grown"
    );
    assert_eq!(
        fs::read(root.0.join("MANIFEST-000001")).unwrap(),
        b"manifest"
    );
    // A disappeared old WAL is not an error.
    fs::remove_file(&wal).unwrap();
    wal::rollback(&root.0, &before).unwrap();
}

#[cfg(unix)]
#[test]
fn live_wal_loss_or_replacement_stops_the_writer_before_admission() {
    let root = TestRoot::new("live-wal");
    for mode in ["first", "reopen", "rotated", "replacement"] {
        let dir = directory(&root, mode);
        let owner = identity(mode.as_bytes());
        let mut db = GroupDb::create_new(&dir, &owner, limits()).unwrap();
        let write = |value: &[u8]| {
            let mut batch = AtomicBatch::new(limits());
            batch.put(Family::State, b"data", value).unwrap();
            batch.put(Family::Auxiliary, b"receipt", value).unwrap();
            batch
        };
        let mut expected = None;
        if mode != "first" {
            assert_eq!(db.commit(write(b"old")).unwrap(), CommitOutcome::Applied);
            expected = Some(b"old".as_slice());
        }
        if mode == "reopen" {
            drop(db);
            db = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
            // The new, unwritten WAL is the one the next write needs.
            assert_eq!(wal::Wal::newest(dir.path()).unwrap().len, 0);
        }
        if mode == "rotated" {
            let initial = wal::Wal::newest(dir.path()).unwrap().number;
            // The unflushed auxiliary receipt keeps the predecessor alive.
            db.0.db
                .flush_cf(family(&db.0.db, Family::State).unwrap())
                .unwrap();
            assert!(wal::Wal::newest(dir.path()).unwrap().number > initial);
            assert_eq!(
                db.commit(write(b"current")).unwrap(),
                CommitOutcome::Applied
            );
            expected = Some(b"current".as_slice());
        }
        let view = db.read_view().unwrap();
        let number = wal::Wal::newest(dir.path()).unwrap().number;
        let active = dir.path().join(format!("{number:06}.log"));
        let held = root.0.join(format!("{mode}-held"));
        let before = fs::read(&active).unwrap();
        let sequence = db.0.db.latest_sequence_number();
        fs::rename(&active, &held).unwrap();
        if mode == "replacement" {
            // Same name, same length and even the same bytes, different inode.
            fs::write(&active, &before).unwrap();
        } else if mode == "rotated" {
            assert!(wal::Wal::newest(dir.path()).unwrap().number < number);
        } else {
            assert!(wal::inventory(dir.path()).unwrap().is_empty());
        }
        let mut next = write(b"unexpected");
        next.compare(Family::State, b"data", expected).unwrap();
        let writer = db.clone();
        assert!(matches!(
            writer.commit_checked(next, || panic!("admitted without its live WAL")),
            Err(GroupError::MissingWal)
        ));
        assert_eq!(db.0.db.latest_sequence_number(), sequence);
        assert!(matches!(
            db.read(Family::State, b"data"),
            Err(GroupError::Poisoned)
        ));
        assert!(matches!(
            view.read(Family::Auxiliary, b"receipt"),
            Err(GroupError::Poisoned)
        ));
        assert!(matches!(
            db.commit(write(b"retry")),
            Err(GroupError::Poisoned)
        ));
        assert_eq!(fs::read(&held).unwrap(), before);
        if mode == "replacement" {
            assert_eq!(fs::read(&active).unwrap(), before);
            fs::rename(&active, root.0.join("held-replacement")).unwrap();
        }
        fs::rename(&held, &active).unwrap();
        drop(view);
        drop(writer);
        drop(db);

        let reopened = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
        assert_eq!(
            reopened.read(Family::State, b"data").unwrap().as_deref(),
            expected
        );
        assert_eq!(
            reopened
                .read(Family::Auxiliary, b"receipt")
                .unwrap()
                .as_deref(),
            expected
        );
        assert_eq!(
            reopened.commit(write(b"recovered")).unwrap(),
            CommitOutcome::Applied
        );
        drop(reopened);
        let verified = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
        for (family, key) in [
            (Family::State, b"data".as_slice()),
            (Family::Auxiliary, b"receipt"),
        ] {
            assert_eq!(verified.read(family, key).unwrap().unwrap(), b"recovered");
        }
    }
}

#[test]
fn shrink_of_observed_live_wal_rejects_admission_before_write() {
    let root = TestRoot::new("live-prefix");
    let dir = directory(&root, "shrink");
    let owner = identity(b"shrink");
    let db = GroupDb::create_new(&dir, &owner, limits()).unwrap();
    let write = |value: &[u8]| {
        let mut batch = AtomicBatch::new(limits());
        batch.put(Family::State, b"data", value).unwrap();
        batch
    };
    assert_eq!(db.commit(write(b"old")).unwrap(), CommitOutcome::Applied);
    // The rejected admission samples a complete prefix without appending.
    assert!(matches!(
        db.commit_checked(write(b"rejected"), || Err(
            GroupError::CommitAdmissionRejected
        )),
        Err(GroupError::CommitAdmissionRejected)
    ));
    let current = wal::Wal::newest(dir.path()).unwrap();
    assert!(current.len > 0);
    let path = dir.path().join(format!("{:06}.log", current.number));
    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(current.len - 1).unwrap();
    file.sync_all().unwrap();
    let sequence = db.0.db.latest_sequence_number();
    assert!(matches!(
        db.commit_checked(write(b"unexpected"), || panic!(
            "admitted a shorter live WAL"
        )),
        Err(GroupError::MissingWal)
    ));
    assert_eq!(db.0.db.latest_sequence_number(), sequence);
    assert!(matches!(
        db.read(Family::State, b"data"),
        Err(GroupError::Poisoned)
    ));
    assert_eq!(file.metadata().unwrap().len(), current.len - 1);
}

#[cfg(unix)]
#[test]
fn rollback_rejects_replaced_files_and_leaves_noncanonical_names_untouched() {
    let root = TestRoot::new("rollback-wal-replacement");
    let path = root.0.join("000003.log");
    fs::write(&path, b"good").unwrap();
    let before = wal::inventory(&root.0).unwrap();
    let other = root.0.join("3.log");
    fs::write(&other, b"diagnostics").unwrap();
    wal::rollback(&root.0, &before).unwrap();
    assert_eq!(fs::read(&other).unwrap(), b"diagnostics");

    let held = root.0.join("retained");
    fs::rename(&path, &held).unwrap();
    fs::write(&path, b"replacement").unwrap();
    assert!(wal::rollback(&root.0, &before).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"replacement");
    assert_eq!(fs::read(&held).unwrap(), b"good");
}

#[test]
fn live_and_pinned_point_reads_quarantine_oversized_stored_values() {
    let root = TestRoot::new("oversized-value");
    for mode in ["live", "pinned"] {
        let dir = directory(&root, mode);
        let db = GroupDb::create_new(&dir, &identity(mode.as_bytes()), limits()).unwrap();
        // Simulate persistent corruption outside the bounded batch API.
        let state = family(&db.0.db, Family::State).unwrap();
        db.0.db.put_cf(state, b"data", [1u8; 129]).unwrap();
        let view = db.read_view().unwrap();
        for result in [
            db.read(Family::HardState, IDENTITY_KEY),
            view.read(Family::HardState, IDENTITY_KEY),
        ] {
            assert!(matches!(
                result,
                Err(GroupError::Batch(BatchError::ReservedIdentity))
            ));
        }
        db.check_healthy().unwrap();
        let result = if mode == "live" {
            db.read(Family::State, b"data")
        } else {
            view.read(Family::State, b"data")
        };
        assert!(matches!(result, Err(GroupError::Batch(BatchError::Bounds))));
        assert!(matches!(
            db.read(Family::State, b"data"),
            Err(GroupError::Poisoned)
        ));
        assert!(matches!(
            view.read(Family::State, b"data"),
            Err(GroupError::Poisoned)
        ));
    }
}

#[test]
fn independent_group_open_reopen_identity_and_no_fallback() {
    let root = TestRoot::new("identity");
    let a = directory(&root, "group-a");
    let b = directory(&root, "group-b");
    let absent = directory(&root, "absent");
    assert!(GroupDb::open_existing(&absent, &identity(b"a"), limits()).is_err());
    assert!(!absent.path().exists());

    let first = GroupDb::create_new(&a, &identity(b"a"), limits()).unwrap();
    let second = GroupDb::create_new(&b, &identity(b"b"), limits()).unwrap();
    assert!(GroupDb::create_new(&a, &identity(b"a"), limits()).is_err());
    assert!(GroupDb::open_existing(&a, &identity(b"a"), limits()).is_err());
    for (db, value) in [(&first, b"alpha"), (&second, b"bravo")] {
        let mut batch = AtomicBatch::new(limits());
        batch.compare(Family::State, b"same-key", None).unwrap();
        batch.put(Family::State, b"same-key", value).unwrap();
        batch.put(Family::Auxiliary, b"receipt", value).unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    }
    drop(first);
    drop(second);
    assert!(matches!(
        GroupDb::open_existing(&a, &identity(b"b"), limits()),
        Err(GroupError::IdentityMismatch)
    ));
    let wrong_format = StorageIdentity::new(b"a", b"other-format", 128).unwrap();
    assert!(matches!(
        GroupDb::open_existing(&a, &wrong_format, limits()),
        Err(GroupError::FormatMismatch)
    ));
    let first = GroupDb::open_existing(&a, &identity(b"a"), limits()).unwrap();
    let second = GroupDb::open_existing(&b, &identity(b"b"), limits()).unwrap();
    assert_eq!(
        first.read(Family::State, b"same-key").unwrap().unwrap(),
        b"alpha"
    );
    assert_eq!(
        second.read(Family::State, b"same-key").unwrap().unwrap(),
        b"bravo"
    );
    assert_eq!(
        first.read(Family::Auxiliary, b"receipt").unwrap().unwrap(),
        b"alpha"
    );
    assert_eq!(
        second.read(Family::Auxiliary, b"receipt").unwrap().unwrap(),
        b"bravo"
    );
}

#[test]
fn sync_atomic_cas_snapshot_and_failed_prefix() {
    let root = TestRoot::new("batch");
    let directory = directory(&root, "group");
    let db = GroupDb::create_new(&directory, &identity(b"group"), limits()).unwrap();

    let mut initial = AtomicBatch::new(limits());
    initial.put(Family::HardState, b"vote", b"vote1").unwrap();
    initial.put(Family::RaftLog, b"log", b"entry1").unwrap();
    initial.put(Family::State, b"state", b"old").unwrap();
    initial.put(Family::Auxiliary, b"receipt", b"old").unwrap();
    initial.put(Family::Auxiliary, b"applied", b"1").unwrap();
    assert_eq!(db.commit(initial).unwrap(), CommitOutcome::Applied);
    let snapshot = db.read_view().unwrap();

    let mut wrong = AtomicBatch::new(limits());
    wrong
        .compare(Family::Auxiliary, b"applied", Some(b"0"))
        .unwrap();
    wrong.put(Family::State, b"state", b"invalid").unwrap();
    wrong
        .put(Family::Auxiliary, b"receipt", b"invalid")
        .unwrap();
    assert_eq!(db.commit(wrong).unwrap(), CommitOutcome::CompareFailed);
    assert_eq!(db.read(Family::State, b"state").unwrap().unwrap(), b"old");
    assert_eq!(
        db.read(Family::Auxiliary, b"receipt").unwrap().unwrap(),
        b"old"
    );

    let mut broken = AtomicBatch::new(limits());
    broken.put(Family::State, b"state", b"invalidated").unwrap();
    assert!(broken.put(Family::HardState, IDENTITY_KEY, b"bad").is_err());
    assert!(matches!(
        db.commit(broken),
        Err(GroupError::Batch(BatchError::Invalidated))
    ));
    assert_eq!(db.read(Family::State, b"state").unwrap().unwrap(), b"old");

    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for candidate in [b"new-a", b"new-b"] {
        let copy = db.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut next = AtomicBatch::new(limits());
            next.compare(Family::Auxiliary, b"applied", Some(b"1"))
                .unwrap();
            next.put(Family::State, b"state", candidate).unwrap();
            next.put(Family::Auxiliary, b"receipt", candidate).unwrap();
            next.put(Family::Auxiliary, b"applied", b"2").unwrap();
            barrier.wait();
            copy.commit(next).unwrap()
        }));
    }
    barrier.wait();
    let applied = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|v| *v == CommitOutcome::Applied)
        .count();
    assert_eq!(applied, 1);
    assert_eq!(
        snapshot.read(Family::State, b"state").unwrap().unwrap(),
        b"old"
    );
    assert_eq!(
        snapshot
            .read(Family::Auxiliary, b"receipt")
            .unwrap()
            .unwrap(),
        b"old"
    );
    assert_eq!(
        snapshot
            .read(Family::Auxiliary, b"applied")
            .unwrap()
            .unwrap(),
        b"1"
    );
    drop(snapshot);

    let result = db.read(Family::State, b"state").unwrap().unwrap();
    assert!(result == b"new-a" || result == b"new-b");
    assert_eq!(
        db.read(Family::Auxiliary, b"receipt").unwrap().unwrap(),
        result
    );
    assert_eq!(
        db.read(Family::Auxiliary, b"applied").unwrap().unwrap(),
        b"2"
    );
    drop(db);
    let reopened = GroupDb::open_existing(&directory, &identity(b"group"), limits()).unwrap();
    assert_eq!(
        reopened.read(Family::State, b"state").unwrap().unwrap(),
        result
    );
    assert_eq!(
        reopened
            .read(Family::Auxiliary, b"receipt")
            .unwrap()
            .unwrap(),
        result
    );
    assert_eq!(
        reopened
            .read(Family::Auxiliary, b"applied")
            .unwrap()
            .unwrap(),
        b"2"
    );
}

#[test]
fn actual_pre_wal_admission_rechecks_after_lock_and_cas_without_mutation() {
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };
    let root = TestRoot::new("pre-wal-admission");
    let d = directory(&root, "a");
    let db = GroupDb::create_new(&d, &identity(b"group-a"), limits()).unwrap();
    let mut initial = AtomicBatch::new(limits());
    initial.put(Family::State, b"selector", b"old").unwrap();
    db.commit(initial).unwrap();
    // Compare-false must be known exactly, and must not call admission.
    let mut wrong = AtomicBatch::new(limits());
    wrong
        .compare(Family::State, b"selector", Some(b"wrong"))
        .unwrap();
    wrong.put(Family::State, b"selector", b"bad").unwrap();
    assert_eq!(
        db.commit_checked(wrong, || panic!("compare-false called admission"))
            .unwrap(),
        CommitOutcome::CompareFailed
    );

    // Hold the actual native writer lock while a real waiting caller's
    // monotonic deadline expires. No callback may run before lock/CAS.
    let writer = db.0.writer.lock().unwrap();
    let (started, seen) = mpsc::channel();
    let called = Arc::new(AtomicUsize::new(0));
    let worker_calls = called.clone();
    let copy = db.clone();
    let deadline = Instant::now() + Duration::from_millis(40);
    let worker = std::thread::spawn(move || {
        let mut next = AtomicBatch::new(limits());
        next.compare(Family::State, b"selector", Some(b"old"))
            .unwrap();
        next.put(Family::State, b"selector", b"new").unwrap();
        next.put(Family::Auxiliary, b"receipt", b"new").unwrap();
        started.send(()).unwrap();
        copy.commit_checked(next, || {
            worker_calls.fetch_add(1, Ordering::AcqRel);
            if Instant::now() >= deadline {
                Err(GroupError::CommitAdmissionRejected)
            } else {
                Ok(())
            }
        })
    });
    seen.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(called.load(Ordering::Acquire), 0);
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1))
    }
    drop(writer);
    assert!(matches!(
        worker.join().unwrap(),
        Err(GroupError::CommitAdmissionRejected)
    ));
    assert_eq!(called.load(Ordering::Acquire), 1);
    assert_eq!(
        db.read(Family::State, b"selector").unwrap().unwrap(),
        b"old"
    );
    assert!(db.read(Family::Auxiliary, b"receipt").unwrap().is_none());
    db.check_healthy().unwrap();
    drop(db);
    let reopened = GroupDb::open_existing(&d, &identity(b"group-a"), limits()).unwrap();
    assert_eq!(
        reopened.read(Family::State, b"selector").unwrap().unwrap(),
        b"old"
    );
    assert!(reopened
        .read(Family::Auxiliary, b"receipt")
        .unwrap()
        .is_none());
    let mut next = AtomicBatch::new(limits());
    next.compare(Family::State, b"selector", Some(b"old"))
        .unwrap();
    next.put(Family::State, b"selector", b"new").unwrap();
    next.put(Family::Auxiliary, b"receipt", b"new").unwrap();
    assert_eq!(
        reopened.commit_checked(next, || Ok(())).unwrap(),
        CommitOutcome::Applied
    );
    assert_eq!(
        reopened
            .read(Family::Auxiliary, b"receipt")
            .unwrap()
            .unwrap(),
        b"new"
    );
}

#[test]
fn failed_wal_preparation_precedes_final_admission_and_preserves_committed_prefix() {
    let root = TestRoot::new("wal-admission-order");
    let group = directory(&root, "group");
    let owner = identity(b"group");
    let mut db = GroupDb::create_new(&group, &owner, limits()).unwrap();
    let mut initial = AtomicBatch::new(limits());
    initial.put(Family::HardState, b"selector", b"old").unwrap();
    initial
        .put(Family::RaftLog, b"entry", b"committed")
        .unwrap();
    db.commit(initial).unwrap();

    let select = || {
        let mut batch = AtomicBatch::new(limits());
        batch
            .compare(Family::HardState, b"selector", Some(b"old"))
            .unwrap();
        batch.put(Family::HardState, b"selector", b"new").unwrap();
        batch.delete_log_range(b"entry", b"next").unwrap();
        batch
    };
    // Fail only the directory scan without moving RocksDB's open files.
    Arc::get_mut(&mut db.0).unwrap().directory = directory(&root, "missing");
    let result = db.commit_checked(select(), || panic!("admitted before WAL preparation"));
    assert!(
        matches!(result, Err(GroupError::DirectoryIo(e)) if e.kind() == io::ErrorKind::NotFound)
    );
    assert!(matches!(db.check_healthy(), Err(GroupError::Poisoned)));
    drop(db);

    let reopened = GroupDb::open_existing(&group, &owner, limits()).unwrap();
    assert!(matches!(
        reopened.commit_checked(select(), || Err(GroupError::CommitAdmissionRejected)),
        Err(GroupError::CommitAdmissionRejected)
    ));
    assert_eq!(
        reopened
            .read(Family::HardState, b"selector")
            .unwrap()
            .unwrap(),
        b"old"
    );
    assert_eq!(
        reopened.read(Family::RaftLog, b"entry").unwrap().unwrap(),
        b"committed"
    );
    assert_eq!(
        reopened.commit_checked(select(), || Ok(())).unwrap(),
        CommitOutcome::Applied
    );
    assert_eq!(
        reopened
            .read(Family::HardState, b"selector")
            .unwrap()
            .unwrap(),
        b"new"
    );
    assert!(reopened.read(Family::RaftLog, b"entry").unwrap().is_none());
}

#[test]
fn same_group_snapshot_directory_reopens_and_never_repairs_missing() {
    let root = TestRoot::new("snapshot-placement");
    let d = directory(&root, "a");
    let identity = identity(b"group-a");
    let db = GroupDb::create_new(&d, &identity, limits()).unwrap();
    let snapshots = db.snapshot_directory().unwrap();
    assert_eq!(snapshots, d.path().join("meta-snapshots"));
    let artifact = snapshots.join("fixture-canonical-artifact");
    fs::write(&artifact, b"immutable snapshot fixture").unwrap();
    drop(db);
    let db = GroupDb::open_existing(&d, &identity, limits()).unwrap();
    assert_eq!(db.snapshot_directory().unwrap(), snapshots);
    assert_eq!(fs::read(&artifact).unwrap(), b"immutable snapshot fixture");
    drop(db);
    // Deliberately remove only our own empty test child; ordinary open
    // must not recreate it or retrieve from an alternative root.
    fs::remove_file(&artifact).unwrap();
    fs::remove_dir(&snapshots).unwrap();
    assert!(GroupDb::open_existing(&d, &identity, limits()).is_err());
    assert!(!snapshots.exists());
}

#[test]
fn read_view_quiescence_waits_until_actual_snapshot_drop() {
    let root = TestRoot::new("snapshot-quiescence");
    let d = directory(&root, "a");
    let db = GroupDb::create_new(&d, &identity(b"group-a"), limits()).unwrap();
    let clone = db.clone();
    assert!(db.read_views_drained().unwrap());
    let old = db.read_view().unwrap();
    assert!(!clone.read_views_drained().unwrap());
    let later = clone.read_view().unwrap();
    let mut batch = AtomicBatch::new(limits());
    batch.put(Family::State, b"selected", b"new").unwrap();
    db.commit(batch).unwrap();
    assert_eq!(old.read(Family::State, b"selected").unwrap(), None);
    drop(old);
    assert!(!db.read_views_drained().unwrap());
    drop(later);
    assert!(db.read_views_drained().unwrap());
    let current = clone.read_view().unwrap();
    assert_eq!(
        current.read(Family::State, b"selected").unwrap(),
        Some(b"new".to_vec())
    );
    assert!(!db.read_views_drained().unwrap());
    drop(current);
    assert!(db.read_views_drained().unwrap());
}

#[test]
fn typed_placement_binding_rechecks_actual_reserved_identity() {
    let root = TestRoot::new("typed-placement-binding");
    let d = directory(&root, "a");
    let expected = identity(b"group-a");
    let db = GroupDb::create_new(&d, &expected, limits()).unwrap();
    assert!(db.require_identity(&expected).is_ok());
    assert!(matches!(
        db.require_identity(&identity(b"group-b")),
        Err(GroupError::IdentityMismatch)
    ));
    assert!(db.check_healthy().is_ok());
    // In the deliberately isolated physical fixture only, bypass the
    // reserved-key AtomicBatch guard to model corrupt persisted identity.
    let hard = family(&db.0.db, Family::HardState).unwrap();
    db.0.db.put_cf(hard, IDENTITY_KEY, b"corrupt").unwrap();
    assert!(matches!(
        db.require_identity(&expected),
        Err(GroupError::IdentityMismatch)
    ));
    assert!(matches!(db.check_healthy(), Err(GroupError::Poisoned)));
}

#[test]
fn one_log_owner_and_shared_quarantine() {
    let root = TestRoot::new("exclusive-log-owner");
    let d = directory(&root, "a");
    let db = GroupDb::create_new(&d, &identity(b"group-a"), limits()).unwrap();
    db.claim_log_owner().unwrap();
    let reader = db.clone();
    assert!(matches!(
        reader.claim_log_owner(),
        Err(GroupError::LogOwnerClaimed)
    ));
    assert!(reader.check_healthy().is_ok());
    reader.claim_state_owner().unwrap();
    let artifact = crate::ArtifactStore::open(&db, 4, 128).unwrap();
    assert!(crate::ArtifactStore::open(&reader, 4, 128).is_err());
    drop(artifact);
    assert!(crate::ArtifactStore::open(&db, 4, 128).is_err());
    assert!(matches!(
        db.claim_state_owner(),
        Err(GroupError::StateOwnerClaimed)
    ));
    db.quarantine();
    assert!(matches!(reader.check_healthy(), Err(GroupError::Poisoned)));
    assert!(matches!(
        reader.read(Family::State, b"x"),
        Err(GroupError::Poisoned)
    ));
}

#[test]
fn poisoned_writer_cannot_return_a_read_or_acknowledgment() {
    let root = TestRoot::new("poison");
    let directory = directory(&root, "group");
    let db = GroupDb::create_new(&directory, &identity(b"group"), limits()).unwrap();
    let view = db.read_view().unwrap();
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = db.0.writer.lock().unwrap();
        panic!("synthetic writer failure");
    }));
    assert!(panicked.is_err());
    assert!(matches!(
        db.read(Family::State, b"state"),
        Err(GroupError::Poisoned)
    ));
    assert!(matches!(
        view.read(Family::State, b"state"),
        Err(GroupError::Poisoned)
    ));
    let mut write = AtomicBatch::new(limits());
    write.put(Family::State, b"state", b"never").unwrap();
    assert!(matches!(db.commit(write), Err(GroupError::Poisoned)));
}

#[cfg(unix)]
#[test]
fn corrupt_or_missing_initial_wal_rejects_reopen_after_process_crash() {
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};

    const CHILD_ROOT: &str = "PANGROVA_S08_WAL_FIXTURE_ROOT";
    const CHILD_GROUP: &str = "PANGROVA_S08_WAL_FIXTURE_GROUP";
    // The exact same real test executable performs a synchronous write,
    // records a private fixture marker and is killed without DB::drop.
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        let mode = std::env::var(CHILD_GROUP).unwrap();
        assert!(matches!(
            mode.as_str(),
            "intact" | "corrupt" | "missing" | "after-sst" | "rotated"
        ));
        let dir = GroupDirectory::new(&root, std::ffi::OsStr::new(&mode)).unwrap();
        let owner = identity(mode.as_bytes());
        let mut db = GroupDb::create_new(&dir, &owner, limits()).unwrap();
        if matches!(mode.as_str(), "after-sst" | "rotated") {
            let mut old = AtomicBatch::new(limits());
            old.put(Family::State, b"data", b"old").unwrap();
            old.put(Family::Auxiliary, b"receipt", b"old").unwrap();
            assert_eq!(db.commit(old).unwrap(), CommitOutcome::Applied);
            drop(db);
            // Normal writable recovery flushes the previous WAL into SSTs.
            db = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
            assert!(fs::read_dir(dir.path()).unwrap().any(|entry| entry
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "sst")));
            assert_eq!(db.read(Family::State, b"data").unwrap().unwrap(), b"old");
            if mode == "rotated" {
                // Force real rotation without a large workload. The unflushed
                // receipt keeps the old WAL live while State flushes to SST.
                let mut prior = AtomicBatch::new(limits());
                prior
                    .put(Family::State, b"data", b"before-rotation")
                    .unwrap();
                prior
                    .put(Family::Auxiliary, b"receipt", b"before-rotation")
                    .unwrap();
                assert_eq!(db.commit(prior).unwrap(), CommitOutcome::Applied);
                db.0.db
                    .flush_cf(family(&db.0.db, Family::State).unwrap())
                    .unwrap();
            }
        }
        let mut batch = AtomicBatch::new(limits());
        batch.put(Family::State, b"data", b"acknowledged").unwrap();
        batch
            .put(Family::Auxiliary, b"receipt", b"acknowledged")
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let marker = root.join(format!("{mode}-ready"));
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(marker)
            .unwrap();
        file.write_all(b"real-sync-write-complete").unwrap();
        file.sync_all().unwrap();
        loop {
            std::thread::park();
        }
    }

    struct ChildGuard(Option<Child>);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(child) = &mut self.0 {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
    let root = TestRoot::new("wal");
    for mode in ["intact", "corrupt", "missing", "after-sst", "rotated"] {
        let marker = root.0.join(format!("{mode}-ready"));
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "group::tests::corrupt_or_missing_initial_wal_rejects_reopen_after_process_crash",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ROOT, &root.0)
            .env(CHILD_GROUP, mode)
            .spawn()
            .unwrap();
        let mut child = ChildGuard(Some(child));
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if marker.is_file() && fs::read(&marker).unwrap() == b"real-sync-write-complete" {
                break;
            }
            assert!(
                child.0.as_mut().unwrap().try_wait().unwrap().is_none(),
                "fixture child exited before durable write"
            );
            assert!(
                Instant::now() < deadline,
                "fixture child did not finish durable write"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let child_process = child.0.as_mut().unwrap();
        child_process.kill().unwrap();
        let status = child_process.wait().unwrap();
        child.0 = None;
        assert!(!status.success());

        let dir = directory(&root, mode);
        let mut wals: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension().is_some_and(|ext| ext == "log")
                    && path
                        .file_stem()
                        .and_then(|stem| stem.to_str())
                        .is_some_and(|stem| {
                            !stem.is_empty() && stem.bytes().all(|ch| ch.is_ascii_digit())
                        })
            })
            .collect();
        wals.sort_unstable_by_key(|path| {
            path.file_stem()
                .unwrap()
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        });
        assert!(!wals.is_empty(), "fixture did not produce real WAL files");
        if matches!(mode, "after-sst" | "rotated") {
            assert_eq!(wals.len(), if mode == "rotated" { 2 } else { 1 });
            let latest = wals.last().unwrap();
            let held = root.0.join("held-wal");
            fs::rename(latest, &held).unwrap();
            let before = wal::inventory(dir.path()).unwrap();
            let owner = identity(mode.as_bytes());
            assert!(matches!(
                GroupDb::open_existing(&dir, &owner, limits()),
                Err(GroupError::MissingWal)
            ));
            assert_eq!(
                wal::inventory(dir.path()).unwrap(),
                before,
                "failed open changed a WAL"
            );
            // Restore the exact bytes to the isolated crash fixture. Both
            // recovery and a subsequent restart with no writes must work.
            fs::rename(held, latest).unwrap();
            for _ in 0..2 {
                let reopened = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
                assert_eq!(
                    reopened.read(Family::State, b"data").unwrap().unwrap(),
                    b"acknowledged"
                );
                assert_eq!(
                    reopened
                        .read(Family::Auxiliary, b"receipt")
                        .unwrap()
                        .unwrap(),
                    b"acknowledged"
                );
            }
            continue;
        } else if mode == "intact" {
            // A genuine no-corruption process crash must recover the
            // acknowledged values; otherwise negatives would be ambiguous.
            let reopened =
                GroupDb::open_existing(&dir, &identity(mode.as_bytes()), limits()).unwrap();
            assert_eq!(
                reopened.read(Family::State, b"data").unwrap().unwrap(),
                b"acknowledged"
            );
            assert_eq!(
                reopened
                    .read(Family::Auxiliary, b"receipt")
                    .unwrap()
                    .unwrap(),
                b"acknowledged"
            );
            continue;
        } else if mode == "corrupt" {
            let last = wals.last().unwrap();
            let mut file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(last)
                .unwrap();
            assert!(file.metadata().unwrap().len() > 16);
            file.seek(SeekFrom::Start(8)).unwrap();
            let mut byte = [0_u8; 1];
            file.read_exact(&mut byte).unwrap();
            byte[0] ^= 0xff;
            file.seek(SeekFrom::Start(8)).unwrap();
            file.write_all(&byte).unwrap();
            file.sync_all().unwrap();
        } else {
            // This fixture has no initial identity checkpoint/SST. Removing
            // the initial WAL must not produce a newly usable empty group.
            for wal in wals {
                fs::remove_file(wal).unwrap();
            }
        }
        assert!(GroupDb::open_existing(&dir, &identity(mode.as_bytes()), limits()).is_err());
        assert!(
            dir.path().exists(),
            "recovery must not delete/recreate uncertain group"
        );
    }
}

#[test]
fn state_auxiliary_scans_share_exact_snapshot_and_bounds() {
    let root = TestRoot::new("state-auxiliary-scan");
    let d = directory(&root, "a");
    let db = GroupDb::create_new(&d, &identity(b"group-a"), limits()).unwrap();
    let mut b = AtomicBatch::new(limits());
    for k in [b"p1", b"p2", b"q0"] {
        b.put(Family::State, k, b"old").unwrap();
        b.put(Family::Auxiliary, k, b"index").unwrap();
    }
    b.put(Family::RaftLog, b"p1", b"log").unwrap();
    db.commit(b).unwrap();
    let view = db.read_view().unwrap();
    let mut state = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(b"p"), Some(b"q"))
        .unwrap();
    let mut aux = view
        .state_cursor(
            StateFamily::Auxiliary,
            ScanStart::Inclusive(b"p"),
            Some(b"q"),
        )
        .unwrap();
    assert!(matches!(
        state.next_page(1, 4),
        Err(GroupError::Batch(BatchError::Bounds))
    ));
    let p = state.next_page(1, 5).unwrap();
    assert_eq!(
        p.records,
        vec![ScanRecord {
            key: b"p1".to_vec(),
            value: b"old".to_vec()
        }]
    );
    assert!(p.has_more);
    let mut b = AtomicBatch::new(limits());
    b.delete(Family::State, b"p2").unwrap();
    b.put(Family::Auxiliary, b"p2", b"new").unwrap();
    b.put(Family::State, b"p3", b"fresh").unwrap();
    db.commit(b).unwrap();
    let p = state.next_page(1, 5).unwrap();
    assert_eq!(
        p.records,
        vec![ScanRecord {
            key: b"p2".to_vec(),
            value: b"old".to_vec()
        }]
    );
    assert!(!p.has_more);
    let p = aux.next_page(2, 14).unwrap();
    assert_eq!(
        p.records
            .iter()
            .map(|r| r.value.as_slice())
            .collect::<Vec<_>>(),
        vec![b"index", b"index"]
    );
    assert!(!p.has_more);
    let mut equal = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(b"q"), Some(b"q"))
        .unwrap();
    assert!(equal.next_page(1, 5).unwrap().records.is_empty());
    assert!(matches!(
        view.state_cursor(StateFamily::State, ScanStart::Inclusive(b"q"), Some(b"p")),
        Err(GroupError::Batch(BatchError::InvalidScanRange))
    ));
    let current = db.read_view().unwrap();
    let mut s = current
        .state_cursor(StateFamily::State, ScanStart::Exclusive(b"p1"), Some(b"q"))
        .unwrap();
    assert_eq!(
        s.next_page(2, 20).unwrap().records,
        vec![ScanRecord {
            key: b"p3".to_vec(),
            value: b"fresh".to_vec()
        }]
    );
    let mut a = current
        .state_cursor(
            StateFamily::Auxiliary,
            ScanStart::Exclusive(b"p1"),
            Some(b"q"),
        )
        .unwrap();
    assert_eq!(
        a.next_page(2, 20).unwrap().records,
        vec![ScanRecord {
            key: b"p2".to_vec(),
            value: b"new".to_vec()
        }]
    );
    let mut l = current.log_cursor(ScanStart::Beginning, None).unwrap();
    assert_eq!(
        l.next_page(2, 20).unwrap().records,
        vec![ScanRecord {
            key: b"p1".to_vec(),
            value: b"log".to_vec()
        }]
    );
}

#[test]
fn state_pages_preserve_every_row_at_511_512_and_513() {
    const PAGE_ROWS: usize = 512;
    const PAGE_BYTES: usize = 16 * 1024;
    let root = TestRoot::new("state-page-boundaries");
    let limits = BatchLimits::new(PAGE_ROWS, 64, 128, PAGE_BYTES).unwrap();

    for count in [511, 512, 513] {
        let name = format!("rows-{count}");
        let d = directory(&root, &name);
        let db = GroupDb::create_new(&d, &identity(name.as_bytes()), limits).unwrap();
        let expected: Vec<_> = (0..count)
            .map(|n| ScanRecord {
                key: format!("row-{n:04}").into_bytes(),
                value: format!("value-{n:04}").into_bytes(),
            })
            .collect();
        for rows in expected.chunks(128) {
            let mut batch = AtomicBatch::new(limits);
            for row in rows {
                batch.put(Family::State, &row.key, &row.value).unwrap();
            }
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        }

        let view = db.read_view().unwrap();
        let mut cursor = view
            .state_cursor(StateFamily::State, ScanStart::Beginning, None)
            .unwrap();
        let mut consumed = 0;
        for rows in expected.chunks(PAGE_ROWS) {
            let page = cursor.next_page(PAGE_ROWS, PAGE_BYTES).unwrap();
            assert_eq!(page.records, rows, "rows at position {consumed} of {count}");
            consumed += rows.len();
            assert_eq!(page.has_more, consumed < expected.len());
        }
        assert_eq!(consumed, count);
        let end = cursor.next_page(PAGE_ROWS, PAGE_BYTES).unwrap();
        assert!(end.records.is_empty());
        assert!(!end.has_more);
    }
}

#[test]
fn ordered_log_pages_exact_snapshot_and_atomic_half_open_tombstone() {
    let root = TestRoot::new("log-pages");
    let directory = directory(&root, "group");
    let db = GroupDb::create_new(&directory, &identity(b"group"), limits()).unwrap();
    let mut batch = AtomicBatch::new(limits());
    for key in [b"a", b"b", b"c", b"d"] {
        batch.put(Family::RaftLog, key, b"xx").unwrap();
    }
    batch.put(Family::HardState, b"purged", b"none").unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let before = db.read_view().unwrap();
    let mut cursor = before.log_cursor(ScanStart::Beginning, Some(b"d")).unwrap();
    let first = cursor.next_page(2, 6).unwrap();
    assert!(first.has_more);
    assert_eq!(
        first
            .records
            .iter()
            .map(|r| r.key.as_slice())
            .collect::<Vec<_>>(),
        vec![b"a".as_slice(), b"b".as_slice()]
    );
    let mut empty = before.log_cursor(ScanStart::Beginning, Some(b"a")).unwrap();
    assert!(empty.next_page(2, 6).unwrap().records.is_empty());
    assert!(matches!(
        before.log_cursor(ScanStart::Inclusive(b"d"), Some(b"a")),
        Err(GroupError::Batch(BatchError::InvalidScanRange))
    ));
    assert!(matches!(
        before.log_cursor(ScanStart::Exclusive(b"d"), Some(b"a")),
        Err(GroupError::Batch(BatchError::InvalidScanRange))
    ));
    let mut equal = before
        .log_cursor(ScanStart::Inclusive(b"a"), Some(b"a"))
        .unwrap();
    assert!(equal.next_page(2, 6).unwrap().records.is_empty());
    let mut budget = before.log_cursor(ScanStart::Beginning, None).unwrap();
    assert!(matches!(
        budget.next_page(2, 2),
        Err(GroupError::Batch(BatchError::Bounds))
    ));
    assert_eq!(budget.next_page(1, 3).unwrap().records[0].key, b"a");
    drop(budget);

    let mut reject = AtomicBatch::new(limits());
    reject
        .compare(Family::HardState, b"purged", Some(b"wrong"))
        .unwrap();
    reject.delete_log_range(b"b", b"d").unwrap();
    reject.put(Family::HardState, b"purged", b"c").unwrap();
    assert_eq!(db.commit(reject).unwrap(), CommitOutcome::CompareFailed);
    assert_eq!(db.read(Family::RaftLog, b"b").unwrap().unwrap(), b"xx");
    let mut purge = AtomicBatch::new(limits());
    purge
        .compare(Family::HardState, b"purged", Some(b"none"))
        .unwrap();
    purge.delete_log_range(b"b", b"d").unwrap();
    purge.put(Family::HardState, b"purged", b"c").unwrap();
    assert_eq!(db.commit(purge).unwrap(), CommitOutcome::Applied);
    let after = db.read_view().unwrap();
    let current = after
        .log_cursor(ScanStart::Beginning, None)
        .unwrap()
        .next_page(4, 12)
        .unwrap();
    assert_eq!(
        current
            .records
            .iter()
            .map(|r| r.key.as_slice())
            .collect::<Vec<_>>(),
        vec![b"a".as_slice(), b"d".as_slice()]
    );
    assert!(!current.has_more);
    assert_eq!(
        after.read(Family::HardState, b"purged").unwrap().unwrap(),
        b"c"
    );
    // Continue the very same native snapshot iterator after the
    // concurrent tombstone; it must still return the original c.
    let next = cursor.next_page(2, 6).unwrap();
    assert!(!next.has_more);
    assert_eq!(next.records[0].key, b"c");
    assert!(cursor.next_page(2, 6).unwrap().records.is_empty());
    let old = before
        .log_cursor(ScanStart::Beginning, None)
        .unwrap()
        .next_page(4, 12)
        .unwrap();
    assert_eq!(old.records.len(), 4);
    assert_eq!(
        before.read(Family::HardState, b"purged").unwrap().unwrap(),
        b"none"
    );
}
