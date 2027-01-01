//! Lost CDC terminal acknowledgement and old process exit across maintenance takeover.
use super::*;
use meta_protocol::{
    coordinator::CoordinatorIdentity,
    execution::owner::LeadershipPurpose,
    journal::acceptance::{self as journal, QueryJournalIdempotency, QueryJournalRecord},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        publication::SourceAuthorityReceipt,
        query::{self, OriginalQueryAdmission},
    },
    storage::PersistedMembership,
};
use meta_storage::{BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity};
mod original;

const G: u64 = 2;
const MAX: u64 = 4096;
const LIMIT: usize = 32768;

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
fn log(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 2,
        node_id: 1,
        index,
    }
}
fn successor() -> LeadershipTerm {
    LeadershipTerm {
        purpose: LeadershipPurpose::MaintenanceControl,
        holder: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "new".into(),
                incarnation: "second".into(),
            },
            generation: 6,
            token: 12,
        },
        epoch: 62,
        acquired_at: at(91),
        expires_at: at(110),
        released: false,
    }
}

#[test]
fn successor_can_only_complete_the_verified_terminal_from_the_original_write() {
    let f = original::original();
    let proof = ScheduledQualityClosure {
        operation_id: b"recover-cdc".to_vec(),
        intent_sha256: [11; 32],
        original_epoch: 9,
        maintenance_revision: 62,
        maintenance: successor(),
        anchor_expiry: f.anchor.anchor.expires_at,
        observed_at: at(93),
        applied: log(64),
    };
    let link = f
        .verified
        .write_commit()
        .unwrap()
        .require_receipt(&f.receipt)
        .unwrap();
    let recover = |record: &QueryJournalRecord,
                   receipt: &journal::VerifiedWriteCommit,
                   closure: &ScheduledQualityClosure| {
        record.recover_verified_cdc(&f.policy, &f.admission, receipt, closure)
    };
    assert!(recover(&f.acknowledged, &link, &proof).is_err());
    assert!(recover(&f.committed, &link, &proof).is_err());
    let mut other = link.clone();
    other.acceptance_sha256[0] ^= 1;
    assert!(recover(&f.verified, &other, &proof).is_err());
    let mut stale = proof.clone();
    stale.original_epoch += 1;
    assert!(recover(&f.verified, &link, &stale).is_err());
    stale = proof.clone();
    stale.observed_at = at(89);
    assert!(recover(&f.verified, &link, &stale).is_err());
    let bytes = f.verified.encode(53, MAX).unwrap();
    let restored = QueryJournalRecord::decode(&bytes, MAX).unwrap().1;
    let completed = recover(&restored, &link, &proof).unwrap();
    assert_eq!(completed.accepted(), f.committed.accepted());
    assert_eq!(completed.write_commit(), f.committed.write_commit());
    assert!(completed.permits_retirement());
    let bytes = completed.encode(proof.applied.index, MAX).unwrap();
    let original = f
        .committed
        .verified_cdc_identity(&f.admission, MAX)
        .unwrap();
    assert_eq!(original.verified_revision, 53);
    assert_eq!(original.event_id, [50; 16]);
    assert_eq!(
        QueryJournalRecord::decode(&bytes, MAX)
            .unwrap()
            .1
            .verified_cdc_identity(&f.admission, MAX)
            .unwrap(),
        original
    );
}

fn receipts() -> ReceiptBudget {
    ReceiptBudget {
        max_roster_anchors: 16,
        max_receipt_payload: LIMIT as u32,
        max_count: 128,
        max_bytes: 1 << 23,
        used_count: 0,
        used_bytes: 0,
        reserved_count: 0,
        reserved_bytes: 0,
    }
}

fn budget() -> ExecutionOwnerBudget {
    ExecutionOwnerBudget {
        max_anchors: 16,
        max_protections: 16,
        max_windows: 16,
        max_windows_per_execution: 4,
        max_bytes: 1 << 21,
        max_lease_millis: 120_000,
        anchors: 1,
        protections: 1,
        windows: 0,
        bytes: 0,
        max_journal_records: 16,
        max_journal_bytes: 1 << 21,
        max_journal_event_bytes: MAX,
        journal_records: 2,
        journal_bytes: 0,
        journal_reserved_bytes: 0,
        max_task_windows: 0,
        max_task_window_slots: 0,
        max_task_window_credits: 0,
        task_windows: 0,
        task_window_slots: 0,
        task_window_credits: 0,
        released_task_records: 0,
        table_terms: 0,
    }
}

fn rows(
    db: &GroupDb,
    limits: BatchLimits,
    f: &original::Original,
    confirmed: bool,
) -> ExecutionOwnerBudget {
    let mut batch = AtomicBatch::new(limits);
    let mut account = budget();
    let mut anchor = f.anchor.clone();
    anchor.version += 1;
    anchor.coordinator_work.as_mut().unwrap().exited = true;
    let id = &anchor.anchor.execution_id;
    let protection = ExecutionProtection::empty(id.clone()).unwrap();
    let expiry = ExecutionExpiryIndex::for_selected(&anchor, 47, &protection, 1)
        .unwrap()
        .unwrap();
    let slot = QuerySlot::for_anchor(&anchor).unwrap();
    let owner = OwnerIndex {
        token: anchor.anchor.fencing_token,
        version: anchor.version,
    };
    for (family, k, v) in [
        (
            Family::State,
            state::authoritative_anchor_key(G, id).unwrap(),
            anchor.encode(47).unwrap(),
        ),
        (
            Family::State,
            model::protection_key(G, id).unwrap(),
            protection.encode(1).unwrap(),
        ),
        (
            Family::Auxiliary,
            state::authoritative_owner_index_key(
                G,
                &anchor.anchor.owner_id,
                &anchor.anchor.owner_incarnation,
                id,
            )
            .unwrap(),
            owner.encode(47).unwrap(),
        ),
        (
            Family::Auxiliary,
            expiry.key(G).unwrap(),
            expiry.encode().unwrap(),
        ),
        (
            Family::Auxiliary,
            slot.key(G).unwrap(),
            slot.encode(1).unwrap(),
        ),
    ] {
        account.bytes += byte_count(&k, &v).unwrap();
        batch.put(family, &k, &v).unwrap();
    }
    let (revision, record) = if confirmed {
        (54, &f.committed)
    } else {
        (52, &f.acknowledged)
    };
    let index = QueryJournalIdempotency::for_record(record, MAX).unwrap();
    let charge =
        journal::JournalPairOccupancy::for_record(G, record, revision, &index, revision, MAX)
            .unwrap();
    account.journal_bytes = charge.bytes();
    account.journal_reserved_bytes = charge.reserved();
    let mut reserved = receipts();
    (reserved.reserved_count, reserved.reserved_bytes) =
        meta_protocol::journal::command::QueryJournalReceipt::future_receipt_reserve(record, LIMIT)
            .unwrap();
    let term = successor();
    for (family, k, v) in [
        (
            Family::State,
            journal::query_acceptance_key(G, id).unwrap(),
            record.encode(revision, MAX).unwrap(),
        ),
        (
            Family::Auxiliary,
            journal::query_idempotency_key(G, &index.principal, index.idempotency_key_sha256)
                .unwrap(),
            index.encode(revision).unwrap(),
        ),
        (
            Family::State,
            query::admission_key(G, id.as_bytes()).unwrap(),
            f.admission.encode(1).unwrap(),
        ),
        (
            Family::State,
            model::budget_key(G).unwrap(),
            account.encode(revision).unwrap(),
        ),
        (
            Family::State,
            term.purpose.key(G).unwrap(),
            term.encode(62).unwrap(),
        ),
        (
            Family::State,
            state::receipt_budget_key(G, EXECUTION_OWNER_SCOPE).unwrap(),
            reserved.encode(revision).unwrap(),
        ),
        (
            Family::State,
            state::receipt_budget_key(G, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
            receipts().encode(42).unwrap(),
        ),
    ] {
        batch.put(family, &k, &v).unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    account
}

fn scan(
    db: &GroupDb,
    limits: BatchLimits,
    budget: ExecutionOwnerBudget,
    epoch: i64,
) -> (TypedResponse, AtomicBatch) {
    let hard = crate::SelectedHardState {
        applied: Some(log(63)),
        generation: G,
        selector_raw: vec![],
        applied_raw: None,
        membership_raw: vec![],
        membership: PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: vec![vec![1]],
                nodes: vec![(1, "node:1".into())],
            },
        },
    };
    let mut batch = AtomicBatch::new(limits);
    let intent = ExecutionOwnerIntent {
        operation_id: b"recover-cdc".to_vec(),
        execution_id: String::new(),
        owner: successor().holder,
        absolute_deadline: at(105),
        action: ExecutionAction::CloseExpiredScheduledQuality {
            maintenance_epoch: epoch,
            after: None,
        },
    };
    let response = stage(
        &db.read_view().unwrap(),
        &hard,
        log(63),
        log(64),
        &intent,
        at(93),
        budget,
        CommittedCapacity::protocol_defaults(),
        &rustls::crypto::aws_lc_rs::default_provider(),
        &mut batch,
        &|_| Ok(()),
    )
    .unwrap();
    (response, batch)
}

fn database(label: &str) -> (std::path::PathBuf, GroupDb, BatchLimits) {
    let root = std::env::temp_dir().join(format!("meta-cdc-{label}-{}", std::process::id()));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root).unwrap();
    let root = root.canonicalize().unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let limits = BatchLimits::new(128, 4096, 128 * 1024, 4 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(
        &path,
        &StorageIdentity::new(b"test-cdc", b"test-format", 128).unwrap(),
        limits,
    )
    .unwrap();
    (root, db, limits)
}

#[test]
fn committed_pre_dispatch_refusal_releases_slot_without_creating_a_write() {
    let (root, db, limits) = database("refused");
    let mut f = original::original();
    f.committed = f.rejected.clone();
    let account = rows(&db, limits, &f, true);
    let (status, batch) = scan(&db, limits, account, 62);
    assert!(matches!(status, TypedResponse::ExecutionOwner(_)));
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let view = db.read_view().unwrap();
    let sk = QuerySlot::for_anchor(&f.anchor).unwrap().key(G).unwrap();
    assert!(view.read(Family::Auxiliary, &sk).unwrap().is_none());
    let key = journal::query_acceptance_key(G, &f.anchor.anchor.execution_id).unwrap();
    assert_eq!(view.read(Family::State, &key).unwrap().unwrap(), f.rejected.encode(54, MAX).unwrap());
    let receipt = state::receipt_key(G, SECURITY_SOURCE_PUBLICATION_SCOPE, &f.receipt.operation_id).unwrap();
    assert!(view.read(Family::Auxiliary, &receipt).unwrap().is_none());
    drop(view);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn exited_owner_retires_atomically_only_after_terminal_and_write_are_both_confirmed() {
    let (root, db, limits) = database("exit");
    let f = original::original();
    let id = &f.anchor.anchor.execution_id;
    let ak = state::authoritative_anchor_key(G, id).unwrap();
    let sk = QuerySlot::for_anchor(&f.anchor).unwrap().key(G).unwrap();
    let ek = model::expiry_key(G, at(90), id).unwrap();
    let key = journal::query_acceptance_key(G, id).unwrap();
    let receipt = state::receipt_key(
        G,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        &f.receipt.operation_id,
    )
    .unwrap();
    let load = |family, key: &[u8]| db.read_view().unwrap().read(family, key).unwrap();
    let account = rows(&db, limits, &f, true);
    let original_owner = load(Family::State, &ak);
    let released_bytes = byte_count(&sk, &load(Family::Auxiliary, &sk).unwrap()).unwrap()
        + byte_count(&ek, &load(Family::Auxiliary, &ek).unwrap()).unwrap();
    let held = || {
        assert_eq!(load(Family::State, &ak), original_owner);
        assert!(load(Family::Auxiliary, &sk).is_some());
        assert!(load(Family::Auxiliary, &ek).is_some());
    };
    // A FINISHED row alone cannot substitute for the original table receipt.
    assert!(matches!(
        scan(&db, limits, account, 62).0,
        TypedResponse::ScheduledQualityScan { .. }
    ));
    held();
    let mut publish = AtomicBatch::new(limits);
    publish
        .put(
            Family::Auxiliary,
            &receipt,
            &f.receipt.encode(LIMIT).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(publish).unwrap(), CommitOutcome::Applied);
    // The same original acknowledgement and receipt still cannot substitute for VERIFY.
    let pending = rows(&db, limits, &f, false);
    assert!(matches!(
        scan(&db, limits, pending, 62).0,
        TypedResponse::ScheduledQualityScan { .. }
    ));
    held();
    let account = rows(&db, limits, &f, true);
    assert!(matches!(
        scan(&db, limits, account, 9).0,
        TypedResponse::ExecutionOwnerRejected {
            reason: Reject::PermissionDenied,
            ..
        }
    ));
    held();
    // Even after selection, losing the exact source receipt must abort the whole batch.
    let (_, selected) = scan(&db, limits, account, 62);
    let mut remove = AtomicBatch::new(limits);
    remove.delete(Family::Auxiliary, &receipt).unwrap();
    assert_eq!(db.commit(remove).unwrap(), CommitOutcome::Applied);
    assert_eq!(db.commit(selected).unwrap(), CommitOutcome::CompareFailed);
    held();
    let mut restore = AtomicBatch::new(limits);
    restore
        .put(
            Family::Auxiliary,
            &receipt,
            &f.receipt.encode(LIMIT).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(restore).unwrap(), CommitOutcome::Applied);
    let (response, batch) = scan(&db, limits, account, 62);
    let TypedResponse::ExecutionOwner(recovered) = response else {
        panic!("expected a CDC closure")
    };
    let ExecutionOwnerOutcome::ScheduledQuality {
        closed: Some(original),
        ..
    } = recovered.outcome
    else {
        panic!("no closure")
    };
    assert_eq!(
        original,
        f.committed
            .verified_cdc_identity(&f.admission, MAX)
            .unwrap()
    );
    held();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let (cut, retired) = AnchorState::decode(&load(Family::State, &ak).unwrap()).unwrap();
    assert_eq!(cut, 64);
    assert!(retired.retired);
    assert_eq!(retired.anchor, f.anchor.anchor);
    assert!(load(Family::Auxiliary, &sk).is_none());
    assert!(load(Family::Auxiliary, &ek).is_none());
    assert_eq!(
        load(Family::State, &key).unwrap(),
        f.committed.encode(54, MAX).unwrap()
    );
    assert_eq!(
        load(Family::Auxiliary, &receipt).unwrap(),
        f.receipt.encode(LIMIT).unwrap()
    );
    let (cut, after) =
        ExecutionOwnerBudget::decode(&load(Family::State, &model::budget_key(G).unwrap()).unwrap())
            .unwrap();
    assert_eq!(cut, 64);
    assert_eq!(after.bytes + released_bytes, account.bytes);
    assert_eq!(after.journal_bytes, account.journal_bytes);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
