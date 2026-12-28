//! Snapshot diagnostics with a qualified execution owner and persisted state.
use crate::codec::MetaConfig;
use crate::replica::{
    execution::tests::{qualify_execution_domain, QualifiedExecutionFixture},
    physical_identity, ApplyLimits, RaftReplica, SnapshotRuntimeLimits,
};
use meta_protocol::{
    command::TypedResponse,
    execution::owner::{
        self, ExecutionAction, ExecutionExpiryIndex, ExecutionOwnerBudget, ExecutionOwnerOutcome,
        ExecutionProtection,
    },
    root::directory::EXECUTION_OWNER_SCOPE,
    snapshot::{SnapshotFamily, SnapshotLimits},
    state::{
        self, AnchorState, GroupPlacementIdentity, ReceiptBudget, ACTIVE_GENERATION_KEY,
        GENERATION_HIGH_WATER_KEY,
    },
    storage::entry::EntryLimits,
    storage::MembershipLimits,
};
use meta_storage::{AtomicBatch, BatchLimits, Family, GroupDb, GroupDirectory};
use openraft::{
    entry::EntryPayload,
    impls::leader_id_adv::LeaderId,
    storage::RaftStateMachine,
    type_config::alias::{EntryOf, LogIdOf},
};
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::Semaphore;
static ID: AtomicU64 = AtomicU64::new(1);
struct Fixture {
    root: PathBuf,
    dir: GroupDirectory,
    placement: GroupPlacementIdentity,
    batch: BatchLimits,
    entry: EntryLimits,
    apply: ApplyLimits,
    snapshot: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
    crypto: Arc<rustls::crypto::CryptoProvider>,
}
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "meta-native-authority-test-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&path).unwrap();
        let root = fs::canonicalize(path).unwrap();
        let dir = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 10,
            max_nodes: 20,
            max_endpoint_bytes: 128,
            max_payload_bytes: 4096,
        };
        let features = 1
            | 4
            | 8
            | 32
            | 64
            | 128
            | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES
            | meta_protocol::journal::acceptance::FEATURE_QUERY_JOURNAL;
        let entry = EntryLimits {
            max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
            max_command_bytes: 4 * 1024 * 1024,
            membership,
            supported_features: features,
        };
        Self {
            root,
            dir,
            placement: GroupPlacementIdentity {
                cluster_incarnation: b"actual-native-authority".to_vec(),
                group_id: b"control-group".to_vec(),
                node_id: 1,
                storage_generation: 1,
            },
            batch: BatchLimits::new(
                4096,
                16384,
                entry.max_encoded_entry_bytes().unwrap(),
                128 * 1024 * 1024,
            )
            .unwrap(),
            entry,
            apply: ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 32768,
                scan_records: meta_protocol::source::policy::sql_roster_required_scan_bounds()
                    .unwrap()
                    .0,
                scan_bytes: 8 * 1024 * 1024,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: features,
                max_manifest_bytes: 8192,
                max_records: 8192,
                max_stream_bytes:
                    crate::replica::execution::tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
                max_key_bytes: 16375,
                max_value_bytes: 4 * 1024 * 1024,
            },
            runtime: SnapshotRuntimeLimits {
                stage_records: 16,
                stage_bytes: 8 * 1024 * 1024,
                artifact_files: 32,
                artifact_bytes: 256 * 1024 * 1024,
                max_inactive_records: 16384,
                max_inactive_bytes: 128 * 1024 * 1024,
                gc_records: 16,
                gc_bytes: 8 * 1024 * 1024,
                uniqueness_records: 8192,
                uniqueness_bytes: usize::try_from(
                    crate::replica::execution::tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
                )
                .unwrap(),
            },
            crypto: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        }
    }
    async fn create(&self) -> (GroupDb, RaftReplica) {
        RaftReplica::create_new(
            &self.dir,
            &self.placement,
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(Semaphore::new(2)),
            self.crypto.clone(),
        )
        .await
        .unwrap()
    }
    async fn reopen(&self) -> (GroupDb, std::io::Result<RaftReplica>) {
        let db = GroupDb::open_existing(
            &self.dir,
            &physical_identity(&self.placement).unwrap(),
            self.batch,
        )
        .unwrap();
        let result = RaftReplica::claim(
            db.clone(),
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(Semaphore::new(2)),
            &self.placement,
            self.crypto.clone(),
        )
        .await;
        (db, result)
    }
    async fn qualified(&self) -> (GroupDb, RaftReplica, QualifiedExecutionFixture) {
        let (db, mut sm) = self.create().await;
        let root = crate::replica::root::recovery::tests::qualify_initial_root(
            &db,
            &mut sm,
            &self.placement,
            self.entry.membership,
            self.apply,
            self.snapshot,
        )
        .await;
        let e = qualify_execution_domain(
            &db,
            &mut sm,
            &self.placement,
            root,
            self.entry.membership,
            self.snapshot,
            self.apply,
            &self.crypto,
        )
        .await;
        (db, sm, e)
    }
    fn id(index: u64) -> LogIdOf<MetaConfig> {
        openraft::LogId::new(
            LeaderId {
                term: 1,
                node_id: 1,
            },
            index,
        )
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}
fn generation(db: &GroupDb) -> u64 {
    state::decode_active_generation(
        &db.read(Family::HardState, ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}
fn value(db: &GroupDb, f: Family, k: &[u8]) -> Vec<u8> {
    db.read(f, k).unwrap().unwrap()
}
async fn acquire(
    db: &GroupDb,
    sm: &RaftReplica,
    e: &mut QualifiedExecutionFixture,
    id: &str,
) -> meta_protocol::command::AnchorReceipt {
    let op = format!("acquire-{id}");
    let TypedResponse::ExecutionOwner(r) = e
        .operation(
            db,
            sm,
            op.as_bytes(),
            id,
            ExecutionAction::AcquireFresh {
                lease_millis: 20_000,
            },
            4,
            30,
        )
        .await
    else {
        panic!("actual acquire")
    };
    let ExecutionOwnerOutcome::Anchor { anchor, .. } = r.outcome else {
        panic!("actual acquired anchor receipt")
    };
    anchor
}
async fn install_current(
    sm: &mut RaftReplica,
    last: u64,
    rows: Vec<(SnapshotFamily, Vec<u8>, Vec<u8>)>,
) -> std::io::Result<()> {
    let membership = sm.applied_state().await?.1;
    let snapshot = sm
        .fixture_snapshot(Some(Fixture::id(last)), membership, rows)
        .await?;
    sm.install_snapshot(&snapshot.meta, snapshot.snapshot).await
}
/// Repair the exact original expiry row for intentional canonical mutation
/// of quality-parent linkage, so duplicate parent is the only bad invariant.
fn attach_parent(
    rows: &mut [(SnapshotFamily, Vec<u8>, Vec<u8>)],
    child: &str,
    parent: &meta_protocol::command::AnchorReceipt,
) -> u64 {
    let key = state::authoritative_anchor_key(1, child).unwrap();
    let row = rows
        .iter_mut()
        .find(|(family, k, _)| *family == SnapshotFamily::State && k.as_slice() == &key[9..])
        .unwrap();
    let old = row.2.len();
    let (ar, mut anchor) = AnchorState::decode(&row.2).unwrap();
    anchor.quality_parent = Some((parent.execution_id.clone(), parent.fencing_token));
    anchor.query_tenant = Some("tenant".into());
    row.2 = anchor.encode(ar).unwrap();
    let delta = row.2.len().checked_sub(old).unwrap() as u64;
    let key = owner::protection_key(1, child).unwrap();
    let (pr, p) = ExecutionProtection::decode(
        &rows
            .iter()
            .find(|(family, k, _)| *family == SnapshotFamily::State && k.as_slice() == &key[9..])
            .unwrap()
            .2,
    )
    .unwrap();
    let key = owner::expiry_key(1, anchor.anchor.expires_at, child).unwrap();
    let row = rows
        .iter_mut()
        .find(|(family, k, _)| *family == SnapshotFamily::Auxiliary && k.as_slice() == &key[9..])
        .unwrap();
    let previous = row.2.len();
    row.2 = ExecutionExpiryIndex::for_selected(&anchor, ar, &p, pr)
        .unwrap()
        .unwrap()
        .encode()
        .unwrap();
    delta + row.2.len().checked_sub(previous).unwrap() as u64
}
#[tokio::test]
async fn original_quality_parent_unique_rejects_invalid_snapshot_before_selector() {
    let f = Fixture::new();
    let (db, mut sm, mut e) = f.qualified().await;
    let parent = acquire(&db, &sm, &mut e, "parent").await;
    acquire(&db, &sm, &mut e, "child-a").await;
    acquire(&db, &sm, &mut e, "child-b").await;
    let current = sm.applied_state().await.unwrap().0.unwrap().index;
    let before = sm.qualification_records().await.unwrap();
    let mut forged = before.clone();
    let delta = attach_parent(&mut forged, "child-a", &parent)
        + attach_parent(&mut forged, "child-b", &parent);
    let key = owner::budget_key(1).unwrap();
    let row = forged
        .iter_mut()
        .find(|(family, k, _)| *family == SnapshotFamily::State && k.as_slice() == &key[9..])
        .unwrap();
    let (r, mut budget) = ExecutionOwnerBudget::decode(&row.2).unwrap();
    budget.bytes += delta;
    row.2 = budget.encode(r).unwrap();
    let selector = value(&db, Family::HardState, ACTIVE_GENERATION_KEY);
    let selected = sm.get_current_snapshot().await.unwrap().map(|s| s.meta);
    let err = install_current(&mut sm, current + 1, forged)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("snapshot duplicate execution id or quality parent"),
        "{err}"
    );
    assert_eq!(
        value(&db, Family::HardState, ACTIVE_GENERATION_KEY),
        selector
    );
    assert_eq!(
        sm.applied_state().await.unwrap().0,
        Some(Fixture::id(current))
    );
    assert_eq!(sm.qualification_records().await.unwrap(), before);
    assert_eq!(
        sm.get_current_snapshot().await.unwrap().map(|s| s.meta),
        selected
    );
    drop(sm);
    drop(db);
}
#[tokio::test]
async fn tenant_slot_snapshot_requires_the_exact_charged_anchor_before_selection() {
    use meta_protocol::execution::tenant::QuerySlot;

    for missing in [false, true] {
        let fixture = Fixture::new();
        let (db, mut sm, mut execution) = fixture.qualified().await;
        let slot = QuerySlot {
            tenant_id: "tenant-a".into(),
            execution_id: "limited".into(),
        };
        let grant = execution
            .operation(
                &db,
                &sm,
                b"acquire-limited",
                &slot.execution_id,
                ExecutionAction::AcquireTenant {
                    lease_millis: 20_000,
                    tenant_id: slot.tenant_id.clone(),
                    max_concurrent_queries: 1,
                },
                4,
                30,
            )
            .await;
        assert!(
            matches!(&grant, TypedResponse::ExecutionOwner(_)),
            "{grant:?}"
        );
        let current = sm.applied_state().await.unwrap().0.unwrap().index;
        let before = sm.qualification_records().await.unwrap();
        let mut rows = before.clone();
        let key = slot.key(1).unwrap();
        let pos = rows
            .iter()
            .position(|(family, k, _)| {
                *family == SnapshotFamily::Auxiliary && k.as_slice() == &key[9..]
            })
            .unwrap();
        let (revision, selected) = QuerySlot::decode(&rows[pos].2).unwrap();
        assert_eq!(selected, slot);
        let reason = if missing {
            // Repair byte accounting so only the missing reverse index can fail.
            let (_, _, raw) = rows.remove(pos);
            let budget_key = owner::budget_key(1).unwrap();
            let row = rows
                .iter_mut()
                .find(|(family, k, _)| {
                    *family == SnapshotFamily::State && k.as_slice() == &budget_key[9..]
                })
                .unwrap();
            let (rev, mut budget) = ExecutionOwnerBudget::decode(&row.2).unwrap();
            budget.bytes -= (key.len() + raw.len()) as u64;
            row.2 = budget.encode(rev).unwrap();
            "execution domain exact committed occupancy or index bijection mismatch"
        } else {
            // A canonical same-sized key and value still need a matching primary.
            let other = QuerySlot {
                tenant_id: "tenant-b".into(),
                ..slot
            };
            rows[pos].1 = other.key(1).unwrap()[9..].to_vec();
            rows[pos].2 = other.encode(revision).unwrap();
            "tenant slot does not match charged execution"
        };
        let selector = generation(&db);
        let err = install_current(&mut sm, current + 1, rows)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
        assert_eq!(generation(&db), selector);
        assert_eq!(
            sm.applied_state().await.unwrap().0,
            Some(Fixture::id(current))
        );
        assert_eq!(sm.qualification_records().await.unwrap(), before);
    }
}
#[tokio::test]
async fn reopen_missing_reverse_owner_index_refuses_before_serving() {
    let f = Fixture::new();
    let (db, sm, mut e) = f.qualified().await;
    let a = acquire(&db, &sm, &mut e, "parent").await;
    let key = state::authoritative_owner_index_key(
        generation(&db),
        &a.owner_id,
        &a.owner_incarnation,
        &a.execution_id,
    )
    .unwrap();
    let mut damage = AtomicBatch::new(f.batch);
    damage.delete(Family::Auxiliary, &key).unwrap();
    db.commit(damage).unwrap();
    drop(sm);
    drop(db);
    let (db, result) = f.reopen().await;
    assert!(result.is_err());
    assert!(db.check_healthy().is_err());
    drop(db);
}
#[tokio::test]
async fn actual_stream_gap_never_skips_committed_effect() {
    let f = Fixture::new();
    let (db, mut sm) = f.create().await;
    let e = EntryOf::<MetaConfig> {
        log_id: Fixture::id(0),
        payload: EntryPayload::Blank,
    };
    sm.apply(futures_util::stream::iter([Ok((e, None))]))
        .await
        .unwrap();
    let e = EntryOf::<MetaConfig> {
        log_id: Fixture::id(2),
        payload: EntryPayload::Blank,
    };
    assert!(sm
        .apply(futures_util::stream::iter([Ok((e, None))]))
        .await
        .is_err());
    assert!(db.check_healthy().is_err());
    drop(sm);
    drop(db);
    let (db, reopened) = f.reopen().await;
    let mut sm = reopened.unwrap();
    assert_eq!(sm.applied_state().await.unwrap().0, Some(Fixture::id(0)));
    drop(sm);
    drop(db);
}
#[tokio::test]
async fn retired_generation_waits_for_actual_old_pinned_view() {
    let f = Fixture::new();
    let (db, mut sm, mut e) = f.qualified().await;
    let a = acquire(&db, &sm, &mut e, "parent").await;
    // Remove any genuinely retired older bootstrap generation first.
    let _ = sm.collect_retired().await.unwrap();
    let old = db.read_view().unwrap();
    let generation = state::decode_active_generation(
        &old.read(Family::HardState, ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let key = state::authoritative_anchor_key(generation, &a.execution_id).unwrap();
    assert!(old.read(Family::State, &key).unwrap().is_some());
    let next = sm.applied_state().await.unwrap().0.unwrap().index + 1;
    let current = sm.qualification_records().await.unwrap();
    install_current(&mut sm, next, current).await.unwrap();
    assert_eq!(sm.collect_retired().await.unwrap(), 0);
    assert!(old.read(Family::State, &key).unwrap().is_some());
    drop(old);
    assert!(sm.collect_retired().await.unwrap() > 0);
    assert!(db.read(Family::State, &key).unwrap().is_none());
    assert_eq!(sm.applied_state().await.unwrap().0, Some(Fixture::id(next)));
    drop(sm);
    drop(db);
}
#[tokio::test]
async fn root_transport_reads_progress_during_a_pinned_backup_without_admitting_a_writer() {
    use std::time::Duration;
    let fixture = Fixture::new();
    let (db, replica, _) = fixture.qualified().await;
    let reader = replica.local_reader();
    let initial = reader.root_genesis_marker(db.clone()).await.unwrap();
    let descriptor = reader
        .current_root_descriptor(db.clone(), fixture.placement.clone())
        .await
        .unwrap();
    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let core = replica.core.clone();
    let capture = tokio::spawn(async move {
        core.run_root_capture(move |inner| {
            let pinned = inner.db.read_view().unwrap();
            let selected = inner.selected(&pinned)?;
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(inner.selected(&pinned)?.applied, selected.applied);
            Ok(())
        })
        .await
    });
    entered.await.unwrap();
    // Cancellation cannot release a worker's physical lease. Queue both
    // successors first to expose blocking-pool starvation of Raft peers.
    capture.abort();
    assert!(capture.await.unwrap_err().is_cancelled());
    let successor = replica.core.run_root_capture(|_| Ok(()));
    tokio::pin!(successor);
    let serialized = tokio::time::timeout(Duration::from_millis(50), &mut successor).await;
    let writer = replica.core.run(|_| Ok(()));
    tokio::pin!(writer);
    let blocked = tokio::time::timeout(Duration::from_millis(50), &mut writer).await;
    let peer = tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(
            reader.root_genesis_marker(db.clone()).await.unwrap(),
            initial
        );
        assert_eq!(
            reader
                .current_root_descriptor(db.clone(), fixture.placement.clone())
                .await
                .unwrap(),
            descriptor
        );
    })
    .await;
    release.send(()).unwrap();
    assert!(
        serialized.is_err(),
        "two producers entered the same capture"
    );
    successor.await.unwrap();
    assert!(
        blocked.is_err(),
        "state writer entered during backup capture"
    );
    writer.await.unwrap();
    db.check_healthy().unwrap();
    peer.expect("durable peer identity blocked behind the full backup scan");
}

#[tokio::test]
async fn detached_peer_read_panic_quarantines_the_replica() {
    use std::time::Duration;
    let fixture = Fixture::new();
    let (db, replica, _) = fixture.qualified().await;
    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let core = replica.core.clone();
    let peer = tokio::spawn(async move {
        core.run_root_transport::<(), _>(move |_| {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
            panic!("injected failure in detached peer read");
        })
        .await
    });
    entered.await.unwrap();
    peer.abort();
    assert!(peer.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    // A writer must wait until the reader has released its physical gate.
    let _ = replica.core.applied_state().await;
    assert!(db.check_healthy().is_err());
}

#[tokio::test]
async fn root_authority_is_checked_once_per_snapshot_scan_and_never_shared_across_views() {
    use crate::codec::{log_from_library, stored_from_library};
    use crate::replica::authority::snapshot::ROOT_SCOPE_CHECKS;
    use meta_protocol::{
        root::genesis::root_genesis_history_key,
        snapshot::{SnapshotContent, SnapshotManifest},
    };

    let fixture = Fixture::new();
    let (db, mut replica, _) = fixture.qualified().await;
    let (last, membership) = replica.applied_state().await.unwrap();
    let manifest = SnapshotManifest {
        cluster_incarnation: fixture.placement.cluster_incarnation.clone(),
        group_id: fixture.placement.group_id.clone(),
        last_applied: last.as_ref().map(log_from_library),
        membership: stored_from_library(&membership),
        content: SnapshotContent {
            records: 0,
            bytes: 0,
            sha256: [0; 32],
            required_features: 0,
        },
    };
    let generation = generation(&db);
    let scan = |view: &meta_storage::ReadView<'_>, manifest: &SnapshotManifest| {
        ROOT_SCOPE_CHECKS.set(0);
        replica
            .snapshots
            .scan(
                view,
                generation,
                manifest,
                fixture.apply,
                std::io::sink(),
                false,
            )
            .map(|(_, content)| content)
    };
    let pinned = db.read_view().unwrap();
    let expected = scan(&pinned, &manifest).unwrap();
    assert_eq!(ROOT_SCOPE_CHECKS.get(), 1);

    // A second scan of the same physical view must use its own manifest.
    let mut foreign = manifest.clone();
    foreign.membership.membership.nodes[0].1.push_str("-other");
    assert!(scan(&pinned, &foreign).is_err());

    // Keep the generation and manifest unchanged, but remove the signed
    // history in a later RocksDB sequence. Only the old view is still valid.
    let mut damage = AtomicBatch::new(fixture.batch);
    damage
        .delete(
            Family::State,
            &root_genesis_history_key(generation).unwrap(),
        )
        .unwrap();
    assert_eq!(
        db.commit(damage).unwrap(),
        meta_storage::CommitOutcome::Applied
    );
    assert_eq!(scan(&pinned, &manifest).unwrap(), expected);
    assert_eq!(ROOT_SCOPE_CHECKS.get(), 1);
    assert!(scan(&db.read_view().unwrap(), &manifest).is_err());
}

#[tokio::test]
async fn snapshot_plan_rejects_different_canonical_manifest_bytes() {
    use meta_protocol::{command::InstantValue, snapshot::SnapshotManifest};
    use meta_state_machine::{SnapshotSelectAuthorization, SnapshotSelectInput};

    let fixture = Fixture::new();
    let (db, replica) = fixture.create().await;
    let empty = replica
        .fixture_snapshot(None, Default::default(), Vec::new())
        .await
        .unwrap();
    let raw = empty.snapshot.manifest().to_vec();
    let manifest = SnapshotManifest::decode(&raw, fixture.snapshot).unwrap();
    let mut other = manifest.clone();
    other.last_applied = Some(crate::codec::log_from_library(&Fixture::id(0)));
    let different = other.encode(fixture.snapshot).unwrap();
    assert_ne!(raw, different);
    let mut foreign = manifest.clone();
    foreign.group_id = b"foreign".to_vec();
    let foreign_raw = foreign.encode(fixture.snapshot).unwrap();
    let mut regressed = other.clone();
    regressed.last_applied = Some(crate::codec::log_from_library(&Fixture::id(1)));
    regressed.membership.log_id = Some(meta_protocol::storage::PersistedLogId {
        term: 2,
        node_id: 1,
        index: 0,
    });
    let regressed_raw = regressed.encode(fixture.snapshot).unwrap();
    let owner = replica.snapshots.clone();
    replica
        .current_read_core()
        .run(move |inner| {
            let view = inner.db.read_view().unwrap();
            let allocation = owner.run_snapshot_plan(
                &view,
                inner,
                SnapshotSelectInput::AllocateGeneration { generation: 1 },
            )?;
            drop(view);
            let batch = allocation.into_parts().1.unwrap();
            assert_eq!(
                crate::replica::apply::commit_planned(&inner.db, batch).unwrap(),
                meta_storage::CommitOutcome::Applied
            );
            let view = inner.db.read_view().unwrap();
            for (candidate, bytes, valid) in [
                (&manifest, &raw, true),
                (&manifest, &different, false),
                (&foreign, &foreign_raw, false),
                (&regressed, &regressed_raw, false),
            ] {
                for input in [
                    SnapshotSelectInput::PublishSelection {
                        manifest: candidate,
                        manifest_raw: bytes,
                    },
                    SnapshotSelectInput::Select {
                        generation: 1,
                        next_generation: 2,
                        manifest: candidate,
                        manifest_raw: bytes,
                        authorization: SnapshotSelectAuthorization::Incoming {
                            grants: &[],
                            observed_at: InstantValue {
                                epoch_second: 1,
                                nano: 0,
                            },
                        },
                    },
                ] {
                    let planned = owner.run_snapshot_plan_raw(&view, inner, input);
                    assert_eq!(
                        planned.is_ok(),
                        valid,
                        "selection must bind the exact manifest bytes"
                    );
                }
            }
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(generation(&db), 1);
    assert!(db
        .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn exact_snapshot_install_replay_does_not_allocate_next_generation() {
    let f = Fixture::new();
    let (db, mut sm, mut e) = f.qualified().await;
    acquire(&db, &sm, &mut e, "parent").await;
    let next = sm.applied_state().await.unwrap().0.unwrap().index + 1;
    let rows = sm.qualification_records().await.unwrap();
    install_current(&mut sm, next, rows.clone()).await.unwrap();
    let selector = db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap();
    let high = db
        .read(Family::HardState, GENERATION_HIGH_WATER_KEY)
        .unwrap();
    let before = sm.qualification_records().await.unwrap();
    install_current(&mut sm, next, rows).await.unwrap();
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(
        db.read(Family::HardState, GENERATION_HIGH_WATER_KEY)
            .unwrap(),
        high
    );
    assert_eq!(sm.qualification_records().await.unwrap(), before);
    drop(sm);
    drop(db);
}
#[tokio::test]
async fn mismatched_scope_receipt_occupancy_refuses_snapshot_without_selector_change() {
    let f = Fixture::new();
    let (db, mut sm, mut e) = f.qualified().await;
    acquire(&db, &sm, &mut e, "parent").await;
    let next = sm.applied_state().await.unwrap().0.unwrap().index + 1;
    let selector = db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap();
    let before = sm.qualification_records().await.unwrap();
    let mut bad = before.clone();
    let relative = state::receipt_budget_key(1, EXECUTION_OWNER_SCOPE).unwrap()[9..].to_vec();
    let row = bad
        .iter_mut()
        .find(|(family, key, _)| *family == SnapshotFamily::State && key == &relative)
        .unwrap();
    let (rev, mut budget) = ReceiptBudget::decode(&row.2).unwrap();
    budget.used_count += 1;
    budget.used_bytes += 100;
    row.2 = budget.encode(rev).unwrap();
    let err = install_current(&mut sm, next, bad).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("snapshot scope receipt counter differs from exact records"),
        "{err}"
    );
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(sm.qualification_records().await.unwrap(), before);
    drop(sm);
    drop(db);
}
#[tokio::test]
async fn unobserved_committed_receipt_reopens_and_exact_replay_does_not_extend() {
    let f = Fixture::new();
    let (db, mut sm, mut e) = f.qualified().await;
    acquire(&db, &sm, &mut e, "parent").await;
    let g = generation(&db);
    let budget_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).unwrap();
    let (_, old) = ReceiptBudget::decode(&value(&db, Family::State, &budget_key)).unwrap();
    let command = e.command(
        &db,
        b"renew-op",
        "",
        ExecutionAction::RenewOwned {
            lease_millis: 30_000,
        },
        10,
        90,
    );
    let next = sm.applied_state().await.unwrap().0.unwrap().index + 1;
    let first = EntryOf::<MetaConfig> {
        log_id: Fixture::id(next),
        payload: EntryPayload::Normal(command.clone()),
    };
    sm.apply(futures_util::stream::iter([Ok((first, None))]))
        .await
        .unwrap();
    let committed = sm.qualification_records().await.unwrap();
    let (_, budget) = ReceiptBudget::decode(&value(&db, Family::State, &budget_key)).unwrap();
    assert_eq!(budget.used_count, old.used_count + 1);
    let receipt_key = state::receipt_key(g, EXECUTION_OWNER_SCOPE, b"renew-op").unwrap();
    let raw = value(&db, Family::Auxiliary, &receipt_key);
    let receipt = state::decode_operation_receipt(
        &raw,
        budget.max_receipt_payload as usize,
        budget.max_roster_anchors as usize,
    )
    .unwrap();
    let state::OperationReceipt::ExecutionOwner(r) = receipt else {
        panic!("canonical original execution receipt")
    };
    assert_eq!(r.absolute_deadline.epoch_second, 90);
    assert!(matches!(r.outcome,ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.len()==1));
    assert_eq!(
        budget.used_bytes - old.used_bytes,
        u64::try_from(receipt_key.len() + raw.len()).unwrap()
    );
    drop(sm);
    drop(db);
    let (db, reopened) = f.reopen().await;
    let mut sm = reopened.unwrap();
    assert_eq!(sm.qualification_records().await.unwrap(), committed);
    let retry = EntryOf::<MetaConfig> {
        log_id: Fixture::id(next + 1),
        payload: EntryPayload::Normal(command),
    };
    sm.apply(futures_util::stream::iter([Ok((retry, None))]))
        .await
        .unwrap();
    assert_eq!(sm.qualification_records().await.unwrap(), committed);
    assert_eq!(
        sm.applied_state().await.unwrap().0,
        Some(Fixture::id(next + 1))
    );
    drop(sm);
    drop(db);
}
