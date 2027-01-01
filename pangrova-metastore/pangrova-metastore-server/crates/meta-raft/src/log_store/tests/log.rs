//! Directed actual-storage qualification, instantiated only by the final typed
//! production Config and codec. No fixture codec or alternate storage implementation.
use crate::log_store::{LogCodec, LogStoreLimits, RaftLogStore};
use futures_util::{pin_mut, StreamExt};
use meta_storage::{AtomicBatch, Family, GroupDb, GroupDirectory, StorageIdentity};
use openraft::{
    entry::RaftEntry,
    storage::{IOFlushed, LeaderBoundedStreamError, RaftLogStorage},
    type_config::{
        alias::{LogIdOf, VoteOf},
        TypeConfigExt,
    },
    vote::RaftVote,
    RaftLogReader, RaftTypeConfig,
};
use std::{io, sync::Arc};
use tokio::sync::Semaphore;

fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

async fn append<C: RaftTypeConfig, K: LogCodec<C>>(
    store: &mut RaftLogStore<C, K>,
    ids: &[LogIdOf<C>],
) -> io::Result<()> {
    let (tx, rx) = C::oneshot::<io::Result<()>>();
    store
        .append(
            ids.iter().cloned().map(C::Entry::new_blank),
            IOFlushed::signal(tx),
        )
        .await?;
    rx.await.map_err(err)??;
    Ok(())
}

async fn assert_ids<C: RaftTypeConfig, K: LogCodec<C>>(
    store: &mut RaftLogStore<C, K>,
    expected: &[LogIdOf<C>],
) -> io::Result<()> {
    let ids: Vec<_> = store
        .try_get_log_entries(..)
        .await?
        .into_iter()
        .map(|e| e.log_id())
        .collect();
    assert_eq!(ids, expected);
    Ok(())
}

/// The caller supplies actual typed fixture identity, actual concrete codec,
/// genuine advanced identities and two distinct committed votes. This helper
/// creates only the fixture's explicitly fresh independent group, and never
/// deletes/repairs a real group on failure. It is not yet a runnable test until
/// the real production TypeConfig/Entry codec invokes it.
pub async fn verify_durable_log_and_stream<C: RaftTypeConfig, K: LogCodec<C> + Clone>(
    directory: &GroupDirectory,
    identity: &StorageIdentity,
    codec: K,
    limits: LogStoreLimits,
    host_permits: Arc<Semaphore>,
    initial: [LogIdOf<C>; 4],
    replacement: [LogIdOf<C>; 2],
    wrong_tail: LogIdOf<C>,
    old_vote: VoteOf<C>,
    new_vote: VoteOf<C>,
) -> io::Result<()> {
    assert_eq!(
        initial.iter().map(|id| id.index()).collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
    assert_eq!(
        replacement.iter().map(|id| id.index()).collect::<Vec<_>>(),
        [2, 3]
    );
    assert_ne!(replacement[1], initial[3]);
    assert_eq!(wrong_tail.index(), 3);
    assert_ne!(wrong_tail, initial[3]);
    assert!(old_vote.is_committed() && new_vote.is_committed());
    assert_ne!(old_vote.leader_id(), new_vote.leader_id());
    let db = GroupDb::create_new(directory, identity, limits.batch).map_err(err)?;
    let mut store =
        RaftLogStore::<C, K>::open(db.clone(), codec.clone(), limits, host_permits.clone()).await?;
    assert!(
        RaftLogStore::<C, K>::open(db.clone(), codec.clone(), limits, host_permits.clone())
            .await
            .is_err()
    );
    assert_ids(&mut store, &[]).await?;
    append(&mut store, &initial).await?;
    assert_ids(&mut store, &initial).await?;
    let limited = store.limited_get_log_entries(1, 4).await?;
    assert!(!limited.is_empty());
    assert_eq!(limited.into_iter().next().unwrap().log_id(), initial[1]);

    // An atomic stream begun before a later append must not include the
    // new suffix even when its requested end was beyond the original tail.
    {
        let mut reader = store.get_log_reader().await;
        let stream = reader.entries_stream(0..6).await;
        pin_mut!(stream);
        let extra = [
            LogIdOf::<C>::new(initial[3].leader_id.clone(), 4),
            LogIdOf::<C>::new(initial[3].leader_id.clone(), 5),
        ];
        append(&mut store, &extra).await?;
        let actual: Vec<_> = stream
            .map(|entry| entry.map(|e| e.log_id()))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()?;
        assert_eq!(actual, initial);
    }
    store.truncate_after(Some(initial[3].clone())).await?;
    assert_ids(&mut store, &initial).await?;

    // Actual reader and writer are independent handles on the same group.
    store.save_vote(&old_vote).await?;
    {
        let mut reader = store.get_log_reader().await;
        let stream = reader
            .leader_bounded_stream(old_vote.leader_id().clone(), 0..4)
            .await;
        pin_mut!(stream);
        assert_eq!(
            stream.next().await.unwrap().map_err(err)?.log_id(),
            initial[0]
        );
        store.save_vote(&new_vote).await?;
        assert!(matches!(
            stream.next().await,
            Some(Err(LeaderBoundedStreamError::LeaderChanged(_)))
        ));
        assert!(stream.next().await.is_none());
    }
    // Exact same-index different advanced leader is not a valid truncate boundary.
    assert!(store
        .truncate_after(Some(wrong_tail.clone()))
        .await
        .is_err());
    let (tx, rx) = C::oneshot::<io::Result<()>>();
    assert!(store
        .append([C::Entry::new_blank(wrong_tail)], IOFlushed::signal(tx))
        .await
        .is_err());
    assert!(rx.await.map_err(err)?.is_err());
    assert_ids(&mut store, &initial).await?;
    {
        let mut reader = store.get_log_reader().await;
        let stream = reader.entries_stream(0..4).await;
        pin_mut!(stream);
        assert_eq!(stream.next().await.unwrap()?.log_id(), initial[0]);
        store.truncate_after(Some(initial[1].clone())).await?;
        assert!(matches!(stream.next().await, Some(Err(_))));
        assert!(stream.next().await.is_none());
    }
    assert_ids(&mut store, &initial[..2]).await?;
    append(&mut store, &replacement).await?;
    let expected = [
        initial[0].clone(),
        initial[1].clone(),
        replacement[0].clone(),
        replacement[1].clone(),
    ];
    assert_ids(&mut store, &expected).await?;
    // Exact blank-entry replay must not change original canonical stored bytes.
    // Actual normal/membership application payloads are separately qualified
    // by the concrete typed Entry and ApplicationSuite.
    let mut prior = Vec::new();
    for id in &replacement {
        let raw = db
            .read(Family::RaftLog, &codec.log_key(id.index()))
            .map_err(err)?
            .expect("retained entry");
        assert_eq!(raw, codec.encode_entry(&C::Entry::new_blank(id.clone()))?);
        prior.push(raw);
    }
    append(&mut store, &replacement).await?;
    assert_ids(&mut store, &expected).await?;
    for (id, raw) in replacement.iter().zip(prior) {
        assert_eq!(
            db.read(Family::RaftLog, &codec.log_key(id.index()))
                .map_err(err)?,
            Some(raw)
        );
    }
    store.purge(initial[0].clone()).await?;
    store.save_committed(Some(replacement[1].clone())).await?;
    assert_ids(&mut store, &expected[1..]).await?;
    drop(store);
    drop(db);

    let reopened = GroupDb::open_existing(directory, identity, limits.batch).map_err(err)?;
    let mut store = RaftLogStore::<C, K>::open(
        reopened.clone(),
        codec.clone(),
        limits,
        host_permits.clone(),
    )
    .await?;
    assert_eq!(store.read_vote().await?, Some(new_vote));
    assert_eq!(store.read_committed().await?, Some(replacement[1].clone()));
    let state = store.get_log_state().await?;
    assert_eq!(state.last_purged_log_id, Some(initial[0].clone()));
    assert_eq!(state.last_log_id, Some(replacement[1].clone()));
    assert_ids(&mut store, &expected[1..]).await?;
    drop(store);
    drop(reopened);

    // Deliberately corrupt only this isolated, stopped fixture: same real
    // first/last anchors and intact endpoints, one missing interior entry.
    // The original adapter must reject on open before accepting any vote/read.
    let offline = GroupDb::open_existing(directory, identity, limits.batch).map_err(err)?;
    let mut corrupt = AtomicBatch::new(limits.batch);
    corrupt
        .delete(Family::RaftLog, &codec.log_key(2))
        .map_err(err)?;
    offline.commit(corrupt).map_err(err)?;
    drop(offline);
    let invalid = GroupDb::open_existing(directory, identity, limits.batch).map_err(err)?;
    assert!(
        RaftLogStore::<C, K>::open(invalid.clone(), codec, limits, host_permits)
            .await
            .is_err()
    );
    assert!(invalid.check_healthy().is_err());
    Ok(())
}

/// Separate fresh actual group for the full unsigned upper boundary. Do not
/// infer absent marker from index zero or wrap the maximum range end.
pub async fn verify_max_boundary<C: RaftTypeConfig, K: LogCodec<C> + Clone>(
    directory: &GroupDirectory,
    identity: &StorageIdentity,
    codec: K,
    limits: LogStoreLimits,
    host_permits: Arc<Semaphore>,
    ids: [LogIdOf<C>; 2],
) -> io::Result<()> {
    assert_eq!([ids[0].index(), ids[1].index()], [u64::MAX - 1, u64::MAX]);
    let db = GroupDb::create_new(directory, identity, limits.batch).map_err(err)?;
    let mut store =
        RaftLogStore::<C, K>::open(db, codec.clone(), limits, host_permits.clone()).await?;
    append(&mut store, &ids).await?;
    let actual = store.try_get_log_entries(u64::MAX..=u64::MAX).await?;
    assert_eq!(actual.len(), 1);
    assert_eq!(actual[0].log_id(), ids[1]);
    store.purge(ids[1].clone()).await?;
    assert_ids(&mut store, &[]).await?;
    let state = store.get_log_state().await?;
    assert_eq!(state.last_purged_log_id, Some(ids[1].clone()));
    assert_eq!(state.last_log_id, Some(ids[1].clone()));
    drop(store);
    let reopened = GroupDb::open_existing(directory, identity, limits.batch).map_err(err)?;
    let mut store = RaftLogStore::<C, K>::open(reopened, codec, limits, host_permits).await?;
    assert_ids(&mut store, &[]).await?;
    assert_eq!(
        store.get_log_state().await?.last_purged_log_id,
        Some(ids[1].clone())
    );
    Ok(())
}

mod concrete {
    use super::*;
    use crate::codec::MetaConfig;
    use crate::log_store::CanonicalLogCodec;
    use meta_protocol::{
        command::TypedCommand, state::GroupPlacementIdentity, storage::entry::EntryLimits,
        storage::MembershipLimits,
    };
    use meta_storage::BatchLimits;
    use openraft::{
        impls::{leader_id_adv::LeaderId, BasicNode, Membership, Vote},
        type_config::alias::EntryOf,
        LogId,
    };
    use std::{
        collections::{BTreeMap, BTreeSet},
        ffi::OsStr,
        fs,
        path::PathBuf,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    struct Fixture {
        root: PathBuf,
    }
    impl Fixture {
        fn new() -> Self {
            static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let root = fs::canonicalize(std::env::temp_dir())
                .unwrap()
                .join(format!(
                    "pangrova-real-s08-{}-{}-{}",
                    std::process::id(),
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_nanos(),
                    SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                ));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&root).unwrap();
            Self { root }
        }
        fn group(&self, name: &str) -> (GroupDirectory, StorageIdentity) {
            let group = GroupDirectory::new(&self.root, OsStr::new(name)).unwrap();
            let placement = GroupPlacementIdentity {
                cluster_incarnation: b"native-log-fixture".to_vec(),
                group_id: name.as_bytes().to_vec(),
                node_id: 0,
                storage_generation: 1,
            };
            (
                group,
                crate::replica::physical_identity(&placement).unwrap(),
            )
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
    fn entry_limits() -> EntryLimits {
        EntryLimits {
            max_entry_payload_bytes: 65536,
            max_command_bytes: 32768,
            membership: MembershipLimits {
                max_configs: 4,
                max_voters_per_config: 10,
                max_nodes: 20,
                max_endpoint_bytes: 256,
                max_payload_bytes: 4096,
            },
            supported_features:
                meta_protocol::execution::owner::ExecutionOwnerCommand::REQUIRED_FEATURES,
        }
    }
    fn limits() -> LogStoreLimits {
        LogStoreLimits {
            batch: BatchLimits::new(256, 128, 131072, 2 * 1024 * 1024).unwrap(),
            max_entries: 128,
            max_bytes: 1024 * 1024,
            page_entries: 2,
            page_bytes: 131072,
            recovery_timeout: Duration::from_secs(30),
        }
    }
    fn id(term: u64, node_id: u64, index: u64) -> LogIdOf<MetaConfig> {
        LogId::new(LeaderId { term, node_id }, index)
    }
    fn normal() -> TypedCommand {
        TypedCommand::ExecutionOwner(crate::codec::entry_command_fixture())
    }

    #[test]
    fn reservation_uses_one_selected_generation_membership_and_applied_boundary() {
        use meta_protocol::{
            state::{
                encode_active_generation, ACTIVE_GENERATION_KEY, APPLIED_MEMBERSHIP_KEY,
                LAST_APPLIED_KEY,
            },
            storage::{PersistedLogId, PersistedMembership, PersistedStoredMembership},
        };
        use meta_state_machine::log_budget::{
            coverage_status, plan_log_reservation, SourceReservation,
        };

        let fixture = Fixture::new();
        let (dir, identity) = fixture.group("reservation-cut");
        let db = GroupDb::create_new(&dir, &identity, limits().batch).unwrap();
        let log = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        let membership = |index| {
            PersistedStoredMembership {
                log_id: Some(log(index)),
                membership: PersistedMembership {
                    configs: vec![vec![1]],
                    nodes: vec![(1, "node1".into())],
                },
            }
            .encode(entry_limits().membership)
            .unwrap()
        };
        let install = |generation, applied, member| {
            let mut batch = AtomicBatch::new(limits().batch);
            batch
                .put(
                    Family::HardState,
                    ACTIVE_GENERATION_KEY,
                    &encode_active_generation(generation).unwrap(),
                )
                .unwrap();
            batch
                .put(
                    Family::HardState,
                    LAST_APPLIED_KEY,
                    &log(applied).encode().unwrap(),
                )
                .unwrap();
            batch
                .put(
                    Family::HardState,
                    APPLIED_MEMBERSHIP_KEY,
                    &membership(member),
                )
                .unwrap();
            db.commit(batch).unwrap();
        };
        let command = normal();
        install(1, 4, 1);
        let pinned = db.read_view().unwrap();
        install(2, 7, 6);
        let current = db.read_view().unwrap();
        for (view, generation, applied, member) in [(&pinned, 1, 4, 1), (&current, 2, 7, 6)] {
            let (selected, reservation) =
                plan_log_reservation(view, &command, entry_limits(), None, |_, _| {
                    panic!("ordinary proposal must not scan")
                })
                .unwrap();
            assert_eq!(selected.generation, generation);
            assert_eq!(
                selected.selector_raw,
                encode_active_generation(generation).unwrap()
            );
            assert_eq!(selected.applied, Some(log(applied)));
            assert_eq!(selected.membership_raw, membership(member));
            assert!(reservation.repair.is_none());
            assert!(matches!(reservation.source, SourceReservation::None));
            assert!(reservation.coverage.is_none() && reservation.receipt.is_none());
            assert!(coverage_status(view).unwrap().floor_index.is_none());
        }
        // An applied membership from the future must fail even when this
        // particular proposal has no active archive or pending repair.
        install(3, 8, 9);
        let invalid = db.read_view().unwrap();
        assert!(
            plan_log_reservation(&invalid, &command, entry_limits(), None, |_, _| panic!(
                "ordinary proposal must not scan"
            ))
            .is_err()
        );
        assert!(coverage_status(&invalid).is_err());
        assert!(
            plan_log_reservation(&pinned, &command, entry_limits(), None, |_, _| panic!(
                "ordinary proposal must not scan"
            ))
            .is_ok()
        );
    }

    #[tokio::test]
    async fn durable_vote_cannot_regress_across_restart() {
        let fixture = Fixture::new();
        let (dir, identity) = fixture.group("vote-order");
        let codec = CanonicalLogCodec::new(entry_limits());
        let permits = Arc::new(Semaphore::new(2));
        let db = GroupDb::create_new(&dir, &identity, limits().batch).unwrap();
        let mut store = RaftLogStore::<MetaConfig, _>::open(db, codec, limits(), permits.clone())
            .await
            .unwrap();
        let elected = Vote::new_committed(2, 3);
        store.save_vote(&Vote::new(2, 3)).await.unwrap();
        store.save_vote(&elected).await.unwrap();
        store.save_vote(&elected).await.unwrap();
        drop(store);

        let db = GroupDb::open_existing(&dir, &identity, limits().batch).unwrap();
        let mut store = RaftLogStore::<MetaConfig, _>::open(db, codec, limits(), permits.clone())
            .await
            .unwrap();
        for stale in [
            Vote::new(2, 3),
            Vote::new_committed(2, 2),
            Vote::new_committed(1, 9),
        ] {
            assert!(store.save_vote(&stale).await.is_err());
            assert_eq!(store.read_vote().await.unwrap(), Some(elected));
        }
        // Advanced leader IDs permit a higher node ID in the same term.
        let pending = Vote::new(2, 4);
        store.save_vote(&pending).await.unwrap();
        assert!(store.save_vote(&elected).await.is_err());
        drop(store);

        let db = GroupDb::open_existing(&dir, &identity, limits().batch).unwrap();
        let mut store = RaftLogStore::<MetaConfig, _>::open(db, codec, limits(), permits)
            .await
            .unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(pending));
        store.save_vote(&Vote::new(3, 1)).await.unwrap();
    }

    #[tokio::test]
    async fn durable_commit_protects_unapplied_replay_while_suffix_can_be_replaced() {
        let fixture = Fixture::new();
        let (dir, identity) = fixture.group("commit-order");
        let codec = CanonicalLogCodec::new(entry_limits());
        let permits = Arc::new(Semaphore::new(2));
        let db = GroupDb::create_new(&dir, &identity, limits().batch).unwrap();
        let mut store = RaftLogStore::<MetaConfig, _>::open(db, codec, limits(), permits.clone())
            .await
            .unwrap();
        let entries = [id(0, 0, 0), id(1, 1, 1), id(1, 2, 2), id(1, 2, 3)];
        store.save_committed(None).await.unwrap();
        store.save_vote(&Vote::new_committed(1, 2)).await.unwrap();
        append(&mut store, &entries).await.unwrap();
        assert!(store.save_committed(Some(id(1, 2, 1))).await.is_err());
        assert_eq!(store.read_committed().await.unwrap(), None);
        store.save_committed(Some(entries[0])).await.unwrap();
        store.save_committed(Some(entries[2])).await.unwrap();
        store.save_committed(Some(entries[2])).await.unwrap();
        for bad in [
            None,
            Some(entries[1]),
            Some(id(2, 2, 1)),
            Some(id(2, 2, 2)),
            Some(id(1, 1, 3)),
            Some(id(1, 3, 3)),
            Some(id(1, 2, 4)),
        ] {
            assert!(store.save_committed(bad).await.is_err(), "accepted {bad:?}");
            assert_eq!(store.read_committed().await.unwrap(), Some(entries[2]));
        }
        drop(store);

        // No Apply has run. The retained committed prefix must survive both
        // restart and a leader conflict that replaces the uncommitted tail.
        let db = GroupDb::open_existing(&dir, &identity, limits().batch).unwrap();
        let mut store = RaftLogStore::<MetaConfig, _>::open(db, codec, limits(), permits.clone())
            .await
            .unwrap();
        store.save_vote(&Vote::new_committed(2, 1)).await.unwrap();
        for bad in [None, Some(entries[1])] {
            assert!(store.truncate_after(bad).await.is_err());
            assert_ids(&mut store, &entries).await.unwrap();
        }
        store.truncate_after(Some(entries[2])).await.unwrap();
        let replacement = id(2, 1, 3);
        append(&mut store, &[replacement]).await.unwrap();
        store.save_committed(Some(replacement)).await.unwrap();
        drop(store);

        let db = GroupDb::open_existing(&dir, &identity, limits().batch).unwrap();
        let mut store = RaftLogStore::<MetaConfig, _>::open(db, codec, limits(), permits)
            .await
            .unwrap();
        assert_eq!(store.read_committed().await.unwrap(), Some(replacement));
        assert_ids(
            &mut store,
            &[entries[0], entries[1], entries[2], replacement],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn snapshot_commit_requires_exact_applied_or_purged_identity_outside_retained_log() {
        let fixture = Fixture::new();
        let (dir, identity) = fixture.group("snapshot-commit");
        let codec = CanonicalLogCodec::new(entry_limits());
        let permits = Arc::new(Semaphore::new(2));
        let db = GroupDb::create_new(&dir, &identity, limits().batch).unwrap();
        let mut store =
            RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, limits(), permits.clone())
                .await
                .unwrap();
        let purged = id(2, 2, 4);
        let applied = id(3, 1, 8);
        store.purge(purged).await.unwrap();
        append(&mut store, &[id(2, 2, 5)]).await.unwrap();
        assert!(store.save_committed(Some(id(2, 1, 4))).await.is_err());
        store.save_committed(Some(purged)).await.unwrap();

        // Physical marker fixture for a snapshot ahead of the local log.
        // Startup and full snapshot authorization have separate contracts.
        let mut batch = AtomicBatch::new(limits().batch);
        batch
            .put(
                Family::HardState,
                meta_protocol::state::LAST_APPLIED_KEY,
                &codec.encode_id(&applied).unwrap(),
            )
            .unwrap();
        assert_eq!(
            db.commit(batch).unwrap(),
            meta_storage::CommitOutcome::Applied
        );
        assert!(store.save_committed(Some(id(3, 1, 7))).await.is_err());
        assert!(store.save_committed(Some(id(3, 2, 8))).await.is_err());
        store.save_committed(Some(applied)).await.unwrap();
        drop(store);
        drop(db);

        let db = GroupDb::open_existing(&dir, &identity, limits().batch).unwrap();
        let mut store = RaftLogStore::<MetaConfig, _>::open(db, codec, limits(), permits)
            .await
            .unwrap();
        assert_eq!(store.read_committed().await.unwrap(), Some(applied));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_concrete_native_log_durable_stream_and_max() {
        let fixture = Fixture::new();
        let (d, i) = fixture.group("log");
        let permits = Arc::new(Semaphore::new(2));
        let codec = CanonicalLogCodec::new(entry_limits());
        verify_durable_log_and_stream::<MetaConfig, _>(
            &d,
            &i,
            codec,
            limits(),
            permits.clone(),
            [id(0, 0, 0), id(1, 1, 1), id(1, 1, 2), id(1, 1, 3)],
            [id(2, 2, 2), id(2, 2, 3)],
            id(1, 9, 3),
            Vote::new_committed(1, 1),
            Vote::new_committed(2, 2),
        )
        .await
        .unwrap();
        let (d, i) = fixture.group("max");
        verify_max_boundary::<MetaConfig, _>(
            &d,
            &i,
            codec,
            limits(),
            permits,
            [
                id(u64::MAX, u64::MAX, u64::MAX - 1),
                id(u64::MAX, u64::MAX, u64::MAX),
            ],
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_concrete_native_membership_command_bytes_and_feature_fence() {
        let fixture = Fixture::new();
        let (d, i) = fixture.group("payloads");
        let db = GroupDb::create_new(&d, &i, limits().batch).unwrap();
        let permits = Arc::new(Semaphore::new(2));
        let codec = CanonicalLogCodec::new(entry_limits());
        // Admission rejects a real unreadable page configuration before
        // claiming the one log writer. The valid same group can then open.
        let mut bad_limits = limits();
        bad_limits.page_bytes = 1024;
        assert!(RaftLogStore::<MetaConfig, _>::open(
            db.clone(),
            codec,
            bad_limits,
            permits.clone()
        )
        .await
        .is_err());
        let mut store =
            RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, limits(), permits.clone())
                .await
                .unwrap();
        let membership = Membership::new(
            vec![BTreeSet::from([1, 2]), BTreeSet::from([2, 3])],
            BTreeMap::from([
                (
                    1,
                    BasicNode {
                        addr: "node1:8000".into(),
                    },
                ),
                (
                    2,
                    BasicNode {
                        addr: "node2:8000".into(),
                    },
                ),
                (
                    3,
                    BasicNode {
                        addr: "node3:8000".into(),
                    },
                ),
                (
                    4,
                    BasicNode {
                        addr: "learner:8000".into(),
                    },
                ),
            ]),
        )
        .unwrap();
        let entries = [
            EntryOf::<MetaConfig>::new_membership(id(1, 1, 0), membership),
            EntryOf::<MetaConfig>::new_normal(id(1, 1, 1), normal()),
        ];
        let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
        store
            .append(entries.clone(), IOFlushed::signal(tx))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
        assert_eq!(store.try_get_log_entries(..).await.unwrap(), entries);
        for entry in &entries {
            let index = entry.index();
            let raw = db
                .read(Family::RaftLog, &codec.log_key(index))
                .unwrap()
                .unwrap();
            assert_eq!(raw, codec.encode_entry(entry).unwrap());
            assert_eq!(codec.decode_entry(index, &raw).unwrap(), *entry);
            assert!(codec.decode_entry(index + 1, &raw).is_err());
        }
        drop(store);
        drop(db);
        let reopened = GroupDb::open_existing(&d, &i, limits().batch).unwrap();
        let mut store =
            RaftLogStore::<MetaConfig, _>::open(reopened.clone(), codec, limits(), permits.clone())
                .await
                .unwrap();
        assert_eq!(store.try_get_log_entries(..).await.unwrap(), entries);
        drop(store);
        drop(reopened);
        // Actual unsupported typed feature in retained normal Entry must
        // reject before the same original log can serve, without reinterpretation.
        let unsupported = CanonicalLogCodec::new(EntryLimits {
            supported_features: 0,
            ..entry_limits()
        });
        let reopened = GroupDb::open_existing(&d, &i, limits().batch).unwrap();
        assert!(RaftLogStore::<MetaConfig, _>::open(
            reopened.clone(),
            unsupported,
            limits(),
            permits
        )
        .await
        .is_err());
        assert!(reopened.check_healthy().is_err());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_concrete_native_advanced_log_order_rejects_descending_append() {
        let fixture = Fixture::new();
        let (d, i) = fixture.group("advanced-order");
        let codec = CanonicalLogCodec::new(entry_limits());
        let limits = limits();
        let permits = Arc::new(Semaphore::new(2));
        let db = GroupDb::create_new(&d, &i, limits.batch).unwrap();
        let mut store =
            RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, limits, permits.clone())
                .await
                .unwrap();

        // Pre-fix append accepts these contiguous indexes despite decreasing
        // actual advanced leader identity. No partial durable prefix allowed.
        let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
        let descending = [
            EntryOf::<MetaConfig>::new_blank(id(2, 1, 0)),
            EntryOf::<MetaConfig>::new_blank(id(1, 9, 1)),
        ];
        assert!(store
            .append(descending, IOFlushed::signal(tx))
            .await
            .is_err());
        assert!(rx.await.unwrap().is_err());
        assert_ids(&mut store, &[]).await.unwrap();

        // Same term, increasing actual advanced node id is valid; do not
        // replace with a term-only leader codec.
        let valid = [id(1, 1, 0), id(1, 2, 1), id(2, 0, 2)];
        append(&mut store, &valid).await.unwrap();
        assert_ids(&mut store, &valid).await.unwrap();
        let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
        assert!(store
            .append(
                [EntryOf::<MetaConfig>::new_blank(id(1, 9, 3))],
                IOFlushed::signal(tx)
            )
            .await
            .is_err());
        assert!(rx.await.unwrap().is_err());
        assert_ids(&mut store, &valid).await.unwrap();
        // Purge may advance beyond the retained tail after an applied
        // snapshot, but cannot regress its exact advanced leader ordering.
        assert!(store.purge(id(1, 9, 3)).await.is_err());
        assert_ids(&mut store, &valid).await.unwrap();
        store.purge(id(2, 0, 3)).await.unwrap();
        assert_ids(&mut store, &[]).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_concrete_native_advanced_log_order_quarantines_descending_reopen() {
        let fixture = Fixture::new();
        let (d, i) = fixture.group("advanced-recovery-order");
        let codec = CanonicalLogCodec::new(entry_limits());
        let limits = limits();
        let permits = Arc::new(Semaphore::new(2));
        let db = GroupDb::create_new(&d, &i, limits.batch).unwrap();
        let mut store =
            RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, limits, permits.clone())
                .await
                .unwrap();
        let valid = [id(1, 1, 0), id(1, 2, 1), id(2, 0, 2)];
        append(&mut store, &valid).await.unwrap();
        assert_ids(&mut store, &valid).await.unwrap();
        drop(store);
        drop(db);

        // Valid checksum/canonical encoding and correct interior index but
        // descending advanced leader; first/last anchors are still exact.
        let offline = GroupDb::open_existing(&d, &i, limits.batch).unwrap();
        let wrong = codec
            .encode_entry(&EntryOf::<MetaConfig>::new_blank(id(0, 9, 1)))
            .unwrap();
        let mut corrupt = AtomicBatch::new(limits.batch);
        corrupt
            .put(Family::RaftLog, &codec.log_key(1), &wrong)
            .unwrap();
        offline.commit(corrupt).unwrap();
        drop(offline);
        let invalid = GroupDb::open_existing(&d, &i, limits.batch).unwrap();
        assert!(
            RaftLogStore::<MetaConfig, _>::open(invalid.clone(), codec, limits, permits)
                .await
                .is_err()
        );
        assert!(invalid.check_healthy().is_err());
    }

    /// Controlled physical marker fixture only: this does not claim signed
    /// bootstrap or root application qualification. The actual same storage
    /// owner must enforce count/byte caps atomically and verify reopen.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_unreleased_root_hard_log_caps_and_exact_reopen() {
        use meta_protocol::root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY};
        let fixture = Fixture::new();
        let codec = CanonicalLogCodec::new(entry_limits());
        let bounds = limits();
        let ids = [id(1, 0, 0), id(1, 0, 1), id(1, 0, 2)];
        let charge = |i: usize| {
            u64::try_from(
                8 + codec
                    .encode_entry(&EntryOf::<MetaConfig>::new_blank(ids[i]))
                    .unwrap()
                    .len(),
            )
            .unwrap()
        };
        let first_two = charge(0) + charge(1);
        let permits = Arc::new(Semaphore::new(2));
        for (name, max_count, max_bytes) in [
            ("root-byte-cap", 3, first_two),
            ("root-count-cap", 2, first_two + charge(2)),
        ] {
            let (directory, identity) = fixture.group(name);
            let db = GroupDb::create_new(&directory, &identity, bounds.batch).unwrap();
            let marker = RootGenesisCommitment {
                operator_signer_sha256: [4; 32],
                signed_manifest_sha256: [1; 32],
                root_genesis_sha256: [2; 32],
                initial_membership_sha256: [3; 32],
                unreleased_max_log_entries: max_count,
                unreleased_max_log_bytes: max_bytes,
                committed_at: None,
                ready: None,
                retention_released: None,
            };
            let mut provision = AtomicBatch::new(bounds.batch);
            provision
                .compare(Family::HardState, ROOT_GENESIS_KEY, None)
                .unwrap();
            provision
                .put(
                    Family::HardState,
                    ROOT_GENESIS_KEY,
                    &marker.encode().unwrap(),
                )
                .unwrap();
            db.commit(provision).unwrap();
            let mut store =
                RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, bounds, permits.clone())
                    .await
                    .unwrap();
            append(&mut store, &ids[..2]).await.unwrap();
            assert_eq!(
                store.reader().observed_retention_capacity().await.unwrap(),
                Some((2, first_two, max_count, max_bytes))
            );
            // Exact repeated entries do not double-charge bytes.
            append(&mut store, &ids[..2]).await.unwrap();
            let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
            assert!(store
                .append(
                    [EntryOf::<MetaConfig>::new_blank(ids[2])],
                    IOFlushed::signal(tx)
                )
                .await
                .is_err());
            assert!(rx.await.unwrap().is_err());
            assert_ids(&mut store, &ids[..2]).await.unwrap();
            assert!(store.purge(ids[0]).await.is_err());
            store.truncate_after(Some(ids[0])).await.unwrap();
            assert_eq!(
                store.reader().observed_retention_capacity().await.unwrap(),
                Some((1, charge(0), max_count, max_bytes))
            );
            append(&mut store, &ids[1..2]).await.unwrap();
            drop(store);
            drop(db);
            let db = GroupDb::open_existing(&directory, &identity, bounds.batch).unwrap();
            let mut reopened =
                RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, bounds, permits.clone())
                    .await
                    .unwrap();
            assert_eq!(
                reopened
                    .reader()
                    .observed_retention_capacity()
                    .await
                    .unwrap(),
                Some((2, first_two, max_count, max_bytes))
            );
            assert_ids(&mut reopened, &ids[..2]).await.unwrap();
            let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
            assert!(reopened
                .append(
                    [EntryOf::<MetaConfig>::new_blank(ids[2])],
                    IOFlushed::signal(tx)
                )
                .await
                .is_err());
            assert!(rx.await.unwrap().is_err());
            assert_ids(&mut reopened, &ids[..2]).await.unwrap();
            drop(reopened);
            drop(db);
        }
    }
}
