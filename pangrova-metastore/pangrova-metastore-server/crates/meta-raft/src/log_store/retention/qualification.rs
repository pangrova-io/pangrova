//! Real physical persistent owner qualification for the signed retained
//! log ceiling after genuine Stage14. The explicit legacy suffix fixture
//! reproduces an already-durable older over-cap log, never a product write.
use crate::log_store::{CanonicalLogCodec, LogCodec, LogStoreLimits, Marker, RaftLogStore};
use crate::{
    codec::MetaConfig,
    replica::{
        root::recovery::tests as root_fixture, ApplyLimits, RaftReplica, SnapshotRuntimeLimits,
    },
};
use meta_protocol::{
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    snapshot::SnapshotLimits,
    state::GroupPlacementIdentity,
    storage::entry::EntryLimits,
    storage::MembershipLimits,
};
use meta_storage::{AtomicBatch, BatchLimits, Family, GroupDb, GroupDirectory};
use openraft::{
    entry::RaftEntry,
    storage::{IOFlushed, RaftLogStorage, RaftStateMachine},
    type_config::{
        alias::{EntryOf, LogIdOf},
        TypeConfigExt,
    },
};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
async fn write(
    store: &mut RaftLogStore<MetaConfig, CanonicalLogCodec>,
    entries: Vec<EntryOf<MetaConfig>>,
) -> io::Result<()> {
    let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
    let result = store.append(entries, IOFlushed::signal(tx)).await;
    let ack = rx.await.map_err(io::Error::other)?;
    assert_eq!(result.is_ok(), ack.is_ok());
    result
}
#[tokio::test]
async fn actual_released_root_log_ceiling_and_legacy_overcap_reopen() {
    let temp = tempfile_path();
    let _cleanup = FixtureDirectory(temp.clone());
    let dir = GroupDirectory::new(&temp, std::ffi::OsStr::new("db")).unwrap();
    let place = GroupPlacementIdentity {
        cluster_incarnation: b"root-continuous-log".to_vec(),
        group_id: b"root".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let member = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 128,
        max_payload_bytes: 4096,
    };
    let features = 1 | 4 | 8 | 64 | 128;
    let entry = EntryLimits {
        max_entry_payload_bytes: 2 * 1024 * 1024 + 256,
        max_command_bytes: 2 * 1024 * 1024,
        membership: member,
        supported_features: features,
    };
    let apply = ApplyLimits {
        max_anchors: 8,
        max_receipt_bytes: 32768,
        scan_records: 16,
        scan_bytes: 4 * 1024 * 1024,
    };
    let snapshot = SnapshotLimits {
        membership: member,
        supported_features: features,
        max_manifest_bytes: 8192,
        max_records: 512,
        max_stream_bytes: 16 * 1024 * 1024,
        max_key_bytes: 2039,
        max_value_bytes: 3 * 1024 * 1024,
    };
    // Root fixture signs two available scopes. Derive the actual selector's
    // complete bounded compare/mutation bytes from the same production check.
    let required = crate::replica::qualification_grant_batch_bytes(
        snapshot,
        512,
        4096,
        3 * 1024 * 1024,
        2,
        128 * 1024 * 1024,
    )
    .unwrap();
    assert!(
        required > 32 * 1024 * 1024,
        "previous fixture must reject exact selector roster"
    );
    let batch = BatchLimits::new(512, 4096, 3 * 1024 * 1024, required).unwrap();
    let runtime = SnapshotRuntimeLimits {
        stage_records: 16,
        stage_bytes: 4 * 1024 * 1024,
        artifact_files: 16,
        artifact_bytes: 64 * 1024 * 1024,
        max_inactive_records: 1024,
        max_inactive_bytes: 32 * 1024 * 1024,
        gc_records: 16,
        gc_bytes: 4 * 1024 * 1024,
        uniqueness_records: 512,
        uniqueness_bytes: 16 * 1024 * 1024,
    };
    let limits = LogStoreLimits {
        batch,
        max_entries: 128,
        max_bytes: required / 2,
        page_entries: 64,
        page_bytes: 4 * 1024 * 1024,
        recovery_timeout: Duration::from_secs(60),
    };
    let permits = Arc::new(Semaphore::new(2));
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let (db, mut sm) = RaftReplica::create_new(
        &dir,
        &place,
        batch,
        entry,
        apply,
        snapshot,
        runtime,
        permits.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    let (root, entries) = Box::pin(root_fixture::qualify_initial_root_replicated(
        &db,
        &mut sm,
        &place,
        &mut [],
        member,
        apply,
        snapshot,
    ))
    .await;
    let marker = RootGenesisCommitment::decode(
        &db.read(Family::HardState, ROOT_GENESIS_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(marker.retention_released.is_some());
    let cap = marker.unreleased_max_log_entries;
    assert!(cap > entries.len() as u64 && cap <= 4096);
    let original = entries.last().unwrap().log_id;
    let last = crate::codec::log_from_library(&original);
    let release = root.floor.recorded_at;
    // The real fixture commits release at25 and exact replay at26, which
    // never changes the original floor release identity. Both are committed.
    assert_eq!(
        marker.retention_released.as_ref().unwrap().released_at,
        release
    );
    assert!(release.at_or_before(last) && release.index.checked_add(1) == Some(last.index));
    let released = entries
        .iter()
        .find(|e| crate::codec::log_from_library(&e.log_id) == release)
        .unwrap();
    let (
        openraft::entry::EntryPayload::Normal(first),
        openraft::entry::EntryPayload::Normal(replay),
    ) = (&released.payload, &entries.last().unwrap().payload)
    else {
        panic!("exact original release and replay entries required")
    };
    assert!(matches!(
        first,
        meta_protocol::command::TypedCommand::RootGenesisRetention(_)
    ));
    assert_eq!(first, replay);
    let codec = CanonicalLogCodec::new(entry);
    let charged = entries
        .iter()
        .map(|e| codec.log_key(e.log_id.index).len() + codec.encode_entry(e).unwrap().len())
        .sum::<usize>();
    assert!(
        entries.len() <= limits.max_entries && charged <= limits.max_bytes,
        "actual original fixture append exceeds configured logical bound"
    );
    let mut store = RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, limits, permits.clone())
        .await
        .unwrap();
    write(&mut store, entries).await.unwrap();
    store.save_committed(Some(original)).await.unwrap();
    let blank = |index: u64| {
        EntryOf::<MetaConfig>::new_blank(LogIdOf::<MetaConfig>::new(original.leader_id, index))
    };
    let mut next = original.index + 1;
    while next < cap {
        let end = (next + 64).min(cap);
        write(&mut store, (next..end).map(blank).collect())
            .await
            .unwrap();
        next = end;
    }
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(blank(cap - 1).log_id)
    );
    write(&mut store, vec![blank(cap - 1)]).await.unwrap();
    assert_eq!(
        write(&mut store, vec![blank(cap)])
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::StorageFull
    );
    drop(store);
    // Test-only exact previous physical layout: the old released-floor owner
    // had no total retained cap. Reproduce one extra uncommitted canonical row
    // and its actual marker, with no state/floor/release mutation.
    let extra = blank(cap);
    let mut legacy = AtomicBatch::new(batch);
    legacy
        .put(
            Family::RaftLog,
            &codec.log_key(cap),
            &codec.encode_entry(&extra).unwrap(),
        )
        .unwrap();
    legacy
        .put(
            Family::HardState,
            codec.marker_key(Marker::Last),
            &codec.encode_id(&extra.log_id).unwrap(),
        )
        .unwrap();
    db.commit(legacy).unwrap();
    // One opaque log-writer lifecycle is claimed for each physical GroupDb.
    // Drop both old owners and the physical handle, then reopen the exact
    // original identity; never clear its lifetime latch or delete LOCK.
    drop(sm);
    drop(db);
    let db = GroupDb::open_existing(
        &dir,
        &crate::replica::physical_identity(&place).unwrap(),
        batch,
    )
    .unwrap();
    let mut sm = RaftReplica::claim(
        db.clone(),
        batch,
        entry,
        apply,
        snapshot,
        runtime,
        permits.clone(),
        &place,
        crypto,
    )
    .await
    .unwrap();
    let mut store = RaftLogStore::<MetaConfig, _>::open(db.clone(), codec, limits, permits)
        .await
        .unwrap();
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(extra.log_id)
    );
    write(&mut store, vec![extra]).await.unwrap();
    assert_eq!(
        write(&mut store, vec![blank(cap + 1)])
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::StorageFull
    );
    // Existing valid prefix is not quarantined or retroactively removed.
    assert!(store
        .truncate_after(Some(blank(cap - 2).log_id))
        .await
        .is_ok());
    write(&mut store, vec![blank(cap - 1)]).await.unwrap();
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(blank(cap - 1).log_id)
    );
    assert_eq!(store.read_committed().await.unwrap(), Some(original));
    assert_eq!(sm.applied_state().await.unwrap().0, Some(original));
}
struct FixtureDirectory(std::path::PathBuf);
impl Drop for FixtureDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn tempfile_path() -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "pangrova-continuous-retention-{}",
        std::process::id()
    ));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&path).unwrap();
    std::fs::canonicalize(&path).unwrap()
}
