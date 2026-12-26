//! Actual sole OpenRaft RaftReplica + native GroupDb Worker lifecycle and
//! snapshot acceptance. These are ordinary linked qualification tests, not
//! an alternate owner or a read barrier implementation.
use crate::codec::MetaConfig;
use crate::replica::{physical_identity, ApplyLimits, RaftReplica, SnapshotRuntimeLimits};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse, FEATURE_RENEW_OWNED},
    snapshot::{SnapshotFamily, SnapshotLimits},
    state::{self, GroupPlacementIdentity, OperationReceipt, ReceiptBudget, ACTIVE_GENERATION_KEY},
    storage::entry::EntryLimits,
    storage::MembershipLimits,
    worker::{
        self, RegisterMode, WorkerAction, WorkerAdmissionAuthority, WorkerCommand, WorkerFence,
        WorkerIdentity, WorkerIntent, WorkerLeaseRecord, WorkerLifecycle, WorkerMember,
        WorkerOutcome, WorkerReceipt, WorkerRegistration, WorkerRegistrationRecord,
        WorkerRegistryBudget, WorkerRetiredIdentity, FEATURE_WORKER_REGISTRY,
    },
};
use meta_storage::{BatchLimits, Family, GroupDb, GroupDirectory};
use openraft::{
    entry::EntryPayload,
    impls::leader_id_adv::LeaderId,
    storage::{RaftSnapshotBuilder, RaftStateMachine},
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

static NEXT: AtomicU64 = AtomicU64::new(1);
fn t(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
struct Fixture {
    root: PathBuf,
    dir: GroupDirectory,
    placement: GroupPlacementIdentity,
    batch: BatchLimits,
    entry: EntryLimits,
    apply: ApplyLimits,
    snapshot: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
    route: MetaScopeRoute,
    max_receipts: u64,
    offset: u64,
    activation: u64,
    authorities: std::collections::BTreeMap<String, WorkerAdmissionAuthority>,
    qualified_pools: std::collections::BTreeMap<String, String>,
    archive: Option<meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence>,
    root_qualification: Option<crate::replica::root::recovery::tests::QualifiedRootFixture>,
}
fn worker(name: &str, n: u8) -> WorkerIdentity {
    WorkerIdentity {
        worker_id: name.to_owned(),
        admission_domain_id: format!("00000000-0000-0000-0001-0000000000{n:02}"),
        incarnation_id: format!("00000000-0000-0000-0002-0000000000{n:02}"),
    }
}
fn registration(id: WorkerIdentity) -> WorkerRegistration {
    WorkerRegistration {
        identity: id,
        host: "worker.native.example".into(),
        http_port: 8210,
        transport_port: 8211,
        protocol_version: 2,
        rack_id: None,
        data_locality: vec![],
        result_port: 0,
        capability_inventory: original_inventory(),
        copy_tls_port: 0,
        shuffle: None,
        cdc_ingest_supported: false,
        stage: None,
    }
}
fn original_inventory() -> Vec<u8> {
    // Deterministic 996-byte test roster extracted from the actual original
    // Java canonical Native catalogue (rank + REAL projection), validated
    // independently against this build's exact original descriptor.
    let hex = include_str!("../../../../testing/worker-inventory.hex").trim();
    let bytes = hex
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    let validator =
        meta_protocol::capability::OriginalInventoryValidator::from_pinned_source().unwrap();
    validator
        .validate(&bytes)
        .expect("independent original inventory qualification");
    bytes
}
fn selected_archive(
    db: &GroupDb,
    scope: &[u8],
) -> meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence {
    use meta_protocol::receipt::archive::{retention::ArchiveRetentionPolicy, ArchiveRoot};
    let g = Fixture::generation(db);
    let b = db
        .read(Family::State, &state::receipt_budget_key(g, scope).unwrap())
        .unwrap()
        .unwrap();
    let (_, budget) = ReceiptBudget::decode(&b).unwrap();
    let p = db
        .read(
            Family::State,
            &state::archive_retention_key(g, scope).unwrap(),
        )
        .unwrap()
        .unwrap();
    let (_, policy) = ArchiveRetentionPolicy::decode(&p).unwrap();
    let limits = policy.limits(&budget).unwrap();
    let root = db
        .read(Family::State, &state::archive_root_key(g, scope).unwrap())
        .unwrap()
        .unwrap();
    let (_, root) = ArchiveRoot::decode(&root, limits).unwrap();
    root.empty_admission_evidence(limits).unwrap()
}
impl Fixture {
    fn new(max_receipts: u64) -> Self {
        let path = std::env::temp_dir().join(format!(
            "meta-worker-state-native-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut b = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            b.mode(0o700);
        }
        b.create(&path).unwrap();
        let root = fs::canonicalize(path).unwrap();
        let dir = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
        let placement = GroupPlacementIdentity {
            cluster_incarnation: b"worker-state-native".to_vec(),
            group_id: b"actual-system-group".to_vec(),
            node_id: 1,
            storage_generation: 1,
        };
        let route = MetaScopeRoute {
            cluster_incarnation: placement.cluster_incarnation.clone(),
            group_id: placement.group_id.clone(),
            scope_id: worker::WORKER_REGISTRY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 10,
            max_nodes: 20,
            max_endpoint_bytes: 128,
            max_payload_bytes: 4096,
        };
        let supported_features = FEATURE_RENEW_OWNED
            | FEATURE_WORKER_REGISTRY
            | meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
            | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
            | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            | meta_protocol::watch::FEATURE_WATCH_JOURNAL;
        // The physical value quota includes the original canonical entry envelope.
        let entry = EntryLimits {
            max_entry_payload_bytes: 6 * 1024 * 1024,
            max_command_bytes: 5 * 1024 * 1024,
            membership,
            supported_features,
        };
        let encoded_entry = entry.max_encoded_entry_bytes().unwrap();
        let batch = BatchLimits::new(512, 4096, encoded_entry, 64 * 1024 * 1024).unwrap();
        assert!(batch.covers(1, 8, encoded_entry, encoded_entry.checked_add(8).unwrap()));
        Self {
            root,
            dir,
            placement,
            route,
            max_receipts,
            batch,
            entry,
            offset: 0,
            activation: 0,
            authorities: Default::default(),
            qualified_pools: Default::default(),
            archive: None,
            root_qualification: None,
            apply: ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 32768,
                scan_records: 16,
                scan_bytes: 8 * 1024 * 1024,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features,
                max_manifest_bytes: 8192,
                max_records: 4096,
                max_stream_bytes: 64 * 1024 * 1024,
                max_key_bytes: 2039,
                max_value_bytes: 5 * 1024 * 1024,
            },
            runtime: SnapshotRuntimeLimits {
                stage_records: 16,
                stage_bytes: 8 * 1024 * 1024,
                artifact_files: 16,
                artifact_bytes: 256 * 1024 * 1024,
                max_inactive_records: 8192,
                max_inactive_bytes: 128 * 1024 * 1024,
                gc_records: 16,
                gc_bytes: 8 * 1024 * 1024,
                uniqueness_records: 4096,
                uniqueness_bytes: 64 * 1024 * 1024,
            },
        }
    }
    async fn create(
        &mut self,
        identities: &[WorkerIdentity],
        watch_events: u64,
    ) -> (GroupDb, RaftReplica) {
        use crate::replica::root::recovery::tests::{
            begin_scope, finish_scope, qualify_initial_root,
        };
        use meta_protocol::{
            object::ObjectProvider,
            receipt::archive::transfer::ArchiveNamespace,
            root::actor::{RootActorChange, RootActorCommand, RootActorIntent},
            root::directory::{
                self, RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
            },
            root::scope::{RegistryProvisionPolicy, RootScopeSpec},
        };
        use sha2::{Digest, Sha256};
        let (db, mut sm) = RaftReplica::create_new(
            &self.dir,
            &self.placement,
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(Semaphore::new(2)),
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .await
        .unwrap();
        let mut root = qualify_initial_root(
            &db,
            &mut sm,
            &self.placement,
            self.entry.membership,
            self.apply,
            self.snapshot,
        )
        .await;
        let spec = RootScopeSpec {
            policy: RegistryProvisionPolicy::Worker {
                budget: WorkerRegistryBudget {
                    max_lease_millis: 60000,
                    max_members: 4,
                    max_retired_identities: 4,
                    max_bytes: 8 * 1024 * 1024,
                    used_members: 0,
                    used_retired_identities: 0,
                    used_bytes: 0,
                },
                watch_events,
            },
            receipt_budget: ReceiptBudget {
                max_roster_anchors: 8,
                max_receipt_payload: 32768,
                max_count: self.max_receipts,
                max_bytes: 1024 * 1024,
                used_count: 0,
                used_bytes: 0,
                reserved_count: 0,
                reserved_bytes: 0,
            },
            archive_namespace: ArchiveNamespace {
                provider: ObjectProvider::S3,
                scope_sha256: [19; 32],
                key_prefix: "fixture/worker".into(),
            },
            min_hot_replay_millis: 1000,
            min_archive_protection_millis: 60000,
            max_object_bytes: 1024 * 1024,
            max_leaf_bytes: 8192,
        };
        let pending = begin_scope(
            &db,
            &mut sm,
            &self.placement,
            &mut root,
            spec,
            b"create-worker-registry".to_vec(),
        )
        .await;
        self.route = finish_scope(
            &db,
            &mut sm,
            &self.placement,
            self.entry.membership,
            self.snapshot,
            &mut root,
            pending,
        )
        .await;
        let g = Self::generation(&db);
        let (_, route, activation) = state::decode_route(
            &db.read(
                Family::State,
                &state::route_key(g, &self.route.scope_id).unwrap(),
            )
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(route, self.route);
        self.activation = activation;
        self.archive = Some(selected_archive(&db, &self.route.scope_id));
        for (n, identity) in identities.iter().enumerate() {
            let certificate = [40 + u8::try_from(n).unwrap(); 32];
            let enrolled = RootActorEnrollment {
                qualified_worker_pool_id: self
                    .qualified_pools
                    .get(&identity.incarnation_id)
                    .cloned(),
                cluster_incarnation: self.placement.cluster_incarnation.clone(),
                certificate_sha256: certificate,
                role: RootActorRole::Worker,
                logical_id: identity.worker_id.clone(),
                process_incarnation: identity.incarnation_id.clone(),
                worker_admission_domain_id: Some(identity.admission_domain_id.clone()),
                root_authority_epoch: root.route.authority_epoch,
                registry_authority_epoch: self.route.authority_epoch,
                active: true,
                allowed_scopes: vec![self.route.scope_id.clone()],
            };
            let intent = RootActorIntent {
                operation_id: vec![u8::try_from(n + 1).unwrap()],
                administrator_certificate: [7; 32],
                administrator_revision: 1,
                absolute_deadline: t(1000),
                change: RootActorChange::Enroll(enrolled),
            };
            let cmd = RootActorCommand {
                route: root.route.clone(),
                intent_sha256: intent.digest().unwrap(),
                intent,
                observed_at: t(5),
                activation_version: 1,
                archive_evidence: Some(selected_archive(&db, ROOT_DIRECTORY_SCOPE)),
            };
            let next = sm.applied_state().await.unwrap().0.unwrap().index + 1;
            assert!(matches!(
                sm.current_read_core()
                    .qualification_apply_one(EntryOf::<MetaConfig> {
                        log_id: Self::absolute_log_id(next),
                        payload: EntryPayload::Normal(TypedCommand::RootActor(cmd))
                    })
                    .await
                    .unwrap(),
                TypedResponse::RootActor(_)
            ));
            let raw = db
                .read(
                    Family::State,
                    &directory::actor_enrollment_key(g, certificate).unwrap(),
                )
                .unwrap()
                .unwrap();
            let (ar, actor) = RootActorEnrollment::decode(&raw).unwrap();
            let process = RootActorProcess::for_actor(&actor).unwrap();
            let process_raw = db
                .read(Family::State, &process.key(g).unwrap())
                .unwrap()
                .unwrap();
            let proof = WorkerAdmissionAuthority {
                certificate_sha256: certificate,
                enrollment_revision: ar,
                enrollment_sha256: Sha256::digest(&raw).into(),
                root_authority_epoch: root.route.authority_epoch,
                registry_authority_epoch: self.route.authority_epoch,
                permanent_process_sha256: Sha256::digest(&process_raw).into(),
            };
            assert!(self
                .authorities
                .insert(identity.incarnation_id.clone(), proof)
                .is_none());
        }
        self.offset = sm.applied_state().await.unwrap().0.unwrap().index;
        self.root_qualification = Some(root);
        (db, sm)
    }

    #[inline(never)]
    fn select_current_worker_floor<'a>(
        &'a mut self,
        db: &'a GroupDb,
        sm: &'a mut RaftReplica,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = LogIdOf<MetaConfig>> + Send + 'a>> {
        Box::pin(async move {
            use crate::replica::root::recovery::tests::qualify_floor_advance_fixture;
            use crate::{live_horizon::LiveHorizon, recovery_floor::GroupRecoveryRuntime};
            use meta_protocol::group::floor::{group_recovery_floor_key, GroupRecoveryFloor};
            struct Clock;
            impl crate::replica::TrustedReadClock for Clock {
                fn now(&self) -> std::io::Result<InstantValue> {
                    Ok(t(30))
                }
            }
            let previous = sm.applied_state().await.unwrap().0.unwrap();
            let old_floor = GroupRecoveryFloor::decode(
                &db.read(
                    Family::State,
                    &group_recovery_floor_key(Self::generation(db)).unwrap(),
                )
                .unwrap()
                .unwrap(),
            )
            .unwrap();
            assert!(old_floor.floor().index < previous.index);
            let original_rows = sm.qualification_records().await.unwrap();
            let selected = db
                .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap();
            {
                let mut denied = sm.get_snapshot_builder().await;
                let error = denied.build_snapshot().await.err().expect(
                    "before exact current floor qualification snapshot selection must fail",
                );
                assert!(
                    error.to_string().contains(
                        "actual group recovery floor not qualified for snapshot selection"
                    ),
                    "{error}"
                );
            }
            assert_eq!(
                db.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                    .unwrap(),
                selected
            );
            let root = self.root_qualification.as_mut().unwrap();
            let backup = qualify_floor_advance_fixture(
                db,
                sm,
                &self.placement,
                self.entry.membership,
                self.snapshot,
                root,
                t(30),
                t(200),
                t(300),
                t(190),
                &[],
            )
            .await;
            let current = sm.applied_state().await.unwrap().0.unwrap();
            assert!(
                previous.index <= backup.applied().index && backup.applied().index < current.index
            );
            assert_eq!(root.floor.backup, backup);
            // Same original Worker state, hot receipts and Watch records. Root floor
            // maintenance can add root/role/grant rows, never alter these facts.
            let after = sm.qualification_records().await.unwrap();
            for (family, key, value) in original_rows.iter() {
                if !matches!(key.first(), Some(4 | 7..=10 | 21..=22)) {
                    continue;
                }
                let relative = state::validate_relative_record(
                    *family == SnapshotFamily::Auxiliary,
                    key,
                    value,
                    32768,
                    8,
                )
                .unwrap();
                if relative.scope_id == self.route.scope_id
                    && matches!(
                        relative.value,
                        state::RelativeValue::Worker(_)
                            | state::RelativeValue::Watch(_)
                            | state::RelativeValue::Receipt(OperationReceipt::Worker(_))
                    )
                {
                    assert!(
                        after.contains(&(*family, key.clone(), value.clone())),
                        "exact Worker scoped record changed during root floor maintenance"
                    );
                }
            }
            let runtime = GroupRecoveryRuntime {
                placement: self.placement.clone(),
                clock: Arc::new(Clock),
                crypto: sm.qualification_crypto(),
                authority: root.qualification_archive_authority(),
                local: root.local.clone(),
                recovery_timeout: std::time::Duration::from_secs(60),
            };
            // This fixture exercises the actual RaftReplica selector, not a Raft log
            // append/purge operation. The separate three-voter fixture covers RaftLogStore.
            sm.arm_live(db.clone(), LiveHorizon::new(10_000, 100).unwrap(), runtime)
                .await
                .unwrap();
            let deadline = crate::replica::read::deadline::ReadDeadline::start_recovery(
                t(30),
                t(60),
                std::time::Duration::from_secs(60),
            )
            .unwrap();
            let plan = sm
                .plan_floor_hydration(deadline)
                .await
                .unwrap()
                .expect("exact current floor needs verified hydration");
            let prepared = plan.execute().await.unwrap();
            sm.publish_floor_hydration(prepared).await.unwrap();
            let mut builder = sm.get_snapshot_builder().await;
            let snapshot = builder.build_snapshot().await.unwrap();
            drop(builder);
            assert_eq!(
                snapshot
                    .meta
                    .last_log_id
                    .map(|id| crate::codec::log_from_library(&id)),
                Some(backup.applied())
            );
            let selection = db
                .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap()
                .unwrap();
            backup
                .require_selected_manifest(&selection, self.snapshot)
                .unwrap();
            let error = sm
                .install_snapshot(&snapshot.meta, snapshot.snapshot)
                .await
                .expect_err("older floor must not regress current applied state");
            assert!(
                error
                    .to_string()
                    .contains("local capture cannot install another owner or applied boundary"),
                "{error}"
            );
            assert_eq!(
                db.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                    .unwrap()
                    .as_ref(),
                Some(&selection)
            );
            assert_eq!(sm.applied_state().await.unwrap().0, Some(current));
            assert_eq!(sm.qualification_records().await.unwrap(), after);
            current
        })
    }
    async fn reopen(&self) -> (GroupDb, RaftReplica) {
        let db = GroupDb::open_existing(
            &self.dir,
            &physical_identity(&self.placement).unwrap(),
            self.batch,
        )
        .unwrap();
        let sm = RaftReplica::claim(
            db.clone(),
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(Semaphore::new(2)),
            &self.placement,
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .await
        .unwrap();
        (db, sm)
    }
    fn absolute_log_id(index: u64) -> LogIdOf<MetaConfig> {
        openraft::LogId::new(
            LeaderId {
                term: 1,
                node_id: 1,
            },
            index,
        )
    }
    fn log_id(&self, index: u64) -> LogIdOf<MetaConfig> {
        Self::absolute_log_id(self.offset + index)
    }
    fn command(&self, id: WorkerIdentity, op: u8, at: i64, action: WorkerAction) -> WorkerCommand {
        let authority = self.authorities.get(&id.incarnation_id).unwrap().clone();
        let intent = WorkerIntent {
            scope_id: self.route.scope_id.clone(),
            operation_id: vec![op],
            identity: id,
            action,
            absolute_deadline: t(1000),
        };
        WorkerCommand {
            authority,
            archive_evidence: self.archive.clone(),
            route: self.route.clone(),
            intent_sha256: intent.digest().unwrap(),
            intent,
            observed_at: t(at),
            activation_version: self.activation,
        }
    }
    fn initial(&self, id: WorkerIdentity, op: u8, at: i64) -> WorkerCommand {
        self.command(
            id.clone(),
            op,
            at,
            WorkerAction::Register {
                mode: RegisterMode::Initial,
                expected: None,
                registration: registration(id),
                lease_millis: 20000,
            },
        )
    }
    fn renew(&self, id: WorkerIdentity, op: u8, at: i64, expected: WorkerFence) -> WorkerCommand {
        self.command(
            id,
            op,
            at,
            WorkerAction::Renew {
                expected,
                lease_millis: 20000,
            },
        )
    }
    async fn apply(&self, sm: &mut RaftReplica, index: u64, c: TypedCommand) {
        let e = EntryOf::<MetaConfig> {
            log_id: self.log_id(index),
            payload: EntryPayload::Normal(c),
        };
        sm.apply(futures_util::stream::iter([Ok((e, None))]))
            .await
            .unwrap();
        assert_eq!(
            sm.applied_state().await.unwrap().0,
            Some(self.log_id(index))
        );
    }
    async fn apply_and_response(
        &self,
        sm: &mut RaftReplica,
        index: u64,
        c: TypedCommand,
    ) -> TypedResponse {
        let e = EntryOf::<MetaConfig> {
            log_id: self.log_id(index),
            payload: EntryPayload::Normal(c),
        };
        // Actual identical inner apply_one returns only after durable committed
        // GroupDb batch. This explicit test helper does not implement a second path.
        let result = sm
            .current_read_core()
            .qualification_apply_one(e)
            .await
            .unwrap();
        assert_eq!(
            sm.applied_state().await.unwrap().0,
            Some(self.log_id(index))
        );
        result
    }
    fn generation(db: &GroupDb) -> u64 {
        state::decode_active_generation(
            &db.read(Family::HardState, ACTIVE_GENERATION_KEY)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    }
    fn raw_member(&self, db: &GroupDb, id: &WorkerIdentity) -> (Vec<u8>, Vec<u8>) {
        let g = Self::generation(db);
        let s = &self.route.scope_id;
        (
            db.read(Family::State, &worker::registration_key(g, s, id).unwrap())
                .unwrap()
                .unwrap(),
            db.read(Family::State, &worker::lease_key(g, s, id).unwrap())
                .unwrap()
                .unwrap(),
        )
    }
    fn member(&self, db: &GroupDb, id: &WorkerIdentity) -> WorkerMember {
        let (a, b) = self.raw_member(db, id);
        WorkerMember::join_records(
            WorkerRegistrationRecord::decode(&a).unwrap(),
            WorkerLeaseRecord::decode(&b).unwrap(),
        )
        .unwrap()
    }
    fn receipt(&self, db: &GroupDb, op: u8) -> Option<OperationReceipt> {
        let k = state::receipt_key(Self::generation(db), &self.route.scope_id, &[op]).unwrap();
        db.read(Family::Auxiliary, &k)
            .unwrap()
            .map(|b| state::decode_operation_receipt(&b, 32768, 8).unwrap())
    }
    fn worker_receipt(&self, db: &GroupDb, op: u8) -> WorkerReceipt {
        let Some(OperationReceipt::Worker(r)) = self.receipt(db, op) else {
            panic!("missing exact worker receipt")
        };
        r
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

#[tokio::test]
async fn actual_worker_lifecycle_common_receipt_conflicts_snapshot_reopen() {
    let mut f = Fixture::new(16);
    let id = worker("worker-a", 1);
    let next = worker("worker-a", 2);
    let (db, mut sm) = f.create(&[id.clone(), next.clone()], 8).await;
    let mut initial = f.initial(id.clone(), 1, 10);
    f.apply(&mut sm, 1, TypedCommand::Worker(initial.clone()))
        .await;
    let first = f.worker_receipt(&db, 1);
    let m = f.member(&db, &id);
    let WorkerOutcome::Member {
        registration_revision,
        registration_record_sha256,
        registration_payload_sha256,
        ..
    } = first.outcome.clone()
    else {
        panic!("membership receipt absent")
    };
    assert_ne!(registration_record_sha256, registration_payload_sha256);
    assert_eq!(registration_revision, m.registration_revision);
    let static_record = f.raw_member(&db, &id).0;
    first.canonical_bytes(32768).unwrap();
    initial.observed_at = t(11);
    assert_eq!(
        f.apply_and_response(&mut sm, 2, TypedCommand::Worker(initial))
            .await,
        TypedResponse::Worker(first.clone())
    );
    assert_eq!(f.worker_receipt(&db, 1), first);
    assert_eq!(f.member(&db, &id), m);
    let ready = f.command(
        id.clone(),
        2,
        12,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision,
            registration_record_sha256,
        },
    );
    f.apply(&mut sm, 3, TypedCommand::Worker(ready)).await;
    assert_eq!(f.member(&db, &id).lifecycle, WorkerLifecycle::Ready);
    let renew = f.renew(id.clone(), 3, 13, m.fence.clone());
    f.apply(&mut sm, 4, TypedCommand::Worker(renew)).await;
    assert_eq!(f.raw_member(&db, &id).0, static_record);
    let same = f.member(&db, &id);
    let conflict = f.command(
        id.clone(),
        3,
        14,
        WorkerAction::BeginDrain {
            expected: m.fence.clone(),
        },
    );
    let digest = conflict.intent_sha256;
    assert!(
        matches!(f.apply_and_response(&mut sm,5,TypedCommand::Worker(conflict)).await,
  TypedResponse::Worker(WorkerReceipt{outcome:WorkerOutcome::Rejected(worker::WorkerRejection::Conflict),operation_id,intent_sha256,applied_revision,..}) if operation_id==[3]&&intent_sha256==digest&&applied_revision==f.offset+5)
    );
    assert_eq!(f.member(&db, &id), same);
    assert!(matches!(
        f.receipt(&db, 3),
        Some(OperationReceipt::Worker(_))
    ));
    // Same operation ID in the actual separate root scope is not a collision.
    let root_key = state::receipt_key(
        Fixture::generation(&db),
        meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE,
        &[2],
    )
    .unwrap();
    let root_receipt = db.read(Family::Auxiliary, &root_key).unwrap().unwrap();
    assert!(matches!(
        state::decode_operation_receipt(&root_receipt, 32768, 8).unwrap(),
        OperationReceipt::RootActor(_)
    ));
    let replay = f.renew(id.clone(), 3, 13, m.fence.clone());
    assert_eq!(
        f.apply_and_response(&mut sm, 6, TypedCommand::Worker(replay))
            .await,
        TypedResponse::Worker(f.worker_receipt(&db, 3))
    );
    let mut foreign = f.renew(id.clone(), 3, 15, m.fence.clone());
    foreign.authority = f.authorities[&next.incarnation_id].clone();
    assert!(matches!(
        f.apply_and_response(&mut sm, 7, TypedCommand::Worker(foreign))
            .await,
        TypedResponse::Worker(WorkerReceipt {
            outcome: WorkerOutcome::Rejected(worker::WorkerRejection::Fenced),
            ..
        })
    ));
    assert_eq!(f.member(&db, &id), same);
    let drain = f.command(
        id.clone(),
        5,
        17,
        WorkerAction::BeginDrain {
            expected: m.fence.clone(),
        },
    );
    f.apply(&mut sm, 8, TypedCommand::Worker(drain)).await;
    assert_eq!(f.member(&db, &id).lifecycle, WorkerLifecycle::Draining);
    let terminal = f.command(
        id.clone(),
        6,
        18,
        WorkerAction::Unregister {
            expected: m.fence.clone(),
        },
    );
    f.apply(&mut sm, 9, TypedCommand::Worker(terminal)).await;
    let retired = f.member(&db, &id);
    assert_eq!(retired.lifecycle, WorkerLifecycle::Retired);
    assert_eq!(retired.expires_at, same.expires_at);
    let key =
        worker::retired_identity_key(Fixture::generation(&db), &f.route.scope_id, &id).unwrap();
    let tomb =
        WorkerRetiredIdentity::decode(&db.read(Family::Auxiliary, &key).unwrap().unwrap()).unwrap();
    assert_eq!(tomb.fence, m.fence);
    let replacement = f.command(
        next.clone(),
        7,
        19,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(retired.fence.clone()),
            registration: registration(next.clone()),
            lease_millis: 20000,
        },
    );
    f.apply(&mut sm, 10, TypedCommand::Worker(replacement))
        .await;
    let installed = f.member(&db, &next);
    assert_eq!(installed.fence.generation, 2);
    assert_eq!(installed.lifecycle, WorkerLifecycle::Registered);
    let selected = f.select_current_worker_floor(&db, &mut sm).await;
    let records = sm.qualification_records().await.unwrap();
    let selected_manifest = db
        .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
        .unwrap();
    drop(sm);
    drop(db);
    let (db, mut sm) = f.reopen().await;
    assert_eq!(sm.applied_state().await.unwrap().0, Some(selected));
    assert_eq!(
        db.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
            .unwrap(),
        selected_manifest
    );
    assert_eq!(f.member(&db, &next), installed);
    assert_eq!(sm.qualification_records().await.unwrap(), records);
    // Candidate snapshot omitting the required historical tombstone must fail
    // before changing current selector; no partial install is publishable.
    let selector = db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap();
    let mut malformed = records.clone();
    let bad_key = worker::retired_identity_key(1, &f.route.scope_id, &id).unwrap();
    malformed.retain(|(family, k, _)| {
        *family != SnapshotFamily::Auxiliary || k.as_slice() != &bad_key[9..]
    });
    assert_eq!(malformed.len() + 1, records.len());
    let membership = sm.applied_state().await.unwrap().1;
    let bad = sm
        .fixture_snapshot(
            Some(Fixture::absolute_log_id(selected.index + 1)),
            membership,
            malformed,
        )
        .await
        .expect("canonical individual rows remain sealable without tombstone");
    let failure = sm
        .install_snapshot(&bad.meta, bad.snapshot)
        .await
        .expect_err("missing historical tombstone cannot select");
    assert!(
        failure
            .to_string()
            .contains("worker committed budget differs from exact physical records"),
        "unexpected missing historical tombstone failure: {failure}"
    );
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(sm.applied_state().await.unwrap().0, Some(selected));
    // Fully canonical pair and correct static digest, but registered_at lies
    // after the actual selected committed scope clock floor (including real
    // scope retention administration). Lease expiry must still remain later.
    let (_, floor) = state::decode_clock(
        &db.read(
            Family::State,
            &state::clock_key(Fixture::generation(&db), &f.route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    let mut future = installed.clone();
    future.registered_at = state::plus_millis(floor, 1).unwrap();
    assert!(future.registered_at < future.expires_at);
    let (static_future, lease_future) = future.split_records().unwrap();
    let rkey = worker::registration_key(1, &f.route.scope_id, &next).unwrap();
    let lkey = worker::lease_key(1, &f.route.scope_id, &next).unwrap();
    let mut future_rows = records.clone();
    let mut changed = 0;
    for (family, key, value) in &mut future_rows {
        if *family == SnapshotFamily::State && key.as_slice() == &rkey[9..] {
            *value = static_future.encode().unwrap();
            changed += 1;
        }
        if *family == SnapshotFamily::State && key.as_slice() == &lkey[9..] {
            *value = lease_future.encode().unwrap();
            changed += 1;
        }
    }
    assert_eq!(changed, 2);
    let membership = sm.applied_state().await.unwrap().1;
    let future_failure = match sm
        .fixture_snapshot(
            Some(Fixture::absolute_log_id(selected.index + 1)),
            membership,
            future_rows,
        )
        .await
    {
        Err(error) => error,
        Ok(bad) => sm
            .install_snapshot(&bad.meta, bad.snapshot)
            .await
            .expect_err("future Worker snapshot must not publish"),
    };
    assert!(
        future_failure
            .to_string()
            .contains("worker registration time exceeds exact committed scope clock floor"),
        "unexpected future worker snapshot failure: {future_failure}"
    );
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(sm.applied_state().await.unwrap().0, Some(selected));
    drop(sm);
    drop(db);
}

#[tokio::test]
async fn actual_worker_shared_receipt_full_preserves_current_lease_across_reopen() {
    let mut f = Fixture::new(1);
    let id = worker("worker-full", 1);
    let (db, mut sm) = f.create(&[id.clone()], 8).await;
    let c = f.initial(id.clone(), 1, 10);
    f.apply(&mut sm, 1, TypedCommand::Worker(c.clone())).await;
    let ack = f.worker_receipt(&db, 1);
    let m = f.member(&db, &id);
    let c2 = f.renew(id.clone(), 2, 11, m.fence.clone());
    let digest = c2.intent_sha256;
    assert!(
        matches!(f.apply_and_response(&mut sm,2,TypedCommand::Worker(c2)).await,
  TypedResponse::Worker(WorkerReceipt{outcome:WorkerOutcome::NotAdmitted,operation_id,intent_sha256,applied_revision,..}) if operation_id==[2]&&intent_sha256==digest&&applied_revision==f.offset+2)
    );
    assert!(f.receipt(&db, 2).is_none());
    assert_eq!(f.member(&db, &id), m);
    assert_eq!(
        f.apply_and_response(&mut sm, 3, TypedCommand::Worker(c))
            .await,
        TypedResponse::Worker(ack.clone())
    );
    assert_eq!(f.worker_receipt(&db, 1), ack);
    assert_eq!(f.member(&db, &id), m);
    drop(sm);
    drop(db);
    let (db, mut sm) = f.reopen().await;
    assert_eq!(f.member(&db, &id), m);
    assert_eq!(sm.applied_state().await.unwrap().0, Some(f.log_id(3)));
    drop(sm);
    drop(db);
}

mod read;
mod watch;
