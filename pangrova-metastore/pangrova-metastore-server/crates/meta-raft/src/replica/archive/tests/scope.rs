//! Actual one-owner ordinary scoped role after genuine Stage14 + Stage16.
//! The original root fixed anchor is acquired by the typed command; no
//! invented Administrator anchor in a target scope.
use crate::replica::{ApplyLimits, RaftReplica, SnapshotRuntimeLimits};
use meta_protocol::{
    command::{InstantValue, TypedCommand, TypedResponse},
    coordinator::CoordinatorRegistryBudget,
    object::ObjectProvider,
    receipt::archive::{retention::ArchiveRetentionPolicy, transfer::ArchiveNamespace},
    root::directory::{self, FEATURE_ROOT_DIRECTORY},
    root::scope::{RegistryProvisionPolicy, RootScopeSpec},
    scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    scope::recovery::slots::{RecoveryGrantSlots, RecoveryRoleSlots, ScopedArchiveAuthority},
    snapshot::grant,
    snapshot::role::{
        self, AdminOutcome, GrantAction, GrantIntent, GrantSnapshotInstallCommand, RoleAction,
        RoleIntent, ScopedAdminRoleCommand, INSTALL, RETENTION,
    },
    snapshot::SnapshotLimits,
    state::{self, GroupPlacementIdentity, ReceiptBudget},
    storage::entry::EntryLimits,
    storage::{MembershipLimits, PersistedLogId},
};
use meta_storage::{BatchLimits, Family, GroupDirectory};
use openraft::storage::RaftStateMachine;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
fn t(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
static NEXT: AtomicU64 = AtomicU64::new(1);
struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap()
    }
}
fn fresh() -> Temp {
    let p = std::env::temp_dir().join(format!(
        "meta-scoped-ordinary-test-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut b = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(&p).unwrap();
    Temp(fs::canonicalize(p).unwrap())
}
#[tokio::test]
async fn actual_colocated_root_admin_issue_grant_and_revoke_prior_authority() {
    let temp = fresh();
    let dir = GroupDirectory::new(&temp.0, std::ffi::OsStr::new("db")).unwrap();
    let place = GroupPlacementIdentity {
        cluster_incarnation: b"ordinary-scoped-test".to_vec(),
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
    let features = 1 | 4 | 8 | FEATURE_ROOT_DIRECTORY | grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
    let batch = BatchLimits::new(512, 4096, 3 * 1024 * 1024, 64 * 1024 * 1024).unwrap();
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
    let (db, mut sm) = RaftReplica::create_new(
        &dir,
        &place,
        batch,
        entry,
        apply,
        snapshot,
        runtime,
        Arc::new(tokio::sync::Semaphore::new(2)),
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )
    .await
    .unwrap();
    let mut root = crate::replica::root::recovery::tests::qualify_initial_root(
        &db, &mut sm, &place, member, apply, snapshot,
    )
    .await;
    let spec = RootScopeSpec {
        policy: RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget {
            max_lease_ms: 60000,
            max_members: 2,
            max_retired: 4,
            max_credentials: 6,
            max_bytes: 65536,
            members: 0,
            retired: 0,
            credentials: 0,
            bytes: 0,
        }),
        receipt_budget: ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 8,
            max_bytes: 65536,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [19; 32],
            key_prefix: "fixture/ordinary-coordinator".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60000,
        max_object_bytes: 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let pending = crate::replica::root::recovery::tests::begin_scope(
        &db,
        &mut sm,
        &place,
        &mut root,
        spec,
        b"create-ordinary-coordinator".to_vec(),
    )
    .await;
    let route = crate::replica::root::recovery::tests::finish_scope(
        &db, &mut sm, &place, member, snapshot, &mut root, pending,
    )
    .await;
    let g = state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let rk = role::role_key(g, &route.scope_id).unwrap();
    let gk = grant::grant_key(g, &route.scope_id, place.node_id).unwrap();
    let old_role =
        RecoveryRoleSlots::decode(&db.read(Family::State, &rk).unwrap().unwrap()).unwrap();
    let old_grant =
        RecoveryGrantSlots::decode(&db.read(Family::State, &gk).unwrap().unwrap()).unwrap();
    assert!(old_role.ordinary.is_none() && old_grant.ordinary.is_none());
    let q = ScopeRecoveryQualified::decode(
        &db.read(
            Family::State,
            &scope_recovery_qualified_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    let current = directory::ScopeRoute::decode(
        &db.read(
            Family::State,
            &directory::scope_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    let raw = db
        .read(
            Family::State,
            &state::archive_retention_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap();
    let (_, policy) = ArchiveRetentionPolicy::decode(&raw).unwrap();
    let (_, budget) = ReceiptBudget::decode(
        &db.read(
            Family::State,
            &state::receipt_budget_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    let prior = crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
    let witness =
        ScopedArchiveAuthority::from_selected(&q, &current, &policy, &budget, prior).unwrap();
    let expected_policy_sha256 = Sha256::digest(&raw).into();
    let actor = root.actor.actor.clone();
    let mut index = prior.index + 1;
    let apply_command = crate::replica::snapshot::fixture::admin::apply;
    let role = |w: ScopedArchiveAuthority, expected_policy_sha256| {
        TypedCommand::SnapshotArchiveAdminRole(
            ScopedAdminRoleCommand::new(
                RoleIntent {
                    route: route.clone(),
                    issuer_credential: [7; 32],
                    expected_role: None,
                    deadline: t(90),
                    action: RoleAction::IssueScopedArchive {
                        actor: actor.clone(),
                        capabilities: INSTALL | RETENTION,
                        expires_at: t(90),
                        witness: w,
                        expected_policy_sha256,
                    },
                },
                t(5),
                1,
            )
            .unwrap(),
        )
    };
    let mut wrong = witness.clone();
    wrong.qualification_sha256[0] ^= 1;
    assert!(matches!(
        apply_command(&sm, index, role(wrong, expected_policy_sha256)).await,
        TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Denied,
            ..
        }
    ));
    index += 1;
    let mut wrong_policy = expected_policy_sha256;
    wrong_policy[0] ^= 1;
    assert!(matches!(
        apply_command(&sm, index, role(witness.clone(), wrong_policy)).await,
        TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Denied,
            ..
        }
    ));
    index += 1;
    let role_sha =
        match apply_command(&sm, index, role(witness.clone(), expected_policy_sha256)).await {
            TypedResponse::SnapshotAdmin {
                outcome: AdminOutcome::Updated { record_sha256, .. },
                ..
            } => record_sha256,
            r => panic!("actual scoped ordinary issue {r:?}"),
        };
    index += 1;
    let grant = |expected_role, expected_grant, now| {
        TypedCommand::SnapshotInstallGrant(
            GrantSnapshotInstallCommand::new(
                GrantIntent {
                    route: route.clone(),
                    target: place.clone(),
                    actor: actor.clone(),
                    credential: [7; 32],
                    expected_role,
                    expected_grant,
                    deadline: t(90),
                    action: GrantAction::IssueScopedArchive {
                        maximum_target: PersistedLogId {
                            term: 1,
                            node_id: 1,
                            index: 10_000,
                        },
                        expires_at: t(80),
                        witness: witness.clone(),
                    },
                },
                t(now),
                1,
            )
            .unwrap(),
        )
    };
    let grant_sha = match apply_command(&sm, index, grant(role_sha, None, 6)).await {
        TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Updated { record_sha256, .. },
            ..
        } => record_sha256,
        r => panic!("actual scoped ordinary grant {r:?}"),
    };
    index += 1;
    let role_cell =
        RecoveryRoleSlots::decode(&db.read(Family::State, &rk).unwrap().unwrap()).unwrap();
    let grant_cell =
        RecoveryGrantSlots::decode(&db.read(Family::State, &gk).unwrap().unwrap()).unwrap();
    assert_eq!(role_cell.current, old_role.current);
    assert_eq!(grant_cell.current, old_grant.current);
    assert_eq!(
        role_cell
            .scoped_ordinary()
            .unwrap()
            .record_sha256()
            .unwrap(),
        role_sha
    );
    assert_eq!(
        grant_cell
            .scoped_ordinary()
            .unwrap()
            .record_sha256()
            .unwrap(),
        grant_sha
    );
    let ordinary_before = role_cell.scoped_ordinary().unwrap().record.clone();
    let exact_grant_before = grant_cell.ordinary.clone();
    let revoke = ScopedAdminRoleCommand::new(
        RoleIntent {
            route: route.clone(),
            issuer_credential: [7; 32],
            expected_role: Some(role_sha),
            deadline: t(90),
            action: RoleAction::RevokeScopedArchive {
                witness: witness.clone(),
            },
        },
        t(7),
        1,
    )
    .unwrap();
    assert!(matches!(
        apply_command(&sm, index, TypedCommand::SnapshotArchiveAdminRole(revoke)).await,
        TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Updated { .. },
            ..
        }
    ));
    index += 1;
    assert!(matches!(
        apply_command(&sm, index, grant(role_sha, Some(grant_sha), 8)).await,
        TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Denied,
            ..
        }
    ));
    let role_cell =
        RecoveryRoleSlots::decode(&db.read(Family::State, &rk).unwrap().unwrap()).unwrap();
    let grant_cell =
        RecoveryGrantSlots::decode(&db.read(Family::State, &gk).unwrap().unwrap()).unwrap();
    assert!(role_cell.scoped_ordinary().is_err());
    let revoked = role_cell.ordinary.as_ref().unwrap();
    assert!(!revoked.record.active);
    assert_eq!(revoked.record.epoch, ordinary_before.epoch + 1);
    assert_ne!(revoked.record_sha256().unwrap(), role_sha);
    assert_eq!(grant_cell.ordinary, exact_grant_before);
    assert_eq!(role_cell.current, old_role.current);
    assert_eq!(grant_cell.current, old_grant.current);
    assert!(role_cell.current_for_floor(root.floor.floor()).is_ok());
    assert!(grant_cell.current_for_floor(root.floor.floor()).is_ok());
    assert_eq!(
        grant_cell
            .scoped_ordinary()
            .unwrap()
            .record_sha256()
            .unwrap(),
        grant_sha
    );
    let _ = sm.qualification_records().await.unwrap();
    drop(sm);
    drop(db);
}
