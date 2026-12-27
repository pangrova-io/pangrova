use super::*;
use meta_protocol::{
    snapshot::SnapshotLimits,
    state::GENERATION_HIGH_WATER_KEY,
    storage::{MembershipLimits, PersistedMembership},
};
use meta_storage::{BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity};

fn with_db(name: &str, test: impl FnOnce(&GroupDb, BatchLimits)) {
    let root = std::env::temp_dir().join(format!(
        "meta-plan-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let limits = BatchLimits::new(64, 4096, 128 * 1024, 4 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(
        &path,
        &StorageIdentity::new(b"plan", b"test-format", 128).unwrap(),
        limits,
    )
    .unwrap();
    test(&db, limits);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

const MEMBERSHIP: MembershipLimits = MembershipLimits {
    max_configs: 1,
    max_voters_per_config: 1,
    max_nodes: 1,
    max_endpoint_bytes: 128,
    max_payload_bytes: 4096,
};

fn empty_membership() -> PersistedStoredMembership {
    PersistedStoredMembership {
        log_id: None,
        membership: PersistedMembership {
            configs: Vec::new(),
            nodes: Vec::new(),
        },
    }
}

fn provision(db: &GroupDb, limits: BatchLimits) {
    let (_, batch) = plan(
        ApplyInput::Provision(&NewGroupMarker::diagnostic()),
        &db.read_view().unwrap(),
        &apply_context(limits),
    )
    .unwrap()
    .into_apply()
    .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
}

fn apply_context(batch: BatchLimits) -> PlanContext<'static> {
    PlanContext {
        batch,
        provider: None,
        placement: None,
        snapshot: None,
    }
}

#[test]
fn uninitialized_group_cannot_skip_the_first_committed_entry() {
    with_db("gap", |db, limits| {
        provision(db, limits);
        let view = db.read_view().unwrap();
        let applied = PersistedLogId {
            term: 1,
            node_id: 1,
            index: 1,
        };
        let result = plan(
            ApplyInput::Entry(&PersistedEntry {
                log_id: applied,
                body: EntryBody::Blank,
            }),
            &view,
            &apply_context(limits),
        );
        assert!(matches!(result, Err(ApplyError::Corrupt(_))));
        assert_eq!(
            view.read(Family::HardState, LAST_APPLIED_KEY).unwrap(),
            None
        );
    });
}

#[test]
fn committed_progress_rejects_aliases_regressions_and_stale_plans() {
    with_db("progress", |db, limits| {
        provision(db, limits);
        let ctx = apply_context(limits);
        let base = PersistedLogId {
            term: 2,
            node_id: 3,
            index: 0,
        };
        let view = db.read_view().unwrap();
        let blank = |log_id| PersistedEntry {
            log_id,
            body: EntryBody::Blank,
        };
        let prepare = |id| {
            plan(ApplyInput::Entry(&blank(id)), &view, &ctx)
                .unwrap()
                .into_apply()
                .unwrap()
                .1
        };
        let first = prepare(base);
        let stale = prepare(PersistedLogId { term: 3, ..base });
        drop(view);
        assert_eq!(db.commit(first).unwrap(), CommitOutcome::Applied);
        assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
        let view = db.read_view().unwrap();
        for candidate in [
            base,
            PersistedLogId { term: 3, ..base },
            PersistedLogId {
                term: 1,
                index: 1,
                ..base
            },
            PersistedLogId {
                node_id: 2,
                index: 1,
                ..base
            },
            PersistedLogId { index: 2, ..base },
        ] {
            assert!(matches!(
                plan(ApplyInput::Entry(&blank(candidate)), &view, &ctx),
                Err(ApplyError::Corrupt(_))
            ));
        }
        assert_eq!(selected_hard_state(&view).unwrap().applied, Some(base));
    });
}

#[test]
fn invalid_persisted_membership_never_reaches_the_next_plan() {
    with_db("bad-member", |db, limits| {
        provision(db, limits);
        let applied = PersistedLogId {
            term: 2,
            node_id: 1,
            index: 3,
        };
        for id in [
            PersistedLogId {
                term: 3,
                index: 1,
                ..applied
            },
            PersistedLogId {
                node_id: 2,
                ..applied
            },
            PersistedLogId {
                index: 4,
                ..applied
            },
        ] {
            let membership = PersistedStoredMembership {
                log_id: Some(id),
                ..empty_membership()
            };
            let mut batch = AtomicBatch::new(limits);
            batch
                .put(
                    Family::HardState,
                    LAST_APPLIED_KEY,
                    &applied.encode().unwrap(),
                )
                .unwrap();
            batch
                .put(
                    Family::HardState,
                    APPLIED_MEMBERSHIP_KEY,
                    &membership.encode(MEMBERSHIP).unwrap(),
                )
                .unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
            let view = db.read_view().unwrap();
            assert!(matches!(
                selected_hard_state(&view),
                Err(ApplyError::Corrupt(_))
            ));
            let entry = PersistedEntry {
                log_id: PersistedLogId {
                    index: 4,
                    ..applied
                },
                body: EntryBody::Blank,
            };
            assert!(matches!(
                plan(ApplyInput::Entry(&entry), &view, &apply_context(limits)),
                Err(ApplyError::Corrupt(_))
            ));
        }
    });
}

#[test]
fn provisioning_cannot_claim_a_committed_membership() {
    with_db("member-id", |db, limits| {
        let applied = PersistedLogId {
            term: 1,
            node_id: 1,
            index: 0,
        };
        // A caller cannot supply a membership to Provision. Nor may it
        // overwrite an already persisted membership in a partially seeded DB.
        let membership = PersistedStoredMembership {
            log_id: Some(applied),
            ..empty_membership()
        }
        .encode(MEMBERSHIP)
        .unwrap();
        let mut existing = AtomicBatch::new(limits);
        existing
            .put(Family::HardState, APPLIED_MEMBERSHIP_KEY, &membership)
            .unwrap();
        assert_eq!(db.commit(existing).unwrap(), CommitOutcome::Applied);
        let (_, batch) = plan(
            ApplyInput::Provision(&NewGroupMarker::diagnostic()),
            &db.read_view().unwrap(),
            &apply_context(limits),
        )
        .unwrap()
        .into_apply()
        .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::CompareFailed);
        let view = db.read_view().unwrap();
        assert_eq!(
            view.read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
                .unwrap(),
            Some(membership)
        );
        assert_eq!(
            view.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
            None
        );
        assert_eq!(
            view.read(Family::HardState, LAST_APPLIED_KEY).unwrap(),
            None
        );
    });
}

#[test]
fn unified_plan_applies_blank_and_membership_with_one_batch() {
    with_db("apply", |db, limits| {
        provision(db, limits);
        let view = db.read_view().unwrap();
        let ctx = apply_context(limits);
        let planned = plan(
            ApplyInput::Entry(&PersistedEntry {
                log_id: PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 0,
                },
                body: EntryBody::Blank,
            }),
            &view,
            &ctx,
        )
        .unwrap();
        let (response, batch) = planned.into_apply().unwrap();
        assert_eq!(
            response,
            TypedResponse::ControlApplied {
                applied_revision: 0
            }
        );
        drop(view);
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let view = db.read_view().unwrap();
        let applied = view
            .read(Family::HardState, LAST_APPLIED_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(
            PersistedLogId::decode(&applied).unwrap(),
            PersistedLogId {
                term: 1,
                node_id: 1,
                index: 0
            }
        );

        let next = PersistedLogId {
            term: 1,
            node_id: 1,
            index: 1,
        };
        let planned = plan(
            ApplyInput::Entry(&PersistedEntry {
                log_id: next,
                body: EntryBody::Membership(empty_membership().membership),
            }),
            &view,
            &ctx,
        )
        .unwrap();
        let (response, batch) = planned.into_apply().unwrap();
        assert_eq!(
            response,
            TypedResponse::ControlApplied {
                applied_revision: 1
            }
        );
        drop(view);
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let view = db.read_view().unwrap();
        let raw = view
            .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
            .unwrap()
            .unwrap();
        let decoded = PersistedStoredMembership::decode(&raw, MEMBERSHIP).unwrap();
        assert_eq!(decoded.log_id, Some(next));
    });
}

fn pending_root() -> RootGenesisCommitment {
    RootGenesisCommitment {
        operator_signer_sha256: [1; 32],
        signed_manifest_sha256: [2; 32],
        root_genesis_sha256: [3; 32],
        initial_membership_sha256: [4; 32],
        unreleased_max_log_entries: 1024,
        unreleased_max_log_bytes: 16 * 1024 * 1024,
        committed_at: None,
        ready: None,
        retention_released: None,
    }
}

#[test]
fn provision_rejects_malformed_and_already_committed_markers() {
    with_db("invalid-marker", |db, limits| {
        let mut invalid = pending_root();
        invalid.signed_manifest_sha256 = [0; 32];
        let mut committed = pending_root();
        committed.committed_at = Some(PersistedLogId {
            term: 1,
            node_id: 1,
            index: 1,
        });
        assert!(committed.encode().is_ok());
        let view = db.read_view().unwrap();
        for root in [invalid, committed] {
            let marker = NewGroupMarker(InitialCommitment::Root(root));
            assert!(plan(
                ApplyInput::Provision(&marker),
                &view,
                &apply_context(limits)
            )
            .is_err());
        }
        assert!(view
            .read(Family::HardState, ROOT_GENESIS_KEY)
            .unwrap()
            .is_none());
        assert!(view
            .read(Family::HardState, ACTIVE_GENERATION_KEY)
            .unwrap()
            .is_none());
    });
}

#[test]
fn provision_plan_stages_exact_initial_hard_state_and_marker() {
    with_db("provision", |db, limits| {
        let membership = empty_membership();
        let root = pending_root();
        let encoded = root.encode().unwrap();
        let marker = NewGroupMarker(InitialCommitment::Root(root));
        let view = db.read_view().unwrap();
        let ctx = apply_context(limits);
        let planned = plan(ApplyInput::Provision(&marker), &view, &ctx).unwrap();
        let (response, batch) = planned.into_parts();
        assert!(matches!(response, PlanOutput::Response(_)));
        let batch = batch.expect("provision must produce one batch");
        drop(view);
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let view = db.read_view().unwrap();
        let generation = view
            .read(Family::HardState, ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(state::decode_active_generation(&generation).unwrap(), 1);
        let high = view
            .read(Family::HardState, GENERATION_HIGH_WATER_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(state::decode_active_generation(&high).unwrap(), 1);
        let initial = view
            .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(
            PersistedStoredMembership::decode(&initial, MEMBERSHIP).unwrap(),
            membership
        );
        assert_eq!(
            view.read(Family::HardState, ROOT_GENESIS_KEY).unwrap(),
            Some(encoded)
        );
        assert_eq!(
            view.read(Family::HardState, GROUP_BOOTSTRAP_KEY).unwrap(),
            None
        );
        assert_eq!(
            view.read(Family::HardState, LAST_APPLIED_KEY).unwrap(),
            None
        );
        // A repeated provisioning plan observes existing hard state through CAS.
        let mut repeated = plan(ApplyInput::Provision(&marker), &view, &ctx).unwrap();
        let repeated = repeated.take_batch().expect("provision batch");
        drop(view);
        assert_eq!(db.commit(repeated).unwrap(), CommitOutcome::CompareFailed);
    });
}

#[test]
fn target_provision_checks_the_original_body_and_writes_only_the_target_marker() {
    use meta_protocol::{
        command::MetaScopeRoute,
        group::provision::GroupBootstrapBody,
        receipt::archive::retention::FEATURE_ARCHIVE,
        root::directory::{FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE},
        snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
    };
    with_db("target-marker", |db, limits| {
        let body = GroupBootstrapBody {
            root_route: MetaScopeRoute {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"root".to_vec(),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                owner_epoch: 1,
                directory_revision: 1,
                authority_epoch: 1,
            },
            target_group_id: b"target".to_vec(),
            descriptor_sha256: [1; 32],
            initial_membership_sha256: [2; 32],
            capability_set: FEATURE_ROOT_DIRECTORY
                | FEATURE_ARCHIVE
                | FEATURE_SNAPSHOT_INSTALL_GRANT,
            max_group_records: 512,
            max_group_bytes: 1024 * 1024,
            unreleased_max_log_entries: 1024,
            unreleased_max_log_bytes: 16 * 1024 * 1024,
        };
        let target = GroupBootstrapMarker {
            root_created: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 1,
            },
            root_group_id: body.root_route.group_id.clone(),
            manifest_sha256: [3; 32],
            body_sha256: body.digest().unwrap(),
            canonical_body: body.canonical_bytes().unwrap(),
            initial_membership: PersistedLogId {
                term: 0,
                node_id: 2,
                index: 0,
            },
            initial_membership_sha256: body.initial_membership_sha256,
            unreleased_max_log_entries: body.unreleased_max_log_entries,
            unreleased_max_log_bytes: body.unreleased_max_log_bytes,
            committed_at: None,
        };
        let encoded = target.encode().unwrap();
        let view = db.read_view().unwrap();
        let ctx = apply_context(limits);
        let mut wrong = target.clone();
        wrong.body_sha256[0] ^= 1;
        let invalid = NewGroupMarker(InitialCommitment::Target(wrong));
        assert!(plan(ApplyInput::Provision(&invalid), &view, &ctx).is_err());
        let marker = NewGroupMarker(InitialCommitment::Target(target));
        let (_, batch) = plan(ApplyInput::Provision(&marker), &view, &ctx)
            .unwrap()
            .into_apply()
            .unwrap();
        drop(view);
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        assert_eq!(
            db.read(Family::HardState, GROUP_BOOTSTRAP_KEY).unwrap(),
            Some(encoded)
        );
        assert_eq!(db.read(Family::HardState, ROOT_GENESIS_KEY).unwrap(), None);
        let selected = selected_hard_state(&db.read_view().unwrap()).unwrap();
        assert_eq!(selected.membership, empty_membership());
        assert_eq!(selected.applied, None);
    });
}

#[test]
fn unified_plan_rejects_unprovisioned_hard_state_as_corrupt() {
    with_db("unprovisioned", |db, limits| {
        let view = db.read_view().unwrap();
        let failure = match plan(
            ApplyInput::Entry(&PersistedEntry {
                log_id: PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 1,
                },
                body: EntryBody::Blank,
            }),
            &view,
            &apply_context(limits),
        ) {
            Err(failure) => failure,
            Ok(_) => panic!("unprovisioned hard state must fail"),
        };
        assert!(failure.quarantines());
        assert!(matches!(failure, ApplyError::Corrupt(_)));
        assert!(failure
            .into_io()
            .to_string()
            .contains("missing explicit active state generation"));
    });
}

#[test]
fn snapshot_generation_allocation_uses_the_unified_plan_entry() {
    with_db("snapshot", |db, limits| {
        provision(db, limits);
        let view = db.read_view().unwrap();
        let snapshot = SnapshotPlanContext {
            limits: SnapshotLimits {
                membership: MEMBERSHIP,
                supported_features: 0,
                max_manifest_bytes: 8192,
                max_records: 512,
                max_stream_bytes: 1024 * 1024,
                max_key_bytes: 8192,
                max_value_bytes: 128 * 1024,
            },
            grant_scope_capacity: 8,
            stage_records: 16,
            stage_bytes: 1024 * 1024,
            gc_records: 16,
            gc_bytes: 1024 * 1024,
            max_inactive_records: 512,
            max_inactive_bytes: 1024 * 1024,
            scan_limits: crate::ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 4096,
                scan_records: 512,
                scan_bytes: 1024 * 1024,
            },
        };
        let ctx = PlanContext {
            batch: limits,
            provider: None,
            placement: None,
            snapshot: Some(&snapshot),
        };
        let planned = plan(
            ApplyInput::SnapshotSelect(SnapshotSelectInput::AllocateGeneration { generation: 1 }),
            &view,
            &ctx,
        )
        .unwrap();
        let (output, batch) = planned.into_parts();
        let PlanOutput::Snapshot(outcome) = output else {
            panic!("snapshot plan returned an apply response");
        };
        assert_eq!(outcome.next_generation, Some(2));
        let batch = batch.expect("allocation must produce a CAS batch");
        drop(view);
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let view = db.read_view().unwrap();
        let raw = view
            .read(Family::HardState, GENERATION_HIGH_WATER_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(state::decode_active_generation(&raw).unwrap(), 2);
    });
}
