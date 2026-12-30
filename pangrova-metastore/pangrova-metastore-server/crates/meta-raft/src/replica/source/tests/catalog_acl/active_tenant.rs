//! Principal resolution on a real signed source import and Coordinator enrollment.
use super::*;
use crate::replica::execution::tests::empty_evidence;
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    coordinator::{
        member_key, CoordinatorLifecycle, CoordinatorMembershipAction, CoordinatorMembershipCell,
        CoordinatorMembershipCommand, CoordinatorMembershipIntent, COORDINATOR_REGISTRY_SCOPE,
    },
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
    source::acl::{AclIdentity, TenantMembership},
};
use meta_state_machine::source::{
    read_source_active_tenant,
    SourceActiveTenantRead::{self, Absent, Active, Unavailable},
};
use meta_storage::ReadView;

struct Reader {
    generation: u64,
    applied: PersistedLogId,
    source: MetaScopeRoute,
    actor: SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: ApplyLimits,
}

impl Reader {
    fn current(db: &GroupDb, fixture: &Fixture, execution: &QualifiedExecutionFixture) -> Self {
        let (source, _) = source_route(db);
        Self {
            generation: generation(db),
            applied: PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY))
                .unwrap(),
            actor: coordinator_transport(db, execution, &source),
            source,
            now: state::plus_millis(execution.root.base, 5000).unwrap(),
            membership: PersistedStoredMembership::decode(
                &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
                fixture.entry.membership,
            )
            .unwrap(),
            limits: fixture.apply,
        }
    }

    fn read(
        &self,
        view: &ReadView<'_>,
        principal: &str,
    ) -> std::io::Result<SourceActiveTenantRead> {
        self.with_usage(view, principal, None)
    }

    fn with_usage(
        &self,
        view: &ReadView<'_>,
        principal: &str,
        tenant: Option<&str>,
    ) -> std::io::Result<SourceActiveTenantRead> {
        read_source_active_tenant(
            view,
            self.generation,
            self.applied,
            &self.source,
            principal,
            tenant,
            &self.actor,
            self.now,
            self.membership.clone(),
            self.limits,
        )
    }
}

#[tokio::test]
async fn signed_tenant_resolution_requires_a_live_ready_coordinator_and_current_floor() {
    let fixture = Fixture::new();
    let (db, sm, execution) = fixture.qualified().await;
    let mut reader = Reader::current(&db, &fixture, &execution);
    let g = reader.generation;
    let key = member_key(g, &execution.coordinator.identity.coordinator_id).unwrap();
    let (_, cell) = CoordinatorMembershipCell::decode(&value(&db, Family::State, &key)).unwrap();
    let floor_key = group_recovery_floor_key(g).unwrap();
    let floor = GroupRecoveryFloor::decode(&value(&db, Family::State, &floor_key)).unwrap();
    let valid_through = cell.member.expires_at.min(floor.effective_deadline());
    let active = Active {
        active_execution_count: None,
        tenant_id: "tenant-a".into(),
        query_limits: meta_protocol::source::acl::TenantQueryLimits {
            max_concurrent_queries: 32,
            max_queued_queries: 64,
            max_daily_query_count: 10_000,
            max_daily_scan_bytes: 1_099_511_627_776,
        },
        authorization_revision: 5,
        valid_through,
    };
    let pinned = db.read_view().unwrap();
    assert_eq!(reader.read(&pinned, "alice").unwrap(), active);
    assert!(matches!(
        reader.with_usage(&pinned, "alice", Some("tenant-a")).unwrap(),
        Active {
            active_execution_count: Some(0),
            ..
        }
    ));
    assert_eq!(
        reader.with_usage(&pinned, "alice", Some("tenant-b")).unwrap(),
        Unavailable
    );
    assert_eq!(
        reader.read(&pinned, "alic").unwrap(),
        Absent {
            authorization_revision: 5,
            valid_through
        }
    );
    reader.actor.permanent_process_sha256[0] ^= 1;
    assert_eq!(reader.read(&pinned, "alice").unwrap(), Unavailable);
    reader.actor.permanent_process_sha256[0] ^= 1;
    reader.actor.enrollment_revision += 1;
    assert_eq!(reader.read(&pinned, "alic").unwrap(), Unavailable);
    reader.actor.enrollment_revision -= 1;
    reader.source.authority_epoch += 1;
    assert_eq!(reader.read(&pinned, "alice").unwrap(), Unavailable);
    reader.source.authority_epoch -= 1;
    let now = reader.now;
    reader.now = valid_through;
    assert_eq!(reader.read(&pinned, "alice").unwrap(), Unavailable);
    reader.now = now;

    // The same enrollment remains valid for existing work after BeginDrain.
    // A fresh tenant lookup cannot be authorized by that credential.
    let drain = CoordinatorMembershipCommand::from_intent(
        &CoordinatorMembershipIntent {
            operation_id: b"drain-tenant-reader".to_vec(),
            certificate_sha256: execution.certificate,
            enrollment_revision: execution.enrollment_revision,
            absolute_deadline: state::plus_millis(now, 5000).unwrap(),
            action: CoordinatorMembershipAction::BeginDrain {
                expected: execution.coordinator.clone(),
            },
        },
        reader.actor.registry_route.clone(),
        now,
        1,
        Some(empty_evidence(&db, COORDINATOR_REGISTRY_SCOPE)),
    )
    .unwrap();
    let changed = root::apply_replicated(
        &[&sm],
        &mut Vec::new(),
        execution.root.next_index,
        TypedCommand::CoordinatorMembership(drain),
    )
    .await;
    assert!(matches!(changed, TypedResponse::CoordinatorMembership(r)
        if r.lifecycle == CoordinatorLifecycle::Draining));
    let current = Reader::current(&db, &fixture, &execution);
    assert_eq!(current.actor, reader.actor);
    assert_eq!(
        current.read(&db.read_view().unwrap(), "alice").unwrap(),
        Unavailable
    );
    assert_eq!(reader.read(&pinned, "alice").unwrap(), active);
}

#[tokio::test]
async fn membership_alone_resolves_even_a_zero_limit_but_unproven_absence_is_unavailable() {
    let fixture = Fixture::new();
    let (db, _sm, execution) = fixture.qualified().await;
    let mut reader = Reader::current(&db, &fixture, &execution);
    let g = reader.generation;
    let revision = reader.applied.index;
    let put = |cell| put_cell(&db, &fixture, &cell, revision);
    let member = |tenant: &str| {
        AclCell::Membership(TenantMembership {
            tenant: tenant.into(),
            principal: "alice-guest".into(),
            role: "reader".into(),
        })
    };
    let tenant_key = AclIdentity::Tenant("tenant-a".into()).key(g).unwrap();
    let (_, AclCell::Tenant(mut tenant)) =
        AclCell::decode(&value(&db, Family::State, &tenant_key)).unwrap()
    else {
        panic!("missing signed tenant")
    };
    tenant.query_limits = meta_protocol::source::acl::TenantQueryLimits {
        max_concurrent_queries: 0,
        max_queued_queries: 0,
        max_daily_query_count: 0,
        max_daily_scan_bytes: 0,
    };
    put(AclCell::Tenant(tenant.clone()));
    put(member("tenant-a"));
    put(AclCell::AuthorizationRevision(7));
    let pinned = db.read_view().unwrap();
    let observed = reader.read(&pinned, "alice-guest").unwrap();
    let Active {
        ref tenant_id,
        active_execution_count: None,
        query_limits,
        authorization_revision,
        valid_through,
    } = observed
    else {
        panic!("a direct role roster is not required for membership")
    };
    assert_eq!(tenant_id, "tenant-a");
    assert_eq!(query_limits, tenant.query_limits);
    assert_eq!(authorization_revision, 7);

    // Three routes and the shared group take nine rows. The enrolled process,
    // two clocks, credential and member take six. The floor and ACL revision
    // complete the cut. One more row admits the membership but not its tenant.
    const AUTHORITY_ROWS: usize = 9 + 6 + 2;
    reader.limits.scan_records = AUTHORITY_ROWS + 2;
    assert_eq!(reader.read(&pinned, "alice-guest").unwrap(), observed);
    for limit in [AUTHORITY_ROWS, AUTHORITY_ROWS + 1] {
        reader.limits.scan_records = limit;
        assert_eq!(reader.read(&pinned, "alice-guest").unwrap(), Unavailable);
    }
    reader.limits.scan_records = AUTHORITY_ROWS;
    assert_eq!(reader.read(&pinned, "ali").unwrap(), Unavailable);
    reader.limits = fixture.apply;
    reader.limits.scan_bytes = 1;
    assert_eq!(reader.read(&pinned, "alice-guest").unwrap(), Unavailable);
    reader.limits = fixture.apply;

    // Neither an absent principal nor a real member can be published if
    // the selected authorization history or recovery horizon is unavailable.
    for key in [
        group_recovery_floor_key(g).unwrap(),
        AclIdentity::AuthorizationRevision.key(g).unwrap(),
    ] {
        let raw = value(&db, Family::State, &key);
        let mut batch = AtomicBatch::new(fixture.batch);
        batch.delete(Family::State, &key).unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let incomplete = db.read_view().unwrap();
        for principal in ["alice-guest", "ali"] {
            assert_eq!(reader.read(&incomplete, principal).unwrap(), Unavailable);
        }
        let mut restore = AtomicBatch::new(fixture.batch);
        restore.put(Family::State, &key, &raw).unwrap();
        assert_eq!(db.commit(restore).unwrap(), CommitOutcome::Applied);
    }

    tenant.active = false;
    put(AclCell::Tenant(tenant));
    let read = || reader.read(&db.read_view().unwrap(), "alice-guest");
    assert_eq!(
        read().unwrap(),
        Absent {
            authorization_revision: 7,
            valid_through
        }
    );
    let mut batch = AtomicBatch::new(fixture.batch);
    batch.delete(Family::State, &tenant_key).unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert_eq!(read().unwrap(), Unavailable);
    put(member("tenant-b"));
    assert!(read()
        .unwrap_err()
        .to_string()
        .contains("duplicate principal"));
    assert_eq!(reader.read(&pinned, "alice-guest").unwrap(), observed);
}
