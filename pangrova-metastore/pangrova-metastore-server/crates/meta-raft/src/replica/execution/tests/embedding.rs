// SPDX-License-Identifier: Apache-2.0
//! Exercise the actual log codec, selected privileges, atomic model CAS and snapshot installation.
use super::*;
use meta_protocol::{
    source::{
        acl::{AclCell, GrantChildren},
        bootstrap::import::SourceBootstrapCell,
        embedding::{EmbeddingDirectory, Intent, Model, Query},
        publication::SourceAuthorityRejection,
    },
    storage::PersistedStoredMembership,
};
#[tokio::test]
async fn embedding_authority_replay_revision_isolation_and_snapshot() {
    Box::pin(run_original_query_journal(JournalScenario::Embedding)).await;
}
pub(super) fn configure(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    for row in &mut page.rows {
        if let SourceBootstrapCell::Acl(AclCell::RoleGrants(g)) = row {
            if g.role == "writer" {
                for (id, privilege) in [(1451, "MANAGE_MODEL"), (1452, "USAGE_MODEL")] {
                    let mut grant = g.grants[0].clone();
                    grant.id = id;
                    grant.privilege = privilege.into();
                    grant.object_type = "MODEL".into();
                    grant.catalog = Some("vec".into());
                    grant.schema = None;
                    grant.table = None;
                    grant.column = None;
                    grant.parent_grant_id = None;
                    g.grants.push(grant);
                }
            }
        }
    }
    for id in [1451, 1452] {
        page.rows
            .push(SourceBootstrapCell::Acl(AclCell::GrantChildren(
                GrantChildren {
                    parent: id,
                    children: vec![],
                },
            )));
    }
    rebuild_source_roster(policy, page);
}
pub(super) fn base_model(tenant: &str) -> Model {
    Model {
        tenant: tenant.into(),
        name: "vec".into(),
        incarnation: [5; 16],
        version: 0,
        provider: "test".into(),
        endpoint: "https://models.invalid".into(),
        credential_reference: "env://EMBEDDING_KEY".into(),
        dimension: 4,
        query_prefix: "".into(),
        document_prefix: "".into(),
        max_batch: 8,
        max_rps: 20,
        deployment_version: "v1".into(),
        deployment_signature: [7; 32],
    }
}
pub(super) async fn exercise(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    member: MembershipLimits,
    limits: ApplyLimits,
) {
    let read = |query: &Query| {
        let applied =
            PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let membership = PersistedStoredMembership::decode(
            &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        meta_state_machine::source::read_embedding_models(
            &db.read_view().unwrap(),
            generation(db),
            applied,
            query,
            membership,
            limits,
        )
        .unwrap()
        .map(|page| match page {
            EmbeddingDirectory::Complete {
                models,
                managed_iceberg_reference,
            } => {
                assert_eq!(
                    managed_iceberg_reference,
                    (query.manage && !models.is_empty()).then_some(false)
                );
                models
            }
            EmbeddingDirectory::Capacity => panic!("unexpected capacity"),
        })
    };
    let query = Query {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        name: Some("vec".into()),
        manage: false,
    };
    assert_eq!(read(&query), Some(vec![]));
    assert!(read(&Query {
        name: Some("secret".into()),
        ..query.clone()
    })
    .is_none());
    let model = base_model(&query.tenant);
    let intent = Intent {
        certificate: f.certificate,
        enrollment: f.enrollment_revision,
        coordinator: f.coordinator.identity.coordinator_id.clone(),
        incarnation: f.coordinator.identity.incarnation.clone(),
        principal: query.principal.clone(),
        predecessor: None,
        model: model.clone(),
    };
    let next = Model {
        version: 1,
        max_batch: 10,
        ..model.clone()
    };
    let update = Intent {
        predecessor: Some(model.digest().unwrap()),
        model: next.clone(),
        ..intent.clone()
    };
    let mut stale = update.clone();
    stale.model.incarnation = [6; 16];
    let mut unauthorized = intent.clone();
    unauthorized.model.name = "secret".into();
    let mut invalid = update.clone();
    invalid.model.dimension = 6;
    let mut first = None;
    for (id, action) in [
        (1, &intent),
        (1, &intent),
        (2, &intent),
        (3, &stale),
        (4, &invalid),
        (5, &unauthorized),
        (6, &update),
        (7, &update),
    ] {
        let mut cmd = SourceAuthorityCommand {
            transport_actor: transport_for_fixture(
                db,
                f,
                RootActorRole::Coordinator,
                route,
                f.certificate,
            ),
            route: route.clone(),
            operation_id: vec![id],
            absolute_deadline: time(&f.root, 200),
            intent: SourceIntent::Embedding(Box::new(action.clone())),
            intent_sha256: [0; 32],
            observed_at: time(&f.root, 5),
            activation_version: 1,
            archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        };
        cmd.intent_sha256 = cmd.digest().unwrap();
        let response = Box::pin(ddl::submit(sm, f, &cmd)).await;
        match id {
            1 | 6 => {
                let receipt = ddl::receipt(response);
                assert_eq!(
                    receipt.outcome,
                    SourceOutcome::Embedding(action.model.digest().unwrap())
                );
                if id == 1 {
                    assert_eq!(first.get_or_insert(receipt.clone()), &receipt)
                }
            }
            5 => ddl::denied(response),
            _ => assert!(
                matches!(
                    response,
                    TypedResponse::SourceAuthorityRejected {
                        reason: SourceAuthorityRejection::Conflict,
                        ..
                    }
                ),
                "{response:?}"
            ),
        }
        assert_eq!(
            read(&query),
            Some(vec![if id >= 6 { next.clone() } else { model.clone() }])
        );
    }
    assert_eq!(
        read(&Query {
            manage: true,
            ..query.clone()
        }),
        Some(vec![next.clone()])
    );
    Box::pin(ddl::snapshot(sm, f)).await;
    assert_eq!(
        read(&Query {
            name: None,
            ..query.clone()
        }),
        Some(vec![next])
    );
    assert!(read(&Query {
        tenant: "tenant-b".into(),
        ..query.clone()
    })
    .is_none());
    assert!(read(&Query {
        principal: "other".into(),
        ..query
    })
    .is_none());
}
