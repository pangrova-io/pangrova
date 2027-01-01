// SPDX-License-Identifier: Apache-2.0
//! Exercise the AI_COMPLETE/MULTIMODAL model record through the real log
//! codec, selected privileges, atomic CAS, snapshot validation and shared
//! model-name namespace with the retained embedding record.
use super::*;
use meta_protocol::{
    source::{
        acl::{AclCell, GrantChildren},
        ai_model::{AiModelDirectory, Intent, Kind, Model, Query},
        bootstrap::import::SourceBootstrapCell,
        publication::SourceAuthorityRejection,
    },
    storage::PersistedStoredMembership,
};

#[tokio::test]
async fn ai_model_authority_replay_revision_isolation_and_snapshot() {
    Box::pin(run_original_query_journal(JournalScenario::AiModel)).await;
}

pub(super) fn configure(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    for row in &mut page.rows {
        if let SourceBootstrapCell::Acl(AclCell::RoleGrants(g)) = row {
            if g.role == "writer" {
                for (id, privilege, name) in [
                    (1461, "MANAGE_MODEL", "chat"),
                    (1462, "USAGE_MODEL", "chat"),
                    (1463, "MANAGE_MODEL", "vision"),
                    (1464, "USAGE_MODEL", "vision"),
                ] {
                    let mut grant = g.grants[0].clone();
                    grant.id = id;
                    grant.privilege = privilege.into();
                    grant.object_type = "MODEL".into();
                    grant.catalog = Some(name.into());
                    grant.schema = None;
                    grant.table = None;
                    grant.column = None;
                    grant.parent_grant_id = None;
                    g.grants.push(grant);
                }
            }
        }
    }
    for id in [1461, 1462, 1463, 1464] {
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

pub(super) fn base_model(tenant: &str, name: &str, kind: Kind) -> Model {
    Model {
        tenant: tenant.into(),
        name: name.into(),
        kind,
        incarnation: [8; 16],
        version: 0,
        provider: "test".into(),
        model: "test-model".into(),
        endpoint: "https://models.invalid".into(),
        credential_reference: "env://AI_MODEL_KEY".into(),
        capabilities: vec!["json-output".into(), "text-generation".into()],
        max_output_tokens: 1024,
        max_media_bytes: match kind {
            Kind::AiComplete => 0,
            Kind::Multimodal => 4096,
        },
        max_batch: 8,
        max_rps: 20,
        deployment_version: "v1".into(),
        deployment_signature: [7; 32],
    }
}

async fn submit_intent(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    id: u8,
    intent: SourceIntent,
) -> TypedResponse {
    let mut cmd = SourceAuthorityCommand {
        transport_actor: transport_for_fixture(
            db,
            f,
            RootActorRole::Coordinator,
            route,
            f.certificate,
        ),
        route: route.clone(),
        operation_id: vec![id.saturating_add(100)],
        absolute_deadline: time(&f.root, 200),
        intent,
        intent_sha256: [0; 32],
        observed_at: time(&f.root, 5),
        activation_version: 1,
        archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    Box::pin(ddl::submit(sm, f, &cmd)).await
}

async fn submit(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    id: u8,
    action: &Intent,
) -> TypedResponse {
    submit_intent(
        db,
        sm,
        f,
        route,
        id,
        SourceIntent::AiModel(Box::new(action.clone())),
    )
    .await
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
        meta_state_machine::source::read_ai_models(
            &db.read_view().unwrap(),
            generation(db),
            applied,
            query,
            membership,
            limits,
        )
        .unwrap()
        .map(|page| match page {
            AiModelDirectory::Complete { models } => models,
            AiModelDirectory::Capacity => panic!("unexpected capacity"),
        })
    };
    let query = Query {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        name: Some("chat".into()),
        manage: false,
        kind: Some(Kind::AiComplete),
    };
    assert_eq!(read(&query), Some(vec![]));
    assert!(read(&Query {
        name: Some("secret".into()),
        ..query.clone()
    })
    .is_none());
    assert!(read(&Query {
        tenant: "tenant-b".into(),
        ..query.clone()
    })
    .is_none());

    let chat = base_model(&query.tenant, "chat", Kind::AiComplete);
    let intent = Intent {
        certificate: f.certificate,
        enrollment: f.enrollment_revision,
        coordinator: f.coordinator.identity.coordinator_id.clone(),
        incarnation: f.coordinator.identity.incarnation.clone(),
        principal: query.principal.clone(),
        predecessor: None,
        model: chat.clone(),
    };
    let chat_next = Model {
        version: 1,
        max_batch: 12,
        endpoint: "https://models-v2.invalid".into(),
        deployment_version: "v2".into(),
        deployment_signature: [9; 32],
        ..chat.clone()
    };
    let update = Intent {
        predecessor: Some(chat.digest().unwrap()),
        model: chat_next.clone(),
        ..intent.clone()
    };

    let mut stale = update.clone();
    stale.model.incarnation = [6; 16];
    let mut wrong_kind = update.clone();
    wrong_kind.model.kind = Kind::Multimodal;
    wrong_kind.model.max_media_bytes = 4096;
    let mut foreign_provider = update.clone();
    foreign_provider.model.provider = "foreign".into();
    let mut foreign_model = update.clone();
    foreign_model.model.model = "foreign-model".into();
    let mut foreign_name = update.clone();
    foreign_name.model.name = "vision".into();
    let mut wrong_digest = update.clone();
    wrong_digest.predecessor = Some([9; 32]);
    let mut skip_version = update.clone();
    skip_version.model.version = 2;
    let mut wrong_tenant = intent.clone();
    wrong_tenant.model.tenant = "tenant-b".into();
    let mut unauthorized = intent.clone();
    unauthorized.model.name = "secret".into();

    let mut first = None;
    for (id, action, outcome) in [
        (1u8, &intent, Outcome::Applied),
        (1u8, &intent, Outcome::Replayed),
        (2, &intent, Outcome::Conflict),
        (3, &stale, Outcome::Conflict),
        (4, &wrong_kind, Outcome::Conflict),
        (5, &foreign_provider, Outcome::Conflict),
        (6, &foreign_model, Outcome::Conflict),
        (7, &foreign_name, Outcome::Conflict),
        (8, &wrong_digest, Outcome::Conflict),
        (9, &skip_version, Outcome::Conflict),
        (10, &wrong_tenant, Outcome::Denied),
        (11, &unauthorized, Outcome::Denied),
        (12, &update, Outcome::Applied),
        (13, &update, Outcome::Conflict),
    ] {
        let response = submit(db, sm, f, route, id, action).await;
        match outcome {
            Outcome::Applied => {
                let receipt = ddl::receipt(response);
                assert_eq!(
                    receipt.outcome,
                    SourceOutcome::AiModel(action.model.digest().unwrap())
                );
                if id == 1 {
                    assert_eq!(first.get_or_insert(receipt.clone()), &receipt);
                }
            }
            Outcome::Replayed => {
                let receipt = ddl::receipt(response);
                assert_eq!(first.as_ref(), Some(&receipt));
            }
            Outcome::Denied => ddl::denied(response),
            Outcome::Conflict => assert!(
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
            Some(vec![if id >= 12 { chat_next.clone() } else { chat.clone() }])
        );
    }
    assert_eq!(
        read(&Query {
            kind: None,
            ..query.clone()
        }),
        Some(vec![chat_next.clone()])
    );
    assert_eq!(
        read(&Query {
            kind: Some(Kind::Multimodal),
            ..query.clone()
        }),
        Some(vec![])
    );
    assert_eq!(
        read(&Query {
            manage: true,
            ..query.clone()
        }),
        Some(vec![chat_next.clone()])
    );

    let vision = base_model(&query.tenant, "vision", Kind::Multimodal);
    let vision_intent = Intent {
        predecessor: None,
        model: vision.clone(),
        ..intent.clone()
    };
    let response = submit(db, sm, f, route, 14, &vision_intent).await;
    assert_eq!(
        ddl::receipt(response).outcome,
        SourceOutcome::AiModel(vision.digest().unwrap())
    );
    assert_eq!(
        read(&Query {
            name: Some("vision".into()),
            kind: Some(Kind::Multimodal),
            ..query.clone()
        }),
        Some(vec![vision.clone()])
    );
    assert_eq!(
        read(&Query {
            name: None,
            kind: None,
            ..query.clone()
        }),
        Some(vec![chat_next.clone(), vision.clone()])
    );
    assert_eq!(
        read(&Query {
            name: None,
            kind: Some(Kind::Multimodal),
            ..query.clone()
        }),
        Some(vec![vision.clone()])
    );

    // The shared directory hides the retained legacy embedding record from
    // AI reads, and an AI model cannot take its exact logical name.
    let embedding = super::embedding::base_model(&query.tenant);
    let embedding_intent = meta_protocol::source::embedding::Intent {
        certificate: f.certificate,
        enrollment: f.enrollment_revision,
        coordinator: f.coordinator.identity.coordinator_id.clone(),
        incarnation: f.coordinator.identity.incarnation.clone(),
        principal: query.principal.clone(),
        predecessor: None,
        model: embedding,
    };
    let response = submit_intent(
        db,
        sm,
        f,
        route,
        98,
        SourceIntent::Embedding(Box::new(embedding_intent)),
    )
    .await;
    assert!(
        matches!(&response, TypedResponse::SourceAuthority(_)),
        "{response:?}"
    );
    let collision_model = Model {
        name: "vec".into(),
        ..chat.clone()
    };
    let collision = Intent {
        predecessor: None,
        model: collision_model,
        ..intent.clone()
    };
    let response = submit(db, sm, f, route, 15, &collision).await;
    assert!(
        matches!(
            response,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::Conflict,
                ..
            }
        ),
        "{response:?}"
    );
    assert_eq!(
        read(&Query {
            name: Some("vec".into()),
            kind: None,
            ..query.clone()
        }),
        Some(vec![])
    );

    Box::pin(ddl::snapshot(sm, f)).await;
    assert_eq!(
        read(&Query {
            name: None,
            kind: None,
            ..query.clone()
        }),
        Some(vec![chat_next.clone(), vision.clone()])
    );
    assert_eq!(read(&query), Some(vec![chat_next]));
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

enum Outcome {
    Applied,
    Replayed,
    Conflict,
    Denied,
}
