// SPDX-License-Identifier: Apache-2.0
//! Real signed bootstrap, foreground attestation, accepted journal and coordinator work.
//! The provider supplies a controlled exact version; this is not a cloud qualification.
use super::ddl::*;
use super::*;
use meta_protocol::{
    journal::acceptance::JournalProviderActor,
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    source::{
        acl::{AclCell, AclIdentity, TableIdentity},
        bootstrap::import::SourceBootstrapCell,
        policy::source_scope_policy_key,
        publication::DdlExecutionOwner,
        query::OriginalQueryAdmission,
        semantic::*,
        session::SessionActor,
    },
};
use sha2::{Digest, Sha256};

pub(super) const CERT: [u8; 32] = [63; 32];

pub(super) fn configure(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    policy.frame_provider.purpose_mask |= DEFINITION_PURPOSE;
    let grants = page
        .rows
        .iter_mut()
        .find_map(|row| match row {
            SourceBootstrapCell::Acl(AclCell::RoleGrants(g)) if g.role == "writer" => {
                Some(&mut g.grants)
            }
            _ => None,
        })
        .unwrap();
    let original = grants[0].clone();
    for (offset, privilege, table) in [
        (1, "CREATE_TABLE", "revenue"),
        (2, "ALTER", "revenue"),
        (3, "SELECT", "events"),
    ] {
        let mut grant = original.clone();
        grant.id += offset;
        grant.privilege = privilege.into();
        grant.table = Some(table.into());
        grants.push(grant);
    }
    for offset in 1..=3 {
        page.rows
            .push(SourceBootstrapCell::Acl(AclCell::GrantChildren(
                meta_protocol::source::acl::GrantChildren {
                    parent: original.id + offset,
                    children: vec![],
                },
            )));
    }
    rebuild_source_roster(policy, page);
}

#[tokio::test]
async fn actual_semantic_definition_requires_a_live_attested_statement_and_exact_custody() {
    Box::pin(run_original_query_journal(JournalScenario::Semantic)).await;
}

fn command(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    intent: SemanticIntent,
) -> SourceAuthorityCommand {
    let (role, certificate, _) = intent.transport_subject();
    let mut cmd = SourceAuthorityCommand {
        transport_actor: transport_for_fixture(db, f, role, route, certificate),
        route: route.clone(),
        operation_id: intent.operation_id().unwrap(),
        absolute_deadline: time(&f.root, if intent.custody_only() { 100 } else { 15 }),
        intent: SourceIntent::Semantic(Box::new(intent)),
        intent_sha256: [0; 32],
        observed_at: time(&f.root, 5),
        activation_version: 1,
        archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    cmd
}

pub(super) async fn exercise(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    owner: DdlExecutionOwner,
    admission: OriginalQueryAdmission,
    issuer: SessionActor,
    provider_revision: u64,
    journal_actor: JournalProviderActor,
) {
    let g = generation(db);
    let (_, policy) = SourceScopePolicy::decode(&value(
        db,
        Family::State,
        &source_scope_policy_key(g).unwrap(),
    ))
    .unwrap();
    let (_, AclCell::AuthorizationRevision(authorization_revision)) = AclCell::decode(&value(
        db,
        Family::State,
        &AclIdentity::AuthorizationRevision.key(g).unwrap(),
    ))
    .unwrap() else {
        panic!("missing ACL revision")
    };
    let request = SemanticRequest {
        owner: owner.clone(),
        acceptance_sha256: [29; 32],
        principal: admission.owner.principal.clone(),
        authorization_revision,
        id: SemanticViewId {
            tenant: admission.owner.tenant.clone(),
            catalog: "lake".into(),
            schema: "raw".into(),
            view: "revenue".into(),
        },
        version: 1,
    };
    let body = br#"{"logicalTables":[{"source":"lake.raw.events"}]}"#;
    let content_sha256 = Sha256::digest(body).into();
    let digest =
        |bytes: &[u8]| meta_protocol::source::publication::hex(&Sha256::digest(bytes).into());
    let target = ImmutableObjectTarget {
        provider: policy.frame_provider.provider,
        scope_sha256: policy.frame_provider.scope_sha256,
        object_key: format!(
            "{}/semantic/definitions/{}/{}/{}.json",
            policy.frame_provider.key_prefix,
            digest(request.id.tenant.as_bytes()),
            digest(owner.execution_id.as_bytes()),
            digest(body)
        ),
        size_bytes: body.len() as i64,
        content_sha256,
    };
    let draft = SemanticDraft {
        target: target.clone(),
        if_not_exists: true,
        sources: vec![TableIdentity {
            tenant: request.id.tenant.clone(),
            catalog: "lake".into(),
            schema: "raw".into(),
            table: "events".into(),
        }],
        provider_certificate_sha256: CERT,
        provider_enrollment_revision: provider_revision,
    };
    let create = |action| SemanticIntent {
        request: request.clone(),
        mutation: SemanticMutation::Create {
            draft: Box::new(draft.clone()),
            action,
        },
    };
    let reserve = create(SemanticAction::Reserve);
    let reserve_cmd = command(db, f, route, reserve.clone());
    denied(submit(sm, f, &reserve_cmd).await);
    attest(
        db,
        sm,
        f,
        route,
        &admission,
        &issuer,
        reserve.statement_sha256().unwrap(),
    )
    .await;
    denied(submit(sm, f, &reserve_cmd).await);
    work(db, sm, f, &owner).await;
    let mut forged = reserve.clone();
    forged.request.acceptance_sha256 = [66; 32];
    let wrong = command(db, f, route, forged);
    denied(submit(sm, f, &wrong).await);
    let reserved = receipt(submit(sm, f, &reserve_cmd).await);
    assert!(matches!(&reserved.outcome,SourceOutcome::Semantic(o) if !o.existing && o.action==1));
    let start = command(db, f, route, create(SemanticAction::Start));
    let first = submit(sm, f, &start).await;
    let TypedResponse::SemanticEntered { receipt: started } = first else {
        panic!("expected first START, got {first:?}")
    };
    assert!(
        matches!(&started.outcome,SourceOutcome::Semantic(o) if o.start_sha256==Some(start.intent_sha256))
    );
    snapshot(sm, f).await;
    assert_eq!(receipt(submit(sm, f, &start).await), started);
    let proof = SemanticProof {
        start_sha256: start.intent_sha256,
        revision: ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: "isolated-version".into(),
            size_bytes: target.size_bytes,
            content_sha256,
        },
    };
    let mut changed = proof.clone();
    changed.start_sha256 = [81; 32];
    let wrong = command(db, f, route, create(SemanticAction::Ack(changed)));
    denied(submit(sm, f, &wrong).await);
    let ack = command(db, f, route, create(SemanticAction::Ack(proof.clone())));
    let accepted = receipt(submit(sm, f, &ack).await);
    assert_eq!(receipt(submit(sm, f, &ack).await), accepted);
    let mut changed = proof.clone();
    changed.revision.version_id = "different".into();
    let wrong = command(db, f, route, create(SemanticAction::Verify(changed)));
    denied(submit(sm, f, &wrong).await);
    let commit = command(db, f, route, create(SemanticAction::Commit(proof.clone())));
    denied(submit(sm, f, &commit).await);
    let verify = command(db, f, route, create(SemanticAction::Verify(proof)));
    let verified = receipt(submit(sm, f, &verify).await);
    let created = receipt(submit(sm, f, &commit).await);
    assert!(
        matches!(&created.outcome,SourceOutcome::Semantic(o) if o.action==5 && o.committed_at==Some(time(&f.root,5)) && !o.existing)
    );
    assert_eq!(receipt(submit(sm, f, &commit).await), created);
    snapshot(sm, f).await;
    let g = generation(db);
    let (rev, SemanticCell::Version(version)) = SemanticCell::decode(&value(
        db,
        Family::State,
        &semantic_version_key(g, &request.id, 1).unwrap(),
    ))
    .unwrap() else {
        panic!("expected version")
    };
    assert_eq!(rev, created.applied_revision);
    assert_eq!(version.reserved_at.index, reserved.applied_revision);
    assert_eq!(
        version.transfer.start_cut().unwrap().index,
        started.applied_revision
    );
    assert_eq!(
        version.transfer.ack_cut().unwrap().index,
        accepted.applied_revision
    );
    assert_eq!(
        version.transfer.verified_cut().unwrap().index,
        verified.applied_revision
    );
    assert_eq!(
        SemanticCell::decode(&value(
            db,
            Family::State,
            &semantic_digest_key(g, &request.id, &content_sha256).unwrap()
        ))
        .unwrap(),
        (rev, SemanticCell::Digest(version.digest_index()))
    );
    assert!(db
        .read(
            Family::State,
            &semantic_transfer_key(g, &owner.execution_id).unwrap()
        )
        .unwrap()
        .is_none());
    let context = Publisher {
        session: Foreground {
            db,
            route,
            issuer: &issuer,
            journal_actor,
        },
        original: &request,
    };
    for (serial, expected, epoch) in [(1, None, Some(1)), (2, None, None), (3, Some(1), Some(2))] {
        let publish = Box::pin(context.admitted(sm, f, serial, expected, content_sha256)).await;
        let result = submit(sm, f, &publish).await;
        if let Some(epoch) = epoch {
            let published = receipt(result);
            assert!(
                matches!(&published.outcome,SourceOutcome::Semantic(o) if o.publication_epoch==Some(epoch)&&o.committed_at==Some(time(&f.root,5)))
            );
            assert_eq!(receipt(submit(sm, f, &publish).await), published);
        } else {
            assert!(matches!(result,TypedResponse::SourceAuthorityRejected{reason:meta_protocol::source::publication::SourceAuthorityRejection::StalePublicationEpoch,..}),"{result:?}");
        }
    }
    snapshot(sm, f).await;
    let head = semantic_publication_key(generation(db), &request.id).unwrap();
    let (_, SemanticCell::Publication(head)) =
        SemanticCell::decode(&value(db, Family::State, &head)).unwrap()
    else {
        panic!("expected publication head")
    };
    assert_eq!((head.active_version, head.epoch), (1, 2));
}

struct Publisher<'a> {
    session: Foreground<'a>,
    original: &'a SemanticRequest,
}

impl Publisher<'_> {
    async fn admitted(
        &self,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        serial: u8,
        expected_epoch: Option<u64>,
        definition_sha256: [u8; 32],
    ) -> SourceAuthorityCommand {
        let (owner, admission, acceptance_sha256) = self
            .session
            .begin(sm, f, serial, format!("publish-semantic-{serial}"))
            .await;
        let db = self.session.db;
        let intent = SemanticIntent {
            request: SemanticRequest {
                owner: owner.clone(),
                acceptance_sha256,
                ..self.original.clone()
            },
            mutation: SemanticMutation::Publish {
                definition_sha256,
                expected_epoch,
            },
        };
        attest(
            db,
            sm,
            f,
            self.session.route,
            &admission,
            self.session.issuer,
            intent.statement_sha256().unwrap(),
        )
        .await;
        work(db, sm, f, &owner).await;
        command(db, f, self.session.route, intent)
    }
}
