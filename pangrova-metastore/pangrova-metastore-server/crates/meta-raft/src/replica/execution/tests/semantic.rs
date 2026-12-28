// SPDX-License-Identifier: Apache-2.0
//! Real signed bootstrap, foreground attestation, accepted journal and coordinator work.
//! The provider supplies a controlled exact version; this is not a cloud qualification.
use super::*;
use meta_protocol::{
    journal::{
        acceptance::{JournalProviderActor, JournalTransfer, QueryJournalDraft},
        command::JournalEventSelector,
        provider::{query_journal_provider_key, QueryJournalProviderAuthority},
    },
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    source::{
        acl::{AclCell, AclIdentity, TableIdentity},
        bootstrap::import::SourceBootstrapCell,
        policy::source_scope_policy_key,
        publication::{DdlExecutionOwner, SourceAuthorityReceipt},
        query::OriginalQueryAdmission,
        semantic::*,
        session::SessionActor,
        subject::SourceSubjectAttestation,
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

async fn work(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    owner: &DdlExecutionOwner,
) {
    let key = state::authoritative_anchor_key(generation(db), &owner.execution_id).unwrap();
    let grant = AnchorState::decode(&value(db, Family::State, &key))
        .unwrap()
        .1;
    let action = ExecutionAction::ReserveCoordinatorWork {
        old: owner::ExpectedExecution {
            owner_id: owner.owner_id.clone(),
            owner_incarnation: owner.owner_incarnation.clone(),
            token: owner.fence,
            version: grant.version,
        },
        domain_id: "12345678-1234-4234-9234-123456789abc".into(),
    };
    let result = f
        .operation(
            db,
            sm,
            format!("work-{}", owner.execution_id).as_bytes(),
            &owner.execution_id,
            action,
            5,
            20,
        )
        .await;
    assert!(
        matches!(&result, TypedResponse::ExecutionOwner(_)),
        "{result:?}"
    );
}

async fn attest(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    admission: &OriginalQueryAdmission,
    issuer: &SessionActor,
    intent: &SemanticIntent,
) {
    let proof = admission.evidence().unwrap();
    let subject = SourceSubjectAttestation {
        tenant: admission.owner.tenant.clone(),
        principal: admission.owner.principal.clone(),
        issuer_certificate_sha256: issuer.issuer_certificate_sha256,
        issuer_enrollment_revision: issuer.enrollment_revision,
        query_operation_id: admission.query_operation_id.clone(),
        session_id: proof.session_id,
        session_revision: proof.session_revision,
        original_query_admission_sha256: admission.commitment().unwrap(),
        authenticated_at: admission.admitted_at,
        admitted_at: admission.admitted_at,
        expires_at: admission.expires_at,
        statement_sha256: intent.statement_sha256().unwrap(),
    };
    let operation = subject.issuance_operation_id().unwrap();
    let result = source_fixture_command(
        db,
        sm,
        f,
        route,
        issuer.issuer_certificate_sha256,
        SourceIntent::AttestSubject(subject),
        operation,
        5,
    )
    .await;
    assert!(
        matches!(&result, TypedResponse::SourceAuthority(_)),
        "{result:?}"
    );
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

async fn submit(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    cmd: &SourceAuthorityCommand,
) -> TypedResponse {
    apply(sm, &mut f.root, TypedCommand::SourceAuthority(cmd.clone())).await
}
fn receipt(response: TypedResponse) -> SourceAuthorityReceipt {
    let TypedResponse::SourceAuthority(receipt) = response else {
        panic!("expected original semantic receipt, got {response:?}")
    };
    receipt
}
fn denied(response: TypedResponse) {
    assert!(
        matches!(response, TypedResponse::SourceAuthorityRejected { .. }),
        "{response:?}"
    );
}

async fn snapshot(sm: &mut RaftReplica, f: &mut QualifiedExecutionFixture) {
    let rows = sm.qualification_records().await.unwrap();
    let (_, membership) = sm.applied_state().await.unwrap();
    let next = crate::replica::snapshot::fixture::admin::id(f.root.next_index);
    let snapshot = sm
        .fixture_snapshot(Some(next), membership, rows)
        .await
        .unwrap();
    sm.install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    f.root.next_index += 1;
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
    attest(db, sm, f, route, &admission, &issuer, &reserve).await;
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
        db,
        route,
        issuer: &issuer,
        journal_actor,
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
    db: &'a GroupDb,
    route: &'a MetaScopeRoute,
    issuer: &'a SessionActor,
    journal_actor: JournalProviderActor,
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
        use meta_protocol::source::{
            query::{FreezeQueryIntent, QueryOrigin},
            session::{SqlProperties, SqlProperty},
        };
        let db = self.db;
        let query = format!("publish-semantic-{serial}");
        let freeze = FreezeQueryIntent {
            actor: self.issuer.clone(),
            query_operation_id: query.as_bytes().to_vec(),
            origin: QueryOrigin::Session {
                id: [23; 16],
                revision: 0,
            },
            raw_request_fingerprint: Sha256::digest(query.as_bytes()).into(),
            effective_properties: SqlProperties(vec![SqlProperty::Catalog("lake".into())]),
        };
        let operation = freeze.shared_operation_id().unwrap();
        receipt(
            source_fixture_command(
                db,
                sm,
                f,
                self.route,
                self.issuer.issuer_certificate_sha256,
                SourceIntent::FreezeQuery(freeze),
                operation,
                5,
            )
            .await,
        );
        let key =
            meta_protocol::source::query::admission_key(generation(db), query.as_bytes()).unwrap();
        let (_, admission) =
            OriginalQueryAdmission::decode(&value(db, Family::State, &key)).unwrap();
        let acquire = f
            .operation(
                db,
                sm,
                query.as_bytes(),
                &query,
                ExecutionAction::AcquireTenant {
                    tenant_id: admission.owner.tenant.clone(),
                    max_concurrent_queries: 32,
                    lease_millis: 20_000,
                },
                5,
                20,
            )
            .await;
        let TypedResponse::ExecutionOwner(owner) = acquire else {
            panic!("expected publish owner: {acquire:?}")
        };
        let ExecutionOwnerOutcome::Anchor { anchor, .. } = owner.outcome else {
            panic!("missing publish anchor")
        };
        let owner = DdlExecutionOwner {
            execution_id: query,
            owner_id: anchor.owner_id,
            owner_incarnation: anchor.owner_incarnation,
            fence: anchor.fencing_token,
            coordinator_certificate_sha256: f.certificate,
            coordinator_enrollment_revision: f.enrollment_revision,
        };
        let acceptance_sha256 = Box::pin(self.accept(sm, f, &owner, &admission, serial)).await;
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
        attest(db, sm, f, self.route, &admission, self.issuer, &intent).await;
        work(db, sm, f, &owner).await;
        command(db, f, self.route, intent)
    }

    async fn accept(
        &self,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        owner: &DdlExecutionOwner,
        admission: &OriginalQueryAdmission,
        serial: u8,
    ) -> [u8; 32] {
        let db = self.db;
        let actor = &self.journal_actor;
        let (_, authority) = QueryJournalProviderAuthority::decode(&value(
            db,
            Family::State,
            &query_journal_provider_key(generation(db)).unwrap(),
        ))
        .unwrap();
        let policy = authority.policy;
        let query = &owner.execution_id;
        let event_id = [serial; 16];
        let content_sha256 = admission.scoped_request_fingerprint;
        let hex = |b: &[u8]| b.iter().map(|v| format!("{v:02x}")).collect::<String>();
        let target = ImmutableObjectTarget {
            provider: policy.provider,
            scope_sha256: policy.scope_sha256,
            object_key: format!(
                "{}/{}/{}/{}.json",
                policy.key_prefix,
                hex(&Sha256::digest(query.as_bytes())),
                hex(&event_id),
                hex(&content_sha256)
            ),
            size_bytes: 42,
            content_sha256,
        };
        let acceptance_sha256 = Sha256::digest(event_id).into();
        let draft = QueryJournalDraft {
            owner: owner.clone(),
            subject: admission.owner.clone(),
            idempotency_key_sha256: Sha256::digest(query.as_bytes()).into(),
            request_fingerprint: admission.scoped_request_fingerprint,
            sql_admission_sha256: admission.commitment().unwrap(),
            assignment_statement_sha256: None,
            explicit_key: true,
            retention_ms: 3_000,
            event_id,
            timestamp_ms: time(&f.root, 5).epoch_second as u64 * 1000,
            acceptance_sha256,
            target: target.clone(),
        };
        let selector = JournalEventSelector {
            query_id: query.clone(),
            event_id,
            draft_sha256: draft.commitment(policy.maximum_event_bytes).unwrap(),
        };
        let start = QueryJournalIntent::Start {
            selector: selector.clone(),
            actor: actor.clone(),
            terminal: false,
        };
        let start_sha256 = JournalTransfer::start_commitment(
            selector.draft_sha256,
            &start.operation_id().unwrap(),
            actor,
            &target,
            time(&f.root, 15),
            policy.maximum_event_bytes,
        )
        .unwrap();
        let revision = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key,
            version_id: format!("published-{serial}"),
            size_bytes: target.size_bytes,
            content_sha256,
        };
        for op in [
            QueryJournalIntent::Reserve(draft),
            start,
            QueryJournalIntent::Ack {
                selector: selector.clone(),
                actor: actor.clone(),
                start_sha256,
                revision: revision.clone(),
                terminal: false,
            },
            QueryJournalIntent::Verify {
                selector: selector.clone(),
                actor: actor.clone(),
                start_sha256,
                revision,
                observed_draft_sha256: selector.draft_sha256,
                terminal: false,
            },
            QueryJournalIntent::Commit {
                selector,
                owner: owner.clone(),
                terminal: false,
            },
        ] {
            let enter = op.may_enter_io();
            let cmd = journal_fixture_command(db, f, op, 5, 15);
            let response = apply(sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await;
            assert!(
                matches!(
                    (enter, &response),
                    (true, TypedResponse::QueryJournalEntered { .. })
                        | (false, TypedResponse::QueryJournal(_))
                ),
                "{response:?}"
            );
        }
        acceptance_sha256
    }
}
