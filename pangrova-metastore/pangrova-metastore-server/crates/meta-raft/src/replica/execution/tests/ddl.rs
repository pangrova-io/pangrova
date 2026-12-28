// SPDX-License-Identifier: Apache-2.0
//! A foreground statement needs a signed subject, actual journal admission, and live work.
use super::*;
use meta_protocol::{
    journal::{
        acceptance::{JournalProviderActor, JournalTransfer, QueryJournalDraft},
        command::JournalEventSelector,
        provider::{query_journal_provider_key, QueryJournalProviderAuthority},
    },
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    source::{
        publication::{DdlExecutionOwner, SourceAuthorityReceipt},
        query::{OriginalQueryAdmission, QueryOrigin},
        session::SessionActor,
        subject::SourceSubjectAttestation,
    },
};
use sha2::{Digest, Sha256};
pub(super) async fn work(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    owner: &DdlExecutionOwner,
) {
    Box::pin(reserve_work(db, sm, f, owner, 20)).await;
}
pub(super) async fn reserve_work(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    owner: &DdlExecutionOwner,
    deadline: i64,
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
            deadline,
        )
        .await;
    assert!(
        matches!(&result, TypedResponse::ExecutionOwner(_)),
        "{result:?}"
    );
}

pub(super) async fn attest(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    admission: &OriginalQueryAdmission,
    issuer: &SessionActor,
    statement_sha256: [u8; 32],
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
        statement_sha256,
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

pub(super) async fn submit(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    cmd: &SourceAuthorityCommand,
) -> TypedResponse {
    // A direct apply would miss a dynamic command tag that the log cannot decode.
    let typed = TypedCommand::SourceAuthority(cmd.clone());
    let max = 4 * 1024 * 1024;
    let encoded = typed.encode_payload(max).unwrap();
    let decoded = TypedCommand::decode_payload(
        &encoded,
        typed.required_features(),
        typed.activation_version(),
        max,
    )
    .unwrap();
    assert_eq!(decoded, typed);
    Box::pin(apply(sm, &mut f.root, decoded)).await
}
pub(super) fn receipt(response: TypedResponse) -> SourceAuthorityReceipt {
    let TypedResponse::SourceAuthority(receipt) = response else {
        panic!("expected original DDL receipt, got {response:?}")
    };
    receipt
}
pub(super) fn denied(response: TypedResponse) {
    assert!(
        matches!(response, TypedResponse::SourceAuthorityRejected { .. }),
        "{response:?}"
    );
}

pub(super) async fn snapshot(sm: &mut RaftReplica, f: &mut QualifiedExecutionFixture) {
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

pub(super) struct Foreground<'a> {
    pub db: &'a GroupDb,
    pub route: &'a MetaScopeRoute,
    pub issuer: &'a SessionActor,
    pub journal_actor: JournalProviderActor,
}

impl Foreground<'_> {
    pub(super) async fn begin(
        &self,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        serial: u8,
        query: String,
    ) -> (DdlExecutionOwner, OriginalQueryAdmission, [u8; 32]) {
        Box::pin(self.begin_origin(
            sm,
            f,
            serial,
            query,
            QueryOrigin::Session {
                id: [23; 16],
                revision: 0,
            },
        ))
        .await
    }

    pub(super) async fn begin_origin(
        &self,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        serial: u8,
        query: String,
        origin: QueryOrigin,
    ) -> (DdlExecutionOwner, OriginalQueryAdmission, [u8; 32]) {
        use meta_protocol::source::{
            query::FreezeQueryIntent,
            session::{SqlProperties, SqlProperty},
        };
        let db = self.db;
        let freeze = FreezeQueryIntent {
            actor: self.issuer.clone(),
            query_operation_id: query.as_bytes().to_vec(),
            origin,
            raw_request_fingerprint: Sha256::digest(query.as_bytes()).into(),
            effective_properties: if matches!(origin, QueryOrigin::Session { .. }) {
                SqlProperties(vec![SqlProperty::Catalog("lake".into())])
            } else {
                SqlProperties(vec![])
            },
        };
        let operation = freeze.shared_operation_id().unwrap();
        receipt(
            Box::pin(source_fixture_command(
                db,
                sm,
                f,
                self.route,
                self.issuer.issuer_certificate_sha256,
                SourceIntent::FreezeQuery(freeze),
                operation,
                5,
            ))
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
            panic!("expected DDL owner: {acquire:?}")
        };
        let ExecutionOwnerOutcome::Anchor { anchor, .. } = owner.outcome else {
            panic!("missing DDL anchor")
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
        (owner, admission, acceptance_sha256)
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
            idempotency_key_sha256: match admission.origin {
                QueryOrigin::ScheduledRun(run) => run.key(&admission.owner.tenant),
                _ => Sha256::digest(query.as_bytes()).into(),
            },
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
