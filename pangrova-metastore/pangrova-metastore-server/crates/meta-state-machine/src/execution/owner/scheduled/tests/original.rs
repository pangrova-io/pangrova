//! Construct original typed CDC journal records through the production transfer API.
use super::*;
use meta_common::{digest::sha256, hex::encode_lower};
use meta_protocol::{
    coordinator::COORDINATOR_REGISTRY_SCOPE,
    journal::{
        acceptance::{
            JournalProviderActor, JournalTransfer, QueryJournalDraft, QueryJournalTerminalDraft,
            QueryWriteDraft, TerminalQueryState,
        },
        command::{JournalEventSelector, QueryJournalIntent},
        provider::QueryJournalProviderPolicy,
    },
    managed::iceberg::{
        IcebergWritePermit, ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent,
        ManagedIcebergCatalogOutcome,
    },
    object::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider},
    root::directory::ROOT_DIRECTORY_SCOPE,
    source::{
        publication::{
            CurrentDdlOwner, DdlExecutionOwner, SourceAuthorityCommand, SourceIntent, SourceOutcome,
        },
        query::{QueryOrigin, ScheduledCdc},
        session::{SqlOwner, SqlProperties},
        stream::commit::Commit,
        transport::SourceTransportActor,
    },
};

// A single decoded record with no source timestamp. Its offset is committed even though the
// event-time frontier is blocked. The transcript, rather than the checkpoint name, is hashed.
fn source_commit() -> Commit {
    fn text(out: &mut Vec<u8>, s: &str) {
        out.extend((s.len() as u32).to_be_bytes());
        out.extend(s.as_bytes());
    }
    let mut bytes = b"PANGROVA-CDC-WRITE-V9\0".to_vec();
    bytes.extend([4; 32]);
    bytes.extend(4u64.to_be_bytes());
    bytes.extend(9i64.to_be_bytes());
    text(&mut bytes, "orders");
    text(&mut bytes, "stream:01234567-89ab-cdef-0123-456789abcdef");
    bytes.extend(1u32.to_be_bytes());
    text(&mut bytes, "topic");
    bytes.extend(0u32.to_be_bytes());
    bytes.extend(0u64.to_be_bytes());
    bytes.extend(1u64.to_be_bytes());
    text(&mut bytes, "kafka");
    text(&mut bytes, "cluster/topic");
    bytes.push(1);
    text(&mut bytes, "debezium");
    for n in [1u64, 0, 1, 1] {
        bytes.extend(n.to_be_bytes());
    }
    bytes.extend([0, 0]);
    Commit {
        stream_epoch: 4,
        maintenance_term: 9,
        transcript: bytes,
    }
}

fn route(scope: &[u8]) -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: scope.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    }
}

fn publication(
    owner: &DdlExecutionOwner,
    commit: Commit,
) -> (SourceAuthorityCommand, SourceAuthorityReceipt) {
    let permit = IcebergWritePermit {
        owner: owner.clone(),
        acceptance_sha256: [9; 32],
        authorization_revision: 2,
        commit_fingerprint: sha256(&commit.transcript),
        rule_revision: 0,
        stream: Some(commit),
        generated: None,
        proof: None,
        native_preparation_sha256: None,
    };
    let intent = ManagedIcebergCatalogIntent {
        coordinator_certificate_sha256: owner.coordinator_certificate_sha256,
        tenant: "tenant".into(),
        principal: "writer".into(),
        catalog: "lake".into(),
        catalog_incarnation: "generation".into(),
        catalog_revision: 9,
        action: ManagedIcebergCatalogAction::CommitTable {
            namespace: "db".into(),
            table: "events".into(),
            table_uuid: [45; 16],
            expected_head_revision: 4,
            expected_metadata_location: "s3://bucket/old".into(),
            next_metadata_location: "s3://bucket/new".into(),
            format_version: 2,
            permit: Some(Box::new(permit)),
        },
    };
    let mut cmd = SourceAuthorityCommand {
        transport_actor: SourceTransportActor {
            certificate_sha256: owner.coordinator_certificate_sha256,
            enrollment_revision: owner.coordinator_enrollment_revision,
            enrollment_sha256: [12; 32],
            permanent_process_sha256: [13; 32],
            root_route: route(ROOT_DIRECTORY_SCOPE),
            registry_route: route(COORDINATOR_REGISTRY_SCOPE),
        },
        route: route(SECURITY_SOURCE_PUBLICATION_SCOPE),
        operation_id: vec![15; 32],
        absolute_deadline: at(40),
        intent: SourceIntent::ManagedIcebergCatalog(intent),
        intent_sha256: [0; 32],
        observed_at: at(30),
        activation_version: 1,
        archive_evidence: None,
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    cmd.validate().unwrap();
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        absolute_deadline: cmd.absolute_deadline,
        applied_revision: 42,
        outcome: SourceOutcome::ManagedIcebergCatalog(ManagedIcebergCatalogOutcome {
            action: 5,
            catalog: "lake".into(),
            namespace: "db".into(),
            table: "events".into(),
            table_uuid: [45; 16],
            namespace_revision: 3,
            head_revision: 5,
            metadata_location: "s3://bucket/new".into(),
        }),
    };
    (cmd, receipt)
}

struct Journal<'a> {
    policy: QueryJournalProviderPolicy,
    current: CurrentDdlOwner<'a>,
    admission: &'a OriginalQueryAdmission,
}

impl Journal<'_> {
    fn target(&self, tag: u8) -> ImmutableObjectTarget {
        let query = self.current.identity.execution_id.as_bytes();
        ImmutableObjectTarget {
            provider: self.policy.provider,
            scope_sha256: self.policy.scope_sha256,
            object_key: format!(
                "journal/{}/{}/{}.json",
                encode_lower(&sha256(query)),
                encode_lower(&[tag; 16]),
                encode_lower(&[tag; 32])
            ),
            content_sha256: [tag; 32],
            size_bytes: 42,
        }
    }

    // Keep the acknowledged and verified cuts distinct. No test constructs a terminal by hand.
    fn transfer(
        &self,
        reserved: QueryJournalRecord,
        tag: u8,
        terminal: bool,
    ) -> (QueryJournalRecord, QueryJournalRecord, QueryJournalRecord) {
        let step = |offset| log(u64::from(tag) + offset);
        let clock = at(if terminal { 35 } else { 15 });
        let deadline = at(if terminal { 45 } else { 20 });
        let route = self.current.execution_route;
        let admission = (!terminal).then_some(self.admission);
        let actor = JournalProviderActor {
            certificate_sha256: [22; 32],
            enrollment_revision: 3,
        };
        let (event_id, draft_sha256) = reserved.selected_transfer(terminal, MAX).unwrap();
        let op = QueryJournalIntent::Start {
            selector: JournalEventSelector {
                query_id: self.current.identity.execution_id.clone(),
                event_id,
                draft_sha256,
            },
            actor: actor.clone(),
            terminal,
        }
        .operation_id()
        .unwrap();
        let started = reserved
            .start(
                terminal,
                &op,
                actor.clone(),
                &self.policy,
                admission,
                &self.current,
                route,
                clock,
                deadline,
                step(1),
            )
            .unwrap();
        let target = self.target(tag);
        let start =
            JournalTransfer::start_commitment(draft_sha256, &op, &actor, &target, deadline, MAX)
                .unwrap();
        let object = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key,
            version_id: "v1".into(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
        };
        let ack = started
            .acknowledge(terminal, &actor, start, object.clone(), MAX, step(2))
            .unwrap();
        let verified = ack
            .verify(
                terminal,
                start,
                &object,
                draft_sha256,
                &self.policy,
                admission,
                &self.current,
                route,
                clock,
                actor,
                step(3),
            )
            .unwrap();
        let committed = if terminal {
            verified.commit_terminal(&self.policy, &self.current, route, clock, step(4))
        } else {
            verified.commit(
                &self.policy,
                self.admission,
                &self.current,
                route,
                clock,
                step(4),
            )
        }
        .unwrap();
        (ack, verified, committed)
    }
}

pub(super) struct Original {
    pub anchor: AnchorState,
    pub admission: OriginalQueryAdmission,
    pub receipt: SourceAuthorityReceipt,
    pub acknowledged: QueryJournalRecord,
    pub verified: QueryJournalRecord,
    pub committed: QueryJournalRecord,
    pub rejected: QueryJournalRecord,
    pub policy: QueryJournalProviderPolicy,
}

pub(super) fn original() -> Original {
    let commit = source_commit();
    let fingerprint = sha256(&commit.transcript);
    let selection = commit.selection(fingerprint).unwrap();
    let range = &selection.ranges[0];
    let run = ScheduledCdc {
        term: commit.maintenance_term,
        holder_generation: 5,
        holder_token: 8,
        authorization_revision: 2,
        checkpoint: selection.checkpoint,
        stream_epoch: commit.stream_epoch,
        definition: [2; 32],
        topic: sha256(range.topic.as_bytes()),
        partition: range.partition,
        start: range.start,
        end: range.end,
    };
    let subject = SqlOwner {
        tenant: "tenant".into(),
        principal: "writer".into(),
    };
    let id = run.query_id(&subject.tenant);
    let key = run.key(&subject.tenant);
    let origin = QueryOrigin::ScheduledCdc(run);
    let admission = OriginalQueryAdmission {
        query_operation_id: id.as_bytes().to_vec(),
        origin,
        admitted_at: at(10),
        expires_at: at(100),
        raw_request_fingerprint: key,
        scoped_request_fingerprint: origin.scoped_fingerprint(&subject, key),
        effective_properties_sha256: SqlProperties(Vec::new()).commitment().unwrap(),
        owner: subject.clone(),
    };
    let owner = DdlExecutionOwner {
        execution_id: id,
        owner_id: "coordinator".into(),
        owner_incarnation: "first".into(),
        fence: 5,
        coordinator_certificate_sha256: [4; 32],
        coordinator_enrollment_revision: 6,
    };
    let anchor = AnchorState {
        anchor: meta_protocol::command::AnchorReceipt {
            execution_id: owner.execution_id.clone(),
            owner_id: owner.owner_id.clone(),
            owner_incarnation: owner.owner_incarnation.clone(),
            fencing_token: owner.fence,
            acquired_at: at(11),
            expires_at: at(90),
        },
        version: 2,
        recovery_drain_state: 0,
        retired: false,
        shuffle_sealed: false,
        query_tenant: Some(subject.tenant.clone()),
        publication_revision: None,
        quality_parent: None,
        coordinator_work: Some(model::CoordinatorWork {
            token: owner.fence,
            domain_id: "00000000-0000-4000-8000-000000000001".into(),
            incarnation_id: owner.owner_incarnation.clone(),
            exited: false,
        }),
    };
    let route = route(EXECUTION_OWNER_SCOPE);
    let journal = Journal {
        policy: QueryJournalProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [5; 32],
            key_prefix: "journal".into(),
            signer_sha256: [21; 32],
            maximum_event_bytes: MAX,
        },
        current: CurrentDdlOwner {
            identity: &owner,
            anchor: &anchor,
            execution_route: &route,
        },
        admission: &admission,
    };
    let draft = QueryJournalDraft {
        owner: owner.clone(),
        subject,
        idempotency_key_sha256: key,
        request_fingerprint: admission.scoped_request_fingerprint,
        sql_admission_sha256: admission.commitment().unwrap(),
        assignment_statement_sha256: None,
        explicit_key: true,
        retention_ms: 600_000,
        event_id: [2; 16],
        timestamp_ms: 11_000,
        acceptance_sha256: [9; 32],
        target: journal.target(2),
    };
    let pending = QueryJournalRecord::reserve(
        draft,
        &journal.policy,
        &admission,
        &journal.current,
        &route,
        at(15),
        log(2),
    )
    .unwrap();
    let mut record = journal.transfer(pending, 2, false).2;
    let refused = record
        .reserve_terminal(
            QueryJournalTerminalDraft {
                owner: owner.clone(),
                event_id: [50; 16],
                timestamp_ms: 34_000,
                state: TerminalQueryState::Failed,
                target: journal.target(50),
            },
            &journal.policy,
            &journal.current,
            &route,
            at(35),
            log(50),
        )
        .unwrap();
    let rejected = journal.transfer(refused, 50, true).2;
    let (cmd, receipt) = publication(&owner, commit);
    for (tag, source_intent_sha256) in [(10, None), (20, Some(cmd.intent_sha256))] {
        let draft = QueryWriteDraft {
            owner: owner.clone(),
            event_id: [tag; 16],
            acceptance_sha256: [9; 32],
            commit_fingerprint: fingerprint,
            source_intent_sha256,
            target: journal.target(tag),
        };
        let pending = record
            .reserve_write(
                draft,
                &journal.policy,
                &journal.current,
                &route,
                at(15),
                log(tag.into()),
            )
            .unwrap();
        record = journal.transfer(pending, tag, false).2;
    }
    let bound = record
        .bind_write_commit(&cmd, &receipt, log(42), MAX)
        .unwrap();
    let terminal = QueryJournalTerminalDraft {
        owner: owner.clone(),
        event_id: [50; 16],
        timestamp_ms: 34_000,
        state: TerminalQueryState::Finished,
        target: journal.target(50),
    };
    let pending = bound
        .reserve_terminal(
            terminal,
            &journal.policy,
            &journal.current,
            &route,
            at(35),
            log(50),
        )
        .unwrap();
    let (acknowledged, verified, committed) = journal.transfer(pending, 50, true);
    let policy = journal.policy;
    Original {
        anchor,
        admission,
        receipt,
        acknowledged,
        verified,
        committed,
        rejected,
        policy,
    }
}
