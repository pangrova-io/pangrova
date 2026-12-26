use super::*;

#[test]
fn actual_original_session_open_replay_set_close_freeze_and_subject_issuer() {
    use sessions::{
        FreezeQueryIntent, SessionActor, SqlOwner, SqlProperty, SqlSessionIntent,
        SqlSessionMutation,
    };
    let owner = SqlOwner {
        tenant: "tenant".into(),
        principal: "grant-owner".into(),
    };
    let enrolled = issuer_enrollment();
    let root = issuer_root_route();
    let route = route();
    let actor = SessionActor {
        owner: owner.clone(),
        issuer_certificate_sha256: enrolled.certificate_sha256,
        enrollment_revision: 1,
    };
    let mut roster = SqlTenantRoster::empty(&owner.tenant).unwrap();
    let original = SqlSessionIntent {
        actor: actor.clone(),
        mutation: SqlSessionMutation::Open {
            session_id: [1; 16],
            open_key_sha256: [2; 32],
            properties: SqlProperties(vec![SqlProperty::Catalog("lake".into())]),
            lifetime_ms: 1000,
        },
    };
    let emit = |label: &str, c: &SourceAuthorityCommand| {
        println!(
            "ISSUER_{}_BODY={}\nISSUER_{}_OP={}\nISSUER_{}_DIGEST={}",
            label,
            c.intent
                .encode_body()
                .unwrap()
                .iter()
                .map(|v| format!("{v:02x}"))
                .collect::<String>(),
            label,
            c.operation_id
                .iter()
                .map(|v| format!("{v:02x}"))
                .collect::<String>(),
            label,
            hex(&c.intent_sha256)
        );
    };
    let op = original.shared_operation_id().unwrap();
    let open = command(SourceIntent::SqlSession(original.clone()), &op);
    emit("OPEN", &open);
    let verified = || CurrentSessionIssuer {
        root: &root,
        route: &route,
        enrollment: &enrolled,
        enrollment_revision: 1,
        certificate_sha256: enrolled.certificate_sha256,
        authenticated_owner: &owner,
        effective_at: at(10),
    };
    let current = CurrentSqlMutation {
        issuer: verified(),
        activation_version: 1,
        head: None,
        selected_revision: None,
        open_index: None,
        tenant_roster: &roster,
        accepted_assignment: None,
    };
    let opened = plan_sql_session(&open, &current, None, 1).unwrap();
    let mut head = None;
    let mut zero = None;
    let mut index = None;
    for cell in opened.session_changes {
        let bytes = cell.encode(1).unwrap();
        assert_eq!(SqlSessionCell::decode(&bytes).unwrap().1, cell);
        match cell {
            SqlSessionCell::Head(h) => head = Some(h),
            SqlSessionCell::Revision(r) => zero = Some(r),
            SqlSessionCell::OpenIndex(x) => index = Some(x),
            SqlSessionCell::TenantRoster(x) => roster = x,
        }
    }
    let mut head = head.unwrap();
    let zero = zero.unwrap();
    let index = index.unwrap();
    assert_eq!(head.expires_at, at(11));
    let mut different = original.clone();
    if let SqlSessionMutation::Open { session_id, .. } = &mut different.mutation {
        *session_id = [9; 16];
    }
    let retry = command(SourceIntent::SqlSession(different), &op);
    assert_eq!(retry.intent_sha256, open.intent_sha256);
    let current = CurrentSqlMutation {
        issuer: verified(),
        activation_version: 1,
        head: Some(&head),
        selected_revision: Some(&zero),
        open_index: Some(&index),
        tenant_roster: &roster,
        accepted_assignment: None,
    };
    assert_eq!(
        plan_sql_session(&retry, &current, Some(&opened.receipt), 2)
            .unwrap()
            .receipt,
        opened.receipt
    );
    let freeze = FreezeQueryIntent {
        actor: actor.clone(),
        query_operation_id: b"revoke".to_vec(),
        session_id: head.session_id,
        expected_revision: 0,
        raw_request_fingerprint: [8; 32],
        effective_properties: SqlProperties(vec![SqlProperty::Catalog("lake".into())]),
    };
    let freeze_cmd = command(
        SourceIntent::FreezeQuery(freeze.clone()),
        &freeze.shared_operation_id().unwrap(),
    );
    emit("FREEZE", &freeze_cmd);
    let freeze_current = CurrentQueryFreeze {
        issuer: verified(),
        activation_version: 1,
        head: &head,
        selected_revision: &zero,
        existing_admission: None,
    };
    let (admission, freeze_receipt) =
        plan_freeze_query(&freeze_cmd, &freeze_current, None, 2).unwrap();
    let admission = admission.unwrap();
    assert_eq!(
        OriginalQueryAdmission::decode(&admission.encode(2).unwrap())
            .unwrap()
            .1,
        admission
    );
    assert_eq!(
        freeze_receipt.outcome,
        SourceOutcome::QueryFrozen {
            admission_sha256: admission.commitment().unwrap(),
            admitted_at: at(10),
            expires_at: at(11)
        }
    );
    assert!(admission.require_live_intent(&freeze, at(10)).is_ok());
    assert!(admission.require_live_intent(&freeze, at(11)).is_err());
    let mut foreign = freeze.clone();
    foreign.actor.owner.principal = "foreign".into();
    assert!(admission.require_live_intent(&foreign, at(10)).is_err());
    let mut wrong = freeze.clone();
    wrong.raw_request_fingerprint = [99; 32];
    assert!(admission.require_live_intent(&wrong, at(10)).is_err());
    println!(
        "ISSUER_ADMISSION_SHA={}\nISSUER_PROPERTIES_SHA={}",
        hex(&admission.commitment().unwrap()),
        hex(&admission.effective_properties_sha256)
    );
    let set_owner = ddl_owner("set");
    let set_anchor = ddl_anchor(&set_owner);
    let set_route = execution_route();
    let set_freeze = FreezeQueryIntent {
        query_operation_id: b"set".to_vec(),
        raw_request_fingerprint: [9; 32],
        ..freeze.clone()
    };
    let set_freeze_cmd = command(
        SourceIntent::FreezeQuery(set_freeze.clone()),
        &set_freeze.shared_operation_id().unwrap(),
    );
    let (set_admission, _) = plan_freeze_query(&set_freeze_cmd, &freeze_current, None, 2).unwrap();
    let set_admission = set_admission.unwrap();
    let property = SqlProperty::Schema("raw".into());
    use meta_protocol::journal::acceptance::{
        session_assignment_statement_sha256, AcceptedQueryEvent, CurrentAcceptedSessionAssignment,
        QueryJournalAcceptance, QueryJournalIdempotency,
    };
    let accepted = QueryJournalAcceptance {
        original_owner: set_owner.clone(),
        subject: owner.clone(),
        idempotency_key_sha256: [31; 32],
        request_fingerprint: set_admission.scoped_request_fingerprint,
        sql_admission_sha256: set_admission.commitment().unwrap(),
        assignment_statement_sha256: Some(
            session_assignment_statement_sha256(&set_admission, &property).unwrap(),
        ),
        explicit_key: true,
        retention_ms: 600_000,
        accepted: AcceptedQueryEvent {
            event_id: [32; 16],
            timestamp_ms: 10_000,
            frame: meta_protocol::object::ImmutableObjectRef {
                provider: meta_protocol::object::ObjectProvider::S3,
                scope_sha256: [33; 32],
                object_key: "journal/set/queued".into(),
                version_id: "version".into(),
                size_bytes: 42,
                content_sha256: [34; 32],
            },
            acceptance_sha256: [35; 32],
        },
        terminal: None,
    };
    let accepted_index = QueryJournalIdempotency::for_acceptance(&accepted, 1024).unwrap();
    let accepted_assignment = CurrentAcceptedSessionAssignment {
        accepted: &accepted,
        index: &accepted_index,
        admission: &set_admission,
        current_owner: CurrentDdlOwner {
            identity: &set_owner,
            anchor: &set_anchor,
            execution_route: &set_route,
        },
        max_event_bytes: 1024,
    };
    let set = SqlSessionIntent {
        actor: actor.clone(),
        mutation: SqlSessionMutation::Set {
            session_id: head.session_id,
            expected_revision: 0,
            assignment_operation_id: b"set".to_vec(),
            execution_owner: set_owner.clone(),
            property,
        },
    };
    let set = command(
        SourceIntent::SqlSession(set.clone()),
        &set.shared_operation_id().unwrap(),
    );
    emit("SET", &set);
    let current = CurrentSqlMutation {
        issuer: verified(),
        activation_version: 1,
        head: Some(&head),
        selected_revision: Some(&zero),
        open_index: None,
        tenant_roster: &roster,
        accepted_assignment: None,
    };
    assert!(plan_sql_session(&set, &current, None, 3).is_err()); // frozen query/issuer alone never owns a SET.
    let current = CurrentSqlMutation {
        accepted_assignment: Some(&accepted_assignment),
        ..current
    };
    let changes = plan_sql_session(&set, &current, None, 3).unwrap();
    let mut next_revision = None;
    for cell in changes.session_changes {
        match cell {
            SqlSessionCell::Head(h) => head = h,
            SqlSessionCell::Revision(r) => next_revision = Some(r),
            _ => panic!(),
        }
    }
    let next = next_revision.unwrap();
    assert_eq!(head.current_revision, 1);
    let close = SqlSessionIntent {
        actor,
        mutation: SqlSessionMutation::Close {
            session_id: head.session_id,
        },
    };
    let close = command(
        SourceIntent::SqlSession(close.clone()),
        &close.shared_operation_id().unwrap(),
    );
    emit("CLOSE", &close);
    let current = CurrentSqlMutation {
        issuer: verified(),
        activation_version: 1,
        head: Some(&head),
        selected_revision: Some(&next),
        open_index: None,
        tenant_roster: &roster,
        accepted_assignment: None,
    };
    for cell in plan_sql_session(&close, &current, None, 4)
        .unwrap()
        .session_changes
    {
        match cell {
            SqlSessionCell::Head(h) => head = h,
            SqlSessionCell::TenantRoster(r) => roster = r,
            _ => panic!(),
        }
    }
    assert!(roster.active.is_empty());
    assert!(head.closed_at.is_some());
    let replay = CurrentQueryFreeze {
        issuer: verified(),
        activation_version: 1,
        head: &head,
        selected_revision: &zero,
        existing_admission: Some(&admission),
    };
    assert_eq!(
        plan_freeze_query(&freeze_cmd, &replay, Some(&freeze_receipt), 5).unwrap(),
        (None, freeze_receipt.clone())
    );
    let restored = SourceAuthorityReceipt::decode(
        &freeze_receipt.encode(MAX_SOURCE_CELL_BYTES).unwrap(),
        MAX_SOURCE_CELL_BYTES,
    )
    .unwrap();
    assert_eq!(restored, freeze_receipt);
    let mut changed = restored.clone();
    changed.outcome = SourceOutcome::QueryFrozen {
        admission_sha256: admission.commitment().unwrap(),
        admitted_at: at(9),
        expires_at: at(11),
    };
    assert!(plan_freeze_query(&freeze_cmd, &replay, Some(&changed), 5).is_err());
    let new = CurrentQueryFreeze {
        issuer: verified(),
        activation_version: 1,
        head: &head,
        selected_revision: &zero,
        existing_admission: None,
    };
    assert!(plan_freeze_query(&freeze_cmd, &new, None, 5).is_err());
    let mut subject = subject();
    subject.session_id = admission.session_id;
    subject.session_revision = admission.session_revision;
    subject.admitted_at = admission.admitted_at;
    subject.expires_at = admission.expires_at;
    subject.original_query_admission_sha256 = admission.commitment().unwrap();
    let current = CurrentSubjectIssuer {
        route: &route,
        root_route: &root,
        enrollment: &enrolled,
        enrollment_revision: 1,
        original_admission: admission.evidence().unwrap(),
        current_at: at(10),
    };
    let authorize = |prior| {
        crate::source::SourceAuthorization { expires_at: prior }
            .with_subject(&current, &subject)
            .unwrap()
            .expires_at
    };
    assert_eq!(authorize(None), Some(subject.expires_at));
    assert_eq!(authorize(Some(at(11))), Some(at(11)));
    let expired = CurrentSubjectIssuer {
        current_at: subject.expires_at,
        original_admission: admission.evidence().unwrap(),
        ..current
    };
    assert!((crate::source::SourceAuthorization { expires_at: None })
        .with_subject(&expired, &subject)
        .is_none());
    let mut issuance = command(
        SourceIntent::AttestSubject(subject.clone()),
        &subject.issuance_operation_id().unwrap(),
    );
    issuance.absolute_deadline = at(11);
    issuance.intent_sha256 = issuance.digest().unwrap();
    emit("SUBJECT", &issuance);
    println!("ISSUER_SUBJECT_SHA={}", hex(&subject.commitment().unwrap()));
    let (attested, receipt) = plan_attest(&issuance, &current, None, None, 5, 1).unwrap();
    let attested = attested.unwrap();
    assert_eq!(
        SourceSubjectAttestation::decode(&attested.encode(5).unwrap())
            .unwrap()
            .1,
        attested
    );
    assert_eq!(
        plan_attest(&issuance, &current, Some(&attested), Some(&receipt), 6, 1).unwrap(),
        (None, receipt)
    );
    let mut wrong = enrolled.clone();
    wrong.role = meta_protocol::root::directory::RootActorRole::Coordinator;
    let wrong = CurrentSubjectIssuer {
        enrollment: &wrong,
        original_admission: admission.evidence().unwrap(),
        ..current
    };
    assert!(plan_attest(&issuance, &wrong, None, None, 6, 1).is_err());
}
