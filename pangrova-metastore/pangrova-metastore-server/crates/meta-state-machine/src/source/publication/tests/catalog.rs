use super::*;

#[test]
fn original_active_catalog_reserve_start_ack_verify_save_no_unknown_retry() {
    use meta_protocol::{
        object::ImmutableObjectTarget,
        source::catalog::{CatalogConfigActor, CatalogConfigTransfer, CatalogDraft, CatalogState},
        source::input::FrameTransferPhase,
    };
    let mut sec = OriginalSecurity::new();
    let g = &mut sec.writer_grants.grants[0];
    g.privilege = "CREATE_CATALOG".into();
    g.object_type = "CATALOG".into();
    g.schema = None;
    g.table = None;
    let roles = [&sec.writer_grants];
    let policy = CatalogConfigProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [0x44; 32],
        key_prefix: "private/catalog-config".into(),
    };
    let mut projection = OriginalSource::new().catalog.projection();
    projection.revision = 1;
    projection.state = CatalogState::Active;
    let name: Hash = Sha256::digest(projection.name.as_bytes()).into();
    let inc: Hash = Sha256::digest(projection.incarnation.as_bytes()).into();
    let target = ImmutableObjectTarget {
        provider: policy.provider,
        scope_sha256: policy.scope_sha256,
        object_key: format!(
            "{}/{}/{}/1/{}.json",
            policy.key_prefix,
            hex(&name),
            hex(&inc),
            hex(&[21; 32])
        ),
        size_bytes: 42,
        content_sha256: [21; 32],
    };
    let draft = CatalogDraft {
        projection,
        target,
        configuration_fingerprint_sha256: [44; 32],
    };
    policy.require_draft(&draft).unwrap();
    let owner = ddl_owner("create-catalog");
    let anchor = ddl_anchor(&owner);
    let execution = execution_route();
    let mut i = CatalogMutationIntent {
        query_operation_id: b"create-catalog".to_vec(),
        owner: owner.clone(),
        tenant: "tenant".into(),
        actor_principal: "writer".into(),
        subject_attestation_sha256: [1; 32],
        expected_previous_sha256: None,
        action: CatalogMutation::Reserve(draft.clone()),
    };
    let mut sub = subject();
    sub.query_operation_id = i.query_operation_id.clone();
    sub.principal = "writer".into();
    sub.statement_sha256 = i.statement_sha256(&sub.query_operation_id).unwrap();
    i.subject_attestation_sha256 = sub.commitment().unwrap();
    let enrolled = issuer_enrollment();
    let root = issuer_root_route();
    let route = route();
    let actor = CatalogConfigActor {
        certificate_sha256: [25; 32],
        enrollment_revision: 3,
    };
    let print_wire = |label: &str, i: &CatalogMutationIntent| {
        let v = SourceIntent::Catalog(i.clone());
        let body = v.encode_body().unwrap();
        let op = i.operation_id().unwrap();
        let cmd = command(v, &op);
        println!(
            "CATALOG_DDL_{}_BODY={}\nCATALOG_DDL_{}_OPERATION={}\nCATALOG_DDL_{}_DIGEST={}",
            label,
            body.iter().map(|v| format!("{v:02x}")).collect::<String>(),
            label,
            op.iter().map(|v| format!("{v:02x}")).collect::<String>(),
            label,
            hex(&cmd.intent_sha256)
        );
    };
    let plan = |i: &CatalogMutationIntent,
                transfer: Option<&CatalogConfigTransfer>,
                provider_actor: Option<&CatalogConfigActor>,
                old: Option<&SourceAuthorityReceipt>| {
        let revoked = matches!(i.action, CatalogMutation::Ack { .. });
        let c = CurrentCatalogProof {
            private_first: None,
            route: &route,
            observed_at: at(10),
            ddl_owner: (!revoked).then_some(CurrentDdlOwner {
                identity: &owner,
                anchor: &anchor,
                execution_route: &execution,
            }),
            acl: (!revoked).then(|| sec.writer_acl(&roles)),
            subject: &sub,
            issuer: (!revoked).then(|| issuer(&route, &sub, &enrolled, &root)),
            current: None,
            transfer,
            candidate_revision_absent: true,
            provider_policy: &policy,
            provider_acceptance_sha256: [26; 32],
            provider_actor,
        };
        let op = i.operation_id().unwrap();
        let cmd = command(SourceIntent::Catalog(i.clone()), &op);
        plan_catalog(
            &cmd,
            &c,
            old,
            meta_protocol::storage::PersistedLogId {
                term: 1,
                node_id: 1,
                index: 9 + u64::from(i.action.number()),
            },
            1,
        )
    };
    let canonical = SourceIntent::Catalog(i.clone());
    let body = canonical.encode_body().unwrap();
    assert_eq!(SourceIntent::decode_body(27, &body).unwrap(), canonical);
    let mut trailing = body.clone();
    trailing.push(0);
    assert!(SourceIntent::decode_body(27, &trailing).is_err());
    assert!(SourceIntent::decode_body(23, &body).is_err());
    let op = i.operation_id().unwrap();
    let command = command(canonical.clone(), &op);
    let mut altered = command.clone();
    altered.transport_actor.enrollment_sha256[0] ^= 1;
    assert_eq!(altered.digest().unwrap(), command.intent_sha256);
    altered.transport_actor.certificate_sha256[0] ^= 1;
    assert!(altered.validate().is_err());
    let mut foreign = i.clone();
    foreign.owner.execution_id = "another-query".into();
    assert!(SourceIntent::Catalog(foreign).encode_body().is_err());
    assert!(CurrentDdlOwner {
        identity: &owner,
        anchor: &anchor,
        execution_route: &execution
    }
    .require(&owner, &route, at(200))
    .is_err());
    println!(
        "CATALOG_DDL_RESERVE_BODY={}\nCATALOG_DDL_RESERVE_OPERATION={}\nCATALOG_DDL_RESERVE_DIGEST={}\nCATALOG_DDL_STATEMENT={}\nCATALOG_DDL_SUBJECT={}",
        body.iter().map(|v| format!("{v:02x}")).collect::<String>(),
        op.iter().map(|v| format!("{v:02x}")).collect::<String>(),
        hex(&command.intent_sha256),
        hex(&sub.statement_sha256),
        hex(&i.subject_attestation_sha256)
    );
    let (cells, delete, entered, _) = plan(&i, None, None, None).unwrap();
    assert!(!delete && !entered);
    let CatalogCell::ConfigTransfer(reserved) = &cells[0] else {
        panic!()
    };
    let target_bytes = reserved.canonical_target_bytes().unwrap();

    assert_eq!(
        meta_protocol::object::ImmutableObjectTarget::decode(&target_bytes, 4 * 1024 * 1024)
            .unwrap(),
        draft.target
    );
    let mut trailing = target_bytes;
    trailing.push(0);
    assert!(
        meta_protocol::object::ImmutableObjectTarget::decode(&trailing, 4 * 1024 * 1024).is_err()
    );
    assert_eq!(reserved.canonical_acknowledged_ref_bytes().unwrap(), None);
    use meta_protocol::source::catalog::CatalogConfigReadPurpose::*;
    let policy_sha = policy.commitment().unwrap();
    assert!(reserved
        .require_read_purpose(&i, policy_sha, [26; 32], LiveOriginalDdl)
        .is_ok());
    assert!(reserved
        .require_read_purpose(&i, policy_sha, [26; 32], OriginalStartedCustody)
        .is_err());
    i.action = CatalogMutation::Start {
        draft: draft.clone(),
        actor: actor.clone(),
    };
    print_wire("START", &i);
    let (cells, _, entered, start_receipt) = plan(&i, Some(reserved), Some(&actor), None).unwrap();
    assert!(entered);
    let CatalogCell::ConfigTransfer(started) = &cells[0] else {
        panic!()
    };
    assert_eq!(started.reserved_at, reserved.reserved_at);
    assert!(reserved.reserved_at.index < started.cuts.start_cut().unwrap().index);
    let mut forged = started.clone();
    forged.reserved_at = started.cuts.start_cut().unwrap();
    assert!(CatalogCell::ConfigTransfer(forged).encode(11).is_err());
    let mut future_leader = started.clone();
    future_leader.reserved_at.term += 1;
    assert!(CatalogCell::ConfigTransfer(future_leader)
        .encode(11)
        .is_err());
    assert!(reserved
        .require_read_purpose(&i, policy_sha, [26; 32], LiveOriginalDdl)
        .is_ok());
    assert!(reserved
        .require_read_purpose(&i, policy_sha, [26; 32], OriginalStartedCustody)
        .is_err());
    assert!(started
        .require_read_purpose(&i, policy_sha, [26; 32], OriginalStartedCustody)
        .is_ok());
    assert!(started
        .require_read_purpose(&i, policy_sha, [26; 32], LiveOriginalDdl)
        .is_ok());
    assert!(started
        .require_read_purpose(&i, policy_sha, [27; 32], OriginalStartedCustody)
        .is_err());
    let mut foreign_read = i.clone();
    foreign_read.action = CatalogMutation::Start {
        draft: draft.clone(),
        actor: CatalogConfigActor {
            certificate_sha256: [99; 32],
            enrollment_revision: 3,
        },
    };
    assert!(started
        .require_read_purpose(&foreign_read, policy_sha, [26; 32], OriginalStartedCustody)
        .is_err());
    let mut other = i.clone();
    other.owner.fence += 1;
    assert!(started
        .require_read_purpose(&other, policy_sha, [26; 32], OriginalStartedCustody)
        .is_err());
    let mut coordinator_read = i.clone();
    coordinator_read.action = CatalogMutation::Reserve(draft.clone());
    assert!(started
        .require_read_purpose(&foreign_read, policy_sha, [26; 32], LiveOriginalDdl)
        .is_err());
    assert!(started
        .require_read_purpose(&coordinator_read, policy_sha, [26; 32], LiveOriginalDdl)
        .is_ok());
    assert!(started
        .require_read_purpose(
            &coordinator_read,
            policy_sha,
            [26; 32],
            OriginalStartedCustody
        )
        .is_err());
    let FrameTransferPhase::Started {
        start_sha256: start,
    } = started.phase
    else {
        panic!()
    };
    println!("CATALOG_DDL_ORIGINAL_START_SHA={}", hex(&start));
    assert!(plan(&i, Some(started), Some(&actor), None).is_err());
    let (cells, _, entered, old) =
        plan(&i, Some(started), Some(&actor), Some(&start_receipt)).unwrap();
    assert!(cells.is_empty() && !entered && old == start_receipt);
    i.action = CatalogMutation::Save(draft.clone());
    assert!(plan(&i, Some(started), None, None).is_err());
    let exact = ImmutableObjectRef {
        provider: draft.target.provider,
        scope_sha256: draft.target.scope_sha256,
        object_key: draft.target.object_key.clone(),
        version_id: "exact-provider-version".into(),
        size_bytes: draft.target.size_bytes,
        content_sha256: draft.target.content_sha256,
    };
    let mut wrong = exact.clone();
    wrong.content_sha256 = [77; 32];
    i.action = CatalogMutation::Ack {
        draft: draft.clone(),
        actor: actor.clone(),
        start,
        revision: wrong,
    };
    assert!(plan(&i, Some(started), Some(&actor), None).is_err());
    let foreign = CatalogConfigActor {
        certificate_sha256: [77; 32],
        enrollment_revision: 3,
    };
    i.action = CatalogMutation::Ack {
        draft: draft.clone(),
        actor: foreign.clone(),
        start,
        revision: exact.clone(),
    };
    assert!(plan(&i, Some(started), Some(&foreign), None).is_err());
    i.action = CatalogMutation::Ack {
        draft: draft.clone(),
        actor: actor.clone(),
        start: [78; 32],
        revision: exact.clone(),
    };
    assert!(plan(&i, Some(started), Some(&actor), None).is_err());
    i.action = CatalogMutation::Ack {
        draft: draft.clone(),
        actor: actor.clone(),
        start,
        revision: exact.clone(),
    };
    print_wire("ACK", &i);
    let (cells, _, entered, _) = plan(&i, Some(started), Some(&actor), None).unwrap();
    assert!(!entered);
    let CatalogCell::ConfigTransfer(acked) = &cells[0] else {
        panic!()
    };
    let ref_bytes = acked.canonical_acknowledged_ref_bytes().unwrap().unwrap();

    assert_eq!(
        ImmutableObjectRef::decode(&ref_bytes, 4 * 1024 * 1024).unwrap(),
        exact
    );
    let mut trailing = ref_bytes;
    trailing.push(0);
    assert!(meta_protocol::object::ImmutableObjectRef::decode(&trailing, 4 * 1024 * 1024).is_err());
    assert!(acked
        .require_read_purpose(&i, policy_sha, [26; 32], OriginalStartedCustody)
        .is_err()); // mutation ACK is not read intent
    let mut read = i.clone();
    read.action = CatalogMutation::Start {
        draft: draft.clone(),
        actor: actor.clone(),
    };
    assert!(acked
        .require_read_purpose(&read, policy_sha, [26; 32], OriginalStartedCustody)
        .is_ok());
    assert!(acked
        .require_read_purpose(&foreign_read, policy_sha, [26; 32], LiveOriginalDdl)
        .is_ok());
    assert!(acked
        .require_read_purpose(&foreign_read, policy_sha, [26; 32], OriginalStartedCustody)
        .is_err());
    let mut wrong_version = exact.clone();
    wrong_version.version_id = "different-provider-version".into();
    i.action = CatalogMutation::Verify {
        draft: draft.clone(),
        actor: actor.clone(),
        start,
        revision: wrong_version,
        observed_projection: draft.projection.clone(),
        observed_fingerprint: draft.configuration_fingerprint_sha256,
    };
    assert!(plan(&i, Some(acked), Some(&actor), None).is_err());
    let mut moved = draft.projection.clone();
    moved.state = CatalogState::Suspended;
    i.action = CatalogMutation::Verify {
        draft: draft.clone(),
        actor: actor.clone(),
        start,
        revision: exact.clone(),
        observed_projection: moved,
        observed_fingerprint: draft.configuration_fingerprint_sha256,
    };
    assert!(plan(&i, Some(acked), Some(&actor), None).is_err());
    i.action = CatalogMutation::Verify {
        draft: draft.clone(),
        actor: actor.clone(),
        start,
        revision: exact,
        observed_projection: draft.projection.clone(),
        observed_fingerprint: draft.configuration_fingerprint_sha256,
    };
    print_wire("VERIFY", &i);
    let (cells, _, entered, _) = plan(&i, Some(acked), Some(&actor), None).unwrap();
    assert!(!entered);
    let CatalogCell::ConfigTransfer(verified) = &cells[0] else {
        panic!()
    };
    assert!(verified
        .require_read_purpose(&read, policy_sha, [26; 32], OriginalStartedCustody)
        .is_ok());
    assert!(verified
        .require_read_purpose(&foreign_read, policy_sha, [26; 32], LiveOriginalDdl)
        .is_ok());
    i.action = CatalogMutation::Save(draft.clone());
    print_wire("SAVE", &i);
    let (cells, delete, entered, saved) = plan(&i, Some(verified), None, None).unwrap();
    assert!(delete && !entered);
    let CatalogCell::Current(published) = &cells[0] else {
        panic!()
    };
    assert_eq!(published, &verified.descriptor().unwrap());
    let retained = published.clone();
    let (cells, delete, entered, replay) = plan(&i, None, None, Some(&saved)).unwrap();
    assert!(cells.is_empty() && !delete && !entered && replay == saved);

    let mut drop = i.clone();
    drop.action = CatalogMutation::Drop {
        name: retained.name.clone(),
        incarnation: retained.incarnation.clone(),
        revision: retained.revision,
    };
    drop.expected_previous_sha256 = Some([17; 32]);
    assert_eq!(
        hex(&drop.statement_sha256(&drop.query_operation_id).unwrap()),
        "9065e21040be9fa606ec4dd09b823c26102b54ff68d4de945abfba1062d02848"
    );
    let operation = drop.operation_id().unwrap();
    assert_eq!(
        operation
            .iter()
            .map(|v| format!("{v:02x}"))
            .collect::<String>(),
        "a78e69b05ff91dc4212cac29097dcc00e3c3e33f9b33757f3924d85cd03a2924"
    );
    drop.expected_previous_sha256 = Some(retained.commitment().unwrap());
    let mut removal = sub.clone();
    removal.statement_sha256 = drop.statement_sha256(&drop.query_operation_id).unwrap();
    drop.subject_attestation_sha256 = removal.commitment().unwrap();
    let original = SourceIntent::Catalog(drop.clone());
    assert_eq!(
        SourceIntent::decode_body(27, &original.encode_body().unwrap()).unwrap(),
        original
    );
    let cmd = super::command(original.clone(), &operation);
    let mut admin = OriginalSecurity::new();
    let grant = &mut admin.writer_grants.grants[0];
    grant.privilege = "DROP_CATALOG".into();
    grant.object_type = "CATALOG".into();
    grant.schema = None;
    grant.table = None;
    let dropping = [&admin.writer_grants];
    let mut other = retained.clone();
    other.incarnation = "replacement".into();
    let mut proof = CurrentCatalogProof {
            private_first: None,
        route: &route,
        observed_at: at(10),
        ddl_owner: Some(CurrentDdlOwner {
            identity: &owner,
            anchor: &anchor,
            execution_route: &execution,
        }),
        acl: Some(admin.writer_acl(&dropping)),
        subject: &removal,
        issuer: Some(issuer(&route, &removal, &enrolled, &root)),
        current: Some(&retained),
        transfer: None,
        candidate_revision_absent: false,
        provider_policy: &policy,
        provider_acceptance_sha256: [26; 32],
        provider_actor: None,
    };
    let applied = meta_protocol::storage::PersistedLogId {
        term: 1,
        node_id: 1,
        index: 15,
    };
    let (changes, delete, entered, removed) = plan_catalog(&cmd, &proof, None, applied, 1).unwrap();
    assert!(changes.is_empty() && !delete && !entered);
    original.require_outcome(&removed.outcome).unwrap();
    assert!(original.require_outcome(&saved.outcome).is_err());
    proof.current = Some(&other);
    assert!(plan_catalog(&cmd, &proof, None, applied, 1).is_err());
    let (changes, _, _, replay) = plan_catalog(&cmd, &proof, Some(&removed), applied, 1).unwrap();
    assert!(changes.is_empty() && replay == removed);
    proof.current = Some(&retained);
    proof.transfer = Some(verified);
    assert!(plan_catalog(&cmd, &proof, None, applied, 1).is_err());
    proof.transfer = None;
    proof.acl = Some(sec.writer_acl(&roles));
    assert!(plan_catalog(&cmd, &proof, Some(&removed), applied, 1).is_err());
}
