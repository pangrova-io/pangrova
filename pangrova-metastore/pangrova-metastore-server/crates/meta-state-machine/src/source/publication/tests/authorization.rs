use super::*;

#[test]
fn no_matching_insert_preserves_acl_row_revisions_and_records_exact_outcome() {
    let mut security = OriginalSecurity::new();
    // A real, non-empty role, but with a different privilege on the same table.
    security.writer_grants.grants[0].privilege = "SELECT".into();
    let target_before = security.writer_grants.clone();
    let cmd = revoke_command();
    let owner = [&security.admin_grants];
    let subject = subject();
    let enrolled = issuer_enrollment();
    let root = issuer_root_route();
    let ddl = ddl_owner("revoke");
    let anchor = ddl_anchor(&ddl);
    let execution = execution_route();
    let actual = CurrentSourceRevoke {
        ddl_owner: CurrentDdlOwner {
            identity: &ddl,
            anchor: &anchor,
            execution_route: &execution,
        },
        route: &cmd.route,
        effective_at: at(10),
        activation_version: 1,
        subject: &subject,
        current_issuer: issuer(&cmd.route, &subject, &enrolled, &root),
        authorization_revision: 7,
        acl: security.admin_acl(&owner),
        target_role: &security.writer_grants,
        selected_children: &[],
        selected_parent_children: &[],
    };
    let plan = plan_revoke(&cmd, &actual, None, 13).unwrap();
    assert!(
        plan.acl_changes.is_empty(),
        "a count-zero revoke must not rewrite role or authorization rows"
    );
    assert!(plan.removed_grant_child_cells.is_empty());
    assert_eq!(actual.target_role, &target_before);
    assert_eq!(plan.receipt.operation_id, cmd.operation_id);
    assert_eq!(plan.receipt.intent_sha256, cmd.intent_sha256);
    assert_eq!(plan.receipt.applied_revision, 13);
    assert_eq!(plan.receipt.absolute_deadline, cmd.absolute_deadline);
    assert_eq!(
        plan.receipt.outcome,
        SourceOutcome::RevokedInsert {
            removed_count: 0,
            authorization_revision: 7,
            recorded_at: at(10)
        }
    );
    let replay = plan_revoke(&cmd, &actual, Some(&plan.receipt), 14).unwrap();
    assert_eq!(replay.receipt, plan.receipt);
    assert!(replay.acl_changes.is_empty() && replay.removed_grant_child_cells.is_empty());
    assert!(plan_revoke(&cmd, &actual, None, 0).is_err());
    let unrelated = [security.owner_children.clone()];
    assert!(plan_revoke(
        &cmd,
        &CurrentSourceRevoke {
            selected_parent_children: &unrelated,
            ..actual
        },
        None,
        13
    )
    .is_err());
}

#[test]
fn revoke_before_publish_denies_actual_nonadmin_and_leaves_original_source_unchanged() {
    let mut security = OriginalSecurity::new();
    let original = OriginalSource::new();
    let cmd = command(SourceIntent::Accept(original.intent()), b"publish");
    let receipt = security.revoke(&revoke_command());
    assert!(matches!(
        receipt.outcome,
        SourceOutcome::RevokedInsert {
            removed_count: 1,
            authorization_revision: 2,
            ..
        }
    ));
    let roles = [&security.writer_grants];
    assert!(plan_accept(&cmd, &original.current(&cmd, &security, &roles), None, 11).is_err());
    assert_eq!(original.head.version, 0);
    assert_eq!(original.reservation.state, WriteState::Pending);
    assert_eq!(original.journal.state, WriteState::Pending);
    assert!(original.journal.finalization.is_none());
    assert!(!original.journal.source_hold_released);
}
#[test]
fn publication_before_revoke_keeps_exact_prior_result_but_public_replay_denied() {
    let mut security = OriginalSecurity::new();
    let mut original = OriginalSource::new();
    let cmd = command(SourceIntent::Accept(original.intent()), b"publish");
    let roles = [&security.writer_grants];
    let plan = plan_accept(&cmd, &original.current(&cmd, &security, &roles), None, 9).unwrap();
    assert_eq!(plan.source_changes.len(), 5);
    let SourceCell::BlobRetentionLive(live)=&plan.source_changes[4] else{panic!("missing positive custody");};
    assert_eq!(live.accepted_revision,9);
    assert_eq!(live.fingerprint,original.reservation.fingerprint);
    let SourceCell::BlobRetentionOrigin(origin) = &plan.source_changes[3] else {
        panic!("missing acceptance-time Blob retention origin");
    };
    assert_eq!(origin.version, 1);
    assert!(origin.parent_fingerprint.is_none());
    assert_eq!(origin.fingerprint, original.reservation.fingerprint);
    assert_eq!(origin.accepted_at, at(10));
    let receipt = original.commit(plan);
    assert_eq!(original.head.version, 1);
    assert_eq!(
        original.journal.finalization,
        Some(NativeWriteFinalization {
            published_version: 1,
            manifest_sha256: [9; 32]
        })
    );
    let exact = plan_accept(
        &cmd,
        &original.current(&cmd, &security, &roles),
        Some(&receipt),
        10,
    )
    .unwrap();
    assert!(exact.source_changes.is_empty());
    assert_eq!(receipt, exact.receipt);
    security.revoke(&revoke_command());
    let roles = [&security.writer_grants];
    assert!(plan_accept(
        &cmd,
        &original.current(&cmd, &security, &roles),
        Some(&receipt),
        11
    )
    .is_err());
    assert_eq!(original.head.version, 1);
    assert_eq!(original.reservation.state, WriteState::Accepted);
    assert_eq!(original.journal.state, WriteState::Accepted);
    let bytes = receipt.encode(MAX_SOURCE_CELL_BYTES).unwrap();
    assert_eq!(
        SourceAuthorityReceipt::decode(&bytes, MAX_SOURCE_CELL_BYTES).unwrap(),
        receipt
    );
}
#[test]
fn actual_original_current_role_tenant_dependency_and_owner_negatives() {
    let mut security = OriginalSecurity::new();
    let mut original = OriginalSource::new();
    let cmd = command(SourceIntent::Accept(original.intent()), b"publish");
    let roles = [&security.writer_grants];
    let mut current = original.current(&cmd, &security, &roles);
    current.effective_at = at(200);
    assert!(plan_accept(&cmd, &current, None, 11).is_err());
    original.anchor.anchor.fencing_token = 4;
    assert!(plan_accept(&cmd, &original.current(&cmd, &security, &roles), None, 11).is_err());
    original.anchor.anchor.fencing_token = 3;
    // Exact nonadmin column scope doesn't satisfy table INSERT.
    security.writer_grants.grants[0].column = Some("value".into());
    let roles = [&security.writer_grants];
    assert!(plan_accept(&cmd, &original.current(&cmd, &security, &roles), None, 11).is_err());
    security.writer_grants.grants[0].column = None;
    let roles = [&security.writer_grants];
    let mut current = original.current(&cmd, &security, &roles);
    current.exact_eager_insert_authorization_sha256 = [99; 32];
    assert!(plan_accept(&cmd, &current, None, 11).is_err());
    let revoke = revoke_command();
    let owner = [&security.admin_grants];
    let children = [GrantChildren {
        parent: 2,
        children: vec![3],
    }];
    let parents = [security.owner_children.clone()];
    let s = subject();
    let enrolled = issuer_enrollment();
    let root_route = issuer_root_route();
    let ddl = ddl_owner("revoke");
    let anchor = ddl_anchor(&ddl);
    let execution = execution_route();
    let actual = CurrentSourceRevoke {
        ddl_owner: CurrentDdlOwner {
            identity: &ddl,
            anchor: &anchor,
            execution_route: &execution,
        },
        route: &revoke.route,
        effective_at: at(10),
        activation_version: 1,
        subject: &s,
        current_issuer: issuer(&revoke.route, &s, &enrolled, &root_route),
        authorization_revision: 1,
        acl: security.admin_acl(&owner),
        target_role: &security.writer_grants,
        selected_children: &children,
        selected_parent_children: &parents,
    };
    assert!(plan_revoke(&revoke, &actual, None, 11).is_err());
    let bytes = cmd.encode_payload(MAX_SOURCE_CELL_BYTES).unwrap();
    assert_eq!(
        SourceAuthorityCommand::decode_payload(&bytes, 1, MAX_SOURCE_CELL_BYTES).unwrap(),
        cmd
    );
    let mut bad = bytes;
    bad.push(0);
    assert!(SourceAuthorityCommand::decode_payload(&bad, 1, MAX_SOURCE_CELL_BYTES).is_err());
    let cell = AclCell::RoleGrants(security.writer_grants.clone());
    let bytes = cell.encode(11).unwrap();
    assert_eq!(AclCell::decode(&bytes).unwrap().1, cell);
}

#[test]
fn vacated_lance_name_does_not_regrant_access_to_a_new_physical_table() {
    use crate::source::apply::lance_namespace::binding::allowed_after_reuse;
    let mut permissions = OriginalSecurity::new();
    let t = table();
    for right in ["SELECT", "INSERT", "ALTER"] {
        permissions.writer_grants.grants[0] = grant(2, right, Some(1), "grant-owner");
        {
            let roles = [&permissions.writer_grants];
            let acl = permissions.writer_acl(&roles);
            assert!(acl.require_scope_privilege("writer", &t.tenant, &t.catalog, Some(&t.schema),
                Some(&t.table), right).is_ok());
            assert!(!allowed_after_reuse(&acl, &t, "writer", &[right]));
        }
        permissions.writer_grants.grants[0].table = Some("*".into());
        let roles = [&permissions.writer_grants];
        let acl = permissions.writer_acl(&roles);
        assert!(allowed_after_reuse(&acl, &t, "writer", &[right]));
        assert!(!allowed_after_reuse(&acl, &t, "writer", &["SELECT", "INSERT"]));
    }
}
