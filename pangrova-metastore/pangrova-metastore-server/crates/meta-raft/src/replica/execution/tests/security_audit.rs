// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{
    source::{publication::SourceAuthorityRejection, security_audit::*},
    storage::PersistedStoredMembership,
};

#[tokio::test]
async fn security_audit_replay_conflict_page_cut_and_snapshot() {
    Box::pin(run_original_query_journal(JournalScenario::SecurityAudit)).await;
}

pub(super) async fn exercise(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    member: MembershipLimits,
    limits: ApplyLimits,
) {
    let read = |q: &AuditQuery| {
        let applied =
            PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let membership = PersistedStoredMembership::decode(
            &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        meta_state_machine::source::read_security_audit(
            &db.read_view().unwrap(),
            generation(db),
            applied,
            q,
            membership,
            limits,
        )
        .unwrap()
        .unwrap()
    };
    let event = |id: &str, principal: &str| Event {
        header: EventHeader {
            id: id.into(),
            at: InstantValue {
                epoch_second: 5,
                nano: 33,
            },
            event_type: "ACCESS_DENIED".into(),
            principal: Some(principal.into()),
        },
        body: vec![9; 7],
    };
    let original = event("a", "u");
    let mut altered = original.clone();
    altered.body[1] = 42;
    let mut query = AuditQuery {
        limit: 1,
        principal: Some("u".into()),
        event_type: Some("ACCESS_DENIED".into()),
        from: Some(original.header.at),
        through: Some(original.header.at),
        ..Default::default()
    };
    let mut first = None;
    for (operation, row) in [
        ("a", original.clone()),
        ("a", original.clone()),
        ("b", original.clone()),
        ("c", altered),
        ("d", event("b", "other")),
        ("e", event("c", "u")),
        ("f", event("d", "u")),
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
            operation_id: operation.as_bytes().to_vec(),
            absolute_deadline: time(&f.root, 200),
            intent: SourceIntent::SecurityAudit(Box::new(AuditIntent {
                certificate_sha256: f.certificate,
                enrollment_revision: f.enrollment_revision,
                event: row.clone(),
            })),
            intent_sha256: [0; 32],
            observed_at: time(&f.root, 5),
            activation_version: 1,
            archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        };
        cmd.intent_sha256 = cmd.digest().unwrap();
        let response = Box::pin(ddl::submit(sm, f, &cmd)).await;
        if operation == "c" {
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
            continue;
        }
        let receipt = ddl::receipt(response);
        assert_eq!(
            receipt.outcome,
            SourceOutcome::SecurityAudit(row.digest().unwrap())
        );
        if operation == "a" {
            assert_eq!(first.get_or_insert(receipt.clone()), &receipt);
        }
        if operation == "e" {
            let page = read(&query);
            assert_eq!(
                page.events,
                vec![(first.as_ref().unwrap().applied_revision, original.clone())]
            );
            assert!(!page.next.is_empty());
            query.at_revision = page.at_revision;
            query.after = page.next;
        }
    }
    let page = read(&query);
    assert!(page.next.is_empty());
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].1, event("c", "u"));
    Box::pin(ddl::snapshot(sm, f)).await;
    query.after.clear();
    query.at_revision = 0;
    query.limit = MAX_PAGE;
    let rows: Vec<_> = read(&query).events.into_iter().map(|(_, v)| v).collect();
    assert_eq!(rows, vec![original, event("c", "u"), event("d", "u")]);
}
