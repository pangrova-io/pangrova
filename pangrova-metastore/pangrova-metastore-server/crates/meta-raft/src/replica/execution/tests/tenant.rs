// SPDX-License-Identifier: Apache-2.0
//! A membership mutation requires the original admission, live work and signed DDL.
use super::{ddl::*, *};
use meta_protocol::source::{
    acl::{AclCell, AclIdentity},
    bootstrap::import::SourceBootstrapCell,
    publication::DdlExecutionOwner,
    query::OriginalQueryAdmission,
    tenant::{MembershipAction, MembershipIntent, MembershipOutcome},
};

#[tokio::test]
async fn tenant_membership_original_revision_replay_revoke_and_snapshot() {
    Box::pin(run_original_query_journal(JournalScenario::TenantAdmin)).await;
}

pub(super) fn configure(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    for row in &mut page.rows {
        if let SourceBootstrapCell::Acl(AclCell::Membership(m)) = row {
            if m.principal == "alice" {
                m.role = "OWNER".into();
            }
        }
    }
    rebuild_source_roster(policy, page);
}

fn command(
    foreground: &Foreground<'_>,
    f: &QualifiedExecutionFixture,
    intent: &MembershipIntent,
) -> SourceAuthorityCommand {
    let db = foreground.db;
    let mut cmd = SourceAuthorityCommand {
        transport_actor: transport_for_fixture(
            db,
            f,
            RootActorRole::Coordinator,
            foreground.route,
            f.certificate,
        ),
        route: foreground.route.clone(),
        operation_id: intent.operation_id().unwrap(),
        absolute_deadline: time(&f.root, 15),
        intent: SourceIntent::TenantMembership(Box::new(intent.clone())),
        intent_sha256: [0; 32],
        observed_at: time(&f.root, 5),
        activation_version: 1,
        archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    cmd
}

pub(super) async fn exercise(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    foreground: Foreground<'_>,
    owner: DdlExecutionOwner,
    admission: OriginalQueryAdmission,
) {
    let db = foreground.db;
    let tenant = &admission.owner.tenant;
    let revision = || {
        let key = AclIdentity::AuthorizationRevision
            .key(generation(db))
            .unwrap();
        let (_, AclCell::AuthorizationRevision(r)) =
            AclCell::decode(&value(db, Family::State, &key)).unwrap()
        else {
            panic!("missing ACL revision")
        };
        r
    };
    let present = || {
        let id = AclIdentity::Membership(tenant.clone(), "new-member".into());
        db.read(Family::State, &id.key(generation(db)).unwrap())
            .unwrap()
    };
    let initial = revision();
    let intent = MembershipIntent {
        owner,
        acceptance_sha256: [29; 32],
        actor: admission.owner.clone(),
        authorization_revision: initial,
        principal: "new-member".into(),
        action: MembershipAction::Grant,
    };
    let grant = command(&foreground, f, &intent);
    denied(Box::pin(submit(sm, f, &grant)).await);
    Box::pin(attest(
        db,
        sm,
        f,
        foreground.route,
        &admission,
        foreground.issuer,
        intent.statement_sha256().unwrap(),
    ))
    .await;
    denied(Box::pin(submit(sm, f, &grant)).await);
    Box::pin(work(db, sm, f, &intent.owner)).await;
    let mut altered = intent.clone();
    altered.principal = "someone-else".into();
    denied(Box::pin(submit(sm, f, &command(&foreground, f, &altered))).await);
    assert!(present().is_none());
    assert_eq!(revision(), initial);
    let first = receipt(Box::pin(submit(sm, f, &grant)).await);
    assert_eq!(
        first.outcome,
        SourceOutcome::TenantMembership(MembershipOutcome {
            changed: true,
            authorization_revision: initial + 1,
        })
    );
    let (applied, AclCell::Membership(member)) = AclCell::decode(&present().unwrap()).unwrap()
    else {
        panic!("missing granted membership")
    };
    assert_eq!(applied, first.applied_revision);
    assert_eq!(member.role, "MEMBER");
    assert_eq!(receipt(Box::pin(submit(sm, f, &grant)).await), first);
    assert_eq!(revision(), initial + 1);
    Box::pin(snapshot(sm, f)).await;
    assert!(present().is_some());
    for (serial, principal, action, auth, expected) in [
        (41, "new-member", MembershipAction::Revoke, initial, None),
        (42, "alice", MembershipAction::Revoke, initial + 1, None),
        (
            43,
            "new-member",
            MembershipAction::Grant,
            initial + 1,
            Some(false),
        ),
        (
            44,
            "new-member",
            MembershipAction::Revoke,
            initial + 1,
            Some(true),
        ),
    ] {
        let (owner, admission, acceptance_sha256) =
            Box::pin(foreground.begin(sm, f, serial, format!("membership-{serial}"))).await;
        let change = MembershipIntent {
            owner,
            acceptance_sha256,
            principal: principal.into(),
            action,
            authorization_revision: auth,
            actor: admission.owner.clone(),
        };
        Box::pin(attest(
            db,
            sm,
            f,
            foreground.route,
            &admission,
            foreground.issuer,
            change.statement_sha256().unwrap(),
        ))
        .await;
        Box::pin(work(db, sm, f, &change.owner)).await;
        let cmd = command(&foreground, f, &change);
        let result = Box::pin(submit(sm, f, &cmd)).await;
        if let Some(changed) = expected {
            assert_eq!(
                receipt(result).outcome,
                SourceOutcome::TenantMembership(MembershipOutcome {
                    changed,
                    authorization_revision: auth + u64::from(changed),
                })
            );
        } else {
            denied(result);
        }
        assert_eq!(present().is_some(), expected != Some(true));
    }
    Box::pin(snapshot(sm, f)).await;
    assert!(present().is_none());
    assert_eq!(revision(), initial + 2);
}
