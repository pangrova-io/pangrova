// SPDX-License-Identifier: Apache-2.0
//! A privilege mutation requires the original admission, live work and signed DDL.
pub(super) mod external;
use super::{ddl::*, *};
use meta_protocol::source::{
    acl::{privilege::*, AclCell, AclIdentity, GrantChildren, RoleGrants},
    bootstrap::import::SourceBootstrapCell,
    publication::DdlExecutionOwner,
    query::OriginalQueryAdmission,
};

#[tokio::test]
async fn privilege_delegation_keeps_lineage_replay_revoke_and_snapshot() {
    Box::pin(run_original_query_journal(JournalScenario::Privilege(
        false,
    )))
    .await;
}

pub(super) fn configure(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    for row in &mut page.rows {
        if let SourceBootstrapCell::Acl(AclCell::RoleGrants(g)) = row {
            if g.role == "writer" {
                let mut grant = g.grants[0].clone();
                grant.id = 1234;
                grant.privilege = "OWNER".into();
                grant.object_type = "CATALOG".into();
                grant.catalog = Some("lake".into());
                grant.schema = None;
                grant.table = None;
                grant.column = None;
                grant.parent_grant_id = None;
                g.grants.push(grant.clone());
                grant.id = 1235;
                grant.object_type = "STORAGE_PROFILE".into();
                grant.catalog = Some("*".into());
                g.grants.push(grant);
            }
        }
    }
    page.rows
        .push(SourceBootstrapCell::Acl(AclCell::RoleGrants(RoleGrants {
            role: "delegated".into(),
            grants: vec![],
        })));
    page.rows
        .push(SourceBootstrapCell::Acl(AclCell::GrantChildren(
            GrantChildren {
                parent: 1234,
                children: vec![],
            },
        )));
    page.rows
        .push(SourceBootstrapCell::Acl(AclCell::GrantChildren(
            GrantChildren {
                parent: 1235,
                children: vec![],
            },
        )));
    rebuild_source_roster(policy, page);
}

fn command(
    foreground: &Foreground<'_>,
    f: &QualifiedExecutionFixture,
    intent: &PrivilegeIntent,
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
        intent: SourceIntent::Privilege(Box::new(intent.clone())),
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
    let grants = || {
        let id = AclIdentity::Delegations(tenant.clone(), "delegated".into());
        db.read(Family::State, &id.key(generation(db)).unwrap())
            .unwrap()
            .map(|raw| {
                let (_, AclCell::Delegations(row)) = AclCell::decode(&raw).unwrap() else {
                    panic!("invalid delegation")
                };
                row.issued
            })
            .unwrap_or_default()
    };
    let initial = revision();
    let change = |operation| {
        PrivilegeAction::Change(PrivilegeChange {
            operation,
            object_type: "CATALOG".into(),
            catalog: "lake".into(),
            schema: None,
            object: None,
            privileges: vec!["SELECT".into()],
            roles: vec!["delegated".into()],
        })
    };
    let intent = PrivilegeIntent {
        owner,
        acceptance_sha256: [29; 32],
        actor: admission.owner.clone(),
        authorization_revision: initial,
        action: change(Operation::Grant { option: true }),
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
    altered.action = change(Operation::Grant { option: false });
    denied(Box::pin(submit(sm, f, &command(&foreground, f, &altered))).await);
    assert!(grants().is_empty());
    assert_eq!(revision(), initial);
    let first = receipt(Box::pin(submit(sm, f, &grant)).await);
    let SourceOutcome::Privilege(PrivilegeOutcome(Some(ref original))) = first.outcome else {
        panic!("no receipt")
    };
    assert_eq!(original.changed, 1);
    assert_eq!(original.authorization_revision, initial + 1);
    assert_eq!(grants()[0].parent_grant_id, Some(1234));
    assert!(grants()[0].with_grant_option);
    assert_eq!(receipt(Box::pin(submit(sm, f, &grant)).await), first);
    Box::pin(snapshot(sm, f)).await;
    for (serial, action, auth, expected) in [
        (41, change(Operation::Grant { option: true }), initial, None),
        (
            42,
            change(Operation::Grant { option: true }),
            initial + 1,
            Some(0),
        ),
        (
            43,
            change(Operation::Revoke {
                option_only: true,
                cascade: false,
            }),
            initial + 1,
            Some(1),
        ),
        (
            44,
            change(Operation::Revoke {
                option_only: false,
                cascade: false,
            }),
            initial + 2,
            Some(1),
        ),
        (
            45,
            PrivilegeAction::Inspect(intent.owner.execution_id.clone()),
            initial + 3,
            Some(1),
        ),
    ] {
        let (owner, admission, acceptance_sha256) =
            Box::pin(foreground.begin(sm, f, serial, format!("privilege-{serial}"))).await;
        let change = PrivilegeIntent {
            owner,
            acceptance_sha256,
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
            let SourceOutcome::Privilege(PrivilegeOutcome(Some(row))) = receipt(result).outcome
            else {
                panic!("no receipt")
            };
            assert_eq!(row.changed, changed);
            if serial == 45 {
                assert_eq!(&row, original)
            } else {
                assert_eq!(row.authorization_revision, auth + u64::from(changed));
            }
        } else {
            denied(result);
        }
        assert_eq!(
            grants().first().map(|g| g.with_grant_option),
            (serial < 44).then_some(serial < 43)
        );
    }
    Box::pin(snapshot(sm, f)).await;
    assert!(grants().is_empty());
    assert_eq!(revision(), initial + 3);
}

#[tokio::test]
async fn privilege_profile_requires_existence_and_does_not_follow_name_reuse() {
    Box::pin(run_original_query_journal(JournalScenario::Privilege(true))).await;
}

pub(super) async fn profile(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    foreground: Foreground<'_>,
    owner: DdlExecutionOwner,
    admission: OriginalQueryAdmission,
) {
    use meta_protocol::source::file::{
        FileStorageType, StorageProfileAction, StorageProfileDefinition, StorageProfileIntent,
    };
    let db = foreground.db;
    let revision = || {
        let key = AclIdentity::AuthorizationRevision
            .key(generation(db))
            .unwrap();
        let (_, AclCell::AuthorizationRevision(n)) =
            AclCell::decode(&value(db, Family::State, &key)).unwrap()
        else {
            panic!("missing revision")
        };
        n
    };
    let initial = revision();
    let create = StorageProfileAction::CreateIfAbsent(StorageProfileDefinition {
        name: "media".into(),
        storage_type: FileStorageType::S3,
        bucket: "bucket".into(),
        prefix: "prefix".into(),
        endpoint: "https://s3.example".into(),
        region: "us-east-1".into(),
        options: vec![],
    });
    let change = |privileges: Vec<&str>| {
        PrivilegeAction::Change(PrivilegeChange {
            operation: Operation::Grant { option: false },
            object_type: "STORAGE_PROFILE".into(),
            catalog: "media".into(),
            schema: None,
            object: None,
            roles: vec!["delegated".into()],
            privileges: privileges.into_iter().map(String::from).collect(),
        })
    };
    let mut first = Some((owner, admission, [29; 32]));
    for (serial, grants, expected) in [
        (
            40,
            vec!["MANAGE_STORAGE_PROFILE", "READ_STORAGE_PROFILE"],
            None,
        ),
        (41, vec!["MANAGE_STORAGE_PROFILE"], Some(1)),
        (42, vec!["READ_STORAGE_PROFILE"], Some(1)),
        (
            43,
            vec!["MANAGE_STORAGE_PROFILE", "READ_STORAGE_PROFILE"],
            Some(0),
        ),
        (44, vec!["READ_STORAGE_PROFILE"], None),
        (
            45,
            vec!["MANAGE_STORAGE_PROFILE", "READ_STORAGE_PROFILE"],
            Some(1),
        ),
    ] {
        let (owner, admission, acceptance_sha256) = if let Some(original) = first.take() {
            original
        } else {
            Box::pin(foreground.begin(sm, f, serial, format!("profile-{serial}"))).await
        };
        let mut intent = PrivilegeIntent {
            owner,
            acceptance_sha256,
            actor: admission.owner.clone(),
            authorization_revision: revision(),
            action: change(grants),
        };
        if matches!(serial, 42 | 44 | 45) {
            let mut registry = command(&foreground, f, &intent);
            registry.operation_id = format!("registry-{serial}").into_bytes();
            registry.intent = SourceIntent::StorageProfile(Box::new(StorageProfileIntent {
                coordinator_certificate_sha256: f.certificate,
                coordinator_enrollment_revision: f.enrollment_revision,
                coordinator_id: intent.owner.owner_id.clone(),
                coordinator_incarnation: intent.owner.owner_incarnation.clone(),
                action: if serial == 44 {
                    StorageProfileAction::Unregister {
                        name: "media".into(),
                    }
                } else {
                    create.clone()
                },
            }));
            registry.intent_sha256 = registry.digest().unwrap();
            let applied = receipt(Box::pin(submit(sm, f, &registry)).await);
            assert!(matches!(
                applied.outcome,
                SourceOutcome::StorageProfile { changed: true, .. }
            ));
            assert_eq!(receipt(Box::pin(submit(sm, f, &registry)).await), applied);
            assert_eq!(
                revision(),
                intent.authorization_revision + u64::from(serial == 44)
            );
            intent.authorization_revision = revision();
        }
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
        Box::pin(work(db, sm, f, &intent.owner)).await;
        let result = Box::pin(submit(sm, f, &command(&foreground, f, &intent))).await;
        if let Some(expected) = expected {
            let outcome = receipt(result).outcome;
            let SourceOutcome::Privilege(PrivilegeOutcome(Some(row))) = outcome else {
                panic!("missing profile grant receipt")
            };
            assert_eq!(row.changed, expected, "operation {serial}");
            assert_eq!(
                revision(),
                intent.authorization_revision + u64::from(expected > 0)
            );
        } else {
            denied(result);
            assert_eq!(revision(), intent.authorization_revision);
        }
        if serial == 44 {
            Box::pin(snapshot(sm, f)).await;
        }
    }
    Box::pin(snapshot(sm, f)).await;
    assert_eq!(revision(), initial + 4);
}
