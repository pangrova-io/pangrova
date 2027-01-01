// SPDX-License-Identifier: Apache-2.0
//! Registration, exact read grants and unregister run as independent, signed foreground DDL.
use super::*;
use meta_protocol::{
    source::{
        acl::TableIdentity,
        catalog::CatalogCell,
        external::*,
        file::{declaration::ExternalSnapshot, FileRegistryObservation, FileRegistryQuery},
    },
    storage::PersistedStoredMembership,
};

#[tokio::test]
async fn external_registration_requires_a_new_grant_after_name_reuse() {
    Box::pin(run_original_query_journal(JournalScenario::External)).await;
}

fn command(
    foreground: &Foreground<'_>,
    f: &QualifiedExecutionFixture,
    intent: &Intent,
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
        intent: SourceIntent::External(Box::new(intent.clone())),
        intent_sha256: [0; 32],
        observed_at: time(&f.root, 5),
        activation_version: 1,
        archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    cmd
}

pub(in super::super) async fn exercise(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    foreground: Foreground<'_>,
    owner: DdlExecutionOwner,
    admission: OriginalQueryAdmission,
    member: MembershipLimits,
    limits: ApplyLimits,
) {
    let db = foreground.db;
    let tenant = admission.owner.tenant.clone();
    let principal = admission.owner.principal.clone();
    let key = meta_protocol::source::catalog::catalog_current_key(generation(db), "lake").unwrap();
    let (_, CatalogCell::Current(catalog)) =
        CatalogCell::decode(&value(db, Family::State, &key)).unwrap()
    else {
        panic!("missing Lance catalog")
    };
    assert_eq!(catalog.provider, "lance");
    let target = Target {
        table: TableIdentity {
            tenant: tenant.clone(),
            catalog: "lake".into(),
            schema: "raw".into(),
            table: "orders".into(),
        },
        incarnation: catalog.incarnation,
        revision: catalog.revision,
    };
    let read = |q: &Query| {
        let applied =
            PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let membership = PersistedStoredMembership::decode(
            &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        meta_state_machine::source::read_file_registry(
            &db.read_view().unwrap(),
            generation(db),
            applied,
            &FileRegistryQuery::ExternalRegistration(Box::new(q.clone())),
            membership,
            limits,
        )
        .unwrap()
    };
    let key = AclIdentity::AuthorizationRevision
        .key(generation(db))
        .unwrap();
    let (_, AclCell::AuthorizationRevision(mut auth)) =
        AclCell::decode(&value(db, Family::State, &key)).unwrap()
    else {
        panic!("missing ACL revision")
    };
    let mut first = Some((owner, admission, [29; 32]));
    // Same name, URI and file version. Only the registration identity changes.
    for serial in 40..=46 {
        let (owner, admission, acceptance_sha256) = if let Some(original) = first.take() {
            original
        } else {
            Box::pin(foreground.begin(sm, f, serial, format!("external-{serial}"))).await
        };
        let page = Page {
            id: [if serial >= 45 { 2 } else { 1 }; 16],
            ordinal: 0,
            bytes: vec![8; 3],
            next: [0; 32],
        };
        let original = Original {
            target: target.clone(),
            snapshot: ExternalSnapshot {
                tenant: tenant.clone(),
                dataset_uri: "oss://bucket/orders".into(),
                manifest_path: "_versions/7.manifest".into(),
                version: 7,
                manifest_sha256: [3; 32],
                schema_sha256: [4; 32],
            },
            size: 3,
            first: page.digest(RegistrationFormat::Lance).unwrap(),
            id: page.id,
        };
        let publication = matches!(serial, 40 | 44 | 45);
        let (cmd, statement) = if publication {
            let intent = Intent {
                owner: owner.clone(),
                acceptance_sha256,
                principal: principal.clone(),
                authorization_revision: auth,
                original: original.clone(),
                page: (serial != 44).then(|| page.clone()),
            };
            (
                command(&foreground, f, &intent),
                intent.statement_sha256().unwrap(),
            )
        } else {
            let grant = PrivilegeIntent {
                owner: owner.clone(),
                acceptance_sha256,
                actor: admission.owner.clone(),
                authorization_revision: auth,
                action: PrivilegeAction::Change(PrivilegeChange {
                    operation: if serial == 42 {
                        Operation::Revoke {
                            option_only: false,
                            cascade: false,
                        }
                    } else {
                        Operation::Grant { option: false }
                    },
                    object_type: "TABLE".into(),
                    catalog: "lake".into(),
                    schema: Some("raw".into()),
                    object: Some("orders".into()),
                    privileges: vec!["SELECT".into()],
                    roles: vec!["writer".into()],
                }),
            };
            (
                super::command(&foreground, f, &grant),
                grant.statement_sha256().unwrap(),
            )
        };
        Box::pin(attest(
            db,
            sm,
            f,
            foreground.route,
            &admission,
            foreground.issuer,
            statement,
        ))
        .await;
        Box::pin(work(db, sm, f, &owner)).await;
        let applied = receipt(Box::pin(submit(sm, f, &cmd)).await);
        assert_eq!(receipt(Box::pin(submit(sm, f, &cmd)).await), applied);
        if !publication {
            let SourceOutcome::Privilege(PrivilegeOutcome(Some(row))) = applied.outcome else {
                panic!("missing grant receipt");
            };
            auth += 1;
            assert_eq!(row.authorization_revision, auth);
            assert_eq!(row.changed, 1);
        }
        let active = matches!(serial, 41 | 43 | 46);
        let q = Query {
            target: target.clone(),
            purpose: Purpose::Select,
            authorization_revision: auth,
            principal: principal.clone(),
            id: Some(original.id),
            page: 0,
        };
        let result = read(&q);
        if active {
            let Some(FileRegistryObservation::ExternalRegistration(Some(row))) = &result else {
                panic!("cannot read after grant {serial}");
            };
            assert_eq!(row.original, original.encode().unwrap());
            assert_eq!(row.page, page);
            let mut stale = q.clone();
            stale.authorization_revision -= 1;
            assert_eq!(read(&stale), None);
            let mut other = q.clone();
            other.target.table.tenant = "another".into();
            assert_eq!(read(&other), None);
        } else {
            assert_eq!(result, None, "grant must be isolated at {serial}");
        }
        if serial >= 45 {
            let mut stale = q.clone();
            stale.id = Some([1; 16]);
            assert_eq!(read(&stale), None);
        }
        if matches!(serial, 41 | 45 | 46) {
            Box::pin(snapshot(sm, f)).await;
            assert_eq!(read(&q), result);
        }
    }
}
