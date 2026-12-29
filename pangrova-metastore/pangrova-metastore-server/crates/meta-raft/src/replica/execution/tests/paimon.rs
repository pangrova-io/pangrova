// SPDX-License-Identifier: Apache-2.0
//! DDL, original acceptance, subject, work anchor and a closed Paimon declaration.
use super::{ddl::*, *};
use meta_protocol::{
    managed::format::{ManagedFormat, ManagedNativeAuthority, NativeNameIndex},
    source::{
        acl::{AclCell, AclIdentity, TableIdentity},
        bootstrap::import::SourceBootstrapCell as Cell,
        catalog::{CatalogCell, CatalogStorageContract, RoutePolicy},
        paimon::{CreateIntent, PaimonCell, PaimonDeclaration},
        publication::{DdlExecutionOwner, SourceCell},
        query::OriginalQueryAdmission,
    },
};
use sha2::{Digest, Sha256};

#[tokio::test]
async fn paimon_creation_requires_original_and_restores_all_reservations() {
    Box::pin(run_original_query_journal(JournalScenario::Paimon)).await;
}

pub(super) fn configure(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    privilege::configure(policy, page);
    for row in &mut page.rows {
        if let Cell::Catalog(CatalogCell::Current(d) | CatalogCell::Revision(d)) = row {
            d.provider = "paimon".into();
            d.storage = Some(CatalogStorageContract {
                provider: d.provider.clone(),
                revision: 2,
                s3: RoutePolicy::RequireStandardBinding,
                oss: RoutePolicy::RequireStandardBinding,
                other: RoutePolicy::ValidateOnly,
            });
            d.native_format_owner = Some(ManagedNativeAuthority::InternalMetaManaged {
                namespace_id: b"warehouse".to_vec(),
            });
        }
    }
    rebuild_source_roster(policy, page);
}
fn command(
    foreground: &Foreground<'_>,
    f: &QualifiedExecutionFixture,
    intent: &CreateIntent,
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
        intent: SourceIntent::PaimonCreate(Box::new(intent.clone())),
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
    let key = meta_protocol::source::catalog::catalog_current_key(generation(db), "lake").unwrap();
    let (_, CatalogCell::Current(catalog)) =
        CatalogCell::decode(&value(db, Family::State, &key)).unwrap()
    else {
        panic!("missing Paimon catalog")
    };
    let schema_json = br#"{"id":0,"fields":[]}"#.to_vec();
    let intent = CreateIntent {
        declaration: PaimonDeclaration {
            table: TableIdentity {
                tenant: tenant.clone(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "events".into(),
            },
            incarnation: catalog.incarnation,
            catalog_revision: catalog.revision,
            uuid: [1; 16],
            root: "s3://bucket/pg-01010101-0101-0101-0101-010101010101".into(),
            storage_namespace_sha256: [3; 32],
            native_namespace: b"warehouse".to_vec(),
            owner: admission.owner.principal.clone(),
            execution_id: owner.execution_id.clone(),
            schema_sha256: Sha256::digest(&schema_json).into(),
            fingerprint: [45; 32],
        },
        owner,
        acceptance_sha256: [29; 32],
        actor: admission.owner.clone(),
        authorization_revision: revision(),
        schema_json,
    };
    let create = command(&foreground, f, &intent);
    denied(Box::pin(submit(sm, f, &create)).await);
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
    denied(Box::pin(submit(sm, f, &create)).await);
    Box::pin(work(db, sm, f, &intent.owner)).await;
    let mut altered = intent.clone();
    altered.declaration.table.table = "changed".into();
    denied(Box::pin(submit(sm, f, &command(&foreground, f, &altered))).await);
    let first = receipt(Box::pin(submit(sm, f, &create)).await);
    assert_eq!(
        first.required_features(),
        meta_protocol::managed::format::MANAGED_SOURCE_FEATURES
    );
    assert_eq!(
        first.outcome,
        SourceOutcome::PaimonCreate(intent.declaration.commitment().unwrap())
    );
    assert_eq!(receipt(Box::pin(submit(sm, f, &create)).await), first);
    for serial in [41, 42] {
        let (owner, admission, acceptance_sha256) =
            Box::pin(foreground.begin(sm, f, serial, format!("paimon-{serial}"))).await;
        let mut duplicate = CreateIntent {
            owner,
            acceptance_sha256,
            ..intent.clone()
        };
        let d = &mut duplicate.declaration;
        d.execution_id = duplicate.owner.execution_id.clone();
        let absent = if serial == 41 {
            d.table.table = "another".into();
            d.name_key(generation(db)).unwrap()
        } else {
            d.uuid = [2; 16];
            d.root = d.root.replace("01", "02");
            d.schema_key(generation(db)).unwrap()
        };
        Box::pin(attest(
            db,
            sm,
            f,
            foreground.route,
            &admission,
            foreground.issuer,
            duplicate.statement_sha256().unwrap(),
        ))
        .await;
        Box::pin(work(db, sm, f, &duplicate.owner)).await;
        denied(Box::pin(submit(sm, f, &command(&foreground, f, &duplicate))).await);
        assert!(db.read(Family::State, &absent).unwrap().is_none());
    }
    Box::pin(evolve(sm, f, &foreground, &intent)).await;
    Box::pin(snapshot(sm, f)).await;
    let d = intent.declaration;
    let mut rows = vec![
        PaimonCell::Declaration(Box::new(d.clone())),
        PaimonCell::Schema(Box::new(d.clone()), intent.schema_json),
    ];
    rows.extend(
        NativeNameIndex::for_head(&d.identity(), ManagedFormat::Paimon)
            .unwrap()
            .into_iter()
            .map(PaimonCell::Reservation),
    );
    for row in rows {
        let key = row.key(generation(db)).unwrap();
        let stored = SourceCell::decode(&value(db, Family::State, &key)).unwrap();
        assert_eq!(
            stored,
            (first.applied_revision, SourceCell::Paimon(Box::new(row)))
        );
    }
}

async fn evolve(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    foreground: &Foreground<'_>,
    original: &CreateIntent,
) {
    use meta_protocol::source::paimon::{evolution_key, AddColumnIntent, Evolution};
    let db = foreground.db;
    let parent = &original.declaration;
    let evolution = Evolution {
        declaration_sha256: parent.commitment().unwrap(),
        uuid: parent.uuid,
        column: "counter".into(),
        fingerprint: [77; 32],
        schema_sha256: Sha256::digest(b"initial-plus-column").into(),
        schema_json: b"initial-plus-column".to_vec(),
    };
    let mut revision = None;
    for serial in [43, 44, 45] {
        let (owner, admission, acceptance_sha256) =
            Box::pin(foreground.begin(sm, f, serial, format!("paimon-add-{serial}"))).await;
        let add = AddColumnIntent {
            owner,
            acceptance_sha256,
            actor: admission.owner.clone(),
            table: parent.table.clone(),
            evolution: evolution.clone(),
            authorization_revision: original.authorization_revision + u64::from(serial == 43),
        };
        let mut cmd = command(foreground, f, original);
        cmd.operation_id = add.operation_id().unwrap();
        cmd.intent = SourceIntent::PaimonAddColumn(Box::new(add.clone()));
        cmd.intent_sha256 = cmd.digest().unwrap();
        Box::pin(attest(
            db,
            sm,
            f,
            foreground.route,
            &admission,
            foreground.issuer,
            add.statement_sha256().unwrap(),
        ))
        .await;
        Box::pin(work(db, sm, f, &add.owner)).await;
        let result = Box::pin(submit(sm, f, &cmd)).await;
        if serial == 44 {
            let first = receipt(result);
            assert_eq!(
                first.outcome,
                SourceOutcome::PaimonAddColumn(evolution.commitment().unwrap())
            );
            revision = Some(first.applied_revision);
            assert_eq!(receipt(Box::pin(submit(sm, f, &cmd)).await), first);
        } else {
            denied(result);
            if serial == 43 {
                assert!(db
                    .read(
                        Family::State,
                        &evolution_key(generation(db), parent.uuid).unwrap()
                    )
                    .unwrap()
                    .is_none())
            }
        }
    }
    Box::pin(snapshot(sm, f)).await;
    let key = evolution_key(generation(db), parent.uuid).unwrap();
    assert_eq!(
        SourceCell::decode(&value(db, Family::State, &key)).unwrap(),
        (
            revision.unwrap(),
            SourceCell::PaimonEvolution(Box::new(evolution))
        )
    );
}
