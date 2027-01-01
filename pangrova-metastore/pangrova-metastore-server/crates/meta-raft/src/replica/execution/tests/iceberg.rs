// SPDX-License-Identifier: Apache-2.0
//! SQL CREATE and receipt replay share the original freeze budget comparison.
use super::{ddl::*, *};
use meta_protocol::{
    managed::iceberg::{
        table_key, table_root_key, table_uuid_key, IcebergDdlPermit,
        ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent,
    },
    source::{
        acl::{AclCell, AclIdentity},
        catalog::CatalogCell,
        publication::{DdlExecutionOwner, SourceCell},
        query::OriginalQueryAdmission,
    },
};

#[tokio::test]
async fn iceberg_creation_replays_one_ddl_receipt_and_restores_the_original_binding() {
    Box::pin(run_original_query_journal(JournalScenario::Iceberg)).await;
}

#[tokio::test]
async fn generated_iceberg_create_restores_the_dependency_and_rejects_a_stale_signed_model() {
    for stale in [false, true] {
        Box::pin(run_original_query_journal(
            JournalScenario::GeneratedIceberg(stale),
        ))
        .await;
    }
}

fn command(
    foreground: &Foreground<'_>,
    f: &QualifiedExecutionFixture,
    intent: &ManagedIcebergCatalogIntent,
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
        operation_id: if matches!(
            intent.action,
            ManagedIcebergCatalogAction::CreateNamespace { .. }
        ) {
            vec![8; 32]
        } else {
            vec![9; 32]
        },
        absolute_deadline: time(&f.root, 15),
        intent: SourceIntent::ManagedIcebergCatalog(intent.clone()),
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
    generated: Option<bool>,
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
        panic!("missing Iceberg catalog")
    };

    let mut intent = ManagedIcebergCatalogIntent {
        coordinator_certificate_sha256: f.certificate,
        tenant: tenant.clone(),
        principal: admission.owner.principal.clone(),
        catalog: "lake".into(),
        catalog_incarnation: catalog.incarnation,
        catalog_revision: catalog.revision,
        action: ManagedIcebergCatalogAction::CreateNamespace {
            permit: None,
            namespace: "raw".into(),
            properties: vec![],
        },
    };
    let ns = command(&foreground, f, &intent);
    let n = Box::pin(submit(sm, f, &ns)).await;
    receipt(n);
    let declaration = if let Some(stale) = generated {
        use meta_protocol::managed::iceberg::{GeneratedColumns, PinnedModelRevision};
        let model = super::embedding::base_model(tenant);
        let mut register = ns.clone();
        register.operation_id = vec![47; 32];
        register.intent =
            SourceIntent::Embedding(Box::new(meta_protocol::source::embedding::Intent {
                certificate: f.certificate,
                enrollment: f.enrollment_revision,
                coordinator: f.coordinator.identity.coordinator_id.clone(),
                incarnation: f.coordinator.identity.incarnation.clone(),
                principal: admission.owner.principal.clone(),
                predecessor: None,
                model: model.clone(),
            }));
        register.intent_sha256 = register.digest().unwrap();
        receipt(Box::pin(submit(sm, f, &register)).await);
        Some(Box::new(GeneratedColumns {
            metadata: meta_protocol::object::ImmutableObjectRef {
                provider: meta_protocol::object::ObjectProvider::S3,
                scope_sha256: [18; 32],
                object_key: "root/metadata/a.metadata.json".into(),
                version_id: "version-1".into(),
                size_bytes: 79,
                content_sha256: [19; 32],
            },
            snapshot: None,
            declaration: [22; 32],
            models: vec![PinnedModelRevision {
                name: model.name.clone(),
                incarnation: model.incarnation,
                version: model.version,
                dimension: model.dimension,
                digest: if stale {
                    [32; 32]
                } else {
                    model.digest().unwrap()
                },
            }],
        }))
    } else {
        None
    };
    intent.action = ManagedIcebergCatalogAction::CreateTable {
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [1; 16],
        location: "s3://bucket/root".into(),
        metadata_location: "s3://bucket/root/metadata/a.metadata.json".into(),
        format_version: 2,
        permit: Some(Box::new(IcebergDdlPermit {
            ordinary: None,
            generated: declaration.clone(),
            owner: owner.clone(),
            acceptance_sha256: [29; 32],
            authorization_revision: revision(),
        })),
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
        intent.ddl_statement_sha256().unwrap(),
    ))
    .await;
    denied(Box::pin(submit(sm, f, &create)).await);
    Box::pin(work(db, sm, f, &owner)).await;
    let key = |g| {
        table_key(
            g,
            tenant,
            "lake",
            &intent.catalog_incarnation,
            "raw",
            "events",
        )
        .unwrap()
    };
    assert!(db
        .read(Family::State, &key(generation(db)))
        .unwrap()
        .is_none());
    if generated == Some(true) {
        denied(Box::pin(submit(sm, f, &create)).await);
        assert!(db
            .read(Family::State, &key(generation(db)))
            .unwrap()
            .is_none());
        assert!(db
            .read(
                Family::State,
                &table_uuid_key(generation(db), [1; 16]).unwrap()
            )
            .unwrap()
            .is_none());
        return;
    }
    let first = receipt(Box::pin(submit(sm, f, &create)).await);
    let SourceOutcome::ManagedIcebergCatalog(outcome) = &first.outcome else {
        panic!("expected CREATE")
    };
    assert!(intent.matches_outcome(outcome));
    assert_eq!(receipt(Box::pin(submit(sm, f, &create)).await), first);
    Box::pin(snapshot(sm, f)).await;
    let g = generation(db);
    let (revision, SourceCell::ManagedIcebergTable(table)) =
        SourceCell::decode(&value(db, Family::State, &key(g))).unwrap()
    else {
        panic!("missing table")
    };
    assert_eq!(revision, first.applied_revision);
    assert_eq!(table.generated, declaration);
    for reference in table.model_references() {
        let key = reference.key(g).unwrap();
        assert_eq!(
            SourceCell::decode(&value(db, Family::State, &key)).unwrap(),
            (revision, SourceCell::ModelReference(Box::new(reference)))
        );
    }
    assert_eq!(table.head_revision, 1);
    assert_eq!(table.table_uuid, [1; 16]);
    assert_eq!(table.metadata_location, outcome.metadata_location);
    for (index, row) in [
        (
            table_uuid_key(g, table.table_uuid).unwrap(),
            SourceCell::IcebergUuid(Box::new(table.identity())),
        ),
        (
            table_root_key(g, &table.location).unwrap(),
            SourceCell::IcebergRoot(Box::new(table.identity())),
        ),
    ] {
        assert_eq!(
            SourceCell::decode(&value(db, Family::State, &index)).unwrap(),
            (revision, row)
        );
    }
}
