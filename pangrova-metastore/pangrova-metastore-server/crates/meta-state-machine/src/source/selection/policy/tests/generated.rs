// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{
    iceberg::{plan, PlanDecision},
    Change,
};
use meta_protocol::{
    managed::iceberg::{
        GeneratedAppend, GeneratedColumns, IcebergDdlPermit, IcebergSnapshot,
        ManagedIcebergCatalogAction as Action, ManagedIcebergCatalogIntent as Intent,
        ManagedIcebergNamespace, PinnedModelRevision,
    },
    source::{
        acl::GeneratedWritePolicy,
        embedding::Model,
        publication::{DdlExecutionOwner, SourceCell},
    },
};

fn model() -> Model {
    Model {
        tenant: "tenant".into(),
        name: "vec".into(),
        incarnation: [5; 16],
        version: 0,
        provider: "test".into(),
        endpoint: "https://models.invalid".into(),
        credential_reference: "env://EMBEDDING_KEY".into(),
        dimension: 4,
        query_prefix: "".into(),
        document_prefix: "".into(),
        max_batch: 8,
        max_rps: 20,
        deployment_version: "v1".into(),
        deployment_signature: [7; 32],
    }
}
fn grant() -> GeneratedWritePolicy {
    GeneratedWritePolicy {
        table: table().table_identity(),
        catalog_incarnation: "d1".into(),
        catalog_revision: 1,
        declaration: [6; 32],
        principal: PRINCIPAL.into(),
        authorization_revision: 3,
        direct_roles: vec!["auditor".into()],
        row_filter: None,
        columns: vec![ReadColumn {
            field_id: 1,
            name: "id".into(),
            readable: true,
            mask: None,
        }],
        claimed: None,
    }
}
fn authority() -> AclCell {
    let AclCell::RoleGrants(mut roles) = grants("*") else {
        unreachable!()
    };
    let base = roles.grants[0].clone();
    roles.grants.push(OriginalGrant {
        id: 2,
        privilege: "ALTER".into(),
        ..base.clone()
    });
    roles.grants.push(OriginalGrant {
        id: 3,
        privilege: "INSERT".into(),
        ..base.clone()
    });
    roles.grants.push(OriginalGrant {
        id: 4,
        privilege: "USAGE_MODEL".into(),
        object_type: "MODEL".into(),
        catalog: Some("vec".into()),
        schema: None,
        table: None,
        ..base
    });
    AclCell::RoleGrants(roles)
}
fn original() -> ManagedIcebergTable {
    let mut value = table();
    let model = model();
    value.previous_metadata_location = None;
    value.head_revision = 1;
    value.generated = Some(Box::new(GeneratedColumns {
        metadata: signed().metadata,
        snapshot: None,
        declaration: [6; 32],
        models: vec![PinnedModelRevision {
            name: model.name.clone(),
            incarnation: model.incarnation,
            version: model.version,
            dimension: model.dimension,
            digest: model.digest().unwrap(),
        }],
    }));
    value
}

fn selected<'a, 'b>(view: &'a ReadView<'b>) -> Selected<'a, 'b> {
    Selected::at_prior(
        view,
        2,
        CUT,
        PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: vec![vec![1]],
                nodes: vec![(1, "node:1".into())],
            },
        },
        crate::ApplyLimits {
            max_anchors: 10,
            max_receipt_bytes: 32768,
            scan_records: 64,
            scan_bytes: 1024 * 1024,
        },
    )
}

#[test]
fn one_future_name_is_claimed_once_and_requires_the_original_write_scope() {
    let (path, db, limits) = source_test_db("generated-write");
    initialize(&db, limits);
    let mut grant = grant();
    use sha2::{Digest, Sha256};
    let row = AclCell::GeneratedWrite(Box::new(grant.clone()));
    assert_eq!(
        meta_common::hex::encode_lower(&Sha256::digest(row.encode(1).unwrap())),
        "e8d756a8f27084a530eb18ccafc04c1b38f3020f3bf133caa0e0af0918304de3"
    );
    install(
        &db,
        limits,
        [
            authority(),
            AclCell::GeneratedWrite(Box::new(grant.clone())),
        ],
    );
    let current = original();
    let namespace = ManagedIcebergNamespace {
        tenant: current.tenant.clone(),
        catalog: current.catalog.clone(),
        catalog_incarnation: current.catalog_incarnation.clone(),
        catalog_revision: 1,
        namespace: "raw".into(),
        revision: 1,
        properties: vec![],
    };
    let mut batch = AtomicBatch::new(limits);
    for row in [
        SourceCell::Embedding(Box::new(model())),
        SourceCell::ManagedIcebergNamespace(Box::new(namespace)),
    ] {
        batch
            .put(Family::State, &row.key(2).unwrap(), &row.encode(1).unwrap())
            .unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let policy = |table: &ManagedIcebergTable| {
        let view = db.read_view().unwrap();
        let mut cut = selected(&view);
        let owned = load_acl(&mut cut, &table.tenant, PRINCIPAL)
            .unwrap()
            .unwrap();
        cut.generated_write_policy(table, &owned, PRINCIPAL, 3)
            .unwrap()
    };
    assert!(policy(&current).is_none());
    let intent = Intent {
        coordinator_certificate_sha256: [3; 32],
        tenant: "tenant".into(),
        principal: PRINCIPAL.into(),
        catalog: "lake".into(),
        catalog_incarnation: "d1".into(),
        catalog_revision: 1,
        action: Action::CreateTable {
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: current.table_uuid,
            location: current.location.clone(),
            metadata_location: current.metadata_location.clone(),
            format_version: 2,
            permit: Some(Box::new(IcebergDdlPermit {
                ordinary: None,
                generated: current.generated.clone(),
                owner: DdlExecutionOwner {
                    execution_id: "run".into(),
                    owner_id: "owner".into(),
                    owner_incarnation: "process".into(),
                    fence: 3,
                    coordinator_certificate_sha256: [3; 32],
                    coordinator_enrollment_revision: 1,
                },
                acceptance_sha256: [4; 32],
                authorization_revision: 3,
            })),
        },
    };
    let PlanDecision::Applied { changes, .. } =
        plan(&mut selected(&db.read_view().unwrap()), &intent, 2).unwrap()
    else {
        panic!("expected CREATE")
    };
    let mut batch = AtomicBatch::new(limits);
    for change in changes {
        let Change::Put(key, raw) = change else {
            panic!("unexpected CREATE deletion")
        };
        batch.put(Family::State, &key, &raw).unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let (_, proof) = policy(&current).expect("explicit first UUID permission");
    grant.claimed = Some(current.table_uuid);
    let snapshot = IcebergSnapshot::generated_write(&current, proof).unwrap();
    assert_eq!(snapshot.snapshot_id, 0);
    let mut head = *current.generated.clone().unwrap();
    head.metadata.object_key = "warehouse/events/metadata/new.json".into();
    head.metadata.version_id = "next".into();
    head.metadata.content_sha256 = [4; 32];
    head.snapshot = Some((7, 1));
    let mut append = GeneratedAppend {
        head,
        policy: proof,
        parent: snapshot.head_sha256,
    };
    let uri = "s3://bucket/warehouse/events/metadata/new.json";
    assert!(append.matches(&current, proof, uri, 2).unwrap());
    let transition = |candidate: GeneratedAppend| {
        let Action::CreateTable {
            permit: Some(original),
            ..
        } = &intent.action
        else {
            unreachable!()
        };
        let mut write = intent.clone();
        write.action = Action::CommitTable {
            namespace: current.namespace.clone(),
            table: current.table.clone(),
            table_uuid: current.table_uuid,
            expected_head_revision: current.head_revision,
            expected_metadata_location: current.metadata_location.clone(),
            format_version: 2,
            next_metadata_location: uri.into(),
            permit: Some(Box::new(
                meta_protocol::managed::iceberg::IcebergWritePermit {
                    native_preparation_sha256: None,
                    owner: original.owner.clone(),
                    acceptance_sha256: original.acceptance_sha256,
                    authorization_revision: 3,
                    commit_fingerprint: [6; 32],
                    rule_revision: 0,
                    proof: None,
                    stream: None,
                    generated: Some(Box::new(candidate)),
                },
            )),
        };
        plan(&mut selected(&db.read_view().unwrap()), &write, 3).unwrap()
    };
    let PlanDecision::Applied { changes, outcome } = transition(append.clone()) else {
        panic!("expected generated APPEND")
    };
    assert_eq!(outcome.head_revision, 2);
    assert!(changes.iter().any(|v|matches!(v,Change::Put(_,bytes)
        if matches!(SourceCell::decode(bytes), Ok((3,SourceCell::ManagedIcebergTable(t))) if t.generated.as_deref()==Some(&append.head)))));
    let generation = selected(&db.read_view().unwrap()).generation;
    let (index, raw) = changes
        .iter()
        .find_map(|change| {
            let Change::Put(key, value) = change else {
                return None;
            };
            let (3, SourceCell::GeneratedWork(work)) = SourceCell::decode(value).ok()? else {
                return None;
            };
            assert_eq!(work.table_uuid, current.table_uuid);
            assert_eq!(work.tenant, current.tenant);
            assert_eq!(work.head_revision, outcome.head_revision);
            assert_eq!(key, &work.key(generation).unwrap());
            assert!(key.starts_with(
                &meta_protocol::managed::iceberg::GeneratedWork::prefix(generation, &work.tenant)
                    .unwrap()
            ));
            let mut other = work.clone();
            other.tenant.push('b');
            assert!(!key.starts_with(
                &meta_protocol::managed::iceberg::GeneratedWork::prefix(generation, &other.tenant)
                    .unwrap()
            ));
            Some((key, value))
        })
        .expect("append must atomically schedule the exact generated head");
    let mut stale = append.clone();
    stale.parent = [2; 32];
    assert!(matches!(transition(stale), PlanDecision::Conflict));
    assert!(!append.matches(&current, [8; 32], uri, 2).unwrap());
    append.head.snapshot = Some((7, 2));
    assert!(!append.matches(&current, proof, uri, 2).unwrap());
    append.head.snapshot = Some((7, 1));
    let original_append = append.clone();
    append.head.models[0].version += 1;
    assert!(matches!(transition(append.clone()), PlanDecision::Conflict));
    assert!(!append.matches(&current, proof, uri, 2).unwrap());
    // Fail closed when an index already occupies the next head. It cannot be
    // silently overwritten or mistaken for a successful request replay.
    let mut batch = AtomicBatch::new(limits);
    batch.put(Family::State, index, raw).unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert!(matches!(
        transition(original_append.clone()),
        PlanDecision::Conflict
    ));
    let mut batch = AtomicBatch::new(limits);
    batch.delete(Family::State, index).unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert!(matches!(
        transition(original_append.clone()),
        PlanDecision::Applied { .. }
    ));
    let mut replaced = current.clone();
    replaced.table_uuid = [4; 16];
    assert!(policy(&replaced).is_none());
    let reject = |change: fn(&mut GeneratedWritePolicy)| {
        let mut altered = grant.clone();
        change(&mut altered);
        install(&db, limits, [AclCell::GeneratedWrite(Box::new(altered))]);
        assert!(policy(&current).is_none());
    };
    reject(|p| p.columns[0].mask = Some("redact(id)".into()));
    reject(|p| p.columns[0].readable = false);
    reject(|p| p.row_filter = Some("id>0".into()));
    reject(|p| p.principal = "someone".into());
    reject(|p| p.declaration = [1; 32]);
    reject(|p| p.authorization_revision = 1);
    install(
        &db,
        limits,
        [
            AclCell::GeneratedWrite(Box::new(grant)),
            AclCell::AuthorizationRevision(4),
        ],
    );
    assert!(policy(&current).is_none());
    assert!(matches!(
        transition(original_append),
        PlanDecision::Conflict
    ));
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
