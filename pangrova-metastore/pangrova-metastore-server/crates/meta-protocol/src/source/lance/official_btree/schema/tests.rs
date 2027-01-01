// SPDX-License-Identifier: Apache-2.0
//! Production SDK wire contract; not a provider or deployment qualification.
use super::*;
use meta_capability::original_v2::pangrova::protocol::v2 as wire;
fn checksum(v: Hash) -> Option<wire::Checksum> {
    Some(wire::Checksum {
        algorithm: 1,
        digest: v.to_vec(),
    })
}
pub(crate) fn sdk_contract(row: &Original) {
    let c = &row.intent.source;
    let s = &c.source;
    let path = format!(
        "_pangrova/prepared/{}.manifest",
        super::super::hex(&c.fingerprint)
    );
    let manifest = ImmutableObjectRef {
        provider: ObjectProvider::Oss,
        scope_sha256: s.exact_storage_scope_sha256,
        object_key: s.source_object_key(&path).unwrap(),
        version_id: "original-object-version".into(),
        size_bytes: 391,
        content_sha256: row.manifest,
    };
    let cut = Cut {
        original: row,
        manifest: &manifest,
        path: &path,
        catalog_fingerprint: [32; 32],
        origin_catalog_revision: 3,
        control_epoch: 2,
        deadline_ms: 8000,
        provider_budget: 1024,
        policy_context: "original-session-policy",
    };
    let cat = wire::CatalogExecutionBinding {
        catalog_name: s.table.catalog.clone(),
        connector_provider: "lance".into(),
        catalog_incarnation_id: s.deployment_incarnation.clone(),
        catalog_revision: s.deployment_revision,
        configuration_fingerprint: checksum(cut.catalog_fingerprint),
    };
    let snap = wire::AcceptedSourceSnapshotRef {
        catalog: Some(cat.clone()),
        table_id: s.table_id.clone(),
        table_generation: s.generation,
        dataset_uri: s.dataset_uri.clone(),
        version: c.version,
        manifest_relative_path: path.clone(),
        manifest_sha256: checksum(row.manifest),
        physical_schema_sha256: checksum(row.schema),
        size_bytes: 391,
        naming_scheme: "V2".into(),
        membership_id: super::super::hex(&c.fingerprint),
        tenant_id: s.table.tenant.clone(),
        accepted_origin_catalog_revision: 3,
        exact_revision_scope_sha256: s.exact_storage_scope_sha256.to_vec(),
        closure_profile: 0,
    };
    let receipt = wire::LanceReadObjectReceipt {
        relative_path: path.clone(),
        revision: Some(wire::ExactObjectRevisionRef {
            provider: 2,
            scope_sha256: manifest.scope_sha256.to_vec(),
            object_key: manifest.object_key.clone(),
            version_id: manifest.version_id.clone(),
            size_bytes: Some(391),
        }),
        content_sha256: checksum(row.manifest),
    };
    let w = &row.observer.fence.identity;
    let scope = original_scope(&s.table).unwrap();
    // Independently produced by JDK17 DeferredAuthorizationScopeCodec.encode(raw(lake.db.docs,{id},lake.db.docs)).
    assert_eq!(
        (scope.len(), super::super::hex(&digest(&scope))),
        (
            310,
            "c8faf29d9203cc33f06a20f551a2e0c639ea61353bf57febd4196a1f7914ca9e".to_owned()
        )
    );
    let r = Request {
        catalog: Some(cat),
        security: Some(wire::SecurityContext {
            tenant_id: c.actor.tenant.clone(),
            principal: c.actor.principal.clone(),
            active_roles: vec![],
            policy_context_hash: cut.policy_context.into(),
        }),
        dataset_uri: s.dataset_uri.clone(),
        version: c.version,
        physical_schema_sha256: checksum(row.schema),
        deadline_epoch_ms: cut.deadline_ms,
        page_size: 1,
        accepted_snapshot: Some(snap.clone()),
        retained_manifest: Some(receipt.clone()),
        metadata_budget_bytes: cut.provider_budget,
        original_oss_selected_owner: Some(wire::LanceOssSelectedPartitionPlanOwner {
            execution_id: c.owner.execution_id.clone(),
            execution_owner: Some(wire::ExecutionOwnerIdentity {
                owner_id: c.owner.owner_id.clone(),
                owner_incarnation: c.owner.owner_incarnation.clone(),
                fencing_token: c.owner.fence as u64,
            }),
            control_epoch: cut.control_epoch,
            worker_id: w.worker_id.clone(),
            worker: Some(wire::WorkerExecutionIdentity {
                admission_domain_id: w.admission_domain_id.clone(),
                incarnation_id: w.incarnation_id.clone(),
            }),
        }),
        include_original_fields: true,
        original_schema_authorization_scope: scope,
        ..Default::default()
    };
    let issued = cut
        .request(&r.encode_to_vec())
        .expect("exact observer, raw scope and original manifest");
    for mutate in [
        |q: &mut Request| q.original_oss_selected_owner.as_mut().unwrap().worker_id = "one".into(),
        |q: &mut Request| {
            q.retained_manifest
                .as_mut()
                .unwrap()
                .revision
                .as_mut()
                .unwrap()
                .version_id = "replacement".into()
        },
        |q: &mut Request| q.original_schema_authorization_scope.push(b' '),
        |q: &mut Request| q.original_oss_blob_owner = Some(Default::default()),
        |q: &mut Request| q.delete_selection = Some(Default::default()),
        |q: &mut Request| q.security.as_mut().unwrap().policy_context_hash = "different".into(),
        |q: &mut Request| q.metadata_budget_bytes += 1,
        |q: &mut Request| q.accepted_snapshot.as_mut().unwrap().version += 1,
    ] {
        let mut v = r.clone();
        mutate(&mut v);
        assert!(cut.request(&v.encode_to_vec()).is_none());
    }
    let part = wire::ScanPartitionDetail {
        partition_id: 4,
        physical_rows: 3,
        visible_rows: Some(3),
        manifest_sha256: checksum(row.manifest),
        physical_schema_sha256: checksum(row.schema),
        accepted_snapshot: Some(snap.clone()),
        ..Default::default()
    };
    let result = ResultBody {
        version: r.version,
        manifest_sha256: checksum(row.manifest),
        physical_schema_sha256: checksum(row.schema),
        total_partitions: 2,
        partitions: vec![part],
        has_more: true,
        next_partition_id: 4,
        accepted_snapshot: Some(snap),
        retained_manifest: Some(receipt),
        retained_metadata_read_bytes: Some(391),
        original_fields: vec![
            wire::LanceOriginalSourceField {
                name: "note".into(),
                field_id: Some(2),
            },
            wire::LanceOriginalSourceField {
                name: "id".into(),
                field_id: Some(17),
            },
        ],
        next_field_id: Some(18),
        ..Default::default()
    };
    let fields = observed(&issued, &result.encode_to_vec()).unwrap();
    assert_eq!((fields.id, fields.paid), (17, 391)); // Actual ID, neither ordinal nor allocator.
    for mutate in [
        |x: &mut ResultBody| x.original_fields[1].field_id = Some(2),
        |x: &mut ResultBody| x.original_fields[1].name = "other".into(),
        |x: &mut ResultBody| x.next_field_id = Some(17),
        |x: &mut ResultBody| x.retained_metadata_read_bytes = Some(390),
        |x: &mut ResultBody| x.retained_metadata_read_bytes = Some(1025),
        |x: &mut ResultBody| x.partitions[0].exact_read_receipts = Some(Default::default()),
        |x: &mut ResultBody| x.next_partition_id = 5,
        |x: &mut ResultBody| x.selected_rows = Some(Default::default()),
        |x: &mut ResultBody| x.original_oss_blob_location = Some(Default::default()),
    ] {
        let mut v = result.clone();
        mutate(&mut v);
        assert!(observed(&issued, &v.encode_to_vec()).is_none());
    }
}
