//! Metadata page for one signed SQL selection. No storage provider, row
//! scanner, member lookup or Blob descriptor is available to this parser.
use std::{collections::BTreeSet, sync::Arc};

use lance_table::io::manifest::read_manifest;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::canonical::pangrova::protocol::v2::{
    checksum::Algorithm, Checksum, DatasetScanPartitionsRequest as Request,
    DatasetScanPartitionsResult as Page, LanceOriginalSourceField, ScanPartitionDetail,
};

pub(crate) const MAX_DOCUMENT: usize = 8 << 20;
pub(crate) const MAX_WIRE: usize = MAX_DOCUMENT + (64 << 10);

fn hash(bytes: &[u8]) -> Checksum {
    Checksum {
        algorithm: Algorithm::Sha256 as i32,
        digest: bytes.to_vec(),
    }
}

/// Invoked exclusively after the Worker admission verifies the coordinator proof.
/// Neither pin nor metadata confers a row-read capability. Return no object paths.
pub(crate) async fn page(mut q: Request) -> Result<Page, String> {
    let (query, acceptance, approval, document, pin, mode) = match (q.protected_manifest_input.take(),q.ordinary_scalar_manifest.take(),q.quality_manifest.take()) {
        (Some(p),None,None)=>(p.original_query_id,p.original_acceptance_sha256,p.coordinator_approval,p.manifest_document,p.original_policy_pin,0),
        (None,Some(p),None)=>(p.original_query_id,p.original_acceptance_sha256,p.coordinator_approval,p.manifest_document,p.original_scalar_pin,1),
        (None,None,Some(p))=>(p.original_child_id,p.original_parent_acceptance_sha256,p.coordinator_approval,p.manifest_document,p.original_quality_pin,2),
        _=>return Err("Expected exactly one signed manifest-only purpose".into()),
    };
    let s = q
        .security
        .as_ref()
        .ok_or("Missing original SQL security context")?;
    let c = q
        .catalog
        .as_ref()
        .ok_or("Missing original catalog deployment")?;
    let receipt = q
        .retained_manifest
        .as_ref()
        .ok_or("Missing original metadata receipt")?;
    let r = receipt
        .revision
        .as_ref()
        .ok_or("Missing immutable source revision")?;
    let size = document.len();
    // Only the scalar metadata envelope can carry the OSS single-segment pin.
    // Physical B-tree reads use a different qualified task with exact receipts.
    let indexed = mode == 1 && pin.starts_with(b"LBN1\x05");
    let blob_quality = mode == 2 && pin.starts_with(b"LQN1\x05");
    if !(1..=MAX_DOCUMENT).contains(&size)
        || q.metadata_budget_bytes != size as u64
        || q.version == 0
        || !(1..=256).contains(&q.page_size)
        || !q.has_cursor && q.after_partition_id != 0
        || q.accepted_snapshot.is_some()
        || q.original_oss_selected_owner.is_some()
        || q.original_oss_blob_owner.is_some()
        || q.original_oss_blob_location.is_some()
        || q.delete_selection.is_some()
        || q.include_original_fields
        || !q.original_schema_authorization_scope.is_empty()
        || s.principal.is_empty()
        || s.tenant_id.is_empty()
        || c.catalog_revision == 0
        || c.catalog_incarnation_id.is_empty()
        || c.connector_provider != "lance"
        || query.is_empty()
        || query.len() > 256
        || acceptance.len() != 32
        || acceptance.iter().all(|x| *x == 0)
        || !(65..=3072).contains(&approval.len())
        || pin.len() != 125
        || (mode == 1 && !indexed && !pin.starts_with(b"LSN1\x03"))
        || (mode == 2 && !blob_quality && !pin.starts_with(b"LQN1\x04"))
        || (mode==0 && (&pin[..4]!=b"LPN1" || !matches!(pin[4],1|2)))
    {
        return Err("Invalid bounded protected SQL metadata request".into());
    }
    let version = u64::from_be_bytes(pin[13..21].try_into().unwrap());
    let auth = u64::from_be_bytes(pin[5..13].try_into().unwrap());
    let head = u64::from_be_bytes(pin[21..29].try_into().unwrap());
    let digest = Sha256::digest(&document);
    let provider = crate::table::managed_reference::ordinary_provider(&q.dataset_uri)?;
    let uri = url::Url::parse(&q.dataset_uri).map_err(|e| e.to_string())?;
    let identity: String = pin[61..93].iter().map(|b| format!("{b:02x}")).collect();
    let expected = format!("_pangrova/prepared/{identity}.manifest");
    let expected_key = format!("{}/{expected}", uri.path().trim_start_matches('/'));
    if version != q.version
        || head <= version
        || blob_quality && version.checked_add(1) != Some(head)
        || auth == 0
        || pin[29..61].iter().all(|x| *x == 0)
        || pin[61..93].iter().all(|x| *x == 0)
        || pin[93..125] != digest[..]
        || indexed && (uri.scheme() != "oss" || version.checked_add(1) != Some(head))
        || !indexed && (mode != 0 || pin[4] == 1) && uri.scheme() != "s3"
        || r.provider != provider as i32
        || r.scope_sha256.len() != 32
        || r.scope_sha256.iter().all(|x| *x == 0)
        || r.version_id.is_empty()
        || r.version_id == "null"
        || r.version_id.len() > 1024
        || r.size_bytes != Some(size as u64)
        || receipt.content_sha256 != Some(hash(&digest))
        || receipt.relative_path != expected
        || r.object_key != expected_key
    {
        return Err(
            "Original protected manifest differs from its version, content or scope".into(),
        );
    }
    crate::table::managed_reference::remaining_commit_time(q.deadline_epoch_ms)?;
    let path = Path::parse(&expected).map_err(|e| e.to_string())?;
    let store = Arc::new(InMemory::new());
    store
        .put(&path, document.into())
        .await
        .map_err(|e| e.to_string())?;
    let sdk = crate::storage::sdk::scoped_lance_store(store);
    let manifest = read_manifest(&sdk, &path, Some(size as u64))
        .await
        .map_err(|e| e.to_string())?;
    if manifest.version != version
        || manifest.branch.is_some()
        || !manifest.base_paths.is_empty()
        || manifest.has_managed_blobs() != (pin[4] == 2 || blob_quality)
        || blob_quality && (manifest.tag.as_ref() != Some(&identity)
            || !crate::table::snapshot::SnapshotReadSession::scalar_blob_carrier(&manifest))
        || pin[4] == 1 && !manifest.uses_stable_row_ids()
    {
        return Err("Protected source differs from its official format snapshot".into());
    }
    crate::read::row_lineage::require_readable_fragments(&manifest).map_err(|e| e.to_string())?;
    manifest.schema.validate().map_err(|e| e.to_string())?;
    let schema = arrow_schema::Schema::from(&manifest.schema);
    if mode != 0 && !blob_quality && !crate::read::physical_file::ordinary_sql_scalar_schema(&schema) { return Err("Ordinary scalar SQL requires an entirely primitive physical schema".into()); }
    let shape =
        crate::read::physical_file::physical_shape_digest(&schema).map_err(|e| e.to_string())?;
    if q.physical_schema_sha256.as_ref() != Some(&hash(&shape))
        || !(1..=256).contains(&manifest.schema.fields.len())
    {
        return Err("Protected source differs from its real physical schema".into());
    }
    let mut ids = BTreeSet::new();
    let mut names = BTreeSet::new();
    let mut fields = Vec::new();
    for f in &manifest.schema.fields {
        if f.id < 0
            || !ids.insert(f.id)
            || f.name.is_empty()
            || f.name.len() > 128
            || !names.insert(f.name.to_ascii_lowercase())
        {
            return Err("Ambiguous protected original field identity".into());
        }
        fields.push(LanceOriginalSourceField {
            field_id: Some(f.id),
            name: f.name.clone(),
        });
    }
    let (page, has_more) = crate::read::fragment_page::ordered_fragment_page(
        &manifest.fragments,
        q.has_cursor.then_some(q.after_partition_id),
        q.page_size as usize,
    )?;
    let inline = crate::read::row_visibility::manifest_has_inline_visibility(&manifest);
    let budget = crate::storage::exact_object::MetadataReadBudget::new(MAX_DOCUMENT as u64);
    let mut partitions = Vec::with_capacity(page.len());
    for f in page {
        let visible = inline
            .then(|| {
                crate::read::row_visibility::manifest_partition_visible_rows(f, version, &budget)
            })
            .transpose()
            .map_err(|e| e.to_string())?;
        partitions.push(ScanPartitionDetail {
            partition_id: f.id,
            physical_rows: f
                .physical_rows
                .ok_or("Absent physical fragment row count")? as u64,
            visible_rows: visible,
            manifest_sha256: Some(hash(&digest)),
            physical_schema_sha256: Some(hash(&shape)),
            protected_lance_sql_pin: if mode==0 {pin.clone()} else {vec![]},
            ordinary_lance_scalar_pin: if mode==1 {pin.clone()} else {vec![]},
            lance_quality_pin: if mode==2 {pin.clone()} else {vec![]},
            ..Default::default()
        });
    }
    let next = if has_more {
        partitions
            .last()
            .ok_or("Missing fragment cursor")?
            .partition_id
    } else {
        0
    };
    crate::table::managed_reference::remaining_commit_time(q.deadline_epoch_ms)?;
    Ok(Page {
        version,
        manifest_sha256: Some(hash(&digest)),
        physical_schema_sha256: Some(hash(&shape)),
        total_partitions: manifest.fragments.len() as u64,
        partitions,
        has_more,
        next_partition_id: next,
        original_fields: fields,
        ..Default::default()
    })
}

pub(crate) async fn enumerate(wire: &[u8]) -> Result<Vec<u8>, String> {
    if wire.is_empty() || wire.len() > MAX_WIRE {
        return Err("Protected manifest request exceeds its independent limit".into());
    }
    let q = Request::decode(wire).map_err(|e| e.to_string())?;
    if q.encode_to_vec() != wire {
        return Err("Noncanonical protected manifest request".into());
    }
    let page = page(q).await?;
    if page.encoded_len() > 128 << 10 {
        return Err("Protected manifest metadata page exceeds its bound".into());
    }
    Ok(page.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{
        exact_object_revision_ref::Provider, CatalogExecutionBinding, ExactObjectRevisionRef,
        LanceProtectedManifestInput, LanceReadObjectReceipt, SecurityContext,
    };
    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::WriteParams;
    async fn verify_blob_quality(mut request: Request) {
        use crate::blob::managed_write::{prepare_managed_blob_create, tests::ordinary_media};
        use crate::storage::exact_object::ExactObject;
        use crate::table::control_metadata::observe;
        use crate::table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession};

        let identity = "03".repeat(32);
        let prepared = prepare_managed_blob_create(
            &std::env::temp_dir(), ordinary_media(true), 16 << 20, 32 << 20, 8 << 20,
            &identity, uuid::Uuid::new_v4(), 123_456,
        ).await.unwrap();
        let quality = request.quality_manifest.as_mut().unwrap();
        quality.manifest_document = prepared.manifest_bytes.clone();
        quality.original_quality_pin[4] = 5;
        quality.original_quality_pin[93..].copy_from_slice(&prepared.manifest_sha256);
        let pin = quality.original_quality_pin.clone();
        let receipt = request.retained_manifest.as_mut().unwrap();
        request.metadata_budget_bytes = prepared.manifest_bytes.len() as u64;
        receipt.revision.as_mut().unwrap().size_bytes = Some(request.metadata_budget_bytes);
        receipt.content_sha256 = Some(hash(&prepared.manifest_sha256));
        request.physical_schema_sha256 = Some(hash(&prepared.physical_schema_sha256));
        let root = Path::from("x.lance");
        let path = Path::from(receipt.revision.as_ref().unwrap().object_key.clone());
        let selected = page(request.clone()).await.unwrap();
        let partition = &selected.partitions[0];
        assert_eq!(partition.lance_quality_pin, pin);
        assert!(partition.lance_quality_read.is_none() && partition.exact_read_receipts.is_none());
        assert_eq!(selected.original_fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            ["id", "payload"]);
        request.quality_manifest.as_mut().unwrap().original_quality_pin[4] = 4;
        assert!(page(request).await.is_err());

        // Only the manifest is installed. Projection checks run before any physical callback.
        let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
            path.clone(), prepared.manifest_bytes.len() as u64));
        store.put(&path, prepared.manifest_bytes.clone().into()).await.unwrap();
        let stat = observe(store.as_ref(), &path, None).await.unwrap();
        let reader = SnapshotReadSession::open_projection(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: identity, schema_sha256: prepared.physical_schema_sha256 },
            version: 1, manifest_sha256: prepared.manifest_sha256,
            manifest: ExactObject::new(store, stat, 8 << 20).unwrap(), dataset_root: root,
            bases: Default::default(), objects: Default::default(),
        }, None, true, 4, 8 << 20, 32 << 20, partition.partition_id, partition.physical_rows).await.unwrap();
        reader.require_ordinary_scalar_fields(&["id"], true).unwrap();
        assert!(reader.require_ordinary_scalar_fields(&["id"], false).is_err());
        assert!(reader.require_ordinary_scalar_fields(&["payload"], true).is_err());
        assert!(reader.require_ordinary_scalar_fields(&["id", "payload"], true).is_err());
        assert!(reader.require_ordinary_scalar_fields(&["$pangrova$stable_row_id"], true).is_err());
        prepared.retire_stage().unwrap();
    }

    #[test]
    fn pages_only_actual_fragments_from_the_supplied_sdk_document() {
        crate::ffi::reader::runtime().unwrap().block_on(async {
            let root = std::env::temp_dir()
                .join(format!("protected-sql-manifest-{}", uuid::Uuid::new_v4()));
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![11, 22, 33, 44]))],
            )
            .unwrap();
            let sdk = lance::Dataset::write(
                RecordBatchIterator::new([Ok(batch)], schema.clone()),
                root.to_str().unwrap(),
                Some(WriteParams {
                    enable_stable_row_ids: true,
                    max_rows_per_file: 2,
                    max_rows_per_group: 2,
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
            let version = sdk.version().version;
            let path = [
                format!("_versions/{version}.manifest"),
                format!("_versions/{:020}.manifest", !version),
            ]
            .into_iter()
            .find(|p| root.join(p).is_file())
            .unwrap();
            let doc = std::fs::read(root.join(path)).unwrap();
            let sha = Sha256::digest(&doc);
            let mut pin = b"LPN1".to_vec();
            pin.push(1);
            for n in [1, version, version + 1] {
                pin.extend(n.to_be_bytes());
            }
            pin.extend([2; 32]);
            pin.extend([3; 32]);
            pin.extend(sha);
            let rel = format!("_pangrova/prepared/{}.manifest", "03".repeat(32));
            let uri = "s3://bucket/x.lance";
            let q = Request {
                catalog: Some(CatalogExecutionBinding {
                    catalog_name: "lake".into(),
                    connector_provider: "lance".into(),
                    catalog_revision: 1,
                    catalog_incarnation_id: "inc".into(),
                    ..Default::default()
                }),
                security: Some(SecurityContext {
                    tenant_id: "t".into(),
                    principal: "u".into(),
                    ..Default::default()
                }),
                dataset_uri: uri.into(),
                version,
                page_size: 1,
                physical_schema_sha256: Some(hash(
                    &crate::read::physical_file::physical_shape_digest(&schema).unwrap(),
                )),
                metadata_budget_bytes: doc.len() as u64,
                deadline_epoch_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
                    + 60000,
                protected_manifest_input: Some(LanceProtectedManifestInput {
                    original_query_id: "q".into(),
                    original_acceptance_sha256: vec![1; 32],
                    original_policy_pin: pin,
                    manifest_document: doc.clone(),
                    coordinator_approval: vec![1; 65],
                }),
                retained_manifest: Some(LanceReadObjectReceipt {
                    relative_path: rel.clone(),
                    content_sha256: Some(hash(&sha)),
                    revision: Some(ExactObjectRevisionRef {
                        provider: Provider::S3 as i32,
                        scope_sha256: vec![1; 32],
                        object_key: format!("x.lance/{rel}"),
                        version_id: "original".into(),
                        size_bytes: Some(doc.len() as u64),
                    }),
                }),
                ..Default::default()
            };
            // Independent ordinary purpose, same real official immutable manifest. Never reuse the protected pin.
            let mut ordinary=q.clone();let original=ordinary.protected_manifest_input.take().unwrap();
            let mut scalar_pin=original.original_policy_pin;scalar_pin[..4].copy_from_slice(b"LSN1");scalar_pin[4]=3;
            ordinary.ordinary_scalar_manifest=Some(crate::canonical::pangrova::protocol::v2::LanceScalarManifestInput{
                original_query_id:original.original_query_id,original_acceptance_sha256:original.original_acceptance_sha256,
                original_scalar_pin:scalar_pin.clone(),manifest_document:original.manifest_document,coordinator_approval:original.coordinator_approval,
            });
            let plain=page(ordinary.clone()).await.unwrap();
            assert_eq!(plain.total_partitions,2);
            assert_eq!(plain.original_fields[0].field_id,Some(sdk.manifest().schema.fields[0].id));
            assert_eq!(plain.partitions[0].ordinary_lance_scalar_pin,scalar_pin);
            assert!(plain.partitions[0].protected_lance_sql_pin.is_empty() && plain.partitions[0].exact_read_receipts.is_none());
            let mut indexed = ordinary.clone();
            let mut marker = scalar_pin.clone();
            marker[..5].copy_from_slice(b"LBN1\x05");
            indexed.ordinary_scalar_manifest.as_mut().unwrap().original_scalar_pin = marker.clone();
            assert!(page(indexed.clone()).await.is_err());
            indexed.dataset_uri = "oss://bucket/x.lance".into();
            assert!(page(indexed.clone()).await.is_err());
            indexed.retained_manifest.as_mut().unwrap().revision.as_mut().unwrap().provider =
                Provider::Oss as i32;
            let observed = page(indexed.clone()).await.unwrap();
            let partition = &observed.partitions[0];
            assert_eq!(partition.ordinary_lance_scalar_pin, marker);
            assert!(partition.exact_read_receipts.is_none());
            assert!(partition.ordinary_lance_scalar_read.is_none());
            assert!(partition.accepted_snapshot.is_none());
            let mut changed = indexed.clone();
            changed.ordinary_scalar_manifest.as_mut().unwrap().original_scalar_pin[28] ^= 1;
            assert!(page(changed).await.is_err());
            indexed.ordinary_scalar_manifest.as_mut().unwrap().original_scalar_pin = scalar_pin;
            assert!(page(indexed).await.is_err());
            let mut quality=q.clone();
            let original=quality.protected_manifest_input.take().unwrap();
            let mut quality_pin=original.original_policy_pin;
            quality_pin[..4].copy_from_slice(b"LQN1");quality_pin[4]=4;
            quality.quality_manifest=Some(crate::canonical::pangrova::protocol::v2::LanceQualityManifestInput {
                original_child_id:"quality-child".into(),original_parent_acceptance_sha256:original.original_acceptance_sha256,
                original_quality_pin:quality_pin.clone(),manifest_document:original.manifest_document,
                coordinator_approval:original.coordinator_approval,
            });
            let typed=page(quality.clone()).await.unwrap();
            assert_eq!(typed.total_partitions,2);
            assert_eq!(typed.partitions[0].lance_quality_pin,quality_pin);
            assert!(typed.partitions[0].ordinary_lance_scalar_pin.is_empty()
                && typed.partitions[0].protected_lance_sql_pin.is_empty()
                && typed.partitions[0].lance_quality_read.is_none());
            let mut wrong=quality.clone();wrong.quality_manifest.as_mut().unwrap().original_quality_pin[4]=3;
            assert!(page(wrong).await.is_err());
            verify_blob_quality(quality.clone()).await;
            let mut wrong_blob = quality.clone();
            wrong_blob.quality_manifest.as_mut().unwrap().original_quality_pin[4] = 5;
            assert!(page(wrong_blob).await.is_err());
            quality.ordinary_scalar_manifest=ordinary.ordinary_scalar_manifest.clone();
            assert!(page(quality).await.is_err());
            ordinary.protected_manifest_input=q.protected_manifest_input.clone();
            assert!(page(ordinary).await.is_err());
            let first = page(q.clone()).await.unwrap();
            assert_eq!(first.total_partitions, 2);
            assert!(first.has_more);
            assert_eq!(
                first.original_fields[0].field_id,
                Some(sdk.manifest().schema.fields[0].id)
            );
            let mut next = q.clone();
            next.has_cursor = true;
            next.after_partition_id = first.next_partition_id;
            let last = page(next).await.unwrap();
            assert!(!last.has_more);
            let actual = [
                first.partitions[0].partition_id,
                last.partitions[0].partition_id,
            ];
            assert_eq!(
                actual.as_slice(),
                sdk.manifest()
                    .fragments
                    .iter()
                    .map(|f| f.id)
                    .collect::<Vec<_>>()
            );
            for part in first.partitions.iter().chain(&last.partitions) {
                assert!(part.accepted_snapshot.is_none() && part.exact_read_receipts.is_none());
                assert_eq!(part.physical_rows, 2);
            }
            let mut other = q.clone();
            other
                .protected_manifest_input
                .as_mut()
                .unwrap()
                .manifest_document[0] ^= 1;
            assert!(page(other).await.is_err());
            let mut other = q.clone();
            other
                .retained_manifest
                .as_mut()
                .unwrap()
                .revision
                .as_mut()
                .unwrap()
                .version_id
                .clear();
            assert!(page(other).await.is_err());
            let mut other = q;
            other.accepted_snapshot = Some(Default::default());
            assert!(page(other).await.is_err());
            drop(sdk);
            std::fs::remove_dir_all(root).unwrap();
        });
    }
}
