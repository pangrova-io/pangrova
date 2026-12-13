//! Canonical partition-read planning on the admitted official Lance 15 read
//! session. The Worker supplies the accepted manifest partition and the final
//! physical projection; this entry resolves the SDK-selected physical objects
//! without issuing any data read or provider receipt.
use std::collections::HashMap;

use object_store::path::Path;
use prost::Message;

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, exact_object_revision_ref::Provider, BlobFieldReadRequirements, Checksum,
        DatasetPlanPartitionReadRequest as Request, DatasetPlanPartitionReadResult as Planned,
        LancePartitionObjectRequirement,
    },
    control_metadata::observe,
    exact_object::ExactObject,
    managed_reference::{remaining_commit_time, validate},
    modern_read::{ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES},
    physical_file::METADATA_BUDGET,
    row_lineage::MAX_PARTITION_ROWS,
    storage::StorageContext,
};

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_PROJECTION: usize = 256;
const MAX_COLUMN_BYTES: usize = 8192;
const MAX_BLOB_OBSERVATION_BYTES: u64 = 8 * 1024 * 1024;

fn digest32(checksum: Option<&Checksum>) -> Result<[u8; 32], String> {
    let checksum = checksum.ok_or("Read plan lacks its accepted digest")?;
    if checksum.algorithm != Algorithm::Sha256 as i32 || checksum.digest.len() != 32 {
        return Err("Read plan requires an exact SHA-256 accepted digest".into());
    }
    let mut digest = [0u8; 32];
    digest.copy_from_slice(&checksum.digest);
    Ok(digest)
}

fn require_projection(columns: &[String]) -> Result<(), String> {
    if columns.is_empty() || columns.len() > MAX_PROJECTION {
        return Err("Read plan requires a bounded physical projection".into());
    }
    let mut seen = std::collections::HashSet::with_capacity(columns.len());
    for column in columns {
        if column.is_empty()
            || column.len() > MAX_COLUMN_BYTES
            || !seen.insert(column.as_str())
        {
            return Err("Invalid read plan physical column".into());
        }
    }
    Ok(())
}

fn require_selection(request: &Request) -> Result<(), String> {
    match request.blob_field_id {
        Some(id) if id >= 0 && request.physical_projection.is_empty()
            && (1..=MAX_BLOB_OBSERVATION_BYTES).contains(&request.metadata_budget_bytes) => Ok(()),
        Some(_) => Err("Blob planning needs one nonnegative field ID, a bounded budget and no projection".into()),
        None => require_projection(&request.physical_projection),
    }
}

pub(crate) async fn plan(storage: &StorageContext, bytes: &[u8]) -> Result<Vec<u8>, String> {
    let request = Request::decode(bytes)
        .map_err(|_| "Malformed canonical partition read plan request")?;
    if request.original_oss_blob_owner.is_some() || request.original_oss_selected_owner.is_some() {
        return Err("Original OSS Blob manifest requires its distinct joined owner".into());
    }
    let partition = request
        .manifest_partition
        .as_ref()
        .ok_or("Read plan requires its accepted manifest partition")?;
    let reference = partition
        .accepted_snapshot
        .as_ref()
        .ok_or("Read plan lacks accepted membership")?;
    let catalog = request
        .catalog
        .as_ref()
        .ok_or("Read plan requires its catalog binding")?;
    let security = request
        .security
        .as_ref()
        .ok_or("Read plan requires its security context")?;
    let receipts = partition
        .exact_read_receipts
        .as_ref()
        .ok_or("Read plan requires its original manifest-only selection")?;
    let manifest_receipt = receipts
        .manifest
        .as_ref()
        .ok_or("Read plan lacks its original manifest receipt")?;
    let revision = manifest_receipt
        .revision
        .as_ref()
        .ok_or("Read plan lacks its original manifest revision")?;
    require_selection(&request)?;
    if security.tenant_id.is_empty()
        || security.principal.is_empty()
        || request.metadata_budget_bytes == 0
        || request.metadata_budget_bytes > METADATA_BUDGET
        || !receipts.objects.is_empty()
        || !receipts.physical_projection.is_empty()
        || reference.catalog.as_ref() != Some(catalog)
        || reference.tenant_id != security.tenant_id
    {
        return Err("Read plan requires its exact original manifest-only selection".into());
    }
    validate(reference, &reference.dataset_uri, reference.version)?;
    storage.require_binding(catalog, &security.tenant_id)?;
    storage.require_uri(&reference.dataset_uri, None)?;
    storage.require_source_revision_scope(
        &reference.dataset_uri,
        &reference.exact_revision_scope_sha256,
    )?;
    let manifest_sha256 = digest32(partition.manifest_sha256.as_ref())?;
    let schema_sha256 = digest32(partition.physical_schema_sha256.as_ref())?;
    if manifest_sha256 != digest32(reference.manifest_sha256.as_ref())?
        || schema_sha256 != digest32(reference.physical_schema_sha256.as_ref())?
    {
        return Err("Read plan partition differs from its accepted membership".into());
    }
    if manifest_receipt.relative_path != reference.manifest_relative_path
        || revision.scope_sha256 != reference.exact_revision_scope_sha256
        || revision.size_bytes.is_some_and(|size| size != reference.size_bytes)
        || digest32(manifest_receipt.content_sha256.as_ref())? != manifest_sha256
        || (!reference.exact_revision_scope_sha256.is_empty()
            && (revision.provider != Provider::S3 as i32 || revision.version_id.is_empty()))
    {
        return Err("Read plan manifest receipt differs from its accepted membership".into());
    }
    let remaining = remaining_commit_time(request.deadline_epoch_ms)?;
    if let Some(field_id) = request.blob_field_id {
        // The command owns any entered blocking callback, even when the
        // deadline expires. Do not timeout-drop the joining future.
        #[cfg(feature = "official-candidate")]
        {
            let (root, required, schema) = crate::modern_blob_ffi::manifest_requirements(
                storage, reference, manifest_receipt, partition.partition_id, partition.physical_rows,
                field_id, request.metadata_budget_bytes, request.deadline_epoch_ms,
            ).await?;
            return encode_plan(&request, &root, required, Some(BlobFieldReadRequirements {
                field_id: Some(field_id),
                semantic_schema_v3_sha256: Some(Checksum {
                    algorithm: Algorithm::Sha256 as i32, digest: schema.digest().to_vec(),
                }),
            }));
        }
        #[cfg(not(feature = "official-candidate"))]
        return Err(format!("Blob field {field_id} requires the official Lance15 command cohort"));
    }
    tokio::time::timeout(remaining, plan_partition(storage, &request))
        .await
        .map_err(|_| "Partition read planning deadline exceeded".to_owned())?
}

async fn plan_partition(storage: &StorageContext, request: &Request) -> Result<Vec<u8>, String> {
    let partition = request.manifest_partition.as_ref().unwrap();
    let reference = partition.accepted_snapshot.as_ref().unwrap();
    let revision = partition
        .exact_read_receipts
        .as_ref()
        .and_then(|receipts| receipts.manifest.as_ref())
        .and_then(|manifest| manifest.revision.as_ref())
        .unwrap();
    let manifest_sha256 = digest32(partition.manifest_sha256.as_ref())?;
    let schema_sha256 = digest32(partition.physical_schema_sha256.as_ref())?;
    let (store, base) = storage.ordinary_object_store(&reference.dataset_uri).await?;
    let relative = Path::parse(&reference.manifest_relative_path).map_err(|error| error.to_string())?;
    let path = Path::from_iter(base.parts().chain(relative.parts()));
    let version = (!revision.version_id.is_empty()).then_some(revision.version_id.as_str());
    let observed = observe(store.as_ref(), &path, version)
        .await
        .map_err(|error| error.to_string())?;
    if observed.size != reference.size_bytes {
        return Err("Accepted manifest size differs from its original receipt".into());
    }
    let manifest = ExactObject::new(store.clone(), observed, request.metadata_budget_bytes as usize)
        .map_err(|error| error.to_string())?;
    let session = SnapshotReadSession::open(
        SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: reference.membership_id.clone(),
                schema_sha256,
            },
            version: reference.version,
            manifest_sha256,
            manifest,
            dataset_root: base.clone(),
            bases: HashMap::new(),
            objects: HashMap::new(),
        },
        MAX_PARTITION_ROWS,
        request.metadata_budget_bytes,
        MAX_DECODED_BYTES,
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut reader = session
        .partition(
            partition.partition_id,
            partition.physical_rows,
            manifest_sha256,
            schema_sha256,
        )
        .map_err(|error| error.to_string())?;
    let columns: Vec<&str> = request
        .physical_projection
        .iter()
        .map(String::as_str)
        .collect();
    reader
        .set_projection(&columns)
        .map_err(|error| error.to_string())?;
    let requirements = reader
        .required_objects()
        .map_err(|error| error.to_string())?;
    encode_plan(request, &base, requirements, None)
}

pub(crate) fn encode_plan(
    request: &Request, base: &Path, requirements: Vec<crate::modern_read::PartitionObjectRequirement>,
    blob_field: Option<BlobFieldReadRequirements>,
) -> Result<Vec<u8>, String> {
    let reference = request.manifest_partition.as_ref().and_then(|part| part.accepted_snapshot.as_ref())
        .ok_or("Partition plan lacks original accepted membership")?;
    let root = base.as_ref();
    let mut selected: Vec<(String, Option<u64>)> = Vec::with_capacity(requirements.len());
    for requirement in requirements {
        if requirement.base.is_some() {
            return Err("Read plan requires a root-local partition selection".into());
        }
        let relative = requirement
            .path
            .as_ref()
            .strip_prefix(root)
            .and_then(|rest| rest.strip_prefix('/'))
            .filter(|relative| !relative.is_empty())
            .ok_or("Selected object lies outside its accepted dataset root")?;
        if relative == reference.manifest_relative_path {
            return Err("Selected object collides with its accepted manifest".into());
        }
        selected.push((relative.to_owned(), requirement.expected_bytes));
    }
    // The Worker compares these paths in UTF-16 code-unit order and rejects
    // any repeat, so order and verify them with the same comparator.
    selected.sort_by(|left, right| left.0.encode_utf16().cmp(right.0.encode_utf16()));
    if selected.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err("Selected partition objects repeat".into());
    }
    let objects = selected
        .into_iter()
        .map(|(relative_path, expected_size_bytes)| LancePartitionObjectRequirement {
            relative_path,
            expected_size_bytes,
        })
        .collect();
    Ok(Planned {
        manifest_partition: request.manifest_partition.clone(),
        physical_projection: request.physical_projection.clone(),
        objects,
        sdk_joined: true,
        blob_field,
    }
    .encode_to_vec())
}

/// Resolve the SDK-selected physical objects of one accepted manifest partition.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_plan_partition_read(
    storage: *const crate::modern_storage_ffi::LanceCStorage,
    request: *const u8,
    request_len: usize,
    out_result: *mut crate::modern_storage_ffi::LanceCBuffer,
) -> i32 {
    crate::modern_read_ffi::ffi(-1, || {
        let storage = unsafe { storage.as_ref() }
            .ok_or("Partition read planning requires storage authority")?;
        if request.is_null()
            || request_len == 0
            || request_len > MAX_REQUEST_BYTES
            || out_result.is_null()
        {
            return Err("Partition read planning requires bounded request and output".into());
        }
        let context = storage.context();
        let bytes = unsafe { std::slice::from_raw_parts(request, request_len) };
        let planned = context.runtime().block_on(plan(context, bytes))?;
        unsafe { std::ptr::write(out_result, crate::modern_storage_ffi::into_c_buffer(planned)); }
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::canonical::pangrova::protocol::v2::{
        Checksum, DatasetPlanPartitionReadRequest, DatasetPlanPartitionReadResult,
        LancePartitionObjectRequirement,
    };

    fn sha256(digest: u8) -> Checksum {
        Checksum {
            algorithm: Algorithm::Sha256 as i32,
            digest: vec![digest; 32],
        }
    }

    #[test]
    fn requires_a_bounded_unique_physical_projection() {
        assert!(require_projection(&[]).is_err());
        assert!(require_projection(&["a".to_owned(), "a".to_owned()]).is_err());
        assert!(require_projection(&["a".repeat(MAX_COLUMN_BYTES + 1)]).is_err());
        assert!(require_projection(&vec!["a".to_owned(); MAX_PROJECTION + 1]).is_err());
        assert!(require_projection(&["a".to_owned(), "b".to_owned()]).is_ok());
    }

    #[test]
    fn blob_field_zero_is_distinct_from_projection_or_absence() {
        let mut request = Request {
            blob_field_id: Some(0), metadata_budget_bytes: MAX_BLOB_OBSERVATION_BYTES, ..Default::default()
        };
        assert!(require_selection(&request).is_ok());
        request.metadata_budget_bytes += 1;
        assert!(require_selection(&request).is_err());
        request.metadata_budget_bytes = 1;
        request.physical_projection.push("payload".into());
        assert!(require_selection(&request).is_err());
        request.physical_projection.clear();
        request.blob_field_id = Some(-1);
        assert!(require_selection(&request).is_err());
        request.blob_field_id = None;
        assert!(require_selection(&request).is_err());
    }

    #[test]
    fn requires_an_exact_sha256_accepted_digest() {
        assert!(digest32(None).is_err());
        assert!(digest32(Some(&Checksum {
            algorithm: Algorithm::Sha256 as i32,
            digest: vec![0u8; 31],
        }))
        .is_err());
        assert!(digest32(Some(&Checksum {
            algorithm: 0,
            digest: vec![0u8; 32],
        }))
        .is_err());
        assert_eq!(digest32(Some(&sha256(7))).unwrap(), [7u8; 32]);
    }

    #[test]
    fn rejects_a_request_without_its_accepted_manifest_partition() {
        let storage = StorageContext::test_local("/warehouse/table.lance");
        let request = DatasetPlanPartitionReadRequest::default();
        let planned = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(plan(&storage, &request.encode_to_vec()));
        assert!(planned.is_err());
    }

    #[test]
    fn encodes_the_accepted_partition_and_projection_verbatim() {
        let planned = DatasetPlanPartitionReadResult {
            manifest_partition: None,
            physical_projection: vec!["a".to_owned()],
            objects: vec![LancePartitionObjectRequirement {
                relative_path: "data/a.lance".to_owned(),
                expected_size_bytes: Some(17),
            }],
            sdk_joined: true,
            blob_field: None,
        };
        let decoded = DatasetPlanPartitionReadResult::decode(planned.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.sdk_joined);
        assert_eq!(decoded.physical_projection, vec!["a".to_owned()]);
        assert_eq!(decoded.objects.len(), 1);
        assert_eq!(decoded.objects[0].relative_path, "data/a.lance");
        assert_eq!(decoded.objects[0].expected_size_bytes, Some(17));
    }
}
