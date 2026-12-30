//! Canonical manifest partition metadata and exact single-partition readers.
use crate::{
    table::managed_reference::{remaining_commit_time, validate},
    storage::execution_context::StorageContext,
};
#[cfg(not(pangrova_sdk_modern_storage))]
use crate::{canonical_schema_fingerprint, managed};
#[cfg(pangrova_sdk_modern_storage)]
use crate::read::managed as managed;
use arrow_schema::Schema;
#[cfg(not(pangrova_sdk_modern_storage))]
use futures::StreamExt;
#[cfg(not(pangrova_sdk_modern_storage))]
use lance_io::stream::BatchStream;
#[cfg(not(pangrova_sdk_modern_storage))]
use lance::Dataset;
use lance_table::format::Fragment;
use prost::Message;

pub(crate) use crate::canonical::pangrova::protocol::v2::ScanPartitionDetail as Partition;
use crate::canonical::pangrova::protocol::v2::{
    checksum::Algorithm, Checksum as CanonicalChecksum, DatasetScanPartitionsRequest as Request,
    DatasetScanPartitionsResult as Page,
};

fn checksum(bytes: &[u8]) -> CanonicalChecksum {
    CanonicalChecksum {
        algorithm: Algorithm::Sha256 as i32,
        digest: bytes.to_vec(),
    }
}

fn require_checksum(value: Option<&CanonicalChecksum>, expected: &[u8]) -> Result<(), String> {
    if !value.is_some_and(|value| {
        value.algorithm == Algorithm::Sha256 as i32 && value.digest == expected
    }) {
        return Err(
            "Partition manifest or physical schema fingerprint differs from the pinned dataset"
                .into(),
        );
    }
    Ok(())
}

pub(crate) async fn enumerate(storage: &StorageContext, bytes: &[u8]) -> Result<Vec<u8>, String> {
    let request =
        Request::decode(bytes).map_err(|_| "Malformed canonical dataset partition request")?;
    if request.protected_manifest_input.is_some() || request.ordinary_scalar_manifest.is_some() || request.quality_manifest.is_some() {
        return Err("Protected manifest observation cannot borrow a storage authority".into());
    }
    if request.original_oss_blob_owner.is_some() || request.original_oss_selected_owner.is_some() {
        return Err("Original OSS held-media metadata requires its separate joined owner".into());
    }
    if request.version == 0
        || request.page_size == 0
        || request.page_size > 256
        || request.catalog.is_none()
        || request
            .security
            .as_ref()
            .is_none_or(|value| value.tenant_id.is_empty() || value.principal.is_empty())
    {
        return Err("Dataset scan requires an exact bounded manifest page request".into());
    }
    storage.require_binding(
        request.catalog.as_ref().unwrap(),
        &request.security.as_ref().unwrap().tenant_id,
    )?;
    storage.require_uri(&request.dataset_uri, None)?;
    let reference = request.accepted_snapshot.as_ref().ok_or("Dataset scan lacks accepted membership")?;
    validate(reference, &request.dataset_uri, request.version)?;
    if reference.catalog != request.catalog || reference.tenant_id != request.security.as_ref().unwrap().tenant_id
        || reference.physical_schema_sha256 != request.physical_schema_sha256 {
        return Err("Dataset scan differs from its accepted identity, deployment or schema".into());
    }
    let remaining = remaining_commit_time(request.deadline_epoch_ms)?;
    if request.original_oss_blob_location.is_some() {
        return Err("OSS Blob location requires its independent joined read owner".into());
    }
    if request.include_original_fields && request.delete_selection.is_some() {
        return Err("Row selection cannot request a separate schema observation".into());
    }
    if (request.include_original_fields || request.delete_selection.is_some())
        && (reference.exact_revision_scope_sha256.is_empty()
        || !request.dataset_uri.starts_with("s3://") || request.page_size != 1
        || request.has_cursor || request.after_partition_id != 0) {
        return Err("Original schema or row selection requires the retained first S3 manifest page".into());
    }
    if !reference.exact_revision_scope_sha256.is_empty() {
        if request.retained_manifest.is_none() || !(1..=8 * 1024 * 1024).contains(&request.metadata_budget_bytes)
            || (!request.has_cursor && request.after_partition_id != 0) {
            return Err("Retained partition page requires the original manifest receipt and a bounded grant".into());
        }
        #[cfg(feature = "official-candidate")]
        return enumerate_retained(storage, &request).await;
        #[cfg(not(feature = "official-candidate"))]
        return Err("Retained partition enumeration requires its joined native reader".into());
    }
    if request.retained_manifest.is_some() || request.metadata_budget_bytes != 0 {
        return Err("Ordinary partition enumeration cannot consume retained read authority".into());
    }
    tokio::time::timeout(remaining, enumerate_page(storage, request))
        .await
        .map_err(|_| "Dataset manifest enumeration deadline exceeded".to_owned())?
}

#[cfg(feature = "official-candidate")]
async fn enumerate_retained(storage: &StorageContext, request: &Request) -> Result<Vec<u8>, String> {
    use crate::{storage::joined_owner::JoinedReadTask, table::snapshot::SnapshotReadSession,
        blob::retained_source::{joined_source, manifest_input}};
    let reference = request.accepted_snapshot.as_ref().ok_or("Missing retained snapshot")?;
    let receipt = request.retained_manifest.as_ref().ok_or("Missing retained manifest receipt")?;
    storage.require_source_revision_scope(&reference.dataset_uri, &reference.exact_revision_scope_sha256)?;
    let task = std::sync::Arc::new(JoinedReadTask::default());
    let source = joined_source(storage, reference, request.deadline_epoch_ms, request.metadata_budget_bytes, task.clone())?;
    let result = async {
        let input = manifest_input(&source, reference, receipt).await?;
        if let Some(selection) = request.delete_selection.as_ref() {
            let (page, rows) = select_rows(input, receipt, selection, request.metadata_budget_bytes,
                async |member| source.open(member).await).await?;
            Ok((page, Vec::new(), None, Some(rows)))
        } else if request.include_original_fields {
            SnapshotReadSession::retained_partition_page_with_fields(input, request.metadata_budget_bytes)
                .await.map(|(page, fields, next)| (page, fields, next, None))
                .map_err(|error| error.to_string())
        } else {
            SnapshotReadSession::retained_partition_page(input, request.has_cursor.then_some(request.after_partition_id),
                request.page_size as usize, request.metadata_budget_bytes).await
                .map(|page| (page, Vec::new(), None, None)).map_err(|error| error.to_string())
        }
    }.await;
    // Never drop a timed-out future around this owner. Join entered provider
    // calls before returning metadata, even on a failed/expired request.
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(request.deadline_epoch_ms)?;
    let (page, original_fields, next_field_id, selected_rows) = result?;
    let consumed = request.metadata_budget_bytes.checked_sub(source.remaining_read_bytes())
        .filter(|bytes| *bytes >= reference.size_bytes)
        .ok_or("Joined retained manifest read did not account for its complete original bytes")?;
    let manifest = Some(checksum(&page.manifest_sha256));
    let partitions = page.partitions.into_iter().map(|entry| Partition { protected_lance_scalar_read: None, protected_lance_sql_pin: Vec::new(), ordinary_lance_scalar_read:None, ordinary_lance_scalar_pin:Vec::new(), lance_quality_read:None, lance_quality_pin:Vec::new(),
        partition_id: entry.partition_id, physical_rows: entry.physical_rows,
        manifest_sha256: manifest.clone(), physical_schema_sha256: reference.physical_schema_sha256.clone(),
        accepted_snapshot: Some(reference.clone()), exact_read_receipts: None, external_lance: None,
        visible_rows: entry.visible_rows,
    }).collect();
    Ok(Page {
        version: page.version, manifest_sha256: manifest, physical_schema_sha256: reference.physical_schema_sha256.clone(),
        total_partitions: page.total_partitions as u64, partitions,
        has_more: page.next_partition_id.is_some(), next_partition_id: page.next_partition_id.unwrap_or(0),
        accepted_snapshot: Some(reference.clone()), retained_manifest: Some(receipt.clone()),
        retained_metadata_read_bytes: Some(consumed),
        next_field_id, selected_rows, original_oss_blob_location: None,
        original_fields: original_fields.into_iter().map(|field|
            crate::canonical::pangrova::protocol::v2::LanceOriginalSourceField {
                field_id: Some(field.field_id), name: field.name,
            }).collect(),
    }.encode_to_vec())
}

/// One bounded selection over the complete immutable receipt set. The same joined
/// owner charges the manifest, data and deletion reads to one provider grant.
#[cfg(feature = "official-candidate")]
pub(crate) async fn select_rows(
    mut input: crate::table::snapshot::SnapshotReadInput,
    manifest: &crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt,
    selection: &crate::canonical::pangrova::protocol::v2::LanceDeleteSelection,
    budget: u64,
    mut open: impl AsyncFnMut(&crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt)
        -> Result<crate::storage::exact_object::ExactObject, String>,
) -> Result<(crate::table::snapshot::ManifestPartitionPage,
    crate::canonical::pangrova::protocol::v2::LanceSelectedStableRows), String> {
    use crate::{
        canonical::pangrova::protocol::v2::{lance_delete_selection::Predicate, LanceSelectedStableRows},
        table::snapshot::{MAX_PARTITION_REQUIREMENTS, MAX_PARTITION_REQUIREMENT_BYTES, SnapshotReadSession},
        blob::retained_source::digest32,
    };
    let predicate = match selection.predicate.as_ref() {
        Some(Predicate::AllVisible(true)) => None,
        Some(Predicate::BigintEquality(eq)) if !eq.field_name.is_empty() && eq.field_name.len() <= 1024 =>
            Some((eq.field_name.as_str(), eq.value)),
        _ => return Err("Row selection requires an explicit bounded predicate".into()),
    };
    let receipts = selection.receipts.as_ref().ok_or("Missing original row selection receipts")?;
    crate::table::managed_reference::require_legacy_receipts(receipts)?;
    if receipts.manifest.as_ref() != Some(manifest)
        || receipts.objects.len() > MAX_PARTITION_REQUIREMENTS
        || receipts.complete_data_objects != receipts.objects.len() as u64
        || !receipts.physical_projection.is_empty()
        || digest32(receipts.selected_membership_sha256.as_ref())? != digest32(receipts.complete_membership_sha256.as_ref())?
    {
        return Err("Row selection requires its complete accepted source".into());
    }
    let mut paths = MAX_PARTITION_REQUIREMENT_BYTES;
    for receipt in &receipts.objects {
        paths = paths.checked_sub(receipt.relative_path.len()).ok_or("Row selection exceeds path budget")?;
        let object = open(receipt).await?;
        if object.location() == input.manifest.location()
            || input.objects.insert((None, object.location().clone()), object).is_some()
        {
            return Err("Row selection repeats a physical receipt".into());
        }
    }
    let session = SnapshotReadSession::open(input, 4096, budget, 8 << 20).await.map_err(|e| e.to_string())?;
    let (visible_rows, stable_row_ids) = session.select_delete_rows(predicate).await.map_err(|e| e.to_string())?;
    let page = session.partition_page(None, 1).map_err(|e| e.to_string())?;
    Ok((page, LanceSelectedStableRows { visible_rows, stable_row_ids }))
}

async fn enumerate_page(storage: &StorageContext, request: Request) -> Result<Vec<u8>, String> {
    let reference = request.accepted_snapshot.as_ref().ok_or("Dataset scan lacks accepted membership")?;
    let dataset = managed::open(storage, reference).await?;
    let schema: Schema = dataset.schema().into();
    #[cfg(not(pangrova_sdk_modern_storage))]
    let schema = canonical_schema_fingerprint(&schema);
    #[cfg(pangrova_sdk_modern_storage)]
    let schema = crate::read::physical_file::legacy_digest(&schema).map_err(|error| error.to_string())?;
    require_checksum(request.physical_schema_sha256.as_ref(), &schema)?;
    let manifest = reference.manifest_sha256.as_ref().unwrap().digest.as_slice();
    let fragments = dataset.manifest().fragments.as_slice();
    let total_partitions = fragments.len() as u64;
    let (selected, has_more) = fragment_page(
        fragments,
        request.has_cursor.then_some(request.after_partition_id),
        request.page_size as usize,
    )?;
    let manifest_inline_visibility =
        crate::read::row_visibility::manifest_has_inline_visibility(dataset.manifest());
    let metadata = crate::storage::exact_object::MetadataReadBudget::new(crate::read::physical_file::METADATA_BUDGET);
    let partitions: Result<Vec<_>, String> = selected
        .iter()
        .map(|fragment| {
            Ok(Partition { protected_lance_scalar_read: None, protected_lance_sql_pin: Vec::new(), ordinary_lance_scalar_read:None, ordinary_lance_scalar_pin:Vec::new(), lance_quality_read:None, lance_quality_pin:Vec::new(),
                partition_id: fragment.id,
                physical_rows: fragment
                    .physical_rows
                    .ok_or("Manifest partition lacks its physical row bounds")?
                    as u64,
                manifest_sha256: Some(checksum(&manifest)),
                physical_schema_sha256: Some(checksum(&schema)),
                accepted_snapshot: Some(reference.clone()),
                exact_read_receipts: None, external_lance: None,
                visible_rows: manifest_inline_visibility.then(|| {
                    crate::read::row_visibility::manifest_partition_visible_rows(
                        fragment, dataset.manifest().version, &metadata)
                }).transpose().map_err(|error| error.to_string())?,
            })
        })
        .collect();
    let partitions = partitions?;
    let next_partition_id = if has_more {
        partitions
            .last()
            .ok_or("Empty continuation page")?
            .partition_id
    } else {
        0
    };
    Ok(Page {
        version: request.version,
        manifest_sha256: Some(checksum(&manifest)),
        physical_schema_sha256: Some(checksum(&schema)),
        total_partitions,
        partitions,
        has_more,
        next_partition_id,
        accepted_snapshot: Some(reference.clone()),
        retained_manifest: None,
        retained_metadata_read_bytes: None,
        original_fields: Vec::new(), next_field_id: None, selected_rows: None, original_oss_blob_location: None,
    }
    .encode_to_vec())
}

/// The SDK manifest stores fragments in ID order, with gaps allowed. Borrow its
/// bounded page directly; sorting a second full manifest on every RPC is redundant
/// and would conceal a malformed manifest order. Validate once before searching.
fn fragment_page(
    fragments: &[Fragment],
    after: Option<u64>,
    page_size: usize,
) -> Result<(&[Fragment], bool), String> {
    // Preserve the original legacy request-validation order.
    if page_size == 0 || page_size > 256 {
        return Err("Dataset partition page size violates its bound".into());
    }
    crate::read::fragment_page::require_ordered_fragments(fragments)?;
    crate::read::fragment_page::ordered_fragment_page(fragments, after, page_size)
}

#[cfg(not(pangrova_sdk_modern_storage))]
pub(crate) async fn select(
    storage: &StorageContext,
    uri: &str,
    version: u64,
    dataset: &Dataset,
    partition: &Partition,
) -> Result<Fragment, String> {
    if partition.exact_read_receipts.is_some() {
        return Err("Modern exact read receipts require the qualified modern reader".into());
    }
    let reference = partition.accepted_snapshot.as_ref().ok_or("Scan partition lacks accepted membership")?;
    managed::validate(reference, uri, version)?;
    storage.require_binding(reference.catalog.as_ref().unwrap(), &reference.tenant_id)?;
    if dataset.version().version != reference.version || dataset.manifest().tag.as_ref() != Some(&reference.membership_id) {
        return Err("Reader Dataset differs from accepted membership".into());
    }
    select_manifest_fragment(dataset, reference.version,
        &reference.manifest_sha256.as_ref().unwrap().digest, partition)
}

/// Physical SDK metadata validation after the caller has established snapshot authority.
/// This function cannot open a Dataset or establish accepted source membership.
#[cfg(not(pangrova_sdk_modern_storage))]
pub(crate) fn select_manifest_fragment(dataset: &Dataset, version: u64, manifest_digest: &[u8],
        partition: &Partition) -> Result<Fragment, String> {
    if dataset.version().version != version {
        return Err("Dataset version differs from its pinned manifest".into());
    }
    let schema: Schema = dataset.schema().into();
    require_checksum(partition.physical_schema_sha256.as_ref(), &canonical_schema_fingerprint(&schema))?;
    require_checksum(partition.manifest_sha256.as_ref(), manifest_digest)?;
    let mut matches = dataset
        .manifest()
        .fragments
        .iter()
        .filter(|fragment| fragment.id == partition.partition_id);
    let fragment = matches
        .next()
        .ok_or("Scan partition is absent from the pinned manifest")?;
    if matches.next().is_some()
        || fragment.physical_rows.map(|rows| rows as u64) != Some(partition.physical_rows)
    {
        return Err(
            "Scan partition ID or physical row bounds differ from the pinned manifest".into(),
        );
    }
    Ok(fragment.clone())
}

/// Starts the single physical partition scanner used by the accepted reader.
/// Snapshot identity and catalog authorization remain the caller's mandatory admission.
#[cfg(not(pangrova_sdk_modern_storage))]
pub(crate) async fn start_dataset_scan(dataset: &Dataset, partition: &Fragment,
        columns: Option<&[String]>) -> Result<BatchStream, String> {
    let mut scanner = dataset.scan();
    scanner.with_fragments(vec![partition.clone()]);
    if crate::read::scan_identity::requested(columns) {
        let schema: Schema = dataset.schema().into();
        if schema.index_of(crate::read::scan_identity::POSITION).is_ok()
                || schema.index_of(lance_core::ROW_ADDR).is_ok() {
            return Err("Dataset schema collides with reserved physical identity metadata".into());
        }
        scanner.with_row_address().scan_in_order(true).use_scalar_index(false);
    }
    if let Some(columns) = columns {
        let projected: Vec<&str> = columns.iter()
            .filter(|column| column.as_str() != crate::read::scan_identity::POSITION)
            .map(String::as_str).collect();
        scanner.project(&projected).map_err(|error| format!("projection error: {error}"))?;
    }
    scanner.batch_size(8192);
    scanner.try_into_stream().await.map(|stream| stream.boxed())
        .map_err(|error| format!("scan error: {error}"))
}

/// Shares Arrow buffers while preserving the caller's current batch limit and remainder.
#[cfg(not(pangrova_sdk_modern_storage))]
pub(crate) use crate::read::reader_output::bounded_batch;

#[cfg(all(test, not(pangrova_sdk_modern_storage)))]
mod tests;
