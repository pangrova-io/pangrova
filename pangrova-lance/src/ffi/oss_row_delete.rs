//! Stable DELETE over original Worker V4 owners. No Dataset URI lookup, SDK
//! registry fallback, provider credential handling or candidate PUT lives here.
use super::*;
use std::{collections::{HashMap, HashSet}, sync::Arc};
use crate::{
    canonical::pangrova::protocol::v2::{
        exact_object_revision_ref::Provider, AcceptedSourceSnapshotRef, DatasetScanPartitionsRequest,
        DatasetScanPartitionsResult, LancePartitionReadReceipts, LanceReadObjectReceipt,
        ObserveRowDeletionRequest, ObserveRowDeletionResult, RuntimeCommandType, ScanPartitionDetail,
    },
    storage::exact_object::ExactObject,
    storage::joined_owner::{native_owner::{open_original_ordinary, LanceCJoinedReadOwner}, JoinedReadTask},
    table::managed_reference::{exact_managed_oss_root, lance_object_membership_digest, original_ordinary_object},
    write::mutation_source::open_complete_selection,
    table::snapshot::{ReadMembership, SnapshotReadInput, MAX_PARTITION_REQUIREMENTS},
};
use object_store::path::Path;

type Result<T> = std::result::Result<T, String>;
const MAX_METADATA: u64 = 8 << 20;

struct Inputs<'a> {
    task: Arc<JoinedReadTask>,
    owners: std::slice::IterMut<'a, LanceCJoinedReadOwner>,
    root: Path,
    scope: Vec<u8>,
}

impl Inputs<'_> {
    async fn open(&mut self, receipt: &LanceReadObjectReceipt) -> Result<ExactObject> {
        let object = original_ordinary_object(&self.root, &self.scope, Provider::Oss, receipt)?;
        open_original_ordinary(&self.task, &object, self.owners.next()
            .ok_or("Missing original OSS deletion reader")?).await
    }

    async fn source(&mut self, request: &PrepareRowDeleteRequest) -> Result<AcceptedMutationSource> {
        let source = request.source.as_ref().ok_or("Missing original deletion source")?;
        let accepted = source.accepted_snapshot.as_ref().ok_or("Missing original deletion snapshot")?;
        if request.dataset_uri != accepted.dataset_uri || request.version != accepted.version {
            return Err("Original OSS deletion source changed".into());
        }
        open_complete_selection(source, request.catalog.as_ref().ok_or("Missing original catalog")?,
            request.security.as_ref().ok_or("Missing original security context")?,
            request.version, digest32(request.manifest_sha256.as_ref())?, self.root.clone(),
            async |receipt| self.open(receipt).await).await
    }

    async fn select(&mut self, request: &DatasetScanPartitionsRequest) -> Result<Vec<u8>> {
        let accepted = request.accepted_snapshot.as_ref().ok_or("Missing OSS selection snapshot")?;
        let manifest = request.retained_manifest.as_ref().ok_or("Missing OSS selection manifest")?;
        let selection = request.delete_selection.as_ref().ok_or("Missing OSS deletion predicate")?;
        if request.catalog != accepted.catalog || request.dataset_uri != accepted.dataset_uri
            || request.version != accepted.version || request.physical_schema_sha256 != accepted.physical_schema_sha256
            || request.security.as_ref().is_none_or(|s| s.tenant_id != accepted.tenant_id || s.principal.is_empty())
            || request.include_original_fields || request.original_oss_blob_owner.is_some()
            || request.protected_manifest_input.is_some() || request.ordinary_scalar_manifest.is_some()
            || request.quality_manifest.is_some()
            || request.original_oss_blob_location.is_some() || request.original_oss_selected_owner.is_none()
            || request.has_cursor || request.after_partition_id != 0 || request.page_size != 1
            || !(accepted.size_bytes..=MAX_METADATA).contains(&request.metadata_budget_bytes)
        {
            return Err("Expected a dedicated OSS DELETE selection on the original bounded snapshot".into());
        }
        let input = SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: accepted.membership_id.clone(),
                schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
            },
            version: accepted.version, manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
            manifest: self.open(manifest).await?, dataset_root: self.root.clone(),
            bases: HashMap::new(), objects: HashMap::new(),
        };
        let (page, rows) = crate::read::scan::select_rows(input, manifest, selection, request.metadata_budget_bytes,
            async |receipt| self.open(receipt).await).await?;
        let partitions = page.partitions.into_iter().map(|entry| ScanPartitionDetail { ordinary_lance_scalar_read:None, ordinary_lance_scalar_pin:Vec::new(), protected_lance_scalar_read: None, protected_lance_sql_pin: Vec::new(), lance_quality_read:None, lance_quality_pin:Vec::new(),
            partition_id: entry.partition_id, physical_rows: entry.physical_rows, visible_rows: entry.visible_rows,
            manifest_sha256: accepted.manifest_sha256.clone(), physical_schema_sha256: accepted.physical_schema_sha256.clone(),
            accepted_snapshot: Some(accepted.clone()), exact_read_receipts: None, external_lance: None,
        }).collect();
        Ok(DatasetScanPartitionsResult {
            version: page.version, manifest_sha256: accepted.manifest_sha256.clone(),
            physical_schema_sha256: accepted.physical_schema_sha256.clone(),
            total_partitions: page.total_partitions as u64, partitions, has_more: page.next_partition_id.is_some(),
            next_partition_id: page.next_partition_id.unwrap_or(0), accepted_snapshot: Some(accepted.clone()),
            retained_manifest: Some(manifest.clone()), selected_rows: Some(rows), ..Default::default()
        }.encode_to_vec())
    }

    async fn observe(&mut self, request: &ObserveRowDeletionRequest) -> Result<Vec<u8>> {
        digest32(request.joined_response_sha256.as_ref())?;
        let preparation = request.preparation.as_ref().ok_or("Missing original OSS deletion preparation")?;
        let accepted = self.source(preparation).await?;
        let manifest = preparation.source.as_ref().and_then(|s| s.exact_receipts.as_ref())
            .and_then(|r| r.manifest.clone()).ok_or("Missing accepted OSS manifest")?;
        let candidate = request.candidate_manifest.as_ref().ok_or("Missing OSS deletion candidate")?;
        let transaction = request.candidate_transaction.as_ref().ok_or("Missing OSS deletion transaction")?;
        let candidate_object = self.open(candidate).await?;
        let transaction_object = self.open(transaction).await?;
        let (base, after, removed_stable_ids) = accepted.session.observe_row_deletion(preparation, manifest,
            candidate_object, candidate.clone(), transaction_object, transaction.clone(), request.candidate_version)
            .await.map_err(|error| error.to_string())?;
        Ok(ObserveRowDeletionResult {
            joined_response_sha256: request.joined_response_sha256.clone(), base: Some(base), candidate: Some(after),
            transaction: Some(transaction.clone()), removed_stable_ids, sdk_joined: true,
        }.encode_to_vec())
    }
}

fn check_members(accepted: &AcceptedSourceSnapshotRef, receipts: &LancePartitionReadReceipts,
        count: usize, observation: bool) -> Result<Path> {
    crate::table::managed_reference::require_legacy_receipts(receipts)?;
    let root = exact_managed_oss_root(accepted)?;
    let scope = &accepted.exact_revision_scope_sha256;
    let manifest = receipts.manifest.as_ref().ok_or("Missing accepted OSS manifest")?;
    if receipts.objects.len() > MAX_PARTITION_REQUIREMENTS
        || receipts.complete_data_objects != receipts.objects.len() as u64
        || !receipts.physical_projection.is_empty()
        || receipts.selected_membership_sha256 != receipts.complete_membership_sha256
        || count != receipts.objects.len() + if observation { 3 } else { 1 }
        || manifest.relative_path != accepted.manifest_relative_path
        || manifest.content_sha256 != accepted.manifest_sha256
        || manifest.revision.as_ref().and_then(|r| r.size_bytes) != Some(accepted.size_bytes)
        || receipts.objects.windows(2).any(|pair| pair[0].relative_path >= pair[1].relative_path)
        || receipts.objects.iter().any(|m| !m.relative_path.starts_with("data/") || !m.relative_path.ends_with(".lance"))
        || digest32(receipts.complete_membership_sha256.as_ref())?
            != lance_object_membership_digest(&accepted.dataset_uri, scope, &receipts.objects)?
    {
        return Err("Expected exactly the original OSS manifest and ordered DATA owners".into());
    }
    for receipt in std::iter::once(manifest).chain(&receipts.objects) {
        original_ordinary_object(&root, scope, Provider::Oss, receipt)?;
    }
    Ok(root)
}

fn canonical<T: Message + Default>(wire: &[u8]) -> Result<T> {
    let request = T::decode(wire).map_err(|e| e.to_string())?;
    if request.encode_to_vec() != wire { return Err("Noncanonical OSS row deletion".into()); }
    Ok(request)
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_oss_row_delete_from_joined(
    operation: i32, bytes: *const u8, len: usize, owners: *mut LanceCJoinedReadOwner,
    count: usize, out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if bytes.is_null() || len == 0 || len > 16 << 20 || owners.is_null() || count == 0
            || count > MAX_PARTITION_REQUIREMENTS + 3 || out.is_null() {
            return Err("Missing bounded OSS row deletion request or readers".into());
        }
        unsafe { *out = LanceCBuffer { data: std::ptr::null_mut(), len: 0, capacity: 0 } };
        let wire = unsafe { std::slice::from_raw_parts(bytes, len) };
        let slots = unsafe { std::slice::from_raw_parts_mut(owners, count) };
        let mut contexts = HashSet::new();
        if slots.iter().any(|slot| slot.owner.is_null() || !contexts.insert(slot.owner) || slot.stat.is_none()
            || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
            return Err("OSS deletion requires distinct complete original owner slots".into());
        }
        let kind = RuntimeCommandType::try_from(operation).map_err(|_| "Unknown OSS deletion command")?;
        let scan;
        let prepared;
        let observation;
        let (selection, preparation, observer) = match kind {
            RuntimeCommandType::DatasetScanPartitions => {
                scan = canonical::<DatasetScanPartitionsRequest>(wire)?;
                (Some(&scan), None, None)
            }
            RuntimeCommandType::PrepareRowDelete => {
                prepared = decode_preparation(wire)?;
                (None, Some(&prepared), None)
            }
            RuntimeCommandType::ObserveRowDeletion => {
                observation = canonical::<ObserveRowDeletionRequest>(wire)?;
                (None, observation.preparation.as_ref(), Some(&observation))
            }
            _ => return Err("Expected only an OSS row deletion command".into()),
        };
        let (snapshot, receipts, deadline) = if let Some(request) = selection {
            (request.accepted_snapshot.as_ref(), request.delete_selection.as_ref()
                .and_then(|s| s.receipts.as_ref()), request.deadline_epoch_ms)
        } else {
            let request = preparation.ok_or("Missing original OSS row request")?;
            let source = request.source.as_ref().ok_or("Missing OSS deletion source")?;
            (source.accepted_snapshot.as_ref(), source.exact_receipts.as_ref(),
                observer.map_or(request.deadline_epoch_ms, |o| o.deadline_epoch_ms))
        };
        let accepted = snapshot.ok_or("Missing accepted OSS deletion snapshot")?;
        let root = check_members(accepted, receipts.ok_or("Missing original OSS receipts")?, count, observer.is_some())?;
        let mut input = Inputs { root, scope: accepted.exact_revision_scope_sha256.clone(),
            task: Arc::new(JoinedReadTask::default()), owners: slots.iter_mut() };
        let encoded = complete_mutation(deadline, async {
            let result = async {
                if let Some(request) = selection { return input.select(request).await; }
                if let Some(request) = observer { return input.observe(request).await; }
                let request = preparation.ok_or("Missing original OSS row preparation")?;
                let source = input.source(request).await?;
                Ok(prepare(source, request).await?.encode_to_vec())
            }.await;
            input.task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        if input.owners.next().is_some() || encoded.is_empty()
            || encoded.len() > if observer.is_some() { 8 << 20 } else { 16 << 20 } {
            return Err("OSS deletion did not close its bounded reader roster".into());
        }
        unsafe { *out = into_c_buffer(encoded) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{
        checksum::Algorithm, CatalogExecutionBinding, Checksum, ExactObjectRevisionRef,
    };

    #[test]
    fn original_oss_delete_demands_complete_distinct_v4_members_and_candidate_slots() {
        let checksum = |bytes| Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: bytes });
        let member = "7".repeat(64);
        let source = AcceptedSourceSnapshotRef {
            dataset_uri: "oss://bucket/original".into(), table_id: "table".into(),
            catalog: Some(CatalogExecutionBinding { catalog_revision: 1, ..Default::default() }),
            table_generation: 1, tenant_id: "tenant".into(), version: 7, accepted_origin_catalog_revision: 1,
            manifest_relative_path: format!("_pangrova/prepared/{member}.manifest"), membership_id: member,
            manifest_sha256: checksum(vec![1; 32]), physical_schema_sha256: checksum(vec![2; 32]),
            size_bytes: 10, naming_scheme: "V2".into(), exact_revision_scope_sha256: vec![3; 32],
            ..Default::default()
        };
        let receipt = |relative: &str| LanceReadObjectReceipt {
            relative_path: relative.into(), content_sha256: checksum(vec![1; 32]),
            revision: Some(ExactObjectRevisionRef {
                provider: Provider::Oss as i32, scope_sha256: vec![3; 32], object_key: format!("original/{relative}"),
                version_id: "original-v1".into(), size_bytes: Some(10), ..Default::default()
            }),
        };
        let members = vec![receipt("data/1.lance"), receipt("data/2.lance")];
        let digest = checksum(lance_object_membership_digest(&source.dataset_uri,
            &source.exact_revision_scope_sha256, &members).unwrap().to_vec());
        let original = LancePartitionReadReceipts {
            manifest: Some(receipt(&source.manifest_relative_path)), objects: members, complete_data_objects: 2,
            complete_membership_sha256: digest.clone(), selected_membership_sha256: digest, ..Default::default()
        };
        assert!(check_members(&source, &original, 3, false).is_ok());
        assert!(check_members(&source, &original, 5, true).is_ok());
        assert!(check_members(&source, &original, 4, true).is_err());
        assert!(check_members(&source, &original, 5, false).is_err());
        for variant in 0..5 {
            let mut changed = original.clone();
            let revision = changed.objects[1].revision.as_mut().unwrap();
            match variant {
                0 => revision.provider = Provider::S3 as i32,
                1 => revision.version_id = "wrong-v2".into(),
                2 => revision.scope_sha256 = vec![9; 32],
                3 => revision.object_key = "other/data/2.lance".into(),
                _ => changed.objects.swap(0, 1),
            }
            assert!(check_members(&source, &changed, 3, false).is_err());
        }
    }
}
