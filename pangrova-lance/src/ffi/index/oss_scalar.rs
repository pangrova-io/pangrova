//! Single reserved BTree only. OSS operations borrow the original Worker V4
//! session. No credential, registry lookup or general-purpose URI reader crosses the ABI.
use super::*;
use crate::{
    storage::joined_owner::native_owner::{open_original_ordinary, LanceCJoinedReadOwner},
    table::managed_reference::{exact_managed_oss_root, original_ordinary_object},
    table::snapshot::scalar_index_build::OfficialIndexOutput,
};
use object_store::path::Path;
use std::{collections::HashMap, ffi::c_void};

pub(super) fn index_root(source: &AcceptedSourceSnapshotRef, scalar: bool) -> Result<(Provider, Path)> {
    if scalar && source.dataset_uri.starts_with("oss://") {
        return Ok((Provider::Oss, exact_managed_oss_root(source)?));
    }
    Ok((Provider::S3, exact_managed_root(source)?))
}

pub(super) enum ScalarRead<'a> {
    S3(&'a StorageContext),
    Oss(&'a mut [LanceCJoinedReadOwner]),
}

pub(super) enum ScalarSource<'a> {
    S3(RetainedSource<'a>),
    Oss { root: Path, opened: HashMap<String, (LanceReadObjectReceipt, ExactObject)> },
}

impl<'a> ScalarRead<'a> {
    pub(super) async fn source(self, accepted: &'a AcceptedSourceSnapshotRef,
        original: &LanceScalarIndexPrepareRequest, observer: Option<&LanceScalarIndexObserveRequest>,
        task: Arc<JoinedReadTask>) -> Result<ScalarSource<'a>> {
        let slots = match self {
            Self::S3(storage) => {
                exact_managed_root(accepted)?;
                storage.require_binding(original.catalog.as_ref().ok_or("Missing index catalog")?, &accepted.tenant_id)?;
                storage.require_uri(&accepted.dataset_uri, Some(&accepted.tenant_id))?;
                storage.require_source_revision_scope(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256)?;
                let (deadline, budget) = observer.map(|r| (r.deadline_epoch_ms, r.object_read_budget_bytes))
                    .unwrap_or((original.deadline_epoch_ms, original.source_read_budget_bytes));
                return joined_source(storage, accepted, deadline, budget, task).map(ScalarSource::S3);
            }
            Self::Oss(slots) => slots,
        };
        let root = exact_managed_oss_root(accepted)?;
        let base = original.exact_receipts.as_ref().ok_or("Missing original OSS BTree source")?;
        crate::table::managed_reference::require_legacy_receipts(base)?;
        let mut receipts = vec![base.manifest.as_ref().ok_or("Missing original OSS BTree manifest")?];
        receipts.extend(&base.objects);
        if let Some(request) = observer {
            receipts.extend(&request.index_members);
            receipts.push(request.manifest.as_ref().ok_or("Missing OSS BTree candidate manifest")?);
            receipts.push(request.transaction.as_ref().ok_or("Missing OSS BTree candidate transaction")?);
        }
        if slots.len() != receipts.len() {
            return Err("OSS BTree owner roster differs from the exact request".into());
        }
        let mut opened = HashMap::new();
        for (receipt, slot) in receipts.into_iter().zip(slots) {
            let object = original_ordinary_object(&root, &accepted.exact_revision_scope_sha256, Provider::Oss, receipt)?;
            let reader = open_original_ordinary(&task, &object, slot).await?;
            if opened.insert(receipt.relative_path.clone(), (receipt.clone(), reader)).is_some() {
                return Err("Repeated OSS BTree object path".into());
            }
        }
        Ok(ScalarSource::Oss { root, opened })
    }
}

impl ScalarSource<'_> {
    pub(super) fn root(&self) -> &Path {
        match self {
            Self::S3(source) => &source.root,
            Self::Oss { root, .. } => root,
        }
    }

    pub(super) async fn open(&self, receipt: &LanceReadObjectReceipt) -> Result<ExactObject> {
        match self {
            Self::S3(source) => source.open(receipt).await,
            Self::Oss { opened, .. } => opened.get(&receipt.relative_path)
                .filter(|(bound, _)| bound == receipt).map(|(_, reader)| reader.clone())
                .ok_or_else(|| "Changed original OSS BTree receipt".into()),
        }
    }

    pub(super) async fn open_original(&self, original: &LanceScalarIndexPrepareRequest,
        accepted: &AcceptedSourceSnapshotRef, decoded: usize, task: &Arc<JoinedReadTask>)
        -> Result<Arc<SnapshotReadSession>> {
        let receipts = original.exact_receipts.as_ref().ok_or("Missing BTree source")?;
        crate::table::managed_reference::require_legacy_receipts(receipts)?;
        let mut objects = HashMap::new();
        for receipt in &receipts.objects {
            let object = self.open(receipt).await?;
            objects.insert((None, object.location().clone()), object);
        }
        SnapshotReadSession::open_joined(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: accepted.membership_id.clone(),
                schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())? },
            version: accepted.version, manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
            manifest: self.open(receipts.manifest.as_ref().ok_or("Missing BTree manifest")?).await?,
            dataset_root: self.root().clone(), bases: HashMap::new(), objects,
        }, task, original.expected_rows, original.metadata_budget_bytes, decoded).await.map_err(|e| e.to_string())
    }
}

pub(super) enum ScalarPut<'a> {
    S3(&'a StorageContext),
    Oss(OssPut),
}

impl ScalarPut<'_> {
    pub(super) fn require_route(&self, accepted: &AcceptedSourceSnapshotRef) -> Result<()> {
        match self {
            Self::S3(_) => exact_managed_root(accepted)?,
            Self::Oss(_) => exact_managed_oss_root(accepted)?,
        };
        Ok(())
    }
}

type Write = unsafe extern "C" fn(*mut c_void, *const u8, usize, *mut u8, usize) -> usize;
pub(super) struct OssPut { context: *mut c_void, write: Option<Write> }

impl OssPut {
    pub(super) fn transfer(self, source: &AcceptedSourceSnapshotRef, output: &OfficialIndexOutput,
        mut payload: OwnedPayload, deadline: u64, released: &mut Option<Arc<AtomicBool>>)
        -> Result<ClosedIndexMemberReceipt> {
        let write = self.write.ok_or("Missing original OSS BTree PUT")?;
        if self.context.is_null() { return Err("Missing original OSS V4 owner".into()); }
        fill_index_payload(output, &mut payload)?;
        if <[u8; 32]>::from(Sha256::digest(payload.as_ref())) != output.sha256 {
            return Err("Closed OSS BTree payload changed".into());
        }
        let root = exact_managed_oss_root(source)?;
        let key = format!("{root}/{}", output.relative);
        remaining_commit_time(deadline)?;
        let mut version = [0u8; 1024];
        // The synchronous Worker callback receives no URI. It owns exactly
        // the member named by the START checked against this sealed stage.
        let size = unsafe { write(self.context, payload.as_ref().as_ptr(), payload.as_ref().len(),
            version.as_mut_ptr(), version.len()) };
        drop(payload);
        *released = Some(Arc::new(AtomicBool::new(true)));
        let actual = version.get(..size).and_then(|v| std::str::from_utf8(v).ok())
            .filter(|v| crate::ffi::source_version::valid_version(v) && !v.contains(' '))
            .ok_or("OSS BTree V4 PUT lacks an immutable version")?;
        Ok(ClosedIndexMemberReceipt {
            revision: ExactObjectRevisionRef { provider: Provider::Oss as i32,
                scope_sha256: source.exact_revision_scope_sha256.clone(), object_key: key,
                version_id: actual.to_owned(), size_bytes: Some(output.size()) },
            content_sha256: checksum(output.sha256), sdk_joined: true,
        })
    }
}

unsafe fn readers<'a>(ptr: *mut LanceCJoinedReadOwner, count: usize) -> Result<ScalarRead<'a>> {
    if ptr.is_null() || count == 0 || count > MAX_PARTITION_REQUIREMENTS + 3 {
        return Err("Missing bounded OSS BTree owners".into());
    }
    let slots = unsafe { slice::from_raw_parts_mut(ptr, count) };
    let mut contexts = HashSet::new();
    if slots.iter().any(|slot| slot.owner.is_null() || !contexts.insert(slot.owner) || slot.stat.is_none()
        || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
        return Err("OSS BTree owners must be distinct and complete".into());
    }
    Ok(ScalarRead::Oss(slots))
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_oss_scalar_index_prepare_from_joined(
    bytes: *const u8, len: usize, owners: *mut LanceCJoinedReadOwner, count: usize,
    options: *const LanceCScalarIndexStageOptions, result: *mut LanceCBuffer,
) -> *mut LanceCScalarIndexStage {
    ffi(ptr::null_mut(), || {
        unsafe { initialize_output(result)?; }
        let options = unsafe { options.as_ref() }.ok_or("Missing OSS scalar stage grants")?;
        if options.spill_directory.is_null() { return Err("Missing original OSS scalar spill".into()); }
        let spill = unsafe { CStr::from_ptr(options.spill_directory) }.to_str().map_err(|e| e.to_string())?;
        let decoded = usize::try_from(options.decoded_bytes).map_err(|e| e.to_string())?;
        let request = decode_prepare(unsafe { canonical_bytes(bytes, len, MAX_PREPARE_BYTES)? })?;
        let stage = runtime()?.block_on(prepare_scalar_stage(unsafe { readers(owners, count)? },
            request, FsPath::new(spill), options.source_read_bytes, options.spill_bytes, decoded))?;
        unsafe { *result = into_c_buffer(stage.response.encode_to_vec()); }
        Ok(Box::into_raw(Box::new(LanceCScalarIndexStage { stage })))
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_oss_scalar_index_member_put(
    stage: *mut LanceCScalarIndexStage, bytes: *const u8, len: usize, payload: NativePayload,
    context: *mut c_void, write: Option<Write>, result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let payload = if payload.data.is_null() && payload.len == 0 && payload.owner.is_null() && payload.release.is_none() {
            None
        } else {
            Some(unsafe { OwnedPayload::take(payload)? })
        };
        unsafe { initialize_output(result)?; }
        let request = decode_member_put(unsafe { canonical_bytes(bytes, len, 2 * MAX_PREPARE_BYTES)? })?;
        if request.acknowledged_revision.is_some() != (write.is_none() && context.is_null()) {
            return Err("Only an original OSS START may receive a provider writer".into());
        }
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original OSS scalar stage")?;
        let actual = stage.stage.put_member(ScalarPut::Oss(OssPut { context, write }), &request, payload)?;
        unsafe { *result = into_c_buffer(actual.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_oss_scalar_index_observe_from_joined(
    bytes: *const u8, len: usize, owners: *mut LanceCJoinedReadOwner, count: usize,
    read_bytes: u64, decoded: u64, result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        unsafe { initialize_output(result)?; }
        let request = decode_observe(unsafe { canonical_bytes(bytes, len, 2 * MAX_PREPARE_BYTES)? })?;
        let decoded = usize::try_from(decoded).map_err(|e| e.to_string())?;
        let actual = runtime()?.block_on(observe_scalar_index(unsafe { readers(owners, count)? },
            &request, read_bytes, decoded))?;
        unsafe { *result = into_c_buffer(actual.encode_to_vec()); }
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{CatalogExecutionBinding, LancePartitionReadReceipts, SecurityContext};

    #[test]
    fn oss_scalar_admission_requires_reserved_provider_scope_and_original_membership() {
        let member = "7".repeat(64);
        let source = AcceptedSourceSnapshotRef {
            dataset_uri: "oss://bucket/original".into(), table_id: "table".into(),
            catalog: Some(CatalogExecutionBinding { catalog_revision: 1, ..Default::default() }),
            table_generation: 1, tenant_id: "tenant".into(), version: 7, accepted_origin_catalog_revision: 1,
            manifest_relative_path: format!("_pangrova/prepared/{member}.manifest"), membership_id: member,
            manifest_sha256: Some(checksum([1; 32])), physical_schema_sha256: Some(checksum([2; 32])),
            size_bytes: 10, naming_scheme: "V2".into(), exact_revision_scope_sha256: vec![3; 32],
            ..Default::default()
        };
        let receipt = |relative: &str| LanceReadObjectReceipt {
            relative_path: relative.into(), content_sha256: Some(checksum([1; 32])),
            revision: Some(ExactObjectRevisionRef { provider: Provider::Oss as i32,
                scope_sha256: vec![3; 32], object_key: format!("original/{relative}"),
                version_id: "original-v1".into(), size_bytes: Some(10), ..Default::default() }),
        };
        let objects = vec![receipt("data/one.lance")];
        let seal = checksum(lance_object_membership_digest(&source.dataset_uri,
            &source.exact_revision_scope_sha256, &objects).unwrap());
        let request = LanceScalarIndexPrepareRequest {
            catalog: source.catalog.clone(), accepted_source: Some(source.clone()),
            security: Some(SecurityContext { tenant_id: source.tenant_id.clone(), ..Default::default() }),
            source_read_budget_bytes: 20,
            exact_receipts: Some(LancePartitionReadReceipts {
                manifest: Some(receipt(&source.manifest_relative_path)), objects, complete_data_objects: 1,
                complete_membership_sha256: Some(seal.clone()), selected_membership_sha256: Some(seal),
                ..Default::default()
            }), ..Default::default()
        };
        assert!(require_complete_original(&request).is_ok());
        assert!(index_root(&source, false).is_err());
        for mode in 0..7 {
            let mut forged = request.clone();
            let receipts = forged.exact_receipts.as_mut().unwrap();
            let revision = receipts.objects[0].revision.as_mut().unwrap();
            match mode {
                0 => revision.provider = Provider::S3 as i32,
                1 => revision.scope_sha256[0] ^= 1,
                2 => revision.version_id.push('x'),
                3 => receipts.manifest.as_mut().unwrap().revision.as_mut().unwrap().provider = Provider::S3 as i32,
                4 => forged.second_segment_uuid = "unissued".into(),
                5 => forged.source_read_budget_bytes = 19,
                _ => forged.sdk_fragments.push(Default::default()),
            }
            assert!(require_complete_original(&forged).is_err());
        }
    }
}
