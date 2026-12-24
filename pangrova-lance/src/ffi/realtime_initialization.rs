//! Joined official empty event-table initialization and independent reopen.
//! This layer carries only the original canonical request and exact receipts.
use std::{collections::{HashMap, HashSet}, ffi::c_char, slice, sync::Arc};
use prost::Message;

use crate::{
    canonical::pangrova::protocol::v2::{
        ObserveRealtimeEventInitializationRequest, ObserveRealtimeEventInitializationResult,
        PrepareRealtimeEventInitializationRequest, PrepareRealtimeEventInitializationResult,
    },
    storage::joined_owner::{native_owner::{open_original_ordinary as open_joined_object, LanceCJoinedReadOwner}, JoinedReadTask},
    table::managed_reference::{lance_object_membership_digest, validate_joined_ordinary,
        original_ordinary_object, OriginalOrdinaryObject},
    write::mutation_source::{candidate_evidence, complete_mutation, digest32, validate_intent, AcceptedMutationSource},
    table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES,
        realtime_event_initialization::{observe_initialization, EventInitializationGrant}},
    ffi::reader::ffi,
    ffi::storage::{into_c_buffer, LanceCBuffer},
    write::write_identity::parse_required_string,
};

const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;

fn canonical_request<T: Message + Default>(bytes: &[u8]) -> Result<T, String> {
    let request = T::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Realtime initialization requires canonical request bytes".into());
    }
    Ok(request)
}

fn grant(request: &PrepareRealtimeEventInitializationRequest, source: &crate::write::mutation_source::AcceptedMutationSource)
        -> EventInitializationGrant {
    EventInitializationGrant {
        transaction_uuid: source.transaction_id,
        intent: source.intent.publication_intent_id.clone(),
        timestamp_nanos: u128::from(source.intent.timestamp_epoch_nanos),
        metadata_bytes: source.candidate_budget,
        stage_bytes: request.stage_bytes,
    }
}

const MAX_METADATA_BYTES: u64 = 8 * 1024 * 1024;
const MAX_PHYSICAL_ROWS: u64 = 4096;

struct OriginalEventSource {
    root: object_store::path::Path,
    provider: crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider,
    manifest: OriginalOrdinaryObject,
}

fn original_source(request: &PrepareRealtimeEventInitializationRequest) -> Result<OriginalEventSource, String> {
    let wire = request.source.as_ref().ok_or("Realtime initialization lacks its original source")?;
    let accepted = wire.accepted_snapshot.as_ref().ok_or("Realtime initialization lacks its original accepted snapshot")?;
    let original = wire.exact_receipts.as_ref().ok_or("Realtime initialization lacks its complete inventory")?;
    crate::table::managed_reference::require_legacy_receipts(original)?;
    let security = request.security.as_ref().ok_or("Realtime initialization lacks its original source identity")?;
    let catalog = request.catalog.as_ref().ok_or("Realtime initialization lacks its original catalog")?;
    let provider = crate::table::managed_reference::ordinary_provider(&accepted.dataset_uri)?;
    validate_joined_ordinary(accepted, &accepted.dataset_uri, 1, provider)?;
    let url = url::Url::parse(&accepted.dataset_uri).map_err(|error| error.to_string())?;
    let root = object_store::path::Path::parse(url.path().trim_start_matches('/'))
        .map_err(|error| error.to_string())?;
    let scope = &accepted.exact_revision_scope_sha256;
    let membership = lance_object_membership_digest(&accepted.dataset_uri, scope, &[])?;
    let original_oss = provider == crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider::Oss;
    if (original_oss && (accepted.naming_scheme != "V2"
            || accepted.accepted_origin_catalog_revision != catalog.catalog_revision))
        || accepted.catalog.as_ref() != Some(catalog) || accepted.tenant_id != security.tenant_id
        || security.tenant_id.is_empty() || security.principal.is_empty() || root.as_ref().is_empty()
        || original.complete_data_objects != 0 || !original.objects.is_empty()
        || !original.physical_projection.is_empty()
        || digest32(original.selected_membership_sha256.as_ref())? != membership
        || digest32(original.complete_membership_sha256.as_ref())? != membership
        || wire.metadata_budget_bytes == 0 || wire.metadata_budget_bytes > MAX_METADATA_BYTES
        || wire.physical_row_budget == 0 || wire.physical_row_budget > MAX_PHYSICAL_ROWS
        || wire.decoded_byte_budget == 0 || wire.decoded_byte_budget > MAX_DECODED_BYTES as u64
        || request.stage_bytes < wire.metadata_budget_bytes || request.stage_bytes > MAX_METADATA_BYTES {
        return Err("Realtime initialization requires its bounded complete original empty source".into());
    }
    let receipt = original.manifest.as_ref().ok_or("Missing original initialization manifest receipt")?;
    let manifest = original_ordinary_object(&root, scope, provider, receipt)?;
    if receipt.relative_path != accepted.manifest_relative_path || manifest.size != accepted.size_bytes
        || manifest.digest != digest32(accepted.manifest_sha256.as_ref())?
        || manifest.size > wire.metadata_budget_bytes {
        return Err("Realtime initialization manifest differs from its original accepted receipt".into());
    }
    Ok(OriginalEventSource { root, provider, manifest })
}

async fn open_original(joined: &Arc<JoinedReadTask>, request: &PrepareRealtimeEventInitializationRequest,
        original: &OriginalEventSource, owner: &mut LanceCJoinedReadOwner) -> Result<AcceptedMutationSource, String> {
    // original_source admitted all of these fields before consuming any owner.
    let wire = request.source.as_ref().unwrap();
    let accepted = wire.accepted_snapshot.as_ref().unwrap();
    let intent = wire.intent.as_ref().ok_or("Missing original initialization intent")?;
    let transaction_id = validate_intent(intent)?;
    let manifest = open_joined_object(joined, &original.manifest, owner).await?;
    let session = SnapshotReadSession::open_joined(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 {
            id: accepted.membership_id.clone(),
            schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
        },
        version: accepted.version,
        manifest_sha256: original.manifest.digest,
        manifest,
        dataset_root: original.root.clone(),
        bases: HashMap::new(),
        objects: HashMap::new(),
    }, joined, wire.physical_row_budget, wire.metadata_budget_bytes, wire.decoded_byte_budget as usize)
        .await.map_err(|error| error.to_string())?;
    session.require_complete_mutation_scope().map_err(|error| error.to_string())?;
    Ok(AcceptedMutationSource {
        session, intent: intent.clone(), transaction_id, candidate_budget: wire.metadata_budget_bytes,
    })
}

fn original_object(original: &OriginalEventSource, request: &PrepareRealtimeEventInitializationRequest,
        receipt: &crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt) -> Result<OriginalOrdinaryObject, String> {
    let accepted = request.source.as_ref().unwrap().accepted_snapshot.as_ref().unwrap();
    let decoded = original_ordinary_object(&original.root, &accepted.exact_revision_scope_sha256,
        original.provider, receipt)?;
    if decoded.size > request.source.as_ref().unwrap().metadata_budget_bytes
        || decoded.path == original.manifest.path {
        return Err("Realtime original metadata receipt exceeds its bound or repeats the base manifest".into());
    }
    Ok(decoded)
}

async fn prepare(joined: &Arc<JoinedReadTask>, request: &PrepareRealtimeEventInitializationRequest, spill: &str,
        owners: &mut [LanceCJoinedReadOwner]) -> Result<PrepareRealtimeEventInitializationResult, String> {
    let original = original_source(request)?;
    let accepted = request.source.as_ref().unwrap().accepted_snapshot.as_ref().unwrap();
    let receipt = request.base_transaction.as_ref().ok_or("Realtime initialization lacks its original CREATE transaction")?;
    let transaction = original_object(&original, request, receipt)?;
    if original.manifest.size.checked_add(transaction.size).is_none_or(|size| size >= request.stage_bytes) {
        return Err("Realtime initial source exceeds its private stage bound".into());
    }
    let source = open_original(joined, request, &original, &mut owners[0]).await?;
    let transaction = open_joined_object(joined, &transaction, &mut owners[1]).await?;
    let candidate = source.session.prepare_realtime_event_initialization(
        &transaction, digest32(receipt.content_sha256.as_ref())?, std::path::Path::new(spill),
        &grant(request, &source)).await.map_err(|error| error.to_string())?;
    let (transaction_bytes, evidence) = candidate_evidence(candidate.frozen, &source.intent)?;
    Ok(PrepareRealtimeEventInitializationResult {
        transaction_bytes,
        manifest_sha256: accepted.manifest_sha256.clone(),
        new_version: 2,
        sdk_joined: true,
        candidate: Some(evidence),
        event_store_incarnation: candidate.directory,
    })
}

unsafe fn original_owners<'a>(owners: *mut LanceCJoinedReadOwner, count: usize, expected: usize)
        -> Result<&'a mut [LanceCJoinedReadOwner], String> {
    if owners.is_null() || count != expected { return Err("Missing original initialization read owners".into()); }
    let slots = unsafe { slice::from_raw_parts_mut(owners, count) };
    let mut contexts = HashSet::new();
    if slots.iter().any(|slot| slot.owner.is_null() || !contexts.insert(slot.owner) || slot.stat.is_none()
        || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
        return Err("Initialization requires unique complete original read owners".into());
    }
    Ok(slots)
}

/// Runs the admitted official initialization in the original joined runtime.
/// The local stage must retire; publication remains the original catalog owner's task.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_prepare_realtime_event_initialization(
    request: *const u8, length: usize, spill_directory: *const c_char,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize, output: *mut LanceCBuffer) -> i32 {
    ffi(-1, || {
        if request.is_null() || length == 0 || length > MAX_REQUEST_BYTES || output.is_null() {
            return Err("Realtime initialization requires bounded request and result slots".into());
        }
        unsafe { *output = LanceCBuffer::empty(); }
        let bytes = unsafe { slice::from_raw_parts(request, length) };
        let request: PrepareRealtimeEventInitializationRequest = canonical_request(bytes)?;
        let slots = unsafe { original_owners(owners, owner_count, 2) }?;
        let spill = parse_required_string(spill_directory, "realtime initialization spill directory", 8192)?;
        let joined = Arc::new(JoinedReadTask::default());
        let result = complete_mutation(request.deadline_epoch_ms, async {
            let result = prepare(&joined, &request, &spill, slots).await;
            joined.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *output = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

/// Read-only independent SDK observation of the actual already acknowledged
/// original manifest and transaction. No provider mutation occurs here.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_observe_realtime_event_initialization(
    request: *const u8, length: usize, owners: *mut LanceCJoinedReadOwner,
    owner_count: usize, output: *mut LanceCBuffer) -> i32 {
    ffi(-1, || {
        if request.is_null() || length == 0 || length > MAX_REQUEST_BYTES || output.is_null() {
            return Err("Realtime initialization observation requires bounded original receipts".into());
        }
        unsafe { *output = LanceCBuffer::empty(); }
        let bytes = unsafe { slice::from_raw_parts(request, length) };
        let request: ObserveRealtimeEventInitializationRequest = canonical_request(bytes)?;
        let original = request.preparation.as_ref().ok_or("Realtime observation lacks its original preparation")?;
        digest32(request.joined_response_sha256.as_ref())?;
        let slots = unsafe { original_owners(owners, owner_count, 3) }?;
        let joined = Arc::new(JoinedReadTask::default());
        let directory = complete_mutation(request.deadline_epoch_ms, async {
            let result = async {
                let original_source = original_source(original)?;
                let manifest = request.candidate_manifest.as_ref().ok_or("Realtime observation lacks candidate manifest")?;
                let transaction = request.candidate_transaction.as_ref().ok_or("Realtime observation lacks candidate transaction")?;
                let candidate = original_object(&original_source, original, manifest)?;
                let sidecar = original_object(&original_source, original, transaction)?;
                if candidate.path == sidecar.path || candidate.size.checked_add(sidecar.size)
                    .is_none_or(|size| size > original.source.as_ref().unwrap().metadata_budget_bytes) {
                    return Err("Realtime observation requires distinct bounded original outputs".into());
                }
                let source = open_original(&joined, original, &original_source, &mut slots[0]).await?;
                let candidate = open_joined_object(&joined, &candidate, &mut slots[1]).await?;
                let sidecar = open_joined_object(&joined, &sidecar, &mut slots[2]).await?;
                observe_initialization(&source.session, &candidate, digest32(manifest.content_sha256.as_ref())?,
                    &sidecar, digest32(transaction.content_sha256.as_ref())?, &request.event_store_incarnation,
                    &grant(original, &source)).await.map_err(|error| error.to_string())
            }.await;
            joined.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        let accepted = original.source.as_ref().unwrap().accepted_snapshot.as_ref().unwrap();
        let result = ObserveRealtimeEventInitializationResult {
            joined_response_sha256: request.joined_response_sha256,
            original_manifest_sha256: accepted.manifest_sha256.clone(),
            candidate_manifest_sha256: request.candidate_manifest.as_ref().unwrap().content_sha256.clone(),
            candidate_transaction: request.candidate_transaction,
            version: 2,
            event_store_incarnation: directory,
            sdk_joined: true,
        };
        unsafe { *output = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}


#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        canonical::pangrova::protocol::v2::{
            checksum::Algorithm, exact_object_revision_ref::Provider, AcceptedSourceSnapshotRef,
            CatalogExecutionBinding, Checksum, ExactObjectRevisionRef, LanceMutationIntent,
            LanceMutationSource, LancePartitionReadReceipts, LanceReadObjectReceipt, SecurityContext,
        },
        storage::joined_owner::native_owner::LanceCObjectStat,
        ffi::storage::lance_ffi_buffer_free,
    };
    use lance_table::io::commit::write_manifest_file_to_path;
    use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
    use sha2::{Digest, Sha256};
    use std::{ffi::{c_void, CString}, sync::atomic::{AtomicUsize, Ordering}, time::{SystemTime, UNIX_EPOCH}};

    const VERSION: &str = "original-fixture-version";
    pub(crate) const SCOPE: [u8; 32] = [42; 32];

    struct FixtureRead {
        bytes: Vec<u8>,
        closed: Arc<AtomicUsize>,
    }

    // The test wraps real official SDK metadata bytes in already admitted
    // local callbacks. Provider names here exercise the canonical receipt
    // vocabulary, not a live provider or production qualification.
    unsafe extern "C" fn stat(owner: *mut c_void, out: *mut LanceCObjectStat) -> i32 {
        let Some(owner) = (unsafe { owner.cast::<FixtureRead>().as_ref() }) else { return -1; };
        let Some(out) = (unsafe { out.as_mut() }) else { return -1; };
        let mut value = LanceCObjectStat::default();
        value.size = owner.bytes.len() as u64;
        value.last_modified_seconds = 1_800_000_000;
        value.version[..VERSION.len()].copy_from_slice(VERSION.as_bytes());
        value.version_len = VERSION.len() as u32;
        *out = value;
        0
    }

    unsafe extern "C" fn read(owner: *mut c_void, offset: u64, out: *mut u8, count: usize) -> i32 {
        let Some(owner) = (unsafe { owner.cast::<FixtureRead>().as_ref() }) else { return -1; };
        let Ok(start) = usize::try_from(offset) else { return -1; };
        let Some(end) = start.checked_add(count) else { return -1; };
        let Some(bytes) = owner.bytes.get(start..end) else { return -1; };
        if out.is_null() { return -1; }
        unsafe { slice::from_raw_parts_mut(out, count) }.copy_from_slice(bytes);
        0
    }

    unsafe extern "C" fn cancel(_: *mut c_void) {}
    unsafe extern "C" fn close(owner: *mut c_void) {
        let owner = unsafe { Box::from_raw(owner.cast::<FixtureRead>()) };
        owner.closed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn owners(bytes: &[&[u8]], closed: &Arc<AtomicUsize>) -> Vec<LanceCJoinedReadOwner> {
        bytes.iter().map(|bytes| LanceCJoinedReadOwner {
            owner: Box::into_raw(Box::new(FixtureRead { bytes: bytes.to_vec(), closed: closed.clone() })).cast(),
            stat: Some(stat), read: Some(read), cancel: Some(cancel), close: Some(close),
        }).collect()
    }

    pub(crate) fn checksum(digest: [u8; 32]) -> Checksum {
        Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() }
    }

    pub(crate) fn receipt(provider: Provider, relative: &str, bytes: &[u8]) -> LanceReadObjectReceipt {
        LanceReadObjectReceipt {
            relative_path: relative.into(),
            revision: Some(ExactObjectRevisionRef {
                provider: provider as i32, scope_sha256: SCOPE.to_vec(),
                object_key: format!("warehouse/original-event/{relative}"),
                version_id: VERSION.into(), size_bytes: Some(bytes.len() as u64),
            }),
            content_sha256: Some(checksum(Sha256::digest(bytes).into())),
        }
    }

    fn result<T: Message + Default>(buffer: LanceCBuffer) -> T {
        assert!(!buffer.data.is_null());
        let decoded = T::decode(unsafe { slice::from_raw_parts(buffer.data, buffer.len) }).unwrap();
        unsafe { lance_ffi_buffer_free(buffer); }
        decoded
    }

    #[test]
    fn official_empty_v1_initialization_uses_joined_original_metadata_owners() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let original_id = "a".repeat(64);
        let root = Path::from("warehouse/original-event");
        let manifest_path = format!("_pangrova/prepared/{original_id}.manifest");
        let (manifest_bytes, transaction_bytes, transaction_path, fence) = runtime.block_on(async {
            let schema = arrow_schema::Schema::new(crate::realtime::event_memwal::event_fields().into_iter()
                .map(|(name, kind, _)| arrow_schema::Field::new(name, kind, true)).collect::<Vec<_>>());
            let schema = crate::realtime::event_memwal::event_table_schema(&schema).unwrap();
            let fence = crate::schema::physical_schema_identity::try_fingerprint(&schema).unwrap();
            let schema = lance_core::datatypes::Schema::try_from(&schema).unwrap();
            let (transaction, transaction_bytes, mut manifest) = crate::write::snapshot_change::build_initial_snapshot(
                schema, vec![], 0, lance_file::version::ConcreteFileVersion::V2_0, &original_id,
                uuid::Uuid::new_v4(), 1_800_000_000_000_000_000, MAX_METADATA_BYTES).unwrap();
            let transaction_path = format!("_transactions/{}", manifest.transaction_file.as_ref().unwrap());
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let sdk = crate::storage::sdk::scoped_lance_store(store.clone());
            let path = Path::from(format!("{root}/{manifest_path}"));
            write_manifest_file_to_path(&sdk, &mut manifest, None, &path,
                Some(lance_table::format::Transaction::try_from(&transaction).unwrap())).await.unwrap();
            let manifest_bytes = store.get(&path).await.unwrap().bytes().await.unwrap().to_vec();
            (manifest_bytes, transaction_bytes, transaction_path, fence)
        });
        drop(runtime);
        let spill = CString::new(std::env::temp_dir().to_string_lossy().as_bytes()).unwrap();
        for (scheme, provider) in [("s3", Provider::S3), ("oss", Provider::Oss)] {
            let uri = format!("{scheme}://bucket/{root}");
            let membership = checksum(lance_object_membership_digest(&uri, &SCOPE, &[]).unwrap());
            let catalog = CatalogExecutionBinding {
                catalog_name: "original-event-catalog".into(), connector_provider: "lance".into(),
                catalog_incarnation_id: "original-event-incarnation".into(), catalog_revision: 1,
                configuration_fingerprint: Some(checksum([7; 32])), ..Default::default()
            };
            let manifest = receipt(provider, &manifest_path, &manifest_bytes);
            let original = AcceptedSourceSnapshotRef {
                catalog: Some(catalog.clone()), tenant_id: "tenant".into(), table_id: "original-event".into(),
                table_generation: 1, dataset_uri: uri.clone(), version: 1,
                manifest_relative_path: manifest_path.clone(), manifest_sha256: manifest.content_sha256.clone(),
                physical_schema_sha256: Some(checksum(fence)), size_bytes: manifest_bytes.len() as u64,
                naming_scheme: "V2".into(), membership_id: original_id.clone(), accepted_origin_catalog_revision: 1,
                exact_revision_scope_sha256: SCOPE.to_vec(), ..Default::default()
            };
            let intent_id = "b".repeat(64);
            let deadline = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64 + 120_000;
            let request = PrepareRealtimeEventInitializationRequest {
                catalog: Some(catalog), security: Some(SecurityContext {
                    tenant_id: "tenant".into(), principal: "fixture".into(), ..Default::default()
                }),
                source: Some(LanceMutationSource {
                    accepted_snapshot: Some(original), exact_receipts: Some(LancePartitionReadReceipts {
                        manifest: Some(manifest), selected_membership_sha256: Some(membership.clone()),
                        complete_membership_sha256: Some(membership), ..Default::default()
                    }), intent: Some(LanceMutationIntent {
                        publication_intent_id: intent_id.clone(), transaction_uuid: uuid::Uuid::new_v4().to_string(),
                        timestamp_epoch_nanos: 1_800_000_000_000_000_001,
                    }), metadata_budget_bytes: MAX_METADATA_BYTES, physical_row_budget: 1,
                    decoded_byte_budget: 1024 * 1024,
                }), base_transaction: Some(receipt(provider, &transaction_path, &transaction_bytes)),
                deadline_epoch_ms: deadline, stage_bytes: MAX_METADATA_BYTES, ..Default::default()
            };
            let bytes = request.encode_to_vec();
            let closed = Arc::new(AtomicUsize::new(0));
            let mut slots = owners(&[&manifest_bytes, &transaction_bytes], &closed);
            let mut output = LanceCBuffer::empty();
            assert_eq!(unsafe { lance_ffi_prepare_realtime_event_initialization(bytes.as_ptr(), bytes.len(),
                spill.as_ptr(), slots.as_mut_ptr(), slots.len(), &mut output) }, 0);
            let prepared: PrepareRealtimeEventInitializationResult = result(output);
            assert!(prepared.sdk_joined);
            assert_eq!(prepared.new_version, 2);
            assert_eq!(closed.load(Ordering::Relaxed), 2);
            let candidate = prepared.candidate.as_ref().unwrap();
            let final_manifest_path = format!("_pangrova/prepared/{intent_id}.manifest");
            let observation = ObserveRealtimeEventInitializationRequest {
                preparation: Some(request),
                joined_response_sha256: Some(checksum(Sha256::digest(prepared.encode_to_vec()).into())),
                candidate_manifest: Some(receipt(provider, &final_manifest_path, &candidate.candidate_manifest_bytes)),
                candidate_transaction: Some(receipt(provider, &candidate.transaction_relative_path, &prepared.transaction_bytes)),
                event_store_incarnation: prepared.event_store_incarnation.clone(),
                deadline_epoch_ms: deadline, ..Default::default()
            };
            let bytes = observation.encode_to_vec();
            let mut slots = owners(&[&manifest_bytes, &candidate.candidate_manifest_bytes, &prepared.transaction_bytes], &closed);
            let mut output = LanceCBuffer::empty();
            assert_eq!(unsafe { lance_ffi_observe_realtime_event_initialization(bytes.as_ptr(), bytes.len(),
                slots.as_mut_ptr(), slots.len(), &mut output) }, 0);
            let observed: ObserveRealtimeEventInitializationResult = result(output);
            assert!(observed.sdk_joined && observed.version == 2);
            assert_eq!(observed.event_store_incarnation, prepared.event_store_incarnation);
            assert_eq!(closed.load(Ordering::Relaxed), 5);
        }
    }
}
