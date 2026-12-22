//! Private Worker-local stage. All inputs are immutable exact joined owners;
//! metadata is borrowed only while this stage is live. No provider is created.
use super::*;
use crate::{
    canonical::pangrova::protocol::v2::LanceMutationIntent,
    write::mutation_source::validate_intent,
    table::snapshot::realtime_event_history::merge::{EventMergeCandidate, MergeGrant},
    write::write_identity::parse_required_string,
};
use std::ffi::c_char;

#[repr(C)]
#[derive(Copy, Clone)]
pub(crate) struct LanceCRealtimeMergeSlice {
    bytes: *const u8,
    length: usize,
}

impl LanceCRealtimeMergeSlice {
    fn borrow(bytes: &[u8]) -> Self { Self { bytes: bytes.as_ptr(), length: bytes.len() } }

    unsafe fn decode<T: Message + Default>(self) -> Result<T> {
        if self.bytes.is_null() || self.length == 0 || self.length > MAX_PARTITION_WIRE_BYTES {
            return Err("Invalid bounded realtime merge message".into());
        }
        let bytes = unsafe { std::slice::from_raw_parts(self.bytes, self.length) };
        let value = T::decode(bytes).map_err(|error| error.to_string())?;
        if value.encode_to_vec() != bytes { return Err("Noncanonical realtime merge message".into()); }
        Ok(value)
    }
}

#[repr(C)]
pub(crate) struct LanceCRealtimeMergeInput {
    selection: LanceCRealtimeMergeSlice,
    intent: LanceCRealtimeMergeSlice,
    committed: [u8; 32],
    read_bytes: u64,
    data_bytes: u64,
    observation_bytes: u64,
}

#[repr(C)]
pub(crate) struct LanceCRealtimeMergeSummary {
    manifest: LanceCRealtimeMergeSlice,
    transaction: LanceCRealtimeMergeSlice,
    relative: LanceCRealtimeMergeSlice,
    data_bytes: u64,
    data_sha256: [u8; 32],
}

pub(crate) struct LanceCRealtimeMergeStage {
    candidate: EventMergeCandidate,
    runtime: Arc<Runtime>,
    deadline: u64,
    next: u64,
    transferring: bool,
}

unsafe fn original(task: &LanceCSelectedReadTask, request: *const LanceCRealtimeMergeInput)
    -> Result<(OriginalHistory, MergeGrant)> {
    let request = unsafe { request.as_ref() }.ok_or("Missing original realtime merge allocation")?;
    remaining_commit_time(task.deadline)?;
    task.task.require_active().map_err(|error| error.to_string())?;
    let selection: LanceRealtimeHistoryReadSelection = unsafe { request.selection.decode() }?;
    let intent: LanceMutationIntent = unsafe { request.intent.decode() }?;
    let stage = selection.stage.as_ref().ok_or("Missing committed merge input")?;
    let manifest = selection.manifest.as_ref().ok_or("Missing original merge manifest")?;
    if request.read_bytes > 256 << 20 || selection.immutable_retention_until_epoch_ms < task.deadline
        || stage.commit_fingerprint.as_slice() != request.committed || request.committed == [0; 32]
        || selection.physical_projection.iter().map(String::as_str)
            .ne(crate::realtime::event_memwal::event_fields().into_iter().map(|(name, _, _)| name)) {
        return Err("Merge requires the complete original committed event selection".into());
    }
    let source = decode_history(task, stage, manifest, &selection.members, request.read_bytes)?;
    if source.accepted.version != 2 || source.members.len() + 5 > MAX_PARTITION_REQUIREMENTS
        || cohort_digest(&source.accepted, &selection.members)?
            != digest32(selection.physical_cohort_sha256.as_ref())? {
        return Err("Realtime merge requires an exact initialized source and closed physical roster".into());
    }
    let grant = MergeGrant {
        transaction_uuid: validate_intent(&intent)?, intent: intent.publication_intent_id,
        timestamp_nanos: intent.timestamp_epoch_nanos as u128, metadata_bytes: task.metadata_bytes,
        data_bytes: request.data_bytes, observation_bytes: request.observation_bytes,
    };
    Ok((source, grant))
}

unsafe fn callbacks<'a>(owners: *mut LanceCJoinedReadOwner, count: usize, expected: usize)
    -> Result<&'a mut [LanceCJoinedReadOwner]> {
    if owners.is_null() || count != expected || count > MAX_PARTITION_REQUIREMENTS {
        return Err("Realtime merge requires all original joined owners".into());
    }
    let owners = unsafe { std::slice::from_raw_parts_mut(owners, count) };
    require_index_owners(owners, expected)?;
    Ok(owners)
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_realtime_merge_prepare(task: *mut LanceCSelectedReadTask,
    request: *const LanceCRealtimeMergeInput, owners: *mut LanceCJoinedReadOwner, count: usize,
    spill_parent: *const c_char, summary: *mut LanceCRealtimeMergeSummary) -> *mut LanceCRealtimeMergeStage {
    ffi(ptr::null_mut(), || {
        if summary.is_null() { return Err("Missing realtime merge output slot".into()); }
        let task = unsafe { task.as_ref() }.ok_or("Missing original realtime merge read owner")?;
        let (selected, grant) = unsafe { original(task, request) }?;
        let spill = parse_required_string(spill_parent, "realtime merge spill parent", 4096)?;
        let spill = std::path::Path::new(&spill);
        if !spill.is_absolute() { return Err("Realtime merge requires an absolute private spill parent".into()); }
        let slots = unsafe { callbacks(owners, count, selected.members.len() + 2) }?;
        let candidate = task.runtime.block_on(async {
            let history = open_history(task, selected, slots).await?;
            let expected = read_stage(&history).await?;
            history.session.prepare_realtime_event_merge(&task.task, history.physical, &history.grant,
                expected, spill, &grant).await.map_err(|error| error.to_string())
        })?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        let output = LanceCRealtimeMergeSummary {
            manifest: LanceCRealtimeMergeSlice::borrow(&candidate.frozen.manifest_bytes),
            transaction: LanceCRealtimeMergeSlice::borrow(&candidate.frozen.transaction_bytes),
            relative: LanceCRealtimeMergeSlice::borrow(candidate.relative.as_bytes()),
            data_bytes: candidate.data.size(), data_sha256: candidate.data_sha256,
        };
        let held = Box::new(LanceCRealtimeMergeStage {
            candidate, runtime: task.runtime.clone(), deadline: task.deadline, next: 0, transferring: false,
        });
        unsafe { summary.write(output); }
        Ok(Box::into_raw(held))
    })
}

/// Consume each staged byte once per pass, in order. Provider writes remain
/// under the separately fenced original output slot and its own outcome ledger.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_realtime_merge_read(stage: *mut LanceCRealtimeMergeStage,
    offset: u64, destination: *mut u8, count: usize) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_mut() }.ok_or("Missing realtime merge stage")?;
        remaining_commit_time(stage.deadline)?;
        if destination.is_null() || count == 0 || count > 64 * 1024 || offset != stage.next {
            return Err("Realtime merge transfer must be a bounded sequential range".into());
        }
        let end = offset.checked_add(count as u64).filter(|end| *end <= stage.candidate.data.size())
            .ok_or("Realtime merge transfer exceeds its original data file")?;
        let bytes = stage.runtime.block_on(async {
            let mut chunks = stage.candidate.data.stream_range(offset..end, count)
                .await.map_err(|error| error.to_string())?;
            let bytes = chunks.try_next().await.map_err(|error| error.to_string())?
                .ok_or("Missing realtime merge bytes")?;
            if bytes.len() != count || chunks.try_next().await.map_err(|error| error.to_string())?.is_some() {
                return Err("Realtime merge transfer range differs".to_owned());
            }
            Ok(bytes)
        })?;
        remaining_commit_time(stage.deadline)?;
        unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), destination, count); }
        stage.next = end;
        Ok(0)
    })
}

/// After the Worker has independently inspected every staged byte against its
/// reservation, permit just one provider pass on the same open file.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_realtime_merge_begin_transfer(stage: *mut LanceCRealtimeMergeStage,
    size: u64, digest: *const [u8; 32]) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_mut() }.ok_or("Missing realtime merge stage")?;
        remaining_commit_time(stage.deadline)?;
        if stage.transferring || stage.next != size || size != stage.candidate.data.size()
            || unsafe { digest.as_ref() } != Some(&stage.candidate.data_sha256) {
            return Err("Realtime merge inspection differs from the original transfer".into());
        }
        stage.transferring = true;
        stage.next = 0;
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_realtime_merge_close(stage: *mut LanceCRealtimeMergeStage) -> i32 {
    ffi(-1, || {
        let held = unsafe { stage.as_ref() }.ok_or("Missing realtime merge owner")?;
        held.candidate.retire().map_err(|error| error.to_string())?;
        drop(unsafe { Box::from_raw(stage) });
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_realtime_merge_observe(task: *mut LanceCSelectedReadTask,
    request: *const LanceCRealtimeMergeInput, owners: *mut LanceCJoinedReadOwner, count: usize,
    outputs: *const [LanceCRealtimeMergeSlice; 3]) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing independent realtime merge read owner")?;
        let (selected, grant) = unsafe { original(task, request) }?;
        let receipts = unsafe { outputs.as_ref() }.ok_or("Missing realtime merge receipts")?;
        let [manifest, transaction, data] = *receipts;
        let receipts: [LanceReadObjectReceipt; 3] = unsafe {
            [manifest.decode()?, transaction.decode()?, data.decode()?]
        };
        let data_path = &receipts[2].relative_path;
        if receipts[0].relative_path != format!("_pangrova/prepared/{}.manifest", grant.intent)
            || receipts[1].relative_path != format!("_transactions/2-{}.txn", grant.transaction_uuid)
            || !data_path.starts_with("data/") || !data_path.ends_with(".lance")
            || data_path[5..].contains('/') {
            return Err("Realtime merge receipts must follow their original output slots".into());
        }
        let slots = unsafe { callbacks(owners, count, selected.members.len() + 5) }?;
        let (source, candidate) = slots.split_at_mut(selected.members.len() + 2);
        task.runtime.block_on(async {
            let mut outputs = HashMap::new();
            for (ordinal, (receipt, slot)) in receipts.iter().zip(candidate).enumerate() {
                let decoded = original_object(&selected.root,
                    &selected.accepted.exact_revision_scope_sha256, receipt)?;
                let content_sha256 = decoded.sha256;
                let object = open_owned(task, decoded, slot).await?;
                if outputs.insert(object.location().clone(), RetainedEventObject {
                    object, content_sha256, metadata: ordinal < 2,
                }).is_some() {
                    return Err("Repeated realtime merge receipt".to_owned());
                }
            }
            let history = open_history(task, selected, source).await?;
            let expected = read_stage(&history).await?;
            history.session.observe_realtime_event_merge(&task.task, history.physical, &history.grant,
                expected, &grant, outputs).await.map_err(|error| error.to_string())
        })?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        Ok(0)
    })
}

#[cfg(test)]
pub(crate) async fn fixture_ffi(root: &Path, location: &lance_table::io::commit::ManifestLocation,
    mut roster: HashMap<Path, RetainedEventObject>, read: &RetainedEventReadGrant, expected: RecordBatch) -> Result<()> {
    use crate::canonical::pangrova::protocol::v2::CatalogExecutionBinding;
    use crate::ffi::realtime_initialization::tests::{receipt, checksum, SCOPE};
    use lance_table::io::{commit::write_manifest_file_to_path, manifest::{read_manifest, read_manifest_indexes}};
    use object_store::{memory::InMemory, ObjectStoreExt};
    use std::time::{SystemTime, UNIX_EPOCH};

    let id = "a".repeat(64);
    let original = roster.remove(&location.path).unwrap();
    let original = crate::storage::exact_object::ExactReadOnlyStore::new(original.object, 4 << 20);
    let original = crate::storage::sdk::scoped_lance_store(Arc::new(original));
    let mut base = read_manifest(&original, &location.path, location.size).await.unwrap();
    let indices = read_manifest_indexes(&original, location, &base).await.unwrap();
    base.tag = Some(id.clone());
    let store = Arc::new(InMemory::new());
    let sdk = crate::storage::sdk::scoped_lance_store(store.clone());
    let path = format!("_pangrova/prepared/{id}.manifest");
    let key = Path::from(path.clone());
    write_manifest_file_to_path(&sdk, &mut base, Some(indices), &key, None).await.unwrap();
    let manifest_bytes = store.get(&key).await.unwrap().bytes().await.unwrap().to_vec();
    let manifest = receipt(Provider::S3, &path, &manifest_bytes);
    let fence = crate::read::physical_file::legacy_digest(&arrow_schema::Schema::from(&base.schema)).unwrap();
    let accepted = AcceptedSourceSnapshotRef {
        catalog: Some(CatalogExecutionBinding { catalog_name: "event".into(), connector_provider: "lance".into(),
            catalog_incarnation_id: "original".into(), catalog_revision: 1,
            configuration_fingerprint: Some(checksum([7; 32])), ..Default::default() }),
        tenant_id: "tenant".into(), table_id: "original-event".into(),
        table_generation: 1, dataset_uri: "s3://bucket/warehouse/original-event".into(), version: 2,
        manifest_relative_path: path, manifest_sha256: manifest.content_sha256.clone(),
        physical_schema_sha256: Some(checksum(fence)), size_bytes: manifest_bytes.len() as u64,
        naming_scheme: "V2".into(), membership_id: id, accepted_origin_catalog_revision: 1,
        exact_revision_scope_sha256: SCOPE.to_vec(), ..Default::default()
    };
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), expected.schema().as_ref()).unwrap();
    writer.write(&expected).unwrap();
    let ipc = writer.into_inner().unwrap();
    let name = format!("_pangrova/realtime-staging/original/fragment-{}.arrow", crate::write::write_identity::hex_digest(&Sha256::digest(&ipc)));
    let committed = [3; 32];
    let stage = LanceRealtimeHistoryStageSelection {
        accepted_base: Some(accepted.clone()), commit_fingerprint: committed.to_vec(),
        stage_sha256: vec![4; 32], shard_id: read.shard.as_bytes().to_vec(),
        shard_version: read.shard_version, writer_epoch: read.writer_epoch,
        event_store_incarnation: read.directory.clone(), source_provider: "fixture".into(),
        source_incarnation: "fixture-group-source".into(), topic: "orders".into(), partition: 0,
        first_offset: read.extent.first_offset, last_offset_exclusive: read.extent.last_offset_exclusive,
        rows: read.extent.rows as u64, staged_fragment: Some(receipt(Provider::S3, &name, &ipc)), ..Default::default()
    };
    let mut data = vec![manifest_bytes, ipc];
    let mut members = Vec::new();
    let mut sorted = roster.into_iter().collect::<Vec<_>>();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    for (path, member) in sorted {
        let name = relative(root, &path)?;
        let mut chunks = member.object.stream_range(0..member.object.size(), 64 * 1024).await.unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = chunks.try_next().await.unwrap() { bytes.extend_from_slice(&chunk); }
        members.push(LanceRealtimeHistoryPhysicalMember {
            receipt: Some(receipt(Provider::S3, &name, &bytes)), format_metadata: member.metadata,
        });
        data.push(bytes);
    }
    let deadline = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64 + 120_000;
    let selection = LanceRealtimeHistoryReadSelection {
        stage: Some(stage), manifest: Some(manifest),
        physical_cohort_sha256: Some(checksum(cohort_digest(&accepted, &members)?)), members,
        immutable_retention_until_epoch_ms: deadline,
        physical_projection: crate::realtime::event_memwal::event_fields().into_iter()
            .map(|(name, _, _)| name.to_owned()).collect(),
    }.encode_to_vec();
    std::thread::spawn(move || exercise_ffi(selection, deadline, committed, data)).join().unwrap();
    Ok(())
}

#[cfg(test)]
fn exercise_ffi(selection: Vec<u8>, deadline: u64, committed: [u8; 32], data: Vec<Vec<u8>>) {
    use crate::ffi::realtime_initialization::tests::{owners, receipt};
    use std::{ffi::{CStr, CString}, mem::MaybeUninit, sync::atomic::{AtomicUsize, Ordering}};
    let error = || {
        let cause = crate::ffi::reader::lance_ffi_last_error();
        if cause.is_null() { return String::from("No native diagnostic"); }
        unsafe { CStr::from_ptr(cause) }.to_string_lossy().into_owned()
    };
    let closed = Arc::new(AtomicUsize::new(0));
    let id = "b".repeat(64);
    let uuid = Uuid::new_v4().to_string();
    let intent = LanceMutationIntent {
        publication_intent_id: id.clone(), transaction_uuid: uuid.clone(),
        timestamp_epoch_nanos: 1_800_000_000_000_000_001,
    }.encode_to_vec();
    let mut input = LanceCRealtimeMergeInput {
        selection: LanceCRealtimeMergeSlice::borrow(&selection), intent: LanceCRealtimeMergeSlice::borrow(&intent),
        committed, read_bytes: 64 << 20, data_bytes: 8 << 20, observation_bytes: 16 << 20,
    };
    let task = lance_ffi_selected_read_task_open(deadline, MAX_EVENT_ROWS, 4 << 20, 4 << 20);
    assert!(!task.is_null());
    let spill = std::env::temp_dir().join(format!("realtime-merge-{uuid}"));
    std::fs::create_dir(&spill).unwrap();
    let parent = CString::new(spill.to_string_lossy().as_bytes()).unwrap();
    let mut bytes = data.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut callbacks = owners(&bytes, &closed);
    let mut summary = MaybeUninit::uninit();
    let mut prepare = |original: &LanceCRealtimeMergeInput| unsafe {
        lance_ffi_realtime_merge_prepare(task, original, callbacks.as_mut_ptr(), callbacks.len(),
            parent.as_ptr(), summary.as_mut_ptr())
    };
    input.committed[0] ^= 1;
    assert!(prepare(&input).is_null());
    input.committed = committed;
    let stage = prepare(&input);
    assert!(!stage.is_null(), "{}", error());
    let summary = unsafe { summary.assume_init() };
    assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0);
    assert_eq!(closed.load(Ordering::Relaxed), bytes.len());
    let copy = |value: LanceCRealtimeMergeSlice|
        unsafe { std::slice::from_raw_parts(value.bytes, value.length) }.to_vec();
    let manifest = copy(summary.manifest);
    let transaction = copy(summary.transaction);
    let relative = String::from_utf8(copy(summary.relative)).unwrap();
    let mut output = vec![0u8; summary.data_bytes as usize];
    assert_eq!(unsafe { lance_ffi_realtime_merge_read(stage, 1, output.as_mut_ptr(), 1) }, -1);
    let transfer = |sha: &[u8; 32]| unsafe {
        lance_ffi_realtime_merge_begin_transfer(stage, summary.data_bytes, sha)
    };
    assert_eq!(transfer(&summary.data_sha256), -1);
    let mut offset = 0;
    for chunk in output.chunks_mut(4096) {
        assert_eq!(unsafe { lance_ffi_realtime_merge_read(stage, offset, chunk.as_mut_ptr(), chunk.len()) }, 0);
        offset += chunk.len() as u64;
    }
    assert_eq!(<[u8; 32]>::from(Sha256::digest(&output)), summary.data_sha256);
    assert_eq!(unsafe { lance_ffi_realtime_merge_read(stage, 0, output.as_mut_ptr(), 1) }, -1);
    assert_eq!(transfer(&[0; 32]), -1);
    assert_eq!(transfer(&summary.data_sha256), 0);
    let mut uploaded = vec![0; output.len()];
    for (index, chunk) in uploaded.chunks_mut(4096).enumerate() {
        let pos = index as u64 * 4096;
        assert_eq!(unsafe { lance_ffi_realtime_merge_read(stage, pos, chunk.as_mut_ptr(), chunk.len()) }, 0);
    }
    assert_eq!(uploaded, output);
    assert_eq!(transfer(&summary.data_sha256), -1);
    // Simulate an outstanding file reader. A failed close must keep the
    // original spill alive after that reader joins, until the owner retries.
    let reader = unsafe { (*stage).candidate.data.clone() };
    assert_eq!(unsafe { lance_ffi_realtime_merge_close(stage) }, -1);
    assert!(error().contains("data transfers have not joined"));
    drop(reader);
    assert_eq!(std::fs::read_dir(&spill).unwrap().count(), 1);
    assert_eq!(unsafe { lance_ffi_realtime_merge_close(stage) }, 0);
    std::fs::remove_dir(&spill).unwrap();
    let accepted = LanceRealtimeHistoryReadSelection::decode(selection.as_slice()).unwrap()
        .stage.unwrap().accepted_base.unwrap();
    runtime().unwrap().block_on(crate::ffi::realtime_memwal::verify_merged_readers(
        accepted, id.clone(), &manifest, &relative, &output));
    let receipts = [
        receipt(Provider::S3, &format!("_pangrova/prepared/{id}.manifest"), &manifest).encode_to_vec(),
        receipt(Provider::S3, &format!("_transactions/2-{uuid}.txn"), &transaction).encode_to_vec(),
        receipt(Provider::S3, &relative, &output).encode_to_vec(),
    ];
    let wire = receipts.each_ref().map(|bytes| LanceCRealtimeMergeSlice::borrow(bytes));
    let expected_closed = bytes.len() * 2 + 3;
    bytes.extend([manifest.as_slice(), transaction.as_slice(), output.as_slice()]);
    let mut callbacks = owners(&bytes, &closed);
    let task = lance_ffi_selected_read_task_open(deadline, MAX_EVENT_ROWS, 4 << 20, 4 << 20);
    let swapped = [wire[1], wire[0], wire[2]];
    assert_eq!(unsafe { lance_ffi_realtime_merge_observe(task, &input,
        callbacks.as_mut_ptr(), callbacks.len(), &swapped) }, -1);
    assert_eq!(closed.load(Ordering::Relaxed), bytes.len() - 3);
    let status = unsafe { lance_ffi_realtime_merge_observe(task, &input,
        callbacks.as_mut_ptr(), callbacks.len(), &wire) };
    assert_eq!(status, 0, "{}", error());
    assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0);
    assert_eq!(closed.load(Ordering::Relaxed), expected_closed);
}
