//! Ordinary actual C entrypoint round trip using official historical files
//! and a real official serialized managed-intent manifest. The local callback
//! fixture is neither a cloud provider nor a production Native host.
use super::*;
use crate::{
    control_metadata::observe as sdk_observe,
    fixture_scope::{load_fixture_scope, number},
    joined_owner::native_owner::LanceCObjectStat,
    physical_file::legacy_digest,
    reader_output::ROW_POSITION,
};
use arrow_array::{ffi, Array, Int64Array, RecordBatch, StructArray};
use arrow_schema::Schema;
use futures::TryStreamExt;
use lance_io::object_store::ObjectStore as LanceStore;
use lance_table::io::commit::write_manifest_file_to_path;
use object_store::{local::LocalFileSystem, ObjectStore};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    ffi::{c_void, CStr},
    fs::File,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

const FIXTURE_VERSION: &str = "official-local-fixture";
enum Input {
    Manifest(Vec<u8>),
    Data(File),
}

struct FixtureOwner {
    input: Input,
    size: u64,
    closed: Arc<AtomicUsize>,
}

unsafe extern "C" fn stat(owner: *mut c_void, output: *mut LanceCObjectStat) -> i32 {
    let (Some(owner), Some(output)) = (
        unsafe { owner.cast::<FixtureOwner>().as_ref() },
        unsafe { output.as_mut() },
    ) else { return -1; };
    let mut value = LanceCObjectStat::default();
    value.size = owner.size;
    value.last_modified_seconds = 1_700_000_000;
    value.version_len = FIXTURE_VERSION.len() as u32;
    value.version[..FIXTURE_VERSION.len()].copy_from_slice(FIXTURE_VERSION.as_bytes());
    *output = value;
    0
}

unsafe extern "C" fn read(
    owner: *mut c_void, offset: u64, destination: *mut u8, count: usize,
) -> i32 {
    let Some(owner) = (unsafe { owner.cast::<FixtureOwner>().as_ref() }) else { return -1; };
    if destination.is_null() || offset > owner.size || count as u64 > owner.size - offset {
        return -1;
    }
    let output = unsafe { slice::from_raw_parts_mut(destination, count) };
    match &owner.input {
        Input::Manifest(bytes) => {
            let Ok(start) = usize::try_from(offset) else { return -1; };
            let Some(source) = bytes.get(start..start + count) else { return -1; };
            output.copy_from_slice(source);
            0
        }
        Input::Data(file) => match file.read_exact_at(output, offset) {
            Ok(()) => 0,
            Err(_) => -1,
        },
    }
}

unsafe extern "C" fn cancel(_: *mut c_void) {}

unsafe extern "C" fn close(owner: *mut c_void) {
    if !owner.is_null() {
        let owner = unsafe { Box::from_raw(owner.cast::<FixtureOwner>()) };
        owner.closed.fetch_add(1, Ordering::Relaxed);
    }
}

fn object(path: &str, input: Input, closed: &Arc<AtomicUsize>) -> LanceCModernReadObject {
    let size = match &input {
        Input::Manifest(bytes) => bytes.len() as u64,
        Input::Data(file) => file.metadata().unwrap().len(),
    };
    LanceCModernReadObject {
        path: LanceCModernText::view(path),
        version: LanceCModernText::view(FIXTURE_VERSION),
        size,
        owner: LanceCJoinedReadOwner {
            owner: Box::into_raw(Box::new(FixtureOwner {
                input, size, closed: closed.clone(),
            })).cast(),
            stat: Some(stat), read: Some(read), cancel: Some(cancel), close: Some(close),
        },
    }
}

fn error() -> String {
    unsafe { CStr::from_ptr(lance_modern_read_last_error()) }.to_string_lossy().into_owned()
}

#[test]
fn actual_modern_c_abi_plans_and_reads_original_historical_partition() {
    assert_eq!(std::mem::size_of::<LanceCModernText>(), 16);
    assert_eq!(std::mem::size_of::<LanceCModernReadObject>(), 80);
    assert_eq!(std::mem::offset_of!(LanceCModernReadObject, owner), 40);
    assert_eq!(std::mem::size_of::<LanceCModernReadUnit>(), 160);
    assert_eq!(std::mem::offset_of!(LanceCModernReadUnit, projection), 120);
    assert_eq!(std::mem::size_of::<LanceCModernObjectRequirement>(), 32);
    let root = PathBuf::from(std::env::var("PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT").unwrap());
    let document: Value = serde_json::from_slice(
        &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
    ).unwrap();
    let fixture = &document["snapshots"][0];
    let membership = "a".repeat(64);
    let (dataset_root, manifest_path, manifest_bytes, manifest_sha, schema_sha, schema) =
        runtime().unwrap().block_on(async {
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let (mut manifest, objects, _) = load_fixture_scope(&root, fixture, &store).await;
            assert!(manifest.base_paths.is_empty());
            let dataset_root = objects.base_roots[&None].clone();
            let manifest_path = dataset_root.clone().join("_pangrova").join("prepared")
                .join(format!("{membership}.manifest"));
            let schema = Schema::from(&manifest.schema);
            let schema_sha = legacy_digest(&schema).unwrap();
            manifest.tag = Some(membership.clone());
            let sdk = LanceStore::memory();
            write_manifest_file_to_path(&sdk, &mut manifest, None, &manifest_path, None)
                .await.unwrap();
            let observed = sdk_observe(sdk.inner.as_ref(), &manifest_path, None).await.unwrap();
            let object = ExactObject::new(sdk.inner.clone(), observed, METADATA_BUDGET as usize).unwrap();
            assert!(object.size() <= METADATA_BUDGET);
            let mut stream = object.stream_range(0..object.size(), 4096).await.unwrap();
            let mut bytes = Vec::new();
            let mut sha = Sha256::new();
            while let Some(chunk) = stream.try_next().await.unwrap() {
                sha.update(&chunk);
                bytes.extend_from_slice(&chunk);
            }
            (dataset_root, manifest_path, bytes, <[u8; 32]>::from(sha.finalize()), schema_sha, schema)
        });
    let fragment = &fixture["fragments"][0];
    let fragment_id = number(&fragment["id"]);
    let projection = [LanceCModernText::view("key"), LanceCModernText::view(ROW_POSITION)];
    let unit = LanceCModernReadUnit {
        dataset_root: LanceCModernText::view(dataset_root.as_ref()),
        membership_id: LanceCModernText::view(&membership),
        version: number(&fixture["version"]),
        partition_id: fragment_id,
        physical_rows: number(&fragment["rows"]),
        manifest_sha256: manifest_sha,
        schema_sha256: schema_sha,
        projection: projection.as_ptr(),
        projection_count: projection.len(),
        row_budget: MAX_PARTITION_ROWS,
        metadata_bytes: METADATA_BUDGET,
        decoded_bytes: MAX_DECODED_BYTES as u64,
    };
    let closed = Arc::new(AtomicUsize::new(0));
    let mut task = lance_modern_read_task_open();
    assert!(!task.is_null(), "{}", error());

    // Plan actual selected carrier paths from just the immutable manifest.
    let mut manifest = object(manifest_path.as_ref(), Input::Manifest(manifest_bytes.clone()), &closed);
    let mut plan = unsafe { lance_modern_partition_plan(task, &unit, &mut manifest) };
    assert!(!plan.is_null(), "{}", error());
    assert!(manifest.owner.owner.is_null());
    let count = unsafe { lance_modern_partition_plan_count(plan) };
    assert!(count > 0 && count <= MAX_PARTITION_REQUIREMENTS);
    let mut selected = Vec::new();
    for index in 0..count {
        let mut result = std::mem::MaybeUninit::<LanceCModernObjectRequirement>::uninit();
        assert_eq!(unsafe { lance_modern_partition_plan_requirement(plan, index, result.as_mut_ptr()) }, 0,
            "{}", error());
        let result = unsafe { result.assume_init() };
        selected.push((unsafe { result.path.copy(MAX_PATH_BYTES) }.unwrap(),
            if result.has_expected_size == 1 { Some(result.expected_size) } else { None }));
    }
    unsafe { lance_modern_partition_plan_close(&mut plan) };
    assert!(plan.is_null());
    assert_eq!(closed.load(Ordering::Relaxed), 1);

    // In this isolated fixture, the original exact inventory is the genuine
    // SDK-created local file list. Never resolve an arbitrary path from the plan.
    let directory = root.join(fixture["root"].as_str().unwrap());
    let original: HashMap<_, _> = fixture["objects"].as_array().unwrap().iter()
        .map(|entry| {
            let path = directory.join(entry["path"].as_str().unwrap());
            (Path::from_absolute_path(&path).unwrap().as_ref().to_owned(), path)
        }).collect();
    let mut objects = selected.iter().map(|(path, size)| {
        let file = File::open(original.get(path).expect("original selected SDK object")).unwrap();
        if let Some(size) = size {
            assert_eq!(file.metadata().unwrap().len(), *size);
        }
        object(path, Input::Data(file), &closed)
    }).collect::<Vec<_>>();
    let mut manifest = object(manifest_path.as_ref(), Input::Manifest(manifest_bytes.clone()), &closed);
    let mut reader = unsafe {
        lance_modern_partition_reader_open(task, &unit, &mut manifest, objects.as_mut_ptr(), objects.len())
    };
    assert!(!reader.is_null(), "{}", error());
    assert!(manifest.owner.owner.is_null() && objects.iter().all(|item| item.owner.owner.is_null()));

    let mut declared = FFI_ArrowSchema::empty();
    assert_eq!(unsafe { lance_modern_partition_reader_schema(reader, &mut declared) }, 0, "{}", error());
    assert_eq!(Schema::try_from(&declared).unwrap(), schema);
    let mut batches = Vec::new();
    loop {
        let mut array = FFI_ArrowArray::empty();
        let mut projected = FFI_ArrowSchema::empty();
        let status = unsafe { lance_modern_partition_reader_next(reader, &mut array, &mut projected, 2) };
        if status == 0 { break; }
        assert_eq!(status, 1, "{}", error());
        let declared = Arc::new(Schema::try_from(&projected).unwrap());
        let data = unsafe { ffi::from_ffi(array, &projected) }.unwrap();
        let batch = RecordBatch::from(StructArray::from(data)).with_schema(declared).unwrap();
        batches.push(batch);
    }
    // C Data ownership survives the cursor, and closing it does not retire
    // the entire caller-owned task. Only task_close joins the task.
    unsafe { lance_modern_partition_reader_close(&mut reader) };
    assert!(reader.is_null());
    assert_eq!(unsafe { lance_modern_read_task_close(&mut task) }, 0, "{}", error());
    assert!(task.is_null());
    assert_eq!(closed.load(Ordering::Relaxed), count + 2);
    let actual = batches.iter().flat_map(|batch| {
        let keys = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let positions = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        (0..batch.num_rows()).map(move |i| (keys.value(i), positions.value(i)))
    }).collect::<Vec<_>>();
    let mut expected = fixture["rows"].as_array().unwrap().iter()
        .filter(|row| number(&row["_rowaddr"]) >> 32 == fragment_id)
        .map(|row| (row["key"].as_i64().unwrap(),
            (number(&row["_rowaddr"]) & u64::from(u32::MAX)) as i64))
        .collect::<Vec<_>>();
    expected.sort_by_key(|(_, position)| *position);
    assert_eq!(actual, expected);

    // Pass the genuine small official prepared manifest and original fixture
    // file paths to the independent linked C++ executable. No package/product
    // file is written. The runner always provides a new isolated directory.
    if let Some(destination) = std::env::var_os("PANGROVA_LANCE_MODERN_READ_ABI_FIXTURE_ROOT") {
        use std::io::Write;
        let destination = PathBuf::from(destination);
        std::fs::create_dir(&destination).unwrap();
        let file = destination.join("accepted.manifest");
        std::fs::write(&file, &manifest_bytes).unwrap();
        let mut output = File::create(destination.join("read-unit.txt")).unwrap();
        let hex = |bytes: [u8; 32]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        for value in [
            dataset_root.as_ref().to_owned(), manifest_path.as_ref().to_owned(),
            file.to_str().unwrap().to_owned(), membership,
            unit.version.to_string(), fragment_id.to_string(), unit.physical_rows.to_string(),
            hex(manifest_sha), hex(schema_sha),
            expected.len().to_string(), selected.len().to_string(),
        ] {
            writeln!(output, "{value}").unwrap();
        }
        for (path, _) in &selected {
            let local = &original[path];
            writeln!(output, "{path}").unwrap();
            writeln!(output, "{}", local.to_str().unwrap()).unwrap();
        }
        for (key, position) in expected {
            writeln!(output, "{key}").unwrap();
            writeln!(output, "{position}").unwrap();
        }
    }
}
