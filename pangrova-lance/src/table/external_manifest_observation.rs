//! Pure format observation of exact external Lance metadata. The caller owns
//! all original provider versions and verifies the returned dependencies;
//! there is no managed membership, storage transport, row or mutation handle.
use std::{collections::BTreeSet, ptr, slice, sync::Arc};

use lance_table::io::manifest::read_manifest;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, Checksum, LanceExternalManifestObservationRequest,
        LanceExternalManifestObservationResult, LanceExternalReadDeclaration, LanceExternalReadField,
    },
    ffi::reader::{ffi, runtime},
    ffi::storage::{into_c_buffer, LanceCBuffer},
    read::physical_file::legacy_digest,
    read::row_lineage::require_readable_fragments,
};

const MAX_METADATA_BYTES: u64 = 8 * 1024 * 1024;
const MAX_PATHS: usize = 4096;
const MAX_WIRE_BYTES: usize = 1024 * 1024;
type Result<T> = std::result::Result<T, String>;

fn relative(path: &str) -> Result<()> {
    let parsed = Path::parse(path).map_err(|e| e.to_string())?;
    if path.is_empty() || path.len() > 2048 || parsed.as_ref() != path
        || !path.bytes().all(|b| b.is_ascii_alphanumeric() || b"/-_.=".contains(&b))
        || path.split('/').any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err("External manifest dependency must have its canonical relative name".into());
    }
    Ok(())
}

fn digest(bytes: Vec<u8>) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: bytes }
}

async fn observe(request: LanceExternalManifestObservationRequest)
        -> Result<LanceExternalManifestObservationResult> {
    let size = request.manifest_bytes.len();
    if request.version == 0 || request.metadata_budget_bytes == 0
        || request.metadata_budget_bytes > MAX_METADATA_BYTES
        || size == 0 || size as u64 > request.metadata_budget_bytes {
        return Err("External manifest observation exceeds its explicit metadata budget".into());
    }
    let path = request.manifest_relative_path.as_str();
    let v1 = format!("_versions/{}.manifest", request.version);
    let v2 = format!("_versions/{:020}.manifest", !request.version);
    if path != v1 && path != v2 {
        return Err("External manifest differs from its exact selected version".into());
    }
    let observed_digest = Sha256::digest(&request.manifest_bytes).to_vec();
    let original = request.manifest_sha256.as_ref().ok_or("Missing original manifest digest")?;
    if original.algorithm != Algorithm::Sha256 as i32 || original.digest != observed_digest {
        return Err("External manifest bytes differ from their original digest".into());
    }

    // The SDK sees only the frozen in-memory manifest bytes. Never open a
    // caller-supplied URI or follow a provider path from inside this parser.
    let selected = Path::from(path);
    let store = Arc::new(InMemory::new());
    store.put(&selected, request.manifest_bytes.into()).await.map_err(|e| e.to_string())?;
    let sdk = crate::storage::sdk::scoped_lance_store(store);
    let manifest = read_manifest(&sdk, &selected, Some(size as u64)).await.map_err(|e| e.to_string())?;
    if manifest.version != request.version || manifest.branch.is_some()
        || !manifest.base_paths.is_empty() || manifest.index_section.is_some()
        || manifest.has_managed_blobs() {
        return Err("External observation requires a single-root ordinary Lance snapshot".into());
    }
    require_readable_fragments(&manifest).map_err(|e| e.to_string())?;
    manifest.schema.validate().map_err(|e| e.to_string())?;
    let schema = arrow_schema::Schema::from(&manifest.schema);
    let schema_sha256 = legacy_digest(&schema).map_err(|e| e.to_string())?;
    let mut required = BTreeSet::from([path.to_owned()]);
    let mut rows = 0u64;
    for fragment in manifest.fragments.iter() {
        if fragment.deletion_file.is_some() || fragment.has_spilled_row_lineage()
            || fragment.files.is_empty() {
            return Err("External observation requires plain complete data fragments".into());
        }
        let count = fragment.physical_rows.ok_or("External fragment lacks its physical row count")?;
        rows = rows.checked_add(u64::try_from(count).map_err(|_| "Invalid external row count")?)
            .ok_or("External row count exceeds its representation")?;
        for file in &fragment.files {
            if file.base_id.is_some() { return Err("External file has another storage base".into()); }
            relative(&file.path)?;
            if !required.insert(format!("data/{}", file.path)) || required.len() > MAX_PATHS {
                return Err("External dependency inventory is not unique or exceeds its bound".into());
            }
        }
    }
    if let Some(transaction) = manifest.transaction_file.as_deref() {
        relative(transaction)?;
        if !required.insert(format!("_transactions/{transaction}")) || required.len() > MAX_PATHS {
            return Err("External transaction dependency exceeds its inventory bound".into());
        }
    }
    // Only publish a readable shape if the SDK proves a nonempty, single-file,
    // flat partition. Other registered observations remain metadata only.
    let read_declaration = (|| {
        use arrow_schema::DataType;
        if !(1..=1_048_576).contains(&rows) || manifest.fragments.len() != 1
            || !(1..=256).contains(&schema.fields.len()) { return None; }
        let fragment = manifest.fragments.first()?;
        if fragment.id >= u64::from(u32::MAX) || !fragment.overlays.is_empty()
            || fragment.files.len() != 1 { return None; }
        let file = fragment.files.first()?;
        if !file.path.ends_with(".lance") || file.fields.len() != schema.fields.len() { return None; }
        let mut fields = Vec::new();
        let mut names = BTreeSet::new();
        for (index, column) in schema.fields.iter().enumerate() {
            let name = column.name();
            let field_id = manifest.schema.fields.get(index)?.id;
            if field_id < 0 || file.fields[index] != field_id || name.is_empty() || name.len() > 128
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                || name.as_bytes()[0].is_ascii_digit() || !names.insert(name.to_ascii_lowercase()) {
                return None;
            }
            let sql_type = match column.data_type() {
                DataType::Boolean => "BOOLEAN", DataType::Int32 => "INTEGER", DataType::Int64 => "BIGINT",
                DataType::Float64 => "DOUBLE", DataType::Utf8 => "VARCHAR", _ => return None,
            };
            fields.push(LanceExternalReadField { field_id, name: name.clone(),
                sql_type: sql_type.into(), nullable: column.is_nullable() });
        }
        Some(LanceExternalReadDeclaration { partition_id: fragment.id,
            data_relative_path: format!("data/{}", file.path), fields })
    })();
    let result = LanceExternalManifestObservationResult {
        read_declaration,
        version: request.version,
        manifest_relative_path: request.manifest_relative_path,
        manifest_sha256: Some(digest(observed_digest)),
        physical_schema_sha256: Some(digest(schema_sha256.to_vec())),
        row_count: rows,
        required_relative_paths: required.into_iter().collect(),
    };
    if result.encoded_len() > MAX_WIRE_BYTES {
        return Err("External dependency metadata exceeds its wire bound".into());
    }
    Ok(result)
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_external_manifest_observe(
    request: *const u8, request_len: usize, result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if request.is_null() || result.is_null() || request_len == 0
            || request_len > MAX_METADATA_BYTES as usize + 64 * 1024 {
            return Err("External observation requires bounded canonical metadata".into());
        }
        let wire = unsafe { slice::from_raw_parts(request, request_len) };
        let request = LanceExternalManifestObservationRequest::decode(wire)
            .map_err(|e| e.to_string())?;
        if request.encode_to_vec().as_slice() != wire {
            return Err("External manifest observation is not canonical".into());
        }
        let observed = runtime()?.block_on(observe(request))?;
        unsafe { ptr::write(result, into_c_buffer(observed.encode_to_vec())); }
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};

    #[test]
    fn official_sdk_external_manifest_has_real_dependencies() {
        let root = std::env::temp_dir().join(format!("external-observation-{}", uuid::Uuid::new_v4()));
        let uri = root.to_str().unwrap();
        let runtime = runtime().unwrap();
        runtime.block_on(async {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let batch = RecordBatch::try_new(schema.clone(),
                vec![Arc::new(Int64Array::from(vec![11, 22]))]).unwrap();
            let dataset = lance::Dataset::write(RecordBatchIterator::new([Ok(batch)], schema),
                uri, None).await.unwrap();
            let version = dataset.version().version;
            let relative = [format!("_versions/{version}.manifest"),
                format!("_versions/{:020}.manifest", !version)].into_iter()
                .find(|name| root.join(name).is_file()).unwrap();
            let bytes = std::fs::read(root.join(&relative)).unwrap();
            let actual = observe(LanceExternalManifestObservationRequest {
                version,
                manifest_relative_path: relative,
                manifest_sha256: Some(digest(Sha256::digest(&bytes).to_vec())),
                manifest_bytes: bytes,
                metadata_budget_bytes: MAX_METADATA_BYTES,
                ..Default::default()
            }).await.unwrap();
            assert_eq!(actual.version, version);
            assert_eq!(actual.row_count, 2);
            let declared = actual.read_declaration.unwrap();
            assert_eq!(declared.fields.len(), 1);
            assert_eq!(declared.fields[0].name, "id");
            assert_eq!(declared.fields[0].sql_type, "BIGINT");
            assert!(actual.required_relative_paths.contains(&declared.data_relative_path));
            assert!(actual.required_relative_paths.iter().any(|p| p.starts_with("data/")));
            assert!(actual.required_relative_paths.iter().all(|p| root.join(p).is_file()));
            assert_eq!(actual.physical_schema_sha256.unwrap().digest.len(), 32);
        });
        std::fs::remove_dir_all(root).unwrap();
    }
}
