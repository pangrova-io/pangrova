//! Bounded metadata-only schema evolution FFI bridge.
//! Opens a manifest-only SnapshotReadSession from the accepted catalog reference
//! and delegates to Lance SDK schema evolution operations.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::Schema;
use object_store::path::Path;
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, Checksum, PrepareSchemaEvolutionRequest, PrepareSchemaEvolutionResult,
        SchemaEvolutionOperation,
    },
    control_metadata,
    exact_object::ExactObject,
    managed_reference::remaining_commit_time,
    modern_read::{ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES},
    modern_read_ffi::ffi,
    modern_storage_ffi::{into_c_buffer, LanceCBuffer, LanceCStorage},
    physical_file::{legacy_digest, METADATA_BUDGET},
    storage::StorageContext,
    storage_sdk::scoped_lance_store,
};

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_prepare_schema_evolution(
    storage: *const LanceCStorage,
    request_bytes: *const u8,
    request_len: usize,
    operation: i32,
    column_names_ptr: *const *const u8,
    column_names_len: *const usize,
    column_names_count: usize,
    new_field_schema_ptr: *const u8,
    new_field_schema_len: usize,
    out_result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if request_bytes.is_null()
            || request_len == 0
            || request_len > 8 * 1024 * 1024
            || out_result.is_null()
        {
            return Err("Canonical bounded schema evolution request and output are required".to_owned());
        }
        unsafe {
            *out_result = LanceCBuffer {
                data: std::ptr::null_mut(),
                len: 0,
                capacity: 0,
            };
        }
        let bytes = unsafe { std::slice::from_raw_parts(request_bytes, request_len) };
        let request = PrepareSchemaEvolutionRequest::decode(bytes)
            .map_err(|_| "Schema evolution request is not canonical protobuf".to_owned())?;
        if request.encode_to_vec() != bytes {
            return Err("Schema evolution request is not canonical protobuf".to_owned());
        }
        let op = SchemaEvolutionOperation::try_from(operation)
            .map_err(|_| "Invalid schema evolution operation".to_owned())?;
        if op == SchemaEvolutionOperation::Unspecified {
            return Err("Schema evolution operation is unspecified".to_owned());
        }
        let column_names = if column_names_count > 0 {
            if column_names_ptr.is_null() || column_names_len.is_null() {
                return Err("Schema evolution column names are required".to_owned());
            }
            let ptrs = unsafe { std::slice::from_raw_parts(column_names_ptr, column_names_count) };
            let lens = unsafe { std::slice::from_raw_parts(column_names_len, column_names_count) };
            let mut names = Vec::with_capacity(column_names_count);
            for i in 0..column_names_count {
                if ptrs[i].is_null() || lens[i] == 0 {
                    return Err("Schema evolution column name is empty".to_owned());
                }
                let name_bytes = unsafe { std::slice::from_raw_parts(ptrs[i], lens[i]) };
                let name = std::str::from_utf8(name_bytes)
                    .map_err(|_| "Schema evolution column name is not valid UTF-8".to_owned())?;
                names.push(name.to_string());
            }
            names
        } else {
            Vec::new()
        };
        let new_field_schema = if new_field_schema_len > 0 {
            if new_field_schema_ptr.is_null() {
                return Err("Schema evolution new field schema is required".to_owned());
            }
            Some(unsafe { std::slice::from_raw_parts(new_field_schema_ptr, new_field_schema_len) }.to_vec())
        } else {
            None
        };
        let remaining = remaining_commit_time(request.deadline_epoch_ms)?;
        let storage_ref = unsafe { storage.as_ref() }
            .ok_or("Schema evolution requires storage authority")?;
        let context = storage_ref.context();
        let security = request
            .security
            .as_ref()
            .ok_or("Missing schema evolution security")?;
        let catalog = request
            .catalog
            .as_ref()
            .ok_or("Missing schema evolution catalog")?;
        context.require_binding(catalog, &security.tenant_id)?;
        context.require_uri(&request.dataset_uri, None)?;
        let manifest_ref = request
            .manifest_sha256
            .as_ref()
            .ok_or("Schema evolution requires its exact manifest digest")?;
        if manifest_ref.algorithm != Algorithm::Sha256 as i32 || manifest_ref.digest.len() != 32 {
            return Err("Schema evolution manifest digest is not SHA-256".to_owned());
        }
        let mut manifest_digest = [0u8; 32];
        manifest_digest.copy_from_slice(&manifest_ref.digest);
        let result = context.runtime().block_on(tokio::time::timeout(
            remaining,
            execute_schema_evolution(context, request, manifest_digest, op, column_names, new_field_schema),
        ))
        .map_err(|_| "Schema evolution deadline exceeded".to_owned())??;
        unsafe { *out_result = into_c_buffer(result) };
        Ok(0)
    })
}

async fn execute_schema_evolution(
    context: &StorageContext,
    request: PrepareSchemaEvolutionRequest,
    manifest_digest: [u8; 32],
    operation: SchemaEvolutionOperation,
    column_names: Vec<String>,
    new_field_schema: Option<Vec<u8>>,
) -> Result<Vec<u8>, String> {
    let session =
        open_evolution_session(context, &request.dataset_uri, request.version, manifest_digest).await?;
    let change = session
        .prepare_schema_evolution(
            operation,
            &column_names,
            new_field_schema.as_deref(),
            &request.execution_id,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| "system clock".to_owned())?
                .as_nanos(),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(PrepareSchemaEvolutionResult {
        transaction_bytes: change.transaction_bytes,
        manifest_sha256: Some(Checksum {
            algorithm: Algorithm::Sha256 as i32,
            digest: change.source_manifest_sha256.to_vec(),
        }),
        new_version: request.version + 1,
        sdk_joined: true,
    }
    .encode_to_vec())
}

/// Opens a manifest-only SnapshotReadSession from the ordinary catalog storage.
/// Reads the manifest bytes to extract the membership tag and schema digest,
/// then constructs the SnapshotReadInput with CatalogV1 membership.
async fn open_evolution_session(
    context: &StorageContext,
    dataset_uri: &str,
    version: u64,
    expected_manifest_digest: [u8; 32],
) -> Result<Arc<SnapshotReadSession>, String> {
    let (store, base) = context.ordinary_object_store(dataset_uri).await?;
    let manifest_path = base
        .clone()
        .join(format!("_versions/{version}.manifest"));
    let manifest_bytes = control_metadata::read(
        store.as_ref(),
        &manifest_path,
        None,
        METADATA_BUDGET as usize,
        None,
    )
    .await
    .map_err(|error| error.to_string())?;
    let actual_digest = Sha256::digest(&manifest_bytes);
    if actual_digest.as_slice() != expected_manifest_digest {
        return Err("Schema evolution manifest digest differs from the pinned dataset".to_owned());
    }
    let sdk = scoped_lance_store(store.clone());
    let lance_manifest = lance_table::io::manifest::read_manifest(&sdk, &manifest_path, None)
        .await
        .map_err(|error| error.to_string())?;
    if lance_manifest.version != version {
        return Err(format!(
            "Schema evolution manifest version {} differs from the pinned {}",
            lance_manifest.version, version
        ));
    }
    let membership_id = lance_manifest
        .tag
        .clone()
        .ok_or("Schema evolution manifest lacks its membership tag")?;
    let schema: Schema = (&lance_manifest.schema).into();
    let schema_digest = legacy_digest(&schema).map_err(|error| error.to_string())?;
    let observed = control_metadata::observe(store.as_ref(), &manifest_path, None)
        .await
        .map_err(|error| error.to_string())?;
    let manifest_object =
        ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize)
            .map_err(|error| error.to_string())?;
    let session = SnapshotReadSession::open(
        SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: membership_id,
                schema_sha256: schema_digest,
            },
            version,
            manifest_sha256: expected_manifest_digest,
            manifest: manifest_object,
            dataset_root: base,
            bases: HashMap::new(),
            objects: HashMap::new(),
        },
        u32::MAX as u64,
        METADATA_BUDGET,
        MAX_DECODED_BYTES,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(session)
}
