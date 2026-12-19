//! Bounded typed metadata-only field mutation on the original SDK snapshot.
use prost::Message;
use crate::{
    canonical::pangrova::protocol::v2::{
        prepare_schema_evolution_request::Change, LanceAddNullableField, PrepareSchemaEvolutionRequest,
        PrepareSchemaEvolutionResult, SchemaEvolutionOperation,
    },
    modern_mutation_source::{candidate_evidence, complete_mutation, digest32, open_mutation_source},
    modern_read_ffi::ffi,
    modern_storage_ffi::{into_c_buffer, LanceCBuffer, LanceCStorage},
};

/// Decode the exact one-field Arrow IPC message reserved by the catalog.
/// The allocated identifier is a correlation token; the retained official
/// SDK manifest separately proves that the nominated field ID is next.
pub(crate) fn decode_nullable_change(
    request: &PrepareSchemaEvolutionRequest,
    change: &LanceAddNullableField,
) -> Result<arrow_schema::FieldRef, String> {
    if request.operation != SchemaEvolutionOperation::AddNullColumn as i32 {
        return Err("Expected a nullable field addition".into());
    }
    decode_allocated_field(request, &change.arrow_field_schema, change.allocated_field_id,
        &change.field_allocation_id)
}

pub(crate) fn decode_allocated_field(request: &PrepareSchemaEvolutionRequest, bytes: &[u8],
    allocated_field_id: i32, allocation: &str,
) -> Result<arrow_schema::FieldRef, String> {
    if !request.new_field_schema.is_empty() || allocated_field_id < 0 || allocation.len() != 64
        || !allocation.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || bytes.len() < 8 || bytes.len() > 64 * 1024 || !bytes.starts_with(&[0xff; 4])
    {
        return Err("Schema addition requires its bounded typed field allocation".into());
    }
    let length = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if length != bytes.len() - 8 {
        return Err("Schema addition requires one exact Arrow IPC schema message".into());
    }
    let message = arrow_ipc::root_as_message(&bytes[8..]).map_err(|error| error.to_string())?;
    if message.bodyLength() != 0 || message.header_as_schema().is_none() {
        return Err("Schema addition requires an Arrow schema without data bodies".into());
    }
    let schema = arrow_ipc::convert::try_schema_from_ipc_buffer(bytes).map_err(|error| error.to_string())?;
    if !schema.metadata().is_empty() || schema.fields().len() != 1 {
        return Err("Schema addition requires one ordinary field without table metadata".into());
    }
    let field = schema.fields()[0].clone();
    if request.column_names.iter().map(String::as_str).ne([field.name().as_str()]) || !field.is_nullable() {
        return Err("Schema addition differs from its typed nullable field name".into());
    }
    Ok(field)
}

enum QualifiedChange<'a> {
    Project(i32, &'a str, Option<&'a str>),
    Add(i32, arrow_schema::FieldRef),
    Widen(&'a crate::canonical::pangrova::protocol::v2::LanceChangeColumnType),
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_prepare_schema_evolution(
    storage: *const LanceCStorage,
    request_bytes: *const u8,
    request_len: usize,
    out_result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if request_bytes.is_null() || request_len == 0
            || request_len > 16 * 1024 * 1024 || out_result.is_null()
        {
            return Err("Canonical bounded schema request and output are required".into());
        }
        unsafe { *out_result = LanceCBuffer { data: std::ptr::null_mut(), len: 0, capacity: 0 } };
        let bytes = unsafe { std::slice::from_raw_parts(request_bytes, request_len) };
        let request = PrepareSchemaEvolutionRequest::decode(bytes)
            .map_err(|_| "Schema mutation request is not canonical protobuf".to_owned())?;
        if request.encode_to_vec() != bytes || !request.new_field_schema.is_empty() {
            return Err("Schema mutation requires one canonical qualified field operation".into());
        }
        let qualified = match request.change.as_ref() {
            Some(Change::RenameField(change))
                if request.operation == SchemaEvolutionOperation::RenameColumn as i32
                    && request.column_names.iter().map(String::as_str).eq([change.source_name.as_str(), change.target_name.as_str()]) =>
                QualifiedChange::Project(change.field_id, change.source_name.as_str(), Some(change.target_name.as_str())),
            Some(Change::DropField(change))
                if request.operation == SchemaEvolutionOperation::DropColumn as i32
                    && request.column_names.iter().map(String::as_str).eq([change.source_name.as_str()]) =>
                QualifiedChange::Project(change.field_id, change.source_name.as_str(), None),
            Some(Change::ChangeColumnType(change)) => QualifiedChange::Widen(change),
            Some(Change::AddNullableField(change)) =>
                QualifiedChange::Add(change.allocated_field_id, decode_nullable_change(&request, change)?),
            _ => return Err("Schema mutation field operation is not qualified".into()),
        };
        let context = unsafe { storage.as_ref() }.ok_or("Schema mutation requires storage authority")?.context();
        let version = request.version.checked_add(1).ok_or("Schema mutation version exceeds its bound")?;
        let manifest_sha256 = request.manifest_sha256.clone();
        let prepared = complete_mutation(request.deadline_epoch_ms, async {
            let source = open_mutation_source(context,
                request.source.as_ref().ok_or("Schema mutation requires immutable source")?,
                request.catalog.as_ref().ok_or("Schema mutation requires catalog")?,
                request.security.as_ref().ok_or("Schema mutation requires security")?,
                &request.dataset_uri, request.version, digest32(manifest_sha256.as_ref())?).await?;
            let timestamp = u128::from(source.intent.timestamp_epoch_nanos);
            let mut data = Vec::new();
            let change = match qualified {
                QualifiedChange::Widen(field) => {
                    let (rewrite, bytes) = source.session.prepare_type_change(&request, field,
                        &source.intent.publication_intent_id, source.transaction_id, timestamp)
                        .await.map_err(|error| error.to_string())?;
                    data = bytes;
                    Ok(rewrite)
                }
                QualifiedChange::Project(field_id, name, target) => source.session.prepare_schema_field_change(
                    field_id, name, target, &source.intent.publication_intent_id, source.transaction_id, timestamp).await,
                QualifiedChange::Add(field_id, field) => source.session.prepare_nullable_schema_field(
                    field.as_ref(), field_id, &source.intent.publication_intent_id, source.transaction_id, timestamp).await,
            }.map_err(|error| error.to_string())?;
            let frozen = change.freeze_in_memory(source.candidate_budget).await.map_err(|error| error.to_string())?;
            if frozen.version != version { return Err("SDK candidate version differs from accepted source".into()); }
            let (txn, result) = candidate_evidence(frozen, &source.intent)?;
            Ok((txn, result, data))
        })?;
        let result = PrepareSchemaEvolutionResult {
            transaction_bytes: prepared.0,
            manifest_sha256,
            new_version: version,
            sdk_joined: true,
            candidate: Some(prepared.1),
            rewrite_data: prepared.2,
        };
        unsafe { *out_result = into_c_buffer(result.encode_to_vec()) };
        Ok(0)
    })
}

/// Independent read-only observation of the candidate that was already
/// persisted by the original authority. No new UUID or SDK transaction.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_observe_schema_mutation(
    storage: *const LanceCStorage,
    request_bytes: *const u8,
    request_len: usize,
    out_result: *mut LanceCBuffer,
) -> i32 {
    use crate::canonical::pangrova::protocol::v2::{
        ObserveSchemaMutationRequest, ObserveSchemaMutationResult,
    };
    use crate::modern_mutation_source::open_receipt;
    ffi(-1, || {
        if request_bytes.is_null() || request_len == 0
            || request_len > 16 * 1024 * 1024 || out_result.is_null()
        {
            return Err("Canonical bounded candidate observation request and output are required".into());
        }
        unsafe { *out_result = LanceCBuffer { data: std::ptr::null_mut(), len: 0, capacity: 0 } };
        let bytes = unsafe { std::slice::from_raw_parts(request_bytes, request_len) };
        let request = ObserveSchemaMutationRequest::decode(bytes)
            .map_err(|_| "Mutation observation request is not canonical protobuf".to_owned())?;
        if request.encode_to_vec() != bytes {
            return Err("Mutation observation request is not canonical protobuf".into());
        }
        digest32(request.joined_response_sha256.as_ref())?;
        let preparation = request.preparation.as_ref().ok_or("Mutation observation lacks original preparation")?;
        let wire_source = preparation.source.as_ref().ok_or("Mutation observation lacks original accepted source")?;
        let base_receipt = wire_source.exact_receipts.as_ref()
            .and_then(|receipts| receipts.manifest.clone()).ok_or("Mutation observation lacks original manifest receipt")?;
        let candidate_receipt = request.candidate_manifest.as_ref().ok_or("Mutation observation lacks candidate receipt")?;
        let transaction_receipt = request.candidate_transaction.as_ref().ok_or("Mutation observation lacks original transaction receipt")?;
        let reference = wire_source.accepted_snapshot.as_ref().ok_or("Mutation observation lacks original catalog source")?;
        let context = unsafe { storage.as_ref() }.ok_or("Mutation observation requires storage authority")?.context();
        let (base, candidate, change) = complete_mutation(request.deadline_epoch_ms, async {
            // Observation has a fresh admitted command owner. The original
            // preparation's immutable snapshot+intent remain unchanged.
            let accepted = open_mutation_source(context, wire_source,
                preparation.catalog.as_ref().ok_or("Mutation observation requires catalog")?,
                preparation.security.as_ref().ok_or("Mutation observation requires security")?,
                &preparation.dataset_uri, preparation.version,
                digest32(preparation.manifest_sha256.as_ref())?).await?;
            let (store, root) = context.ordinary_object_store(&preparation.dataset_uri).await?;
            let range = wire_source.metadata_budget_bytes as usize;
            let candidate_object = open_receipt(&store, &root, &reference.exact_revision_scope_sha256,
                candidate_receipt, range).await?;
            let transaction_object = open_receipt(&store, &root, &reference.exact_revision_scope_sha256,
                transaction_receipt, range).await?;
            if let Some(Change::ChangeColumnType(change)) = preparation.change.as_ref() {
                let receipt = request.candidate_data.as_ref().ok_or("Missing original rewritten DATA")?;
                let path = format!("data/{}.lance", accepted.transaction_id);
                if receipt.relative_path != path { return Err("Different type-change DATA identity".into()); }
                let data = open_receipt(&store, &root, &reference.exact_revision_scope_sha256, receipt, range).await?;
                return accepted.session.observe_type_change(preparation, change, base_receipt,
                    candidate_object, candidate_receipt.clone(), transaction_object,
                    transaction_receipt.clone(), request.candidate_version, data, receipt).await
                    .map_err(|error| error.to_string());
            }
            if request.candidate_data.is_some() { return Err("Unexpected schema DATA".into()); }
            accepted.session.observe_schema_mutation(preparation, base_receipt,
                candidate_object, candidate_receipt.clone(), transaction_object,
                transaction_receipt.clone(), request.candidate_version).await
                .map_err(|error| error.to_string())
        })?;
        let result = ObserveSchemaMutationResult {
            joined_response_sha256: request.joined_response_sha256,
            base: Some(base), candidate: Some(candidate),
            transaction: request.candidate_transaction,
            change: Some(change), sdk_joined: true,
        };
        let encoded = result.encode_to_vec();
        if encoded.len() > 8 * 1024 * 1024 {
            return Err("Candidate observation exceeds its bounded result".into());
        }
        unsafe { *out_result = into_c_buffer(encoded) };
        Ok(0)
    })
}

#[cfg(all(test, feature = "qualification"))]
#[path = "../sdk-tests/modern-catalog/src/modern_schema_evolution_ffi_tests.rs"]
mod tests;
