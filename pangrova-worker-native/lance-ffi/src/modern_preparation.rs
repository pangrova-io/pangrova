//! Immutable SDK candidate preparation on the one modern SDK graph. Visibility
//! remains exclusively in PostgreSQL; this command never publishes source
//! visibility, it only prepares the reserved private candidate manifest.
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::CommitBuilder;
use lance_io::object_store::{ObjectStore as LanceStore, ObjectStoreParams, ObjectStoreRegistry};
use lance_table::format::pb;
use lance_table::format::Manifest;
use object_store::{path::Path, GetOptions};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::canonical::pangrova::protocol::v2::{self as wire, write_output_binding::Binding};
use crate::managed_reference::{remaining_commit_time, validate as validate_reference};
use crate::canonical::pangrova::protocol::v2::LanceWriteOperation;
use crate::modern_dataset_write_ffi::{
    object_path, sha256, transaction_object_key, validate_relative_object_key,
    validate_sidecar_version,
};
use crate::modern_managed::{self as managed, CatalogCommitHandler};
use crate::modern_read_ffi::ffi;
use crate::modern_storage_ffi::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage};
use crate::storage::StorageContext;
use crate::{blob_contract, control_metadata};

const PAGE_SIZE: usize = 512;
const MAX_PAGES: usize = 4096;
const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
const MAX_INLINE_FRAGMENT_BYTES: usize = 64 * 1024;
const MAX_TRANSACTION_SIDECAR_BYTES: usize = 64 * 1024 * 1024;
const MAX_AGGREGATE_TRANSACTION_BYTES: usize = 256 * 1024 * 1024;
const SHA256_DIGEST_SIZE: usize = 32;
const LANCE_WRITE_FRAGMENT_VERSION: u32 = 2;

fn checksum(bytes: Vec<u8>) -> wire::Checksum {
    wire::Checksum {
        algorithm: wire::checksum::Algorithm::Sha256 as i32,
        digest: bytes,
    }
}

/// Shared membership proof. The cleanup command must use this exact function.
pub(crate) fn proof(
    object: &wire::PreparedSourceObject,
    digest: &mut Sha256,
) -> Result<usize, String> {
    validate_relative_object_key(&object.relative_path, "prepared source object")?;
    if !object.relative_path.is_ascii() {
        return Err("Source object paths must be ASCII".into());
    }
    let len =
        u32::try_from(object.relative_path.len()).map_err(|_| "Source object path exceeds u32")?;
    digest.update(len.to_be_bytes());
    digest.update(object.relative_path.as_bytes());
    digest.update(object.size_bytes.to_be_bytes());
    if object.purpose != wire::SourceObjectPurpose::Source as i32
        && object.purpose != wire::SourceObjectPurpose::WinnerSidecar as i32
    {
        return Err("Invalid source object purpose".into());
    }
    let mut size = object.relative_path.len() + 16;
    if object.s3_version_id.is_empty() {
        digest.update((object.purpose as u32).to_be_bytes());
    } else {
        if object.purpose != wire::SourceObjectPurpose::WinnerSidecar as i32
            || object.s3_version_id == "null"
            || object.s3_version_id.len() > 1024
        {
            return Err("Invalid write-time S3 sidecar version".into());
        }
        digest.update((object.purpose as u32 | (1 << 31)).to_be_bytes());
        digest.update((object.s3_version_id.len() as u32).to_be_bytes());
        digest.update(object.s3_version_id.as_bytes());
        size += 4 + object.s3_version_id.len();
    }
    Ok(size)
}

struct ValidatedFragmentReference {
    fragment: wire::LanceWriteFragment,
    transaction_digest: Vec<u8>,
    s3_version_id: String,
    relative_object_key: String,
    transaction_size: usize,
}

fn validate_fragment_reference(
    bytes: &[u8],
    expected_staging_prefix: &str,
    dataset_uri: &str,
    write_id: &str,
    tenant_id: &str,
    generation: &str,
    operation: LanceWriteOperation,
    expected_read_version: u64,
    schema_fence_sha256: &[u8; SHA256_DIGEST_SIZE],
) -> Result<ValidatedFragmentReference, String> {
    validate_relative_object_key(expected_staging_prefix, "expected_staging_prefix")?;
    if bytes.is_empty() || bytes.len() > MAX_INLINE_FRAGMENT_BYTES {
        return Err("Lance write fragment is empty or exceeds the 64 KiB hard limit".to_owned());
    }
    let fragment = wire::LanceWriteFragment::decode(bytes)
        .map_err(|error| format!("invalid Lance write fragment protobuf: {error}"))?;
    if fragment.contract_version != LANCE_WRITE_FRAGMENT_VERSION {
        return Err(format!(
            "unsupported Lance write fragment version: {}",
            fragment.contract_version
        ));
    }
    if fragment.dataset_uri != dataset_uri
        || fragment.write_id != write_id
        || LanceWriteOperation::parse(fragment.operation)? != operation
        || fragment.read_version != expected_read_version
        || fragment.schema_fence_sha256 != schema_fence_sha256.as_slice()
    {
        return Err("Lance write fragment does not match the connector-owned commit fence".to_owned());
    }
    let task_attempt = fragment
        .task_attempt
        .as_ref()
        .ok_or_else(|| "Lance write fragment is missing task_attempt".to_owned())?;
    task_attempt.validate()?;
    let reference = fragment
        .transaction
        .as_ref()
        .ok_or_else(|| "Lance write fragment is missing transaction reference".to_owned())?;
    let checksum = reference
        .sha256
        .as_ref()
        .ok_or_else(|| "Lance transaction reference is missing SHA-256".to_owned())?;
    if checksum.algorithm != wire::checksum::Algorithm::Sha256 as i32
        || checksum.digest.len() != SHA256_DIGEST_SIZE
    {
        return Err("Lance transaction reference has an invalid SHA-256".to_owned());
    }
    validate_sidecar_version(&fragment.dataset_uri, &reference.s3_version_id)?;
    let expected_key = transaction_object_key(expected_staging_prefix, &checksum.digest)?;
    if reference.tenant_id != tenant_id
        || reference.write_id != write_id
        || reference.generation != generation
        || reference.task_attempt.as_ref() != Some(task_attempt)
        || reference.relative_object_key != expected_key
    {
        return Err("Lance transaction reference violates the connector-owned namespace fence".to_owned());
    }
    let transaction_size = usize::try_from(reference.size_bytes)
        .map_err(|_| "Lance transaction sidecar size exceeds the platform limit")?;
    if transaction_size == 0 || transaction_size > MAX_TRANSACTION_SIDECAR_BYTES {
        return Err("Lance transaction sidecar size violates the 64 MiB hard limit".to_owned());
    }
    let transaction_digest = checksum.digest.clone();
    let s3_version_id = reference.s3_version_id.clone();
    Ok(ValidatedFragmentReference {
        fragment,
        transaction_digest,
        s3_version_id,
        relative_object_key: expected_key,
        transaction_size,
    })
}

async fn read_transaction_sidecar(
    storage: &StorageContext,
    dataset_uri: &str,
    relative_key: &str,
    expected_size: usize,
    version: &str,
) -> Result<Vec<u8>, String> {
    if expected_size == 0 || expected_size > MAX_TRANSACTION_SIDECAR_BYTES {
        return Err("Lance transaction sidecar size violates the hard limit".to_owned());
    }
    let (store, base) = LanceStore::from_uri_and_params(
        Arc::new(ObjectStoreRegistry::default()),
        dataset_uri,
        &storage.static_params(),
    )
    .await
    .map_err(|error| format!("failed to open Lance transaction object store: {error}"))?;
    let path = object_path(&base, relative_key)?;
    validate_sidecar_version(dataset_uri, version)?;
    control_metadata::read(
        store.inner.as_ref(),
        &path,
        Some(expected_size),
        MAX_TRANSACTION_SIDECAR_BYTES,
        (!version.is_empty()).then_some(version),
    )
    .await
    .map_err(|error| format!("Lance transaction sidecar: {error}"))
}

fn decode_transaction(bytes: &[u8]) -> Result<Transaction, String> {
    let message = pb::Transaction::decode(bytes)
        .map_err(|error| format!("invalid Lance transaction protobuf: {error}"))?;
    Transaction::try_from(message).map_err(|error| format!("invalid Lance transaction: {error}"))
}

fn operation_fragments(operation: &Operation) -> Result<&[lance_table::format::Fragment], String> {
    match operation {
        Operation::Append { fragments } | Operation::Overwrite { fragments, .. } => Ok(fragments),
        _ => Err("Lance SQL table writes only accept Append or Overwrite transactions".to_owned()),
    }
}

fn transaction_row_count(transaction: &Transaction) -> Result<u64, String> {
    operation_fragments(&transaction.operation)?
        .iter()
        .try_fold(0_u64, |total, fragment| {
            let rows = fragment
                .physical_rows
                .ok_or_else(|| "Lance transaction fragment is missing physical_rows".to_owned())?;
            let rows =
                u64::try_from(rows).map_err(|_| "Lance fragment row count exceeds u64".to_owned())?;
            total
                .checked_add(rows)
                .ok_or_else(|| "Lance transaction row count overflow".to_owned())
        })
}

pub(crate) fn data_objects(
    fragments: &[lance_table::format::Fragment],
) -> Result<HashSet<String>, String> {
    let mut objects = HashSet::new();
    for fragment in fragments {
        // SQL CREATE/APPEND/OVERWRITE emits only immutable data files. Other SDK
        // operations must supply a complete object contract before they can be accepted.
        if fragment.deletion_file.is_some() || fragment.row_id_meta.is_some() {
            return Err(
                "SQL candidate contains unsupported deletion or external row-id objects".into(),
            );
        }
        for file in &fragment.files {
            validate_relative_object_key(&file.path, "Lance data file")?;
            let path = format!("data/{}", file.path);
            if !objects.insert(path) {
                return Err("SDK fragments share a data object unexpectedly".into());
            }
        }
    }
    Ok(objects)
}

fn managed_data_objects(manifest: &Manifest) -> Result<HashSet<String>, String> {
    if manifest.index_section.is_some() || manifest.has_managed_blobs() {
        return Err("Managed SQL source contains unsupported SDK index/blob objects".into());
    }
    let schema: arrow_schema::Schema = (&manifest.schema).into();
    blob_contract::require_managed_dataset_schema(&schema)?;
    data_objects(&manifest.fragments)
}

struct Inputs {
    binding: wire::LanceWriteBinding,
    reservation: wire::SourcePublicationReservation,
    operation: LanceWriteOperation,
    tenant: String,
    references: Vec<ValidatedFragmentReference>,
}

fn validate(request: &wire::PrepareDistributedWriteRequest) -> Result<Inputs, String> {
    if request.encoded_len() > MAX_REQUEST_BYTES
        || request.fragments.is_empty()
        || request.fragments.len() > 4096
        || request.object_page_size as usize != PAGE_SIZE
        || request.object_page_index as usize >= MAX_PAGES
        || request.execution_id.is_empty()
        || request.control_epoch == 0
        || request.commit_fingerprint.len() != 64
        || !request
            .commit_fingerprint
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("Incomplete or oversized canonical source preparation".into());
    }
    let security = request
        .security
        .as_ref()
        .ok_or("Source preparation requires security")?;
    if security.tenant_id.is_empty() || security.principal.is_empty() {
        return Err("Missing source identity".into());
    }
    let owner = request
        .execution_owner
        .as_ref()
        .ok_or("Missing current execution owner")?;
    let original = request
        .intent_execution_owner
        .as_ref()
        .ok_or("Missing durable intent owner")?;
    for value in [owner, original] {
        if value.owner_id.is_empty()
            || value.owner_incarnation.is_empty()
            || value.fencing_token == 0
        {
            return Err("Incomplete execution owner".into());
        }
    }
    if owner.fencing_token < original.fencing_token
        || (owner.fencing_token == original.fencing_token && owner != original)
    {
        return Err("Source preparation authority conflicts with durable intent".into());
    }
    let binding = match request
        .output_binding
        .as_ref()
        .and_then(|output| output.binding.as_ref())
    {
        Some(Binding::Lance(binding)) => binding.clone(),
        _ => return Err("Source preparation requires Lance binding".into()),
    };
    let operation = LanceWriteOperation::parse(binding.operation)?;
    if (operation == LanceWriteOperation::Create) != (binding.expected_read_version == 0)
        || binding.expected_read_version == u64::MAX
        || binding.write_id.is_empty()
        || binding.generation.is_empty()
        || binding.transaction_staging_prefix != binding.allocation_staging_prefix
    {
        return Err("Source preparation allocation is invalid".into());
    }
    let fence: [u8; SHA256_DIGEST_SIZE] = binding
        .schema_fence_sha256
        .as_ref()
        .filter(|value| value.algorithm == wire::checksum::Algorithm::Sha256 as i32)
        .ok_or("Missing physical schema fence")?
        .digest
        .as_slice()
        .try_into()
        .map_err(|_| "Invalid schema fence")?;
    let reservation = request
        .reservation
        .clone()
        .ok_or("Missing metadata reservation")?;
    if reservation.table_id.is_empty()
        || reservation.table_generation == 0
        || reservation.tenant_id != security.tenant_id
        || (!reservation.exact_revision_scope_sha256.is_empty()
            && (!binding.dataset_uri.starts_with("s3://")
                || reservation.exact_revision_scope_sha256.len() != 32))
        || reservation.manifest_relative_path
            != format!("_pangrova/prepared/{}.manifest", request.commit_fingerprint)
        || reservation.base_snapshot != binding.base_snapshot
        || (binding.expected_read_version == 0) != reservation.base_snapshot.is_none()
    {
        return Err("Source preparation differs from its reserved identity".into());
    }
    if let Some(base) = reservation.base_snapshot.as_ref() {
        validate_reference(base, &binding.dataset_uri, binding.expected_read_version)?;
        if base.table_id != reservation.table_id
            || base.table_generation != reservation.table_generation
            || base.tenant_id != security.tenant_id
            || base.catalog != binding.catalog
            || base.physical_schema_sha256 != binding.schema_fence_sha256
        {
            return Err("Source preparation accepted base differs from allocation".into());
        }
    }
    let mut references = Vec::with_capacity(request.fragments.len());
    let mut attempts = HashSet::new();
    let mut partitions = HashSet::new();
    let mut tasks = HashSet::new();
    let mut epoch = None;
    let mut total = 0usize;
    for winner in &request.fragments {
        let attempt = winner
            .task_attempt
            .as_ref()
            .ok_or("Missing winner identity")?;
        attempt.validate()?;
        if attempt.query_or_job_id != request.execution_id
            || attempt.execution_owner.as_ref() != Some(original)
            || attempt.control_epoch > request.control_epoch
            || !attempts.insert(attempt.encode_to_vec())
            || !partitions.insert((attempt.stage_id, attempt.partition_id))
            || !tasks.insert(attempt.task_id.clone())
            || epoch.is_some_and(|value| value != attempt.plan_epoch)
        {
            return Err("Preparation winner provenance, uniqueness or plan epoch is invalid".into());
        }
        epoch = Some(attempt.plan_epoch);
        if winner.sha256.as_ref() != Some(&checksum(sha256(&winner.commit_metadata))) {
            return Err("Winner metadata checksum mismatch".into());
        }
        let prefix = format!(
            "{}/attempt-{}",
            binding.allocation_staging_prefix,
            crate::write_identity::hex_digest(&sha256(&attempt.encode_to_vec()))
        );
        let reference = validate_fragment_reference(
            &winner.commit_metadata,
            &prefix,
            &binding.dataset_uri,
            &binding.write_id,
            &security.tenant_id,
            &binding.generation,
            operation,
            binding.expected_read_version,
            &fence,
        )?;
        if reference.fragment.task_attempt.as_ref() != Some(attempt) {
            return Err("Winner sidecar identity differs from receipt".into());
        }
        total = total
            .checked_add(reference.transaction_size)
            .filter(|value| *value <= MAX_AGGREGATE_TRANSACTION_BYTES)
            .ok_or("Aggregate sidecar metadata exceeds its bound")?;
        references.push(reference);
    }
    references.sort_by_key(|reference| {
        reference
            .fragment
            .task_attempt
            .as_ref()
            .unwrap()
            .encode_to_vec()
    });
    Ok(Inputs {
        binding,
        reservation,
        operation,
        tenant: security.tenant_id.clone(),
        references,
    })
}

async fn aggregate(
    storage: &StorageContext,
    inputs: &Inputs,
    fingerprint: &str,
) -> Result<(Transaction, HashSet<String>), String> {
    let mut combined = Vec::new();
    let mut overwrite_schema = None;
    let mut owned = HashSet::new();
    for reference in &inputs.references {
        let bytes = read_transaction_sidecar(
            storage,
            &inputs.binding.dataset_uri,
            &reference.relative_object_key,
            reference.transaction_size,
            &reference.s3_version_id,
        )
        .await?;
        if sha256(&bytes) != reference.transaction_digest {
            return Err("Sidecar SHA-256 differs from winner receipt".into());
        }
        let transaction = decode_transaction(&bytes)?;
        if transaction.read_version != inputs.binding.expected_read_version
            || transaction_row_count(&transaction)? != reference.fragment.rows_written
        {
            return Err("Sidecar version, rows or blob operation violates allocation".into());
        }
        match (&transaction.operation, inputs.operation) {
            (Operation::Append { .. }, LanceWriteOperation::Append)
            | (
                Operation::Overwrite { .. },
                LanceWriteOperation::Create | LanceWriteOperation::Overwrite,
            ) => {}
            _ => return Err("Sidecar operation differs from allocation".into()),
        }
        owned.insert(reference.relative_object_key.clone());
        for path in data_objects(operation_fragments(&transaction.operation)?)? {
            if !owned.insert(path) {
                return Err("Winning attempts reuse a data object".into());
            }
        }
        match transaction.operation {
            Operation::Append { fragments } => combined.extend(fragments),
            Operation::Overwrite {
                fragments,
                schema,
                config_upsert_values,
                initial_bases,
            } => {
                if initial_bases.is_some() {
                    return Err("SQL sidecar registers unsupported base paths".into());
                }
                let physical_schema: arrow_schema::Schema = (&schema).into();
                blob_contract::require_managed_dataset_schema(&physical_schema)?;
                if config_upsert_values.is_some_and(|values| !values.is_empty()) {
                    return Err("SQL sidecar mutates SDK config".into());
                }
                if overwrite_schema
                    .as_ref()
                    .is_some_and(|value| value != &schema)
                {
                    return Err("Winning schemas disagree".into());
                }
                overwrite_schema = Some(schema);
                combined.extend(fragments);
            }
            _ => unreachable!("validated sidecar operation"),
        }
    }
    let operation = if inputs.operation == LanceWriteOperation::Append {
        Operation::Append {
            fragments: combined,
        }
    } else {
        Operation::Overwrite {
            fragments: combined,
            schema: overwrite_schema.ok_or("Overwrite has no schema")?,
            config_upsert_values: None,
            initial_bases: None,
        }
    };
    let mut transaction = Transaction::new(
        inputs.binding.expected_read_version,
        operation,
        Some(fingerprint.to_owned()),
    );
    transaction.uuid = fingerprint.to_owned();
    Ok((transaction, owned))
}

async fn candidate_reference(
    store: &LanceStore,
    base: &Path,
    inputs: &Inputs,
    fingerprint: &str,
) -> Result<Option<wire::AcceptedSourceSnapshotRef>, String> {
    let path = object_path(base, &inputs.reservation.manifest_relative_path)?;
    let metadata = match control_metadata::observe(store.inner.as_ref(), &path, None).await {
        Ok(value) => value,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(format!("Candidate HEAD outcome is unknown: {error}")),
    };
    let bytes = control_metadata::read_observed(
        store.inner.as_ref(),
        &metadata,
        None,
        crate::managed_reference::MAX_MANIFEST_BYTES,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(Some(wire::AcceptedSourceSnapshotRef {
        catalog: inputs.binding.catalog.clone(),
        table_id: inputs.reservation.table_id.clone(),
        table_generation: inputs.reservation.table_generation,
        dataset_uri: inputs.binding.dataset_uri.clone(),
        version: inputs.binding.expected_read_version + 1,
        manifest_relative_path: inputs.reservation.manifest_relative_path.clone(),
        manifest_sha256: Some(checksum(sha256(&bytes))),
        physical_schema_sha256: inputs.binding.schema_fence_sha256.clone(),
        size_bytes: metadata.size as u64,
        naming_scheme: "V2".into(),
        membership_id: fingerprint.into(),
        tenant_id: inputs.tenant.clone(),
        accepted_origin_catalog_revision: inputs
            .binding
            .catalog
            .as_ref()
            .ok_or("Missing candidate catalog")?
            .catalog_revision,
        exact_revision_scope_sha256: inputs.reservation.exact_revision_scope_sha256.clone(),
    }))
}

async fn head_size(store: &LanceStore, path: &Path) -> Result<u64, String> {
    let response = store
        .inner
        .get_opts(path, GetOptions { head: true, ..Default::default() })
        .await
        .map_err(|error| format!("Source object HEAD: {error}"))?;
    Ok(response.meta.size as u64)
}

// SDK 15 offers no non-deprecated prepared-store injection for this commit path.
// The prepared immutable store keeps its conditional-create aggregate
// transaction semantics through this retained injection point.
#[allow(deprecated)]
pub(crate) async fn prepare(
    storage: &StorageContext,
    request: wire::PrepareDistributedWriteRequest,
) -> Result<wire::PrepareDistributedWriteResult, String> {
    let inputs = validate(&request)?;
    storage.require_binding(
        inputs
            .binding
            .catalog
            .as_ref()
            .ok_or("Missing catalog binding")?,
        &inputs.tenant,
    )?;
    storage.require_uri(&inputs.binding.dataset_uri, Some(&inputs.tenant))?;
    storage.require_source_revision_scope(
        &inputs.binding.dataset_uri,
        &inputs.reservation.exact_revision_scope_sha256,
    )?;
    let params: ObjectStoreParams = storage.static_params();
    let (store, base) = LanceStore::from_uri_and_params(
        Arc::new(ObjectStoreRegistry::default()),
        &inputs.binding.dataset_uri,
        &params,
    )
    .await
    .map_err(|error| error.to_string())?;
    let (transaction, mut owned) = aggregate(storage, &inputs, &request.commit_fingerprint).await?;
    let mut reference = candidate_reference(&store, &base, &inputs, &request.commit_fingerprint).await?;
    if reference.is_none() {
        let handler = Arc::new(CatalogCommitHandler {
            accepted: inputs.reservation.base_snapshot.clone(),
            candidate: Some((
                inputs.reservation.manifest_relative_path.clone(),
                inputs.binding.expected_read_version + 1,
                request.commit_fingerprint.clone(),
            )),
        });
        let result = if let Some(accepted) = inputs.reservation.base_snapshot.as_ref() {
            let dataset = managed::open_with_handler(storage, accepted, handler).await?;
            CommitBuilder::new(Arc::new(dataset))
                .with_max_retries(1)
                .execute(transaction.clone())
                .await
        } else {
            let mut immutable_params = params;
            immutable_params.object_store = Some(managed::preparation_store(&store, &base)?);
            CommitBuilder::new(inputs.binding.dataset_uri.as_str())
                .with_store_params(immutable_params)
                .with_commit_handler(handler)
                .with_max_retries(1)
                .execute(transaction.clone())
                .await
        };
        // SDK ObjectWriter drops an unfinished multipart owner by spawning abort.
        // An Err cannot prove those physical owners joined, even if another caller
        // created the same immutable candidate. Retain this issuance as UNKNOWN;
        // a later read-only invocation may reconcile the exact candidate.
        result.map_err(|error| format!("SDK preparation owner drain is unproved after failure: {error}"))?;
        reference = candidate_reference(&store, &base, &inputs, &request.commit_fingerprint).await?;
        if reference.is_none() {
            return Err("Successful SDK preparation has no immutable candidate".into());
        }
    }
    let reference = reference.expect("candidate reference was resolved");
    let candidate = managed::open(storage, &reference).await?;
    let actual = candidate
        .read_transaction()
        .await
        .map_err(|error| error.to_string())?
        .ok_or("Candidate has no SDK transaction")?;
    let actual_pb = pb::Transaction::try_from(&actual)
        .map_err(|error| format!("invalid candidate transaction protobuf: {error}"))?;
    let expected_pb = pb::Transaction::try_from(&transaction)
        .map_err(|error| format!("invalid reserved transaction protobuf: {error}"))?;
    if actual_pb != expected_pb {
        return Err("Reserved candidate contains a different canonical winning transaction".into());
    }
    let actual_data = managed_data_objects(candidate.manifest())?;
    let new_data = data_objects(operation_fragments(&transaction.operation)?)?;
    let mut expected_data = new_data;
    if inputs.operation == LanceWriteOperation::Append {
        let accepted = inputs
            .reservation
            .base_snapshot
            .as_ref()
            .ok_or("APPEND has no accepted base")?;
        let base_dataset = managed::open(storage, accepted).await?;
        let actual_base = managed_data_objects(base_dataset.manifest())?;
        for path in actual_base {
            if !expected_data.insert(path) {
                return Err("APPEND winner aliases an accepted data object".into());
            }
        }
    }
    if actual_data != expected_data {
        return Err("SDK candidate membership differs from accepted base and exact winners".into());
    }
    owned.insert(inputs.reservation.manifest_relative_path.clone());
    let transaction_file = candidate
        .manifest()
        .transaction_file
        .as_ref()
        .ok_or("Candidate lacks aggregate transaction object")?;
    validate_relative_object_key(transaction_file, "aggregate transaction file")?;
    owned.insert(format!("_transactions/{transaction_file}"));
    if owned.len() > PAGE_SIZE * MAX_PAGES {
        return Err("New source object membership exceeds its total bound".into());
    }
    let mut objects = BTreeMap::new();
    for path in owned {
        let (purpose, size_bytes, s3_version_id) = match inputs
            .references
            .iter()
            .find(|reference| reference.relative_object_key == path)
        {
            Some(winner) => (
                wire::SourceObjectPurpose::WinnerSidecar,
                winner.transaction_size as u64,
                winner.s3_version_id.clone(),
            ),
            None => {
                let object_path = object_path(&base, &path)?;
                let size = head_size(&store, &object_path).await?;
                (wire::SourceObjectPurpose::Source, size, String::new())
            }
        };
        objects.insert(
            path.clone(),
            wire::PreparedSourceObject {
                relative_path: path,
                size_bytes,
                purpose: purpose as i32,
                s3_version_id,
            },
        );
    }
    let objects: Vec<_> = objects.into_values().collect();
    let mut total_digest = Sha256::new();
    for object in &objects {
        proof(object, &mut total_digest)?;
    }
    let offset = request.object_page_index as usize * PAGE_SIZE;
    if offset >= objects.len()
        || (offset == 0 && !request.after_object_path.is_empty())
        || (offset > 0 && request.after_object_path != objects[offset - 1].relative_path)
    {
        return Err("Source object page sequence or cursor differs from immutable membership".into());
    }
    let end = (offset + PAGE_SIZE).min(objects.len());
    let page = objects[offset..end].to_vec();
    let mut page_digest = Sha256::new();
    let mut page_bytes = 0usize;
    for object in &page {
        page_bytes += proof(object, &mut page_digest)?;
    }
    if page_bytes > MAX_PAGE_BYTES {
        return Err("Source object page exceeds its byte bound".into());
    }
    let rows = candidate
        .manifest()
        .fragments
        .iter()
        .try_fold(0u64, |sum, fragment| {
            sum.checked_add(
                u64::try_from(
                    fragment
                        .physical_rows
                        .ok_or("Candidate fragment has no physical row count")?,
                )
                .map_err(|_| "Candidate row count exceeds u64")?,
            )
            .ok_or("Candidate row count overflow")
        })?;
    Ok(wire::PrepareDistributedWriteResult {
        outcome: wire::WritePreparationOutcome::Prepared as i32,
        commit_fingerprint: request.commit_fingerprint,
        publication: Some(wire::PreparedSourcePublication {
            candidate: Some(reference),
            row_count: rows,
            objects_count: objects.len() as u64,
            objects_sha256: Some(checksum(total_digest.finalize().to_vec())),
            inherited_membership: if inputs.operation == LanceWriteOperation::Append {
                inputs
                    .reservation
                    .base_snapshot
                    .expect("APPEND carries its accepted base")
                    .membership_id
            } else {
                String::new()
            },
        }),
        object_page: Some(wire::PreparedSourceObjectPage {
            page_index: request.object_page_index,
            after_path: request.after_object_path,
            objects: page,
            sha256: Some(checksum(page_digest.finalize().to_vec())),
            is_last: end == objects.len(),
        }),
        invocation_id: request.invocation_id,
        sdk_joined: true,
    })
}

/// Prepare an immutable SDK manifest at its reserved private path. This cannot
/// publish source visibility.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_prepare_write(
    storage: *const LanceCStorage,
    request_bytes: *const u8,
    request_len: usize,
    out_result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if request_bytes.is_null()
            || request_len == 0
            || request_len > MAX_REQUEST_BYTES
            || out_result.is_null()
        {
            return Err("Canonical bounded preparation request and output are required".to_owned());
        }
        unsafe {
            *out_result = LanceCBuffer {
                data: std::ptr::null_mut(),
                len: 0,
                capacity: 0,
            };
        }
        let bytes = unsafe { std::slice::from_raw_parts(request_bytes, request_len) };
        let request = wire::PrepareDistributedWriteRequest::decode(bytes)
            .ok()
            .filter(|value| value.encode_to_vec() == bytes)
            .ok_or("Preparation request is not canonical protobuf")?;
        let uri = match request
            .output_binding
            .as_ref()
            .and_then(|output| output.binding.as_ref())
        {
            Some(Binding::Lance(binding)) => binding.dataset_uri.clone(),
            _ => return Err("Preparation requires a Lance allocation".to_owned()),
        };
        let tenant = request
            .security
            .as_ref()
            .ok_or("Preparation requires security")?
            .tenant_id
            .clone();
        remaining_commit_time(request.deadline_epoch_ms)?;
        if request.invocation_id.len() != 32
            || !request
                .invocation_id
                .bytes()
                .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
        {
            return Err("Preparation requires a durable invocation nonce".to_owned());
        }
        let fingerprint = request.commit_fingerprint.clone();
        let invocation_id = request.invocation_id.clone();
        // An RPC deadline only bounds admission. Dropping the SDK future on timeout
        // cannot prove object-store calls have drained. Wait for its actual return;
        // a lost HTTP reply leaves the durable issuance held for later reconciliation.
        let runtime = crate::modern_read_ffi::runtime()?;
        let result = runtime.block_on(async {
            let scoped = scoped_storage(storage, &uri, Some(&tenant))?;
            prepare(&scoped, request).await
        });
        let mut result = match result {
            Ok(result) => result,
            Err(error) => {
                // The caller still receives a canonical Unknown issuance; the
                // error itself is reported through the last-error channel.
                crate::modern_read_ffi::set_error(error);
                wire::PrepareDistributedWriteResult {
                    outcome: wire::WritePreparationOutcome::Unknown as i32,
                    commit_fingerprint: fingerprint,
                    publication: None,
                    object_page: None,
                    invocation_id: invocation_id.clone(),
                    sdk_joined: false,
                }
            }
        };
        result.invocation_id = invocation_id;
        unsafe { *out_result = into_c_buffer(result.encode_to_vec()) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sdk_membership_proof_matches_the_catalog_for_legacy_and_versioned_sidecars() {
        for (version, expected) in [
            ("", "7d34ba084b04a1ee4f084966a6d9a9892e7eec816ace5952d17aa7baa9a36505"),
            ("v1+/=", "164f99f47048f38576617cf171f53d6bdf61d2c06ef5003ef028aa33d3ebd7fd"),
        ] {
            let object = wire::PreparedSourceObject {
                relative_path: "attempt/sidecar.pb".into(),
                size_bytes: 23,
                purpose: wire::SourceObjectPurpose::WinnerSidecar as i32,
                s3_version_id: version.into(),
            };
            let mut digest = Sha256::new();
            proof(&object, &mut digest).unwrap();
            assert_eq!(format!("{:x}", digest.finalize()), expected);
        }
    }

    #[test]
    fn membership_proof_rejects_unnormalized_or_foreign_objects() {
        let mut digest = Sha256::new();
        let traversal = wire::PreparedSourceObject {
            relative_path: "attempt/../sidecar.pb".into(),
            size_bytes: 23,
            purpose: wire::SourceObjectPurpose::WinnerSidecar as i32,
            s3_version_id: String::new(),
        };
        assert!(proof(&traversal, &mut digest).is_err());
        let foreign_purpose = wire::PreparedSourceObject {
            relative_path: "attempt/sidecar.pb".into(),
            size_bytes: 23,
            purpose: 99,
            s3_version_id: String::new(),
        };
        assert!(proof(&foreign_purpose, &mut digest).is_err());
    }

    #[test]
    fn prepared_write_publishes_the_reserved_candidate_from_a_real_winner_sidecar() {
        use crate::modern_dataset_write_ffi as writer;
        use crate::modern_storage_ffi::{lance_ffi_buffer_free, lance_ffi_storage_close, lance_ffi_storage_open};
        use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema as ArrowSchema};
        use std::ffi::CString;

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let mut root = std::env::temp_dir();
        root.push(format!("pangrova-m3-prepare-{}-{}", std::process::id(), nanos));
        std::fs::create_dir_all(&root).expect("temporary dataset root");
        let uri = root.join("table.lance").to_string_lossy().into_owned();

        let catalog = wire::CatalogExecutionBinding {
            catalog_name: "cat".into(),
            connector_provider: "lance".into(),
            catalog_incarnation_id: "incarnation".into(),
            catalog_revision: 7,
            configuration_fingerprint: Some(checksum(vec![9_u8; SHA256_DIGEST_SIZE])),
        };
        let binding = wire::ObjectStoreExecutionBinding {
            catalog: Some(catalog.clone()),
            tenant_id: "tenant".into(),
            warehouse_uri: root.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let binding_bytes = binding.encode_to_vec();
        let handle = unsafe { lance_ffi_storage_open(binding_bytes.as_ptr(), binding_bytes.len()) };
        assert!(!handle.is_null(), "local storage authority");

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Float64, true),
        ]));
        let fence = crate::physical_schema_identity::try_fingerprint(schema.as_ref())
            .expect("V1 schema fence");
        let owner = wire::ExecutionOwnerIdentity {
            owner_id: "owner".into(),
            owner_incarnation: "incarnation".into(),
            fencing_token: 1,
        };
        let attempt = wire::TaskAttemptId {
            query_or_job_id: "query-1".into(),
            stage_id: 0,
            partition_id: 0,
            plan_epoch: 1,
            attempt_id: 0,
            fencing_token: 1,
            task_id: "task-1".into(),
            control_epoch: 1,
            execution_owner: Some(owner.clone()),
            worker_execution_identity: None,
        };
        let attempt_bytes = attempt.encode_to_vec();
        let allocation = "allocation-1";
        let attempt_prefix = format!(
            "{allocation}/attempt-{}",
            crate::write_identity::hex_digest(&sha256(&attempt_bytes))
        );

        let uri_c = CString::new(uri.clone()).unwrap();
        let write_id_c = CString::new("write-1").unwrap();
        let tenant_c = CString::new("tenant").unwrap();
        let generation_c = CString::new("generation-1").unwrap();
        let staging_c = CString::new(attempt_prefix.clone()).unwrap();
        let ffi_schema = arrow_schema::ffi::FFI_ArrowSchema::try_from(schema.as_ref())
            .expect("exported schema");
        let handle_ref = unsafe {
            writer::lance_ffi_writer_open(
                handle,
                uri_c.as_ptr(),
                &ffi_schema,
                LanceWriteOperation::Create as i32,
                0,
                std::ptr::null(),
                0,
                fence.as_ptr(),
                fence.len(),
                write_id_c.as_ptr(),
                tenant_c.as_ptr(),
                generation_c.as_ptr(),
                staging_c.as_ptr(),
                attempt_bytes.as_ptr(),
                attempt_bytes.len(),
            )
        };
        assert!(!handle_ref.is_null(), "writer must open for a local CREATE");

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(Float64Array::from(vec![Some(1.5), None])),
            ],
        )
        .expect("batch");
        let struct_array = arrow_array::StructArray::from(batch);
        let (mut array, mut batch_schema) =
            arrow_array::ffi::to_ffi(&struct_array.to_data()).unwrap();
        assert_eq!(
            unsafe { writer::lance_ffi_writer_write_batch(handle_ref, &mut array, &mut batch_schema) },
            0
        );
        let mut fragment = LanceCBuffer {
            data: std::ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        assert_eq!(
            unsafe { writer::lance_ffi_writer_finish(handle_ref, &mut fragment) },
            0
        );
        let fragment_bytes =
            unsafe { std::slice::from_raw_parts(fragment.data, fragment.len) }.to_vec();
        unsafe { lance_ffi_buffer_free(fragment) };
        let mut evidence = crate::write_drain::LanceCWriteDrainEvidence::default();
        assert_eq!(
            unsafe { writer::lance_ffi_writer_drain(handle_ref, &mut evidence) },
            0
        );
        assert_eq!(
            unsafe { writer::lance_ffi_writer_destroy(handle_ref) },
            0
        );

        let fingerprint = "a".repeat(64);
        let request = wire::PrepareDistributedWriteRequest {
            security: Some(wire::SecurityContext {
                tenant_id: "tenant".into(),
                principal: "principal".into(),
                ..Default::default()
            }),
            output_binding: Some(wire::WriteOutputBinding {
                binding: Some(wire::write_output_binding::Binding::Lance(
                    wire::LanceWriteBinding {
                        dataset_uri: uri.clone(),
                        operation: LanceWriteOperation::Create as i32,
                        expected_read_version: 0,
                        schema_fence_sha256: Some(checksum(fence.to_vec())),
                        write_id: "write-1".into(),
                        transaction_staging_prefix: allocation.into(),
                        generation: "generation-1".into(),
                        catalog: Some(catalog.clone()),
                        allocation_staging_prefix: allocation.into(),
                        ..Default::default()
                    },
                )),
            }),
            execution_id: "query-1".into(),
            commit_fingerprint: fingerprint.clone(),
            execution_owner: Some(owner.clone()),
            control_epoch: 1,
            deadline_epoch_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_millis() as u64
                + 60_000,
            fragments: vec![wire::DistributedWriteFragment {
                task_attempt: Some(attempt.clone()),
                commit_metadata: fragment_bytes.clone(),
                sha256: Some(checksum(sha256(&fragment_bytes))),
            }],
            intent_execution_owner: Some(owner.clone()),
            reservation: Some(wire::SourcePublicationReservation {
                table_id: "table".into(),
                table_generation: 1,
                tenant_id: "tenant".into(),
                manifest_relative_path: format!("_pangrova/prepared/{fingerprint}.manifest"),
                base_snapshot: None,
                exact_revision_scope_sha256: Vec::new(),
            }),
            object_page_index: 0,
            after_object_path: String::new(),
            object_page_size: PAGE_SIZE as u32,
            invocation_id: "b".repeat(32),
        };
        let storage = StorageContext::decode(&binding_bytes).expect("decoded storage authority");
        let runtime = crate::modern_read_ffi::runtime().expect("runtime");
        let result = runtime
            .block_on(prepare(&storage, request))
            .expect("prepared candidate");
        assert_eq!(result.outcome, wire::WritePreparationOutcome::Prepared as i32);
        assert!(result.sdk_joined);
        let publication = result.publication.expect("publication");
        let candidate = publication.candidate.expect("candidate reference");
        assert_eq!(candidate.version, 1);
        assert_eq!(candidate.membership_id, fingerprint);
        assert_eq!(publication.row_count, 2);
        assert!(publication.objects_count >= 2);
        let manifest = std::path::Path::new(&uri).join(&candidate.manifest_relative_path);
        assert!(manifest.is_file(), "reserved candidate manifest must exist");
        unsafe { lance_ffi_storage_close(handle) };
    }
}
