//! Immutable SDK candidate preparation on the one modern SDK graph. Visibility
//! remains exclusively in PostgreSQL; this command never publishes source
//! visibility, it only prepares the reserved private candidate manifest.
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::CommitBuilder;
use lance_io::object_store::{ObjectStore as LanceStore, ObjectStoreParams, ObjectStoreRegistry};
use lance_table::format::{pb, Fragment, Manifest, RowDatasetVersionMeta, RowIdMeta};
use lance_table::rowids::{read_row_ids, version::build_version_meta, RowIdSequence};
use object_store::{path::Path, GetOptions};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::canonical::pangrova::protocol::v2::{self as wire, write_output_binding::Binding};
use crate::table::managed_reference::{remaining_commit_time, validate as validate_reference};
use crate::canonical::pangrova::protocol::v2::LanceWriteOperation;
use crate::ffi::dataset_writer::{
    object_path, sha256, transaction_object_key, validate_relative_object_key,
    validate_sidecar_version,
};
use crate::write::managed::{self as managed, CatalogCommitHandler};
use crate::ffi::reader::ffi;
use crate::ffi::storage::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage};
use crate::storage::execution_context::StorageContext;
use crate::{blob::contract, table::control_metadata};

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
    if object.exact_revision.is_some() {
        return Err("Typed source winner proof is not qualified in the existing cohort".into());
    }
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
        || crate::ffi::dataset_writer::ordinary_write_operation(fragment.operation)? != operation
        || fragment.read_version != expected_read_version
        || fragment.schema_fence_sha256 != schema_fence_sha256.as_slice()
    {
        return Err("Lance write fragment does not match the connector-owned commit fence".to_owned());
    }
    let task_attempt = fragment
        .task_attempt
        .as_ref()
        .ok_or_else(|| "Lance write fragment is missing task_attempt".to_owned())?;
    crate::write::write_identity::validate_task_attempt(task_attempt)?;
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
    if reference.exact_revision.is_some() {
        return Err("Typed source winner reference is not qualified in the existing cohort".into());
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

/// Ordinary winning Worker transactions have no row-ID allocation yet. The
/// official SDK assigns lineage once, while assembling the aggregate manifest.
fn winner_data_objects(fragments: &[Fragment]) -> Result<HashSet<String>, String> {
    for fragment in fragments {
        if fragment.deletion_file.is_some()
            || fragment.row_id_meta.is_some()
            || fragment.created_at_version_meta.is_some()
            || fragment.last_updated_at_version_meta.is_some()
        {
            return Err("Ordinary winning fragments must contain only unassigned data files".into());
        }
    }
    file_data_objects(fragments)
}

fn file_data_objects(fragments: &[Fragment]) -> Result<HashSet<String>, String> {
    let mut objects = HashSet::new();
    for fragment in fragments {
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

pub(crate) struct ManagedManifestFacts {
    data_objects: HashSet<String>,
    pub(crate) visible_rows: u64,
}

/// Actual immutable SDK metadata drives both the data membership and the
/// publication row count. Only inline deletion has no additional physical
/// object and can be inherited by the ordinary APPEND publication.
pub(crate) fn managed_manifest_facts(manifest: &Manifest) -> Result<ManagedManifestFacts, String> {
    use crate::storage::exact_object::MetadataReadBudget;
    use crate::read::row_visibility::read_manifest_inline_deletion;
    use lance_table::feature_flags::{FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS};

    if manifest.index_section.is_some() || manifest.has_managed_blobs() {
        return Err("Managed SQL source contains unsupported SDK index/blob objects".into());
    }
    let schema: arrow_schema::Schema = (&manifest.schema).into();
    contract::require_managed_dataset_schema(&schema)?;
    let stable = manifest.uses_stable_row_ids();
    if stable && (!manifest.base_paths.is_empty() || manifest.branch.is_some()) {
        return Err("Ordinary stable publication requires its single original source root".into());
    }
    let data_objects = if stable {
        file_data_objects(&manifest.fragments)?
    } else {
        // Preserve the setting of an existing unqualified base. Only a new
        // ordinary source allocates stable IDs.
        winner_data_objects(&manifest.fragments)?
    };
    // The admitted manifest is already bounded; additionally cap the total
    // inline visibility metadata decoded across all its fragments.
    let budget = MetadataReadBudget::new(crate::read::physical_file::METADATA_BUDGET);
    let mut visible_rows = 0u64;
    let mut visibility = 0;
    for fragment in manifest.fragments.iter() {
        let rows = fragment.physical_rows.ok_or("Candidate fragment has no physical row count")?;
        if stable && (!fragment.overlays.is_empty()
            || fragment.files.iter().any(|file| file.base_id.is_some())
            || !matches!(fragment.row_id_meta.as_ref(), Some(RowIdMeta::Inline(_)))
            || !inline_version_lineage(fragment.created_at_version_meta.as_ref(), rows)
            || !inline_version_lineage(fragment.last_updated_at_version_meta.as_ref(), rows))
        {
            return Err("Ordinary stable publication requires the qualified inline lineage cohort".into());
        }
        let physical = u64::try_from(rows).map_err(|_| "Candidate row count exceeds u64")?;
        let deleted = match fragment.deletion_file.as_ref() {
            None => 0,
            Some(deletion) => {
                if !stable || !deletion.is_inline() || deletion.base_id.is_some() {
                    return Err("Ordinary publication does not admit external deletion carriers".into());
                }
                let vector = read_manifest_inline_deletion(deletion, physical, manifest.version, &budget)
                    .map_err(|error| error.to_string())?;
                let count = u64::try_from(vector.len()).map_err(|_| "Deletion count exceeds u64")?;
                if count == physical {
                    return Err("Ordinary inline deletion must remove a fully deleted fragment".into());
                }
                visibility |= FLAG_DELETION_FILES | FLAG_INLINE_DELETIONS;
                count
            }
        };
        visible_rows = visible_rows.checked_add(physical.checked_sub(deleted)
            .ok_or("Candidate deleted rows exceed its physical rows")?)
            .ok_or("Candidate visible row count overflow")?;
    }
    let mask = FLAG_DELETION_FILES | FLAG_INLINE_DELETIONS;
    if manifest.reader_feature_flags & mask != visibility
        || manifest.writer_feature_flags & mask != visibility
    {
        return Err("Candidate visibility flags differ from its retained inline deletion state".into());
    }
    Ok(ManagedManifestFacts {
        data_objects,
        visible_rows,
    })
}

fn inline_version_lineage(value: Option<&RowDatasetVersionMeta>, rows: usize) -> bool {
    if rows == 0 {
        value.is_none()
    } else {
        matches!(value, Some(RowDatasetVersionMeta::Inline(_)))
    }
}

/// Reopen the SDK's actual aggregate manifest and prove new stable allocation
/// against the original ordered winners and the exact historical high-water
/// mark. No per-row set or materialized ID vector is built: fresh SDK sequences
/// are compressed contiguous ranges. An inherited stable fragment retains
/// exactly its original metadata, regardless of the new publication version.
fn require_stable_publication(
    operation: LanceWriteOperation,
    base: Option<&Manifest>,
    winners: &[Fragment],
    candidate: &Manifest,
) -> Result<(), String> {
    let expected_stable = base.map_or(true, |manifest| manifest.uses_stable_row_ids());
    if candidate.uses_stable_row_ids() != expected_stable {
        return Err("SDK candidate changed the original stable row-ID mode".into());
    }
    if !expected_stable {
        return Ok(());
    }
    let inherited: &[Fragment] = if operation == LanceWriteOperation::Append {
        base.ok_or("Stable APPEND requires its exact original manifest")?
            .fragments.as_slice()
    } else {
        &[]
    };
    let total_fragments = inherited.len()
        .checked_add(winners.len())
        .ok_or("Stable publication fragment count overflow")?;
    if candidate.fragments.len() != total_fragments
        || &candidate.fragments[..inherited.len()] != inherited
    {
        return Err("SDK candidate differs from its original retained fragments and winners".into());
    }
    let mut next_id = base.map_or(0, |manifest| manifest.next_row_id);
    for (actual, winner) in candidate.fragments[inherited.len()..].iter().zip(winners) {
        if actual.files != winner.files || actual.physical_rows != winner.physical_rows {
            return Err("SDK stable allocation differs from its original ordered winning file metadata".into());
        }
        let rows = u64::try_from(winner.physical_rows.ok_or("Winning fragment lacks physical rows")?)
            .map_err(|_| "Stable row count exceeds u64")?;
        let end = next_id.checked_add(rows).ok_or("Stable row-ID high-water overflow")?;
        let Some(RowIdMeta::Inline(bytes)) = actual.row_id_meta.as_ref() else {
            return Err("SDK fresh stable-row allocation lacks inline identity".into());
        };
        let sequence = read_row_ids(bytes).map_err(|error| error.to_string())?;
        if sequence != RowIdSequence::from(next_id..end) {
            return Err("SDK stable allocation differs from its next unused row-ID range".into());
        }
        let expected_version = build_version_meta(actual, candidate.version);
        if actual.created_at_version_meta != expected_version
            || actual.last_updated_at_version_meta != expected_version
        {
            return Err("SDK fresh stable row version differs from its aggregate publication".into());
        }
        next_id = end;
    }
    if candidate.next_row_id != next_id {
        return Err("SDK candidate advanced beyond its exact stable row-ID allocation".into());
    }
    Ok(())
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
    let operation = crate::ffi::dataset_writer::ordinary_write_operation(binding.operation)?;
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
        crate::write::write_identity::validate_task_attempt(attempt)?;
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
            crate::write::write_identity::hex_digest(&sha256(&attempt.encode_to_vec()))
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
        for path in winner_data_objects(operation_fragments(&transaction.operation)?)? {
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
                contract::require_managed_dataset_schema(&physical_schema)?;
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
        crate::table::managed_reference::MAX_MANIFEST_BYTES,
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
    let handler = Arc::new(CatalogCommitHandler {
        accepted: inputs.reservation.base_snapshot.clone(),
        candidate: Some((
            inputs.reservation.manifest_relative_path.clone(),
            inputs.binding.expected_read_version + 1,
            request.commit_fingerprint.clone(),
        )),
    });
    // One admitted immutable base also supplies the independent lineage
    // comparison below. Full replacement must inherit its high-water mark,
    // even though no original data file becomes a member of the new version.
    let base_dataset = match inputs.reservation.base_snapshot.as_ref() {
        Some(accepted) => {
            let dataset = if reference.is_none() {
                managed::open_with_handler(storage, accepted, handler.clone()).await?
            } else {
                managed::open(storage, accepted).await?
            };
            Some(Arc::new(dataset))
        }
        None => None,
    };
    // Check the accepted original before executing the aggregate SDK
    // transaction. Inherited inline visibility is proven independently and
    // does not create any new allocation or storage-object ownership.
    let accepted = base_dataset.as_ref()
        .map(|dataset| managed_manifest_facts(dataset.manifest()))
        .transpose()?;
    if reference.is_none() {
        let result = if let Some(dataset) = base_dataset.as_ref() {
            CommitBuilder::new(dataset.clone())
                .with_max_retries(1)
                .execute(transaction.clone())
                .await
        } else {
            let mut immutable_params = params;
            immutable_params.object_store = Some(managed::preparation_store(&store, &base)?);
            CommitBuilder::new(inputs.binding.dataset_uri.as_str())
                .use_stable_row_ids(true)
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
    let actual = managed_manifest_facts(candidate.manifest())?;
    match wire::LanceDatasetSchemaProfile::try_from(inputs.binding.schema_profile) {
        Ok(wire::LanceDatasetSchemaProfile::Standard) => {}
        Ok(wire::LanceDatasetSchemaProfile::RealtimeEvent)
            if inputs.operation == LanceWriteOperation::Create && actual.visible_rows == 0 => {
            #[cfg(feature = "official-candidate")]
            crate::realtime::event_memwal::require_event_schema(&candidate)
                .map_err(|error| error.to_string())?;
            #[cfg(not(feature = "official-candidate"))]
            return Err("Official realtime event schema profile is not available".into());
        }
        _ => return Err("Invalid original empty realtime CREATE candidate".into()),
    }
    let winners = operation_fragments(&transaction.operation)?;
    let mut expected_data = winner_data_objects(winners)?;
    let mut expected_rows = transaction_row_count(&transaction)?;
    let base_manifest = base_dataset.as_ref().map(|dataset| dataset.manifest());
    require_stable_publication(inputs.operation, base_manifest, winners, candidate.manifest())?;
    if inputs.operation == LanceWriteOperation::Append {
        let accepted = accepted.ok_or("APPEND has no accepted base")?;
        expected_rows = expected_rows.checked_add(accepted.visible_rows)
            .ok_or("APPEND visible row count overflow")?;
        for path in accepted.data_objects {
            if !expected_data.insert(path) {
                return Err("APPEND winner aliases an accepted data object".into());
            }
        }
    }
    if actual.data_objects != expected_data || actual.visible_rows != expected_rows {
        return Err("SDK candidate membership or visible rows differ from accepted base and exact winners".into());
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
                exact_revision: None,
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
    Ok(wire::PrepareDistributedWriteResult {
        outcome: wire::WritePreparationOutcome::Prepared as i32,
        commit_fingerprint: request.commit_fingerprint,
        publication: Some(wire::PreparedSourcePublication {
            candidate: Some(reference),
            row_count: actual.visible_rows,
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
        let runtime = crate::ffi::reader::runtime()?;
        let result = runtime.block_on(async {
            let scoped = scoped_storage(storage, &uri, Some(&tenant))?;
            prepare(&scoped, request).await
        });
        let mut result = match result {
            Ok(result) => result,
            Err(error) => {
                // The caller still receives a canonical Unknown issuance; the
                // error itself is reported through the last-error channel.
                crate::ffi::reader::set_error(error);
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
                exact_revision: None,
            };
            let mut digest = Sha256::new();
            proof(&object, &mut digest).unwrap();
            assert_eq!(crate::write::write_identity::hex_digest(&digest.finalize()), expected);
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
            exact_revision: None,
        };
        assert!(proof(&traversal, &mut digest).is_err());
        let foreign_purpose = wire::PreparedSourceObject {
            relative_path: "attempt/sidecar.pb".into(),
            size_bytes: 23,
            purpose: 99,
            s3_version_id: String::new(),
            exact_revision: None,
        };
        assert!(proof(&foreign_purpose, &mut digest).is_err());
    }

    struct OrdinaryWriterFixture {
        root: std::path::PathBuf,
        uri: String,
        catalog: wire::CatalogExecutionBinding,
        owner: wire::ExecutionOwnerIdentity,
        schema: Arc<arrow_schema::Schema>,
        fence: [u8; SHA256_DIGEST_SIZE],
        storage: StorageContext,
        native: *mut LanceCStorage,
    }

    impl Drop for OrdinaryWriterFixture {
        fn drop(&mut self) {
            unsafe { crate::ffi::storage::lance_ffi_storage_close(self.native); }
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    impl OrdinaryWriterFixture {
        fn new() -> Self {
            use arrow_schema::{DataType, Field, Schema as ArrowSchema};

            let root = std::env::temp_dir().join(format!("pangrova-stable-writer-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&root).expect("temporary dataset root");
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
            }.encode_to_vec();
            let native = unsafe { crate::ffi::storage::lance_ffi_storage_open(binding.as_ptr(), binding.len()) };
            assert!(!native.is_null(), "local storage authority");
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Float64, true),
            ]));
            let fence = crate::schema::physical_schema_identity::try_fingerprint(schema.as_ref()).expect("V1 schema fence");
            let owner = wire::ExecutionOwnerIdentity {
                owner_id: "owner".into(),
                owner_incarnation: "incarnation".into(),
                fencing_token: 1,
            };
            Self { root, uri, catalog, owner, schema, fence, native,
                storage: StorageContext::decode(&binding).expect("decoded storage authority") }
        }

        fn write_winner(&self, binding: &wire::LanceWriteBinding,
                attempt: &wire::TaskAttemptId, values: &[i64]) -> wire::DistributedWriteFragment {
            use crate::ffi::dataset_writer as writer;
            use crate::ffi::storage::lance_ffi_buffer_free;
            use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch};
            use std::ffi::CString;

            let attempt_bytes = attempt.encode_to_vec();
            let accepted_bytes = binding.base_snapshot.as_ref().map(|base| base.encode_to_vec()).unwrap_or_default();
            let attempt_prefix = format!("{}/attempt-{}", binding.allocation_staging_prefix,
                crate::write::write_identity::hex_digest(&sha256(&attempt_bytes)));
            let uri = CString::new(self.uri.as_str()).unwrap();
            let write_id = CString::new(binding.write_id.as_str()).unwrap();
            let tenant = CString::new("tenant").unwrap();
            let generation = CString::new(binding.generation.as_str()).unwrap();
            let staging = CString::new(attempt_prefix).unwrap();
            let ffi_schema = arrow_schema::ffi::FFI_ArrowSchema::try_from(self.schema.as_ref()).expect("exported schema");
            let handle = unsafe {
                writer::lance_ffi_writer_open(
                    self.native, uri.as_ptr(), &ffi_schema, binding.operation, binding.expected_read_version,
                    if accepted_bytes.is_empty() { std::ptr::null() } else { accepted_bytes.as_ptr() },
                    accepted_bytes.len(), self.fence.as_ptr(), self.fence.len(), write_id.as_ptr(),
                    tenant.as_ptr(), generation.as_ptr(), staging.as_ptr(), attempt_bytes.as_ptr(), attempt_bytes.len(),
                )
            };
            assert!(!handle.is_null(), "ordinary writer must open");
            if !values.is_empty() {
                let batch = RecordBatch::try_new(self.schema.clone(), vec![
                    Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
                    Arc::new(Float64Array::from(values.iter().enumerate().map(|(index, value)| {
                        (index % 2 == 0).then_some(*value as f64)
                    }).collect::<Vec<_>>())),
                ]).expect("batch");
                let struct_array = arrow_array::StructArray::from(batch);
                let (mut array, mut batch_schema) = arrow_array::ffi::to_ffi(&struct_array.to_data()).unwrap();
                assert_eq!(unsafe { writer::lance_ffi_writer_write_batch(handle, &mut array, &mut batch_schema) }, 0);
            }
            let mut fragment = LanceCBuffer::empty();
            assert_eq!(unsafe { writer::lance_ffi_writer_finish(handle, &mut fragment) }, 0);
            let commit_metadata = unsafe { std::slice::from_raw_parts(fragment.data, fragment.len) }.to_vec();
            unsafe { lance_ffi_buffer_free(fragment); }
            let mut evidence = crate::write::write_drain::LanceCWriteDrainEvidence::default();
            assert_eq!(unsafe { writer::lance_ffi_writer_drain(handle, &mut evidence) }, 0);
            assert_eq!(unsafe { writer::lance_ffi_writer_destroy(handle) }, 0);
            wire::DistributedWriteFragment {
                task_attempt: Some(attempt.clone()),
                sha256: Some(checksum(sha256(&commit_metadata))),
                commit_metadata,
            }
        }

        fn prepare(&self, label: &str, operation: LanceWriteOperation,
                base: Option<&wire::AcceptedSourceSnapshotRef>, groups: &[&[i64]]) -> wire::PreparedSourcePublication {
            let execution_id = format!("query-{label}");
            let allocation = format!("allocation-{label}");
            let fingerprint = crate::write::write_identity::hex_digest(&Sha256::digest(label.as_bytes()));
            let binding = wire::LanceWriteBinding {
                dataset_uri: self.uri.clone(),
                operation: operation as i32,
                expected_read_version: base.map_or(0, |snapshot| snapshot.version),
                base_snapshot: base.cloned(),
                schema_fence_sha256: Some(checksum(self.fence.to_vec())),
                write_id: format!("write-{label}"),
                transaction_staging_prefix: allocation.clone(),
                generation: format!("generation-{label}"),
                catalog: Some(self.catalog.clone()),
                allocation_staging_prefix: allocation,
                ..Default::default()
            };
            let mut fragments = Vec::new();
            for (partition, values) in groups.iter().enumerate() {
                let attempt = wire::TaskAttemptId {
                    query_or_job_id: execution_id.clone(),
                    stage_id: 0,
                    partition_id: i32::try_from(partition).unwrap(),
                    plan_epoch: 1,
                    attempt_id: 0,
                    fencing_token: 1,
                    task_id: format!("task-{label}-{partition}"),
                    control_epoch: 1,
                    execution_owner: Some(self.owner.clone()),
                    worker_execution_identity: None,
                };
                fragments.push(self.write_winner(&binding, &attempt, values));
            }
            let request = wire::PrepareDistributedWriteRequest {
                security: Some(wire::SecurityContext {
                    tenant_id: "tenant".into(),
                    principal: "principal".into(),
                    ..Default::default()
                }),
                output_binding: Some(wire::WriteOutputBinding {
                    binding: Some(wire::write_output_binding::Binding::Lance(binding)),
                }),
                execution_id,
                commit_fingerprint: fingerprint.clone(),
                execution_owner: Some(self.owner.clone()),
                control_epoch: 1,
                deadline_epoch_ms: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                    .expect("clock").as_millis() as u64 + 60_000,
                fragments,
                intent_execution_owner: Some(self.owner.clone()),
                reservation: Some(wire::SourcePublicationReservation {
                    table_id: "table".into(),
                    table_generation: 1,
                    tenant_id: "tenant".into(),
                    manifest_relative_path: format!("_pangrova/prepared/{fingerprint}.manifest"),
                    base_snapshot: base.cloned(),
                    exact_revision_scope_sha256: Vec::new(),
                }),
                object_page_index: 0,
                after_object_path: String::new(),
                object_page_size: PAGE_SIZE as u32,
                invocation_id: "b".repeat(32),
                ordinary_target_worker: None,
                ordinary_target_worker_id: String::new(),
                frozen_stage_projection: None,
            };
            let runtime = crate::ffi::reader::runtime().expect("runtime");
            let expected_inputs = request.clone();
            let result = runtime.block_on(prepare(&self.storage, request)).expect("prepared candidate");
            assert_eq!(result.outcome, wire::WritePreparationOutcome::Prepared as i32);
            assert!(result.sdk_joined);
            // Reopen the same durable candidate. The selected winners may arrive
            // in transport order different from the canonical aggregation order.
            let mut replay_inputs = expected_inputs;
            replay_inputs.fragments.reverse();
            let replay = runtime.block_on(prepare(&self.storage, replay_inputs)).expect("candidate replay");
            assert_eq!(replay.publication, result.publication);
            assert_eq!(replay.object_page, result.object_page);
            let publication = result.publication.expect("publication");
            let candidate = publication.candidate.as_ref().expect("candidate reference");
            assert_eq!(candidate.version, base.map_or(1, |snapshot| snapshot.version + 1));
            assert_eq!(candidate.membership_id, fingerprint);
            assert!(publication.objects_count >= 2);
            let manifest = std::path::Path::new(&self.uri).join(&candidate.manifest_relative_path);
            assert!(manifest.is_file(), "reserved candidate manifest must exist");
            publication
        }

        #[cfg(feature = "official-candidate")]
        fn scan_partition_counts(&self, reference: &wire::AcceptedSourceSnapshotRef)
                -> Vec<(u64, u64, u64)> {
            use crate::read::managed::lance_ffi_scan_partitions;
            use crate::ffi::storage::lance_ffi_buffer_free;

            let mut after = None;
            let mut counts = Vec::new();
            let mut actual_rows = BTreeMap::new();
            let mut total = None;
            loop {
                let deadline = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                    .unwrap().as_millis() as u64 + 60_000;
                let request = wire::DatasetScanPartitionsRequest {
                    catalog: Some(self.catalog.clone()),
                    security: Some(wire::SecurityContext {
                        tenant_id: "tenant".into(), principal: "principal".into(), ..Default::default()
                    }),
                    dataset_uri: self.uri.clone(),
                    version: reference.version,
                    physical_schema_sha256: reference.physical_schema_sha256.clone(),
                    deadline_epoch_ms: deadline,
                    // One entry per page, including sparse fragment IDs.
                    page_size: 1,
                    has_cursor: after.is_some(),
                    after_partition_id: after.unwrap_or(0),
                    accepted_snapshot: Some(reference.clone()),
                    ..Default::default()
                }.encode_to_vec();
                let mut output = LanceCBuffer::empty();
                assert_eq!(unsafe {
                    lance_ffi_scan_partitions(self.native, request.as_ptr(), request.len(), &mut output)
                }, 0);
                let bytes = unsafe { std::slice::from_raw_parts(output.data, output.len) }.to_vec();
                unsafe { lance_ffi_buffer_free(output); }
                let page = wire::DatasetScanPartitionsResult::decode(bytes.as_slice()).unwrap();
                assert_eq!(page.version, reference.version);
                assert_eq!(page.accepted_snapshot.as_ref(), Some(reference));
                assert_eq!(page.manifest_sha256, reference.manifest_sha256);
                assert_eq!(page.physical_schema_sha256, reference.physical_schema_sha256);
                if let Some(previous) = total {
                    assert_eq!(page.total_partitions, previous);
                } else {
                    total = Some(page.total_partitions);
                }
                assert_eq!(page.partitions.len(), 1);
                let partition = &page.partitions[0];
                assert_eq!(partition.accepted_snapshot.as_ref(), Some(reference));
                assert_eq!(partition.manifest_sha256, reference.manifest_sha256);
                assert_eq!(partition.physical_schema_sha256, reference.physical_schema_sha256);
                assert!(!partition.exact_read_receipts.is_some());
                assert!(after.is_none_or(|prior| partition.partition_id > prior));
                let visible = partition.visible_rows.expect("manifest-only visibility evidence");
                assert!(visible <= partition.physical_rows);
                counts.push((partition.partition_id, partition.physical_rows, visible));
                let read = self.read_partition_c_data(reference, partition);
                assert_eq!(read.len() as u64, visible);
                for (key, value, offset) in read {
                    assert!(offset < partition.physical_rows);
                    assert!(actual_rows.insert(key, (partition.partition_id, offset, value)).is_none());
                }
                if !page.has_more {
                    assert_eq!(page.next_partition_id, 0);
                    break;
                }
                assert_eq!(page.next_partition_id, partition.partition_id);
                assert!((counts.len() as u64) < page.total_partitions);
                after = Some(page.next_partition_id);
            }
            assert_eq!(counts.len() as u64, total.unwrap());
            assert_eq!(actual_rows, self.official_physical_rows_at(reference),
                "Native reader must preserve the actual user values, NULLs and SDK physical addresses");
            counts
        }

        /// Consume the original bounded page's physical split with the same
        /// canonical FileSplitDetail and Arrow C Data reader as ordinary SQL.
        #[cfg(feature = "official-candidate")]
        fn read_partition_c_data(&self, reference: &wire::AcceptedSourceSnapshotRef,
                partition: &wire::ScanPartitionDetail) -> Vec<(i64, Option<f64>, u64)> {
            use crate::ffi::ordinary_reader::{
                LanceCReader, lance_ffi_reader_open, lance_ffi_reader_set_projection,
                lance_ffi_reader_next, lance_ffi_reader_close,
            };
            use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StructArray, ffi};
            use arrow_schema::ffi::FFI_ArrowSchema;
            use std::ffi::CString;

            struct Reader(*mut LanceCReader);
            impl Drop for Reader {
                fn drop(&mut self) { unsafe { lance_ffi_reader_close(self.0); } }
            }
            let mut detail = partition.clone();
            // Logical visibility is enumeration evidence, not a read-range
            // authorization, just as when the Java connector emits its split.
            detail.visible_rows = None;
            let split = wire::FileSplitDetail {
                file_format: wire::FileFormat::Lance as i32,
                read_unit: Some(wire::file_split_detail::ReadUnit::ScanPartition(detail)),
                ..Default::default()
            }.encode_to_vec();
            let uri = CString::new(self.uri.as_str()).unwrap();
            let reader = Reader(unsafe {
                lance_ffi_reader_open(self.native, uri.as_ptr(), reference.version,
                    split.as_ptr(), split.len(), 0)
            });
            assert!(!reader.0.is_null());

            // Exercise a user-column order different from the source
            // schema and preserve the partition-local row position in between.
            let projection = ["value", crate::read::scan_identity::POSITION, "id"];
            let names: Vec<_> = projection.iter().map(|name| CString::new(*name).unwrap()).collect();
            let pointers: Vec<_> = names.iter().map(|name| name.as_ptr()).collect();
            assert_eq!(unsafe {
                lance_ffi_reader_set_projection(reader.0, pointers.as_ptr(), pointers.len())
            }, 0);
            let mut rows = Vec::new();
            loop {
                let mut array = ffi::FFI_ArrowArray::empty();
                let mut schema = FFI_ArrowSchema::empty();
                match unsafe { lance_ffi_reader_next(reader.0, &mut array, &mut schema, 1) } {
                    0 => break,
                    1 => {
                        let data = unsafe { ffi::from_ffi(array, &schema) }.unwrap();
                        let batch = RecordBatch::from(StructArray::from(data));
                        assert_eq!(batch.num_rows(), 1);
                        let declared = batch.schema();
                        assert_eq!(declared.fields().iter().map(|field| field.name().as_str())
                            .collect::<Vec<_>>(), projection);
                        let values = batch.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
                        let offsets = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                        let keys = batch.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                        assert!(!keys.is_null(0) && !offsets.is_null(0));
                        let offset = u64::try_from(offsets.value(0)).unwrap();
                        let value = (!values.is_null(0)).then(|| values.value(0));
                        if let Some((_, _, previous)) = rows.last() {
                            assert!(offset > *previous, "offsets retain their physical order across Arrow batches");
                        }
                        rows.push((keys.value(0), value, offset));
                    }
                    other => panic!("Ordinary partition C Data read failed: {other}"),
                }
            }
            rows
        }

        /// Read the SDK's original row addresses and actual user data
        /// independently of the native partition reader and its page count.
        #[cfg(feature = "official-candidate")]
        fn official_physical_rows_at(&self, reference: &wire::AcceptedSourceSnapshotRef)
                -> BTreeMap<i64, (u64, u64, Option<f64>)> {
            use arrow_array::{Array, Float64Array, Int64Array, UInt64Array};
            use futures::TryStreamExt;
            use lance_core::utils::address::RowAddress;

            let runtime = crate::ffi::reader::runtime().unwrap();
            runtime.block_on(async {
                let dataset = managed::open(&self.storage, reference).await.unwrap();
                let mut scanner = dataset.scan();
                scanner.with_row_address().batch_size(2).batch_readahead(1).fragment_readahead(1);
                let mut stream = scanner.try_into_stream().await.unwrap();
                let mut rows = BTreeMap::new();
                while let Some(batch) = stream.try_next().await.unwrap() {
                    let keys = batch.column_by_name("id").unwrap().as_any()
                        .downcast_ref::<Int64Array>().unwrap();
                    let values = batch.column_by_name("value").unwrap().as_any()
                        .downcast_ref::<Float64Array>().unwrap();
                    let addresses = batch.column_by_name(lance_core::ROW_ADDR).unwrap().as_any()
                        .downcast_ref::<UInt64Array>().unwrap();
                    for index in 0..batch.num_rows() {
                        assert!(!keys.is_null(index) && !addresses.is_null(index));
                        let address = RowAddress::new_from_u64(addresses.value(index));
                        let value = (!values.is_null(index)).then(|| values.value(index));
                        assert!(rows.insert(keys.value(index), (u64::from(address.fragment_id()),
                            u64::from(address.row_offset()), value)).is_none());
                    }
                }
                rows
            })
        }

        fn snapshot(&self, publication: &wire::PreparedSourcePublication) -> Manifest {
            let runtime = crate::ffi::reader::runtime().expect("runtime");
            runtime.block_on(managed::open(&self.storage, publication.candidate.as_ref().unwrap()))
                .expect("reopen actual SDK manifest").manifest().clone()
        }

        /// Read actual values and the SDK's logical row-ID column from the
        /// exact frozen version, independently of the manifest proof above.
        fn rows(&self, publication: &wire::PreparedSourcePublication)
                -> BTreeMap<i64, (u64, Option<f64>)> {
            self.rows_at(publication.candidate.as_ref().expect("exact candidate"))
        }

        fn rows_at(&self, reference: &wire::AcceptedSourceSnapshotRef)
                -> BTreeMap<i64, (u64, Option<f64>)> {
            use arrow_array::{Array, Float64Array, Int64Array, UInt64Array};
            use futures::StreamExt;

            let runtime = crate::ffi::reader::runtime().expect("runtime");
            runtime.block_on(async {
                let dataset = managed::open(&self.storage, reference)
                    .await.expect("reopen original SDK version for reading");
                let mut scanner = dataset.scan();
                scanner.with_row_id().batch_size(2).batch_readahead(1).fragment_readahead(1);
                let mut stream = scanner.try_into_stream().await.expect("SDK row-ID scan");
                let mut rows = BTreeMap::new();
                while let Some(batch) = stream.next().await {
                    let batch = batch.expect("read actual Arrow batch");
                    let ids = batch.column_by_name("id").unwrap().as_any()
                        .downcast_ref::<Int64Array>().unwrap();
                    let values = batch.column_by_name("value").unwrap().as_any()
                        .downcast_ref::<Float64Array>().unwrap();
                    let stable = batch.column_by_name(lance_core::ROW_ID).unwrap().as_any()
                        .downcast_ref::<UInt64Array>().unwrap();
                    for index in 0..batch.num_rows() {
                        assert!(!ids.is_null(index));
                        assert!(!stable.is_null(index));
                        let value = (!values.is_null(index)).then(|| values.value(index));
                        assert!(rows.insert(ids.value(index), (stable.value(index), value)).is_none());
                    }
                }
                rows
            })
        }
    }

    fn assert_sdk_row_ids(manifest: &Manifest, expected: &[u64], next_id: u64) {
        let mut actual = Vec::new();
        assert!(manifest.uses_stable_row_ids());
        for fragment in manifest.fragments.iter() {
            let Some(RowIdMeta::Inline(bytes)) = fragment.row_id_meta.as_ref() else {
                panic!("New stable SDK fragment must have inline row IDs");
            };
            actual.extend(read_row_ids(bytes).unwrap().iter());
        }
        // This independently checks the small real fixture. Production
        // validation compares compact sequences without enumerating each row.
        assert_eq!(actual, expected);
        assert_eq!(manifest.next_row_id, next_id);
    }

    fn assert_visible_rows(rows: &BTreeMap<i64, (u64, Option<f64>)>,
            expected_values: &[(i64, Option<f64>)], expected_ids: &[u64]) {
        let values: Vec<_> = rows.iter().map(|(key, (_, value))| (*key, *value)).collect();
        assert_eq!(values, expected_values);
        let mut ids: Vec<_> = rows.values().map(|(id, _)| *id).collect();
        ids.sort_unstable();
        assert_eq!(ids, expected_ids);
    }

    #[test]
    fn prepared_write_publishes_the_reserved_candidate_from_a_real_winner_sidecar() {
        let fixture = OrdinaryWriterFixture::new();
        let first = fixture.prepare("create", LanceWriteOperation::Create, None, &[&[1, 2], &[3]]);
        assert_eq!(first.row_count, 3);
        let original = fixture.snapshot(&first);
        assert_sdk_row_ids(&original, &[0, 1, 2], 3);
        let original_rows = fixture.rows(&first);
        assert_visible_rows(&original_rows, &[(1, Some(1.0)), (2, None), (3, Some(3.0))], &[0, 1, 2]);

        let appended = fixture.prepare("append", LanceWriteOperation::Append, first.candidate.as_ref(), &[&[4, 5]]);
        assert_eq!(appended.row_count, 5);
        let extended = fixture.snapshot(&appended);
        assert_sdk_row_ids(&extended, &[0, 1, 2, 3, 4], 5);
        assert_eq!(&extended.fragments[..original.fragments.len()], original.fragments.as_slice());
        let extended_rows = fixture.rows(&appended);
        assert_visible_rows(&extended_rows,
            &[(1, Some(1.0)), (2, None), (3, Some(3.0)), (4, Some(4.0)), (5, None)],
            &[0, 1, 2, 3, 4]);
        for (key, row) in &original_rows {
            assert_eq!(extended_rows.get(key), Some(row));
        }

        let replaced = fixture.prepare("replace", LanceWriteOperation::Overwrite,
            appended.candidate.as_ref(), &[&[6], &[7, 8]]);
        assert_eq!(replaced.row_count, 3);
        assert_sdk_row_ids(&fixture.snapshot(&replaced), &[5, 6, 7], 8);
        assert_visible_rows(&fixture.rows(&replaced),
            &[(6, Some(6.0)), (7, Some(7.0)), (8, None)], &[5, 6, 7]);
        assert_sdk_row_ids(&fixture.snapshot(&first), &[0, 1, 2], 3);
        assert_sdk_row_ids(&fixture.snapshot(&appended), &[0, 1, 2, 3, 4], 5);
        assert_eq!(fixture.rows(&first), original_rows);
        assert_eq!(fixture.rows(&appended), extended_rows);
    }

    #[cfg(feature = "official-candidate")]
    #[test]
    fn ordinary_private_compaction_stages_exact_data_and_reopens_one_rewrite() {
        use crate::storage::exact_object::{ExactObject, MetadataReadBudget};
        use crate::table::snapshot::ordinary_compaction::{ordinary_rewrite_result_relative, OrdinaryRewriteReceipt};
        use crate::table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession};
        use crate::write::snapshot_change::FrozenSnapshotCandidate;
        use lance::dataset::optimize::{CompactionMode, CompactionOptions, CompactionScope};
        use lance_file::version::LanceFileVersion;
        use object_store::{PutMode, PutOptions};
        use std::collections::HashMap;

        const BUDGET: usize = 8 * 1024 * 1024;
        let fixture = OrdinaryWriterFixture::new();
        let first = fixture.prepare("compact-parent", LanceWriteOperation::Create, None,
            &[&[10, 20], &[30, 40], &[50, 60], &[70, 80], &[90, 100], &[110, 120],
                &[1000, 1010, 1020, 1030, 1040, 1050, 1060, 1070, 1080, 1090, 1100, 1110]]);
        let original = fixture.snapshot(&first);
        let parent = first.candidate.as_ref().unwrap();
        let parent_rows = fixture.rows_at(parent);
        let runtime = crate::ffi::reader::runtime().unwrap();
        let (deleted, compacted) = runtime.block_on(async {
            let (store, root) = fixture.storage.ordinary_object_store(&fixture.uri).await.unwrap();
            let exact = |relative: String| {
                let store = store.clone();
                let path = object_path(&root, &relative).unwrap();
                async move {
                    let meta = control_metadata::observe(store.as_ref(), &path, None).await.unwrap();
                    ExactObject::new(store, meta, BUDGET).unwrap()
                }
            };
            async fn opened(
                fixture: &OrdinaryWriterFixture, reference: &wire::AcceptedSourceSnapshotRef,
                selected: &Manifest,
            ) -> Arc<SnapshotReadSession> {
                let (store, root) = fixture.storage.ordinary_object_store(&fixture.uri).await.unwrap();
                let exact = |relative: String| {
                    let store = store.clone();
                    let path = object_path(&root, &relative).unwrap();
                    async move {
                        let meta = control_metadata::observe(store.as_ref(), &path, None).await.unwrap();
                        ExactObject::new(store, meta, BUDGET).unwrap()
                    }
                };
                let mut objects = HashMap::new();
                for relative in managed_manifest_facts(selected).unwrap().data_objects {
                    let file = exact(relative).await;
                    objects.insert((None, file.location().clone()), file);
                }
                SnapshotReadSession::open(SnapshotReadInput {
                    membership: ReadMembership::CatalogV1 {
                        id: reference.membership_id.clone(), schema_sha256: fixture.fence,
                    },
                    version: reference.version,
                    manifest_sha256: reference.manifest_sha256.as_ref().unwrap()
                        .digest.as_slice().try_into().unwrap(),
                    manifest: exact(reference.manifest_relative_path.clone()).await,
                    dataset_root: root, bases: HashMap::new(), objects,
                }, 64, BUDGET as u64, BUDGET).await.unwrap()
            }
            async fn persist(
                fixture: &OrdinaryWriterFixture, base: &wire::AcceptedSourceSnapshotRef,
                frozen: FrozenSnapshotCandidate,
            ) -> wire::AcceptedSourceSnapshotRef {
                // This is the independent local SDK fixture, not authority to
                // publish a real table. Preserve the exact frozen bytes.
                let (store, root) = fixture.storage.ordinary_object_store(&fixture.uri).await.unwrap();
                let relative = format!("_pangrova/prepared/{}.manifest", frozen.publication_intent_id);
                let child = wire::AcceptedSourceSnapshotRef {
                    version: frozen.version, membership_id: frozen.publication_intent_id,
                    manifest_relative_path: relative.clone(),
                    manifest_sha256: Some(checksum(frozen.candidate_manifest_sha256.to_vec())),
                    size_bytes: frozen.manifest_bytes.len() as u64, ..(*base).clone()
                };
                for (path, bytes) in [
                    (format!("_transactions/{}", frozen.transaction_file), frozen.transaction_bytes),
                    (relative, frozen.manifest_bytes),
                ] {
                    store.put_opts(&object_path(&root, &path).unwrap(), bytes.into(),
                        PutOptions::from(PutMode::Create)).await.unwrap();
                }
                child
            }
            async fn hash_object(object: &ExactObject) -> [u8; 32] {
                use futures::TryStreamExt;
                let mut digest = Sha256::new();
                let mut chunks = object.stream_range(0..object.size(), 64 * 1024).await.unwrap();
                while let Some(bytes) = chunks.try_next().await.unwrap() { digest.update(bytes); }
                digest.finalize().into()
            }
            let source = opened(&fixture, parent, &original).await;
            let deletion = source.prepare_row_delete(
                &[parent_rows[&20].0, parent_rows[&110].0, parent_rows[&120].0],
                &"a".repeat(64), uuid::Uuid::new_v4(), original.timestamp_nanos + 1,
            ).await.unwrap().freeze_in_memory(BUDGET as u64).await.unwrap();
            let deleted = persist(&fixture, parent, deletion).await;
            let actual = managed::open(&fixture.storage, &deleted).await.unwrap();
            let base = actual.manifest().clone();
            assert_eq!(base.fragments.len(), 6);
            assert_eq!(base.max_fragment_id(), original.max_fragment_id());
            assert!(base.fragments.iter().any(|fragment| fragment.deletion_file.as_ref().is_some_and(|file| file.is_inline())));
            drop(actual);
            let source = opened(&fixture, &deleted, &base).await;
            let mut parent_files = BTreeMap::new();
            for relative in managed_manifest_facts(&base).unwrap().data_objects {
                parent_files.insert(relative.clone(), hash_object(&exact(relative).await).await);
            }

            let options = CompactionOptions {
                scope: CompactionScope::RewriteFragments, compaction_mode: Some(CompactionMode::Reencode),
                target_rows_per_fragment: 4, max_rows_per_group: 2, max_bytes_per_file: Some(1024 * 1024),
                materialize_deletions: true, num_threads: Some(1), batch_size: Some(2),
                io_buffer_size: Some(1024 * 1024), data_cache_bytes: Some(1024 * 1024),
                max_source_fragments: Some(64), max_source_rows: Some(64), max_source_bytes: Some(BUDGET as u64),
                data_storage_version: Some(LanceFileVersion::V2_0), ..Default::default()
            };
            let plan = source.plan_ordinary_compaction(&options).await.unwrap();
            assert!(plan.task_count() > 1);
            let blocked = CompactionOptions { max_source_bytes: Some(1), ..options.clone() };
            match source.plan_ordinary_compaction(&blocked).await {
                Ok(_) => panic!("the hard source cap must not produce an idle settlement"),
                Err(error) => assert!(error.to_string().contains("first eligible group exceeds")),
            }
            let idle = CompactionOptions {
                excluded_fragment_ids: base.fragments.iter().map(|fragment| u32::try_from(fragment.id).unwrap()).collect(),
                ..blocked
            };
            assert_eq!(source.plan_ordinary_compaction(&idle).await.unwrap().task_count(), 0);
            // Capture the actual complete official SDK source for the independently
            // linked C++ role consumer. The test-only provider callback supplies
            // immutable versions and ordinary local bytes; no native cloud qualification.
            if let Some(root) = std::env::var_os("PANGROVA_LANCE_MANAGED_ABI_FIXTURE_ROOT") {
                use futures::TryStreamExt;
                let root = std::path::PathBuf::from(root);
                let export = root.join("ordinary-rewrite");
                let oss_export = root.join("ordinary-oss-rewrite");
                std::fs::create_dir_all(&export).unwrap();
                std::fs::create_dir_all(&oss_export).unwrap();
                const OSS_ROOT: &str = "oss://bucket/warehouse/table.lance";
                const OSS_SCOPE: [u8; 32] = [0x6e; 32];
                const ROOT: &str = "s3://bucket/warehouse/table.lance";
                const SCOPE: [u8; 32] = [0x56, 0xaa, 0xf9, 0x5b, 0x68, 0x11, 0xe8, 0x3b,
                    0x88, 0xdb, 0xb1, 0xda, 0xd2, 0x73, 0xdc, 0xa2, 0x9b, 0x8f, 0x86, 0x58,
                    0x25, 0xea, 0x43, 0x3b, 0xe3, 0x04, 0x9c, 0x6b, 0x9a, 0x46, 0x80, 0x4c];
                let mut accepted = deleted.clone();
                accepted.dataset_uri = ROOT.to_owned();
                accepted.exact_revision_scope_sha256 = SCOPE.to_vec();
                let mut data = managed_manifest_facts(&base).unwrap().data_objects.into_iter().collect::<Vec<_>>();
                data.sort();
                let paths = std::iter::once(accepted.manifest_relative_path.clone()).chain(data);
                let mut receipts = Vec::new();
                for (index, relative) in paths.enumerate() {
                    let object = exact(relative.clone()).await;
                    let mut chunks = object.stream_range(0..object.size(), 64 * 1024).await.unwrap();
                    let mut bytes = Vec::new();
                    while let Some(chunk) = chunks.try_next().await.unwrap() { bytes.extend_from_slice(&chunk); }
                    let receipt = wire::LanceReadObjectReceipt { relative_path: relative.clone(),
                        revision: Some(wire::ExactObjectRevisionRef {
                            provider: wire::exact_object_revision_ref::Provider::S3 as i32,
                            scope_sha256: SCOPE.to_vec(), object_key: format!("warehouse/table.lance/{relative}"),
                            version_id: "local-fixture-1".to_owned(), size_bytes: Some(object.size()),
                        }), content_sha256: Some(checksum(Sha256::digest(&bytes).to_vec())) };
                    std::fs::write(export.join(format!("receipt-{index}.pb")), receipt.encode_to_vec()).unwrap();
                    std::fs::write(export.join(format!("member-{index}.bin")), &bytes).unwrap();
                    std::fs::write(oss_export.join(format!("member-{index}.bin")), &bytes).unwrap();
                    receipts.push(receipt);
                }
                std::fs::write(export.join("accepted.pb"), accepted.encode_to_vec()).unwrap();
                std::fs::write(export.join("member-count.txt"), format!("{}\n", receipts.len())).unwrap();
                std::fs::write(export.join("complete.sha256"), crate::table::managed_reference::lance_object_membership_digest(
                    ROOT, &SCOPE, &receipts[1..]).unwrap()).unwrap();
                accepted.dataset_uri = OSS_ROOT.to_owned();
                accepted.exact_revision_scope_sha256 = OSS_SCOPE.to_vec();
                for (index, receipt) in receipts.iter_mut().enumerate() {
                    let revision = receipt.revision.as_mut().unwrap();
                    revision.provider = wire::exact_object_revision_ref::Provider::Oss as i32;
                    revision.scope_sha256 = OSS_SCOPE.to_vec();
                    revision.version_id = "local-fixture-1".to_owned();
                    std::fs::write(oss_export.join(format!("receipt-{index}.pb")),
                        receipt.encode_to_vec()).unwrap();
                }
                std::fs::write(oss_export.join("accepted.pb"), accepted.encode_to_vec()).unwrap();
                std::fs::write(oss_export.join("member-count.txt"), format!("{}\n", receipts.len())).unwrap();
                std::fs::write(oss_export.join("complete.sha256"),
                    crate::table::managed_reference::lance_object_membership_digest(
                        OSS_ROOT, &OSS_SCOPE, &receipts[1..]).unwrap()).unwrap();
            }
            let original_descriptor = plan.descriptor().clone();
            assert_eq!(original_descriptor.source_version, deleted.version);
            assert_eq!(original_descriptor.source_manifest_sha256.as_slice(),
                deleted.manifest_sha256.as_ref().unwrap().digest.as_slice());
            assert_eq!(original_descriptor.groups.len(), plan.task_count());
            for ordinal in 0..plan.task_count() {
                let group = &original_descriptor.groups[ordinal];
                assert_eq!(group.ordinal, ordinal as u64);
                assert!(group.input_files > 0 && group.input_bytes > 0 && group.physical_rows > 0);
                assert!(original_descriptor.group_reference(ordinal).unwrap().len() < 256);
            }
            let mut stages = Vec::new();
            for ordinal in 0..plan.task_count() {
                stages.push(source.stage_ordinary_compaction(&plan, ordinal, uuid::Uuid::new_v4(),
                    &fixture.root, 8, BUDGET as u64).await.unwrap());
            }
            // First Worker generation writes data and the actual SDK stage
            // result under its original attempt. Keep only exact durable refs.
            let mut receipts = Vec::new();
            let mut uploaded = HashSet::new();
            for stage in &stages {
                let mut files = Vec::new();
                for file in stage.outputs() {
                    use futures::TryStreamExt;
                    // Tiny synthetic fixture transfer only; method is the
                    // bounded streaming source owned by this original stage.
                    let mut bytes = Vec::new();
                    let mut chunks = file.chunks().await.unwrap();
                    while let Some(chunk) = chunks.try_next().await.unwrap() { bytes.extend_from_slice(&chunk); }
                    assert_eq!(bytes.len() as u64, file.size());
                    assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), file.sha256());
                    assert!(uploaded.insert(file.relative().to_owned()));
                    assert!(!parent_files.contains_key(file.relative()));
                    let path = object_path(&root, file.relative()).unwrap();
                    store.put_opts(&path, bytes.into(), PutOptions::from(PutMode::Create)).await.unwrap();
                    let observed = exact(file.relative().to_owned()).await;
                    assert_eq!(hash_object(&observed).await, file.sha256());
                    files.push((observed, file.sha256()));
                }
                let result = stage.freeze_result(BUDGET as u64).unwrap();
                let digest: [u8; 32] = Sha256::digest(&result).into();
                let relative = ordinary_rewrite_result_relative(stage.attempt());
                store.put_opts(&object_path(&root, &relative).unwrap(), result.into(),
                    PutOptions::from(PutMode::Create)).await.unwrap();
                let observed = exact(relative).await;
                assert_eq!(hash_object(&observed).await, digest);
                receipts.push(OrdinaryRewriteReceipt {
                    ordinal: stage.ordinal(), attempt: stage.attempt(), result: observed,
                    result_sha256: digest, data: files, output_files: 8, output_bytes: BUDGET as u64,
                });
            }
            // All local SDK stages truly join and retire before coordination
            // reopens independently from the exact accepted source and refs.
            for mut stage in stages { stage.retire().unwrap(); }
            drop(plan);
            drop(source);
            let source = opened(&fixture, &deleted, &base).await;
            let plan = source.reopen_ordinary_compaction_plan(&options, &original_descriptor).await.unwrap();
            assert_eq!(plan.task_count(), receipts.len());
            let durable_receipts = receipts.clone();
            let metadata = MetadataReadBudget::new(BUDGET as u64);
            let mut reopened_stages = Vec::new();
            for receipt in receipts {
                reopened_stages.push(source.reopen_ordinary_compaction_stage(&plan, receipt, &metadata).await.unwrap());
            }
            let transaction_id = uuid::Uuid::new_v4();
            let prepared = source.prepare_ordinary_compaction(&plan, &reopened_stages,
                &"b".repeat(64), transaction_id, base.timestamp_nanos + 1).unwrap();
            assert!(matches!(&prepared.transaction.operation, Operation::Rewrite { .. }));
            assert_eq!(prepared.manifest.version, deleted.version + 1);
            assert_eq!(prepared.manifest.next_row_id, base.next_row_id);
            let expected = managed_manifest_facts(&prepared.manifest).unwrap();
            assert_eq!(expected.visible_rows, 21);
            assert!(prepared.manifest.fragments.len() < base.fragments.len());
            assert!(uploaded.iter().all(|path| expected.data_objects.contains(path)));
            let frozen = prepared.freeze_in_memory(BUDGET as u64).await.unwrap();
            let replay = source.prepare_ordinary_compaction(&plan, &reopened_stages,
                &"b".repeat(64), transaction_id, base.timestamp_nanos + 1).unwrap()
                .freeze_in_memory(BUDGET as u64).await.unwrap();
            assert_eq!(replay.transaction_bytes, frozen.transaction_bytes);
            assert_eq!(replay.manifest_bytes, frozen.manifest_bytes);
            drop(replay);
            let manifest_hash = frozen.candidate_manifest_sha256;
            let transaction_hash = frozen.transaction_sha256;
            let transaction_path = format!("_transactions/{}", frozen.transaction_file);
            let compacted = persist(&fixture, &deleted, frozen).await;
            // Independently reopened final observation: the original producing
            // SDK admission, its decoded groups, and its candidate have retired.
            drop(reopened_stages);
            drop(plan);
            drop(source);
            let observer = opened(&fixture, &deleted, &base).await;
            let observed_plan = observer.reopen_ordinary_compaction_plan(&options, &original_descriptor).await.unwrap();
            let metadata = MetadataReadBudget::new(BUDGET as u64);
            let mut observed_stages = Vec::new();
            for receipt in durable_receipts {
                observed_stages.push(observer.reopen_ordinary_compaction_stage(
                    &observed_plan, receipt, &metadata).await.unwrap());
            }
            let observation = observer.observe_ordinary_compaction(&observed_plan, &observed_stages,
                &"b".repeat(64), transaction_id, base.timestamp_nanos + 1,
                exact(compacted.manifest_relative_path.clone()).await, manifest_hash,
                exact(transaction_path).await, transaction_hash).await.unwrap();
            assert_eq!(observation.version, deleted.version + 1);
            assert_eq!(observation.rows, 21);
            assert_eq!(observation.retained.len(), 1);
            assert_eq!(observation.manifest_sha256, manifest_hash);
            assert_eq!(observation.transaction_sha256, transaction_hash);
            assert_eq!(observation.source_manifest_sha256.as_slice(),
                deleted.manifest_sha256.as_ref().unwrap().digest.as_slice());
            assert_eq!(observation.schema_sha256, fixture.fence);
            assert_eq!(observation.generated.iter().map(|m| m.relative_path.clone()).collect::<HashSet<_>>(), uploaded);
            assert_eq!(observation.retained.iter().chain(&observation.generated)
                    .map(|m| m.relative_path.clone()).collect::<HashSet<_>>(),
                expected.data_objects.iter().cloned().collect::<HashSet<_>>());
            for member in observation.retained.iter().chain(&observation.generated) {
                assert_eq!(member.bytes, exact(member.relative_path.clone()).await.size());
            }
            let reopened = managed::open(&fixture.storage, &compacted).await.unwrap();
            assert_eq!(reopened.version_id(), deleted.version + 1);
            let transaction = reopened.read_transaction().await.unwrap().unwrap();
            assert_eq!(transaction.read_version, deleted.version);
            assert!(matches!(transaction.operation, Operation::Rewrite { .. }));
            assert_eq!(managed_manifest_facts(reopened.manifest()).unwrap().data_objects, expected.data_objects);
            for (path, digest) in parent_files {
                assert_eq!(hash_object(&exact(path).await).await, digest);
            }
            (deleted, compacted)
        });
        let survivors = parent_rows.iter().filter(|(key, _)| **key != 20 && **key != 110 && **key != 120)
            .map(|(key, value)| (*key, *value)).collect::<BTreeMap<_, _>>();
        assert_eq!(fixture.rows_at(&deleted), survivors);
        assert_eq!(fixture.rows_at(&compacted), survivors);
        assert_eq!(fixture.rows_at(parent), parent_rows);
    }

    #[cfg(feature = "official-candidate")]
    #[test]
    fn ordinary_create_row_delete_reopens_survivors_and_unchanged_parent() {
        use crate::storage::exact_object::ExactObject;
        use crate::table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession};
        use object_store::{PutMode, PutOptions};
        use std::collections::HashMap;

        let fixture = OrdinaryWriterFixture::new();
        let first = fixture.prepare("before-delete", LanceWriteOperation::Create, None,
            &[&[10, 20, 30], &[40, 50]]);
        let parent = first.candidate.as_ref().unwrap();
        let before = fixture.rows_at(parent);
        assert_visible_rows(&before,
            &[(10, Some(10.0)), (20, None), (30, Some(30.0)), (40, Some(40.0)), (50, None)],
            &[0, 1, 2, 3, 4]);
        // Select logical IDs observed by scanning the actual ordinary output;
        // neither a user key nor a fragment offset is a stable row ID.
        let selected = [before[&30].0, before[&40].0, before[&50].0];
        let original = fixture.snapshot(&first);
        assert_eq!(original.fragments.len(), 2);

        const BUDGET: usize = 1024 * 1024;
        let runtime = crate::ffi::reader::runtime().unwrap();
        let child = runtime.block_on(async {
            let (store, root) = fixture.storage.ordinary_object_store(&fixture.uri).await.unwrap();
            let exact = |relative: String| {
                let store = store.clone();
                let path = object_path(&root, &relative).unwrap();
                async move {
                    let meta = control_metadata::observe(store.as_ref(), &path, None).await.unwrap();
                    ExactObject::new(store, meta, BUDGET).unwrap()
                }
            };
            // Resolve the parent's manifest-selected files, never a directory listing.
            let mut objects = HashMap::new();
            for relative in managed_manifest_facts(&original).unwrap().data_objects {
                let file = exact(relative).await;
                objects.insert((None, file.location().clone()), file);
            }
            let source_hash: [u8; 32] = parent.manifest_sha256.as_ref().unwrap()
                .digest.as_slice().try_into().unwrap();
            let session = SnapshotReadSession::open(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 {
                    id: parent.membership_id.clone(), schema_sha256: fixture.fence,
                },
                version: parent.version,
                manifest_sha256: source_hash,
                manifest: exact(parent.manifest_relative_path.clone()).await,
                dataset_root: root.clone(), bases: HashMap::new(), objects,
            }, 5, BUDGET as u64, BUDGET).await.unwrap();
            session.require_complete_mutation_scope().unwrap();
            assert_eq!(session.select_delete_rows(None).await.unwrap(), (5, vec![0, 1, 2, 3, 4]));
            // Winner file order is independent of SQL insertion order.
            for key in [10, 20, 30, 40, 50] {
                assert_eq!(session.select_delete_rows(Some(("id", key))).await.unwrap(),
                    (5, vec![before[&key].0]));
            }
            assert_eq!(session.select_delete_rows(Some(("id", 3))).await.unwrap(), (5, vec![]));
            assert!(session.select_delete_rows(Some(("not_a_column", 10))).await.is_err());
            let intent = crate::write::write_identity::hex_digest(&Sha256::digest(b"delete-three"));
            let frozen = session.prepare_row_delete(&selected, &intent, uuid::Uuid::new_v4(),
                    original.timestamp_nanos + 1).await.unwrap()
                .freeze_in_memory(BUDGET as u64).await.unwrap();
            assert_eq!(frozen.source_manifest_sha256, source_hash);
            assert_eq!(frozen.version, parent.version + 1);
            let relative = format!("_pangrova/prepared/{intent}.manifest");
            // Persist the original frozen bytes to fresh fixture paths. This
            // exercises exact-version reopen, not PostgreSQL publication/CAS.
            let child = wire::AcceptedSourceSnapshotRef {
                version: frozen.version, membership_id: intent, manifest_relative_path: relative.clone(),
                manifest_sha256: Some(checksum(frozen.candidate_manifest_sha256.to_vec())),
                size_bytes: frozen.manifest_bytes.len() as u64, ..(*parent).clone()
            };
            for (path, bytes) in [
                (format!("_transactions/{}", frozen.transaction_file), frozen.transaction_bytes),
                (relative, frozen.manifest_bytes),
            ] {
                store.put_opts(&object_path(&root, &path).unwrap(), bytes.into(),
                    PutOptions::from(PutMode::Create)).await.unwrap();
            }
            let reopened = managed::open(&fixture.storage, &child).await.unwrap();
            let manifest = reopened.manifest();
            assert_eq!(manifest.fragments.len(), 1, "complete fragment was removed");
            let deletion = manifest.fragments[0].deletion_file.as_ref().expect("partial fragment");
            assert!(deletion.is_inline());
            assert_eq!(deletion.num_deleted_rows, Some(1));
            assert_eq!(manifest.next_row_id, original.next_row_id);
            child
        });
        let survivors = BTreeMap::from([(10, before[&10]), (20, before[&20])]);
        assert_eq!(fixture.rows_at(&child), survivors);
        assert_eq!(fixture.rows_at(parent), before, "the old reference must still read all original rows");
        let parent_partitions = fixture.scan_partition_counts(parent);
        assert_eq!(parent_partitions.iter().map(|(_, physical, _)| physical).sum::<u64>(), 5);
        for (_, physical, visible) in &parent_partitions {
            assert_eq!(visible, physical);
        }
        let deleted_partitions = fixture.scan_partition_counts(&child);
        assert_eq!(deleted_partitions.len(), 1);
        assert_eq!((deleted_partitions[0].1, deleted_partitions[0].2), (3, 2));
        let parent_positions = fixture.official_physical_rows_at(parent);
        let deleted_positions = fixture.official_physical_rows_at(&child);
        for key in [10, 20] {
            assert_eq!(deleted_positions[&key], parent_positions[&key]);
        }

        let appended = fixture.prepare("append-after-delete", LanceWriteOperation::Append,
            Some(&child), &[&[60, 70]]);
        assert_eq!(appended.row_count, 4, "logical rows exclude the inherited tombstone");
        assert_eq!(appended.inherited_membership, child.membership_id);
        assert_eq!(appended.objects_count, 4, "one new file, own sidecar, transaction, manifest");
        let extended = fixture.snapshot(&appended);
        assert_eq!(extended.next_row_id, 7);
        assert_eq!(managed_manifest_facts(&extended).unwrap().visible_rows, 4);
        let physical_rows: usize = extended.fragments.iter()
            .map(|fragment| fragment.physical_rows.unwrap()).sum();
        assert_eq!(physical_rows, 5);
        let appended_rows = fixture.rows(&appended);
        let mut expected_ids = [survivors[&10].0, survivors[&20].0, 5, 6];
        expected_ids.sort_unstable();
        assert_visible_rows(&appended_rows,
            &[(10, Some(10.0)), (20, None), (60, Some(60.0)), (70, None)], &expected_ids);
        assert_eq!(appended_rows[&10], survivors[&10]);
        assert_eq!(appended_rows[&20], survivors[&20]);
        let appended_ref = appended.candidate.as_ref().unwrap();
        let appended_partitions = fixture.scan_partition_counts(appended_ref);
        assert_eq!(appended_partitions.len(), 2);
        assert_eq!(appended_partitions[0], deleted_partitions[0]);
        assert_eq!((appended_partitions[1].1, appended_partitions[1].2), (2, 2));
        let appended_positions = fixture.official_physical_rows_at(appended_ref);
        for key in [10, 20] {
            assert_eq!(appended_positions[&key], deleted_positions[&key]);
        }

        // A full replacement of this now visibility-qualified exact version
        // owns no old data and still preserves the previous unused-ID mark.
        let replaced = fixture.prepare("replace-after-delete", LanceWriteOperation::Overwrite,
            appended.candidate.as_ref(), &[&[80]]);
        assert_eq!(replaced.row_count, 1);
        assert!(replaced.inherited_membership.is_empty());
        assert_eq!(replaced.objects_count, 4);
        assert_sdk_row_ids(&fixture.snapshot(&replaced), &[7], 8);
        assert_visible_rows(&fixture.rows(&replaced), &[(80, Some(80.0))], &[7]);

        let replaced_partitions = fixture.scan_partition_counts(replaced.candidate.as_ref().unwrap());
        assert_eq!(replaced_partitions.len(), 1);
        assert_eq!((replaced_partitions[0].1, replaced_partitions[0].2), (1, 1));
        assert_eq!(fixture.scan_partition_counts(appended_ref), appended_partitions);
        assert_eq!(fixture.scan_partition_counts(&child), deleted_partitions);
        assert_eq!(fixture.scan_partition_counts(parent), parent_partitions);
        assert_eq!(fixture.rows(&appended), appended_rows);
        assert_eq!(fixture.rows_at(&child), survivors);
        assert_eq!(fixture.rows_at(parent), before);
    }

    #[test]
    fn empty_ordinary_append_keeps_history_and_never_claims_data_files() {
        let fixture = OrdinaryWriterFixture::new();
        let empty = fixture.prepare("empty-table", LanceWriteOperation::Create, None, &[&[]]);
        let empty_append = fixture.prepare("empty-on-empty", LanceWriteOperation::Append,
            empty.candidate.as_ref(), &[&[], &[]]);
        assert_eq!(empty_append.row_count, 0);
        // Two genuine winner sidecars, the aggregate transaction, and the manifest.
        assert_eq!(empty_append.objects_count, 4);
        assert_eq!(empty_append.inherited_membership, empty.candidate.as_ref().unwrap().membership_id);
        let empty_manifest = fixture.snapshot(&empty_append);
        assert!(empty_manifest.fragments.is_empty());
        assert_sdk_row_ids(&empty_manifest, &[], 0);

        let mixed = fixture.prepare("mixed-first-append", LanceWriteOperation::Append,
            empty_append.candidate.as_ref(), &[&[], &[7, 8, 9]]);
        assert_eq!(mixed.row_count, 3);
        // Only the nonempty writer contributes a data file; both contribute real sidecars.
        assert_eq!(mixed.objects_count, 5);
        let original = fixture.snapshot(&mixed);
        let rows = fixture.rows(&mixed);
        assert_sdk_row_ids(&original, &[0, 1, 2], 3);
        assert_visible_rows(&rows, &[(7, Some(7.0)), (8, None), (9, Some(9.0))], &[0, 1, 2]);

        let appended = fixture.prepare("empty-on-data", LanceWriteOperation::Append,
            mixed.candidate.as_ref(), &[&[]]);
        assert_eq!(appended.row_count, 3);
        assert_eq!(appended.objects_count, 3);
        assert_eq!(appended.inherited_membership, mixed.candidate.as_ref().unwrap().membership_id);
        let current = fixture.snapshot(&appended);
        assert_eq!(current.fragments, original.fragments);
        assert_sdk_row_ids(&current, &[0, 1, 2], 3);
        assert_eq!(fixture.rows(&appended), rows);
        assert_eq!(fixture.rows(&mixed), rows);
        assert!(fixture.rows(&empty_append).is_empty());
        assert!(fixture.rows(&empty).is_empty());
    }

    #[test]
    fn empty_ordinary_create_preserves_stable_allocation_for_first_append() {
        let fixture = OrdinaryWriterFixture::new();
        let empty = fixture.prepare("empty", LanceWriteOperation::Create, None, &[&[]]);
        assert_eq!(empty.row_count, 0);
        assert!(empty.inherited_membership.is_empty());
        // One ordinary winner sidecar, aggregate transaction, and manifest.
        // No data object exists or needs an ownership claim for zero rows.
        assert_eq!(empty.objects_count, 3);
        assert_sdk_row_ids(&fixture.snapshot(&empty), &[], 0);
        assert!(fixture.rows(&empty).is_empty());
        let appended = fixture.prepare("first-append", LanceWriteOperation::Append,
            empty.candidate.as_ref(), &[&[1]]);
        assert_eq!(appended.row_count, 1);
        assert_eq!(appended.inherited_membership, empty.candidate.as_ref().unwrap().membership_id);
        assert_sdk_row_ids(&fixture.snapshot(&appended), &[0], 1);
        let before_replacement = fixture.rows(&appended);
        assert_visible_rows(&before_replacement, &[(1, Some(1.0))], &[0]);

        // Zero rows in a replacement must not reset its historical row-ID
        // allocation. Otherwise the next APPEND could reuse a retired ID.
        let replaced = fixture.prepare("empty-replacement", LanceWriteOperation::Overwrite,
            appended.candidate.as_ref(), &[&[]]);
        assert_eq!(replaced.row_count, 0);
        assert_eq!(replaced.objects_count, 3);
        assert!(replaced.inherited_membership.is_empty());
        assert_sdk_row_ids(&fixture.snapshot(&replaced), &[], 1);
        assert!(fixture.rows(&replaced).is_empty());
        let resumed = fixture.prepare("append-after-empty-replacement", LanceWriteOperation::Append,
            replaced.candidate.as_ref(), &[&[2, 3]]);
        assert_eq!(resumed.row_count, 2);
        assert_eq!(resumed.inherited_membership, replaced.candidate.as_ref().unwrap().membership_id);
        assert_sdk_row_ids(&fixture.snapshot(&resumed), &[1, 2], 3);
        assert_visible_rows(&fixture.rows(&resumed), &[(2, Some(2.0)), (3, None)], &[1, 2]);

        assert!(fixture.rows(&empty).is_empty());
        assert_eq!(fixture.rows(&appended), before_replacement);
        assert!(fixture.rows(&replaced).is_empty());
    }

}
