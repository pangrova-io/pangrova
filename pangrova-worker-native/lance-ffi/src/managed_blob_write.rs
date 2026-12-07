//! Ordinary bounded managed Blob v2 CREATE candidate using the released
//! official SDK writer. All generated data/media objects are private local
//! stage facts until the existing catalog owner reserves and adopts them.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path as FsPath,
    sync::{Arc, Mutex},
};
use arrow_array::{Array, LargeBinaryArray, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray, StructArray, UInt64Array};
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef};
use futures::TryStreamExt;
use lance::{dataset::{InsertBuilder, WriteMode, WriteParams}, session::{Session, UnregisteredExternalBlobPolicy}};
use lance_core::{datatypes::BlobV2Layout, Error, Result};
use lance_file::version::{ConcreteFileVersion, LanceFileVersion};
use lance_io::object_store::ObjectStoreRegistry;
use lance_table::{
    feature_flags::MANAGED_BLOBS_META_KEY,
    format::{pb, DataStorageFormat, Manifest, ManifestBuildConfig, RowIdMeta},
    io::{commit::{write_manifest_file_to_path, RenameCommitHandler}, manifest::read_manifest},
    rowids::read_row_ids,
    transaction::{validate_operation, Operation, TransactionBuilder},
};
use object_store::{path::Path, ObjectStore, ObjectStoreExt};
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    blob_descriptor::BlobPlacement, control_metadata::observe,
    exact_object::ExactObject,
    managed_blob_stage_store::{ManagedBlobStageProvider, ManagedBlobStageStore, STAGE_URI},
    modern_read::{ReadMembership, SnapshotReadInput, SnapshotReadSession},
    semantic_schema_v3::SemanticSchemaIdentityV3,
    storage_sdk::scoped_lance_store,
};

const MAX_ROWS: usize = 4096;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_STAGE_BYTES: u64 = 256 * 1024 * 1024;
const CHUNK: usize = 64 * 1024;

fn invalid(message: impl Into<String>) -> Error { Error::invalid_input(message.into()) }

fn managed_schema(schema: &Schema) -> Result<usize> {
    if schema.metadata().get(MANAGED_BLOBS_META_KEY).map(String::as_str) != Some("true")
        || schema.metadata().keys().any(|key| key.starts_with("lance.blob.") && key != MANAGED_BLOBS_META_KEY)
    {
        return Err(invalid("Managed Blob write requires its explicit table storage policy"));
    }
    let mut blob = None;
    let mut ordinary = Vec::new();
    for (index, field) in schema.fields().iter().enumerate() {
        if field.metadata().get("ARROW:extension:name").map(String::as_str) == Some("lance.blob.v2") {
            // The initial cohort is actual inline bytes supplied to the
            // official SDK, never an unowned external URI or raw descriptor.
            let DataType::Struct(fields) = field.data_type() else {
                return Err(invalid("Managed Blob logical field is not a struct"));
            };
            if BlobV2Layout::classify(fields) != Some(BlobV2Layout::Logical)
                || !matches!(fields.len(), 2 | 4) || blob.replace(index).is_some()
            {
                return Err(invalid("Managed Blob CREATE requires one qualified logical whole-object field"));
            }
        } else {
            ordinary.push(field.clone());
        }
    }
    crate::blob_contract::require_managed_dataset_schema(&Schema::new(ordinary))
        .map_err(invalid)?;
    blob.ok_or_else(|| invalid("Managed Blob CREATE requires its logical media field"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MediaFact { size: u64, digest: [u8; 32] }
struct InputFacts { rows: Vec<Option<MediaFact>>, bytes: usize, complete: bool }

/// Existing RecordBatchReader contract, bounded per batch and aggregate
/// input. Arrow payload memory is not used as the dataset staging store.
struct CheckedInput {
    input: Box<dyn RecordBatchReader + Send>,
    schema: SchemaRef,
    blob: usize,
    facts: Arc<Mutex<InputFacts>>,
    input_budget: usize,
}
impl Iterator for CheckedInput {
    type Item = std::result::Result<RecordBatch, ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        let bad = |message: &str| ArrowError::InvalidArgumentError(message.to_owned());
        let Some(next) = self.input.next() else {
            match self.facts.lock() {
                Ok(mut facts) => { facts.complete = true; return None; }
                Err(_) => return Some(Err(bad("Managed Blob input facts unavailable"))),
            }
        };
        let result = next.and_then(|batch| {
            if batch.schema() != self.schema || batch.get_array_memory_size() > MAX_BATCH_BYTES {
                return Err(bad("Managed Blob input batch differs from its bounded original schema"));
            }
            let values = batch.column(self.blob).as_any().downcast_ref::<StructArray>()
                .ok_or_else(|| bad("Managed Blob input is not its logical struct"))?;
            let data = values.column(0).as_any().downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| bad("Managed Blob input does not contain logical bytes"))?;
            let uri = values.column(1).as_any().downcast_ref::<StringArray>()
                .ok_or_else(|| bad("Managed Blob input does not contain its logical URI child"))?;
            let range = if values.num_columns() == 4 {
                Some((values.column(2).as_any().downcast_ref::<UInt64Array>()
                    .ok_or_else(|| bad("Managed Blob position is not UInt64"))?,
                    values.column(3).as_any().downcast_ref::<UInt64Array>()
                    .ok_or_else(|| bad("Managed Blob size is not UInt64"))?))
            } else { None };
            let mut facts = self.facts.lock().map_err(|_| bad("Managed Blob input facts unavailable"))?;
            let bytes = facts.bytes.checked_add(batch.get_array_memory_size())
                .filter(|bytes| *bytes <= self.input_budget)
                .ok_or_else(|| bad("Managed Blob input byte grant exhausted"))?;
            if facts.rows.len().checked_add(batch.num_rows()).is_none_or(|rows| rows > MAX_ROWS) {
                return Err(bad("Managed Blob input row grant exhausted"));
            }
            for row in 0..batch.num_rows() {
                if values.is_null(row) {
                    facts.rows.push(None);
                } else {
                    if data.is_null(row) || !uri.is_null(row) {
                        return Err(bad("Managed Blob byte input cannot reference external objects"));
                    }
                    let value = data.value(row);
                    if range.is_some_and(|(position, size)|
                        !position.is_null(row) || !size.is_null(row)) {
                        return Err(bad("Lance Blob logical byte values cannot specify an external URI range"));
                    }
                    facts.rows.push(Some(MediaFact { size: value.len() as u64, digest: Sha256::digest(value).into() }));
                }
            }
            facts.bytes = bytes;
            Ok(batch)
        });
        Some(result)
    }
}
impl RecordBatchReader for CheckedInput {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
}

/// Closed local SDK member facts, never a provider write ACK.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManagedBlobMember {
    pub(crate) relative_path: String,
    pub(crate) bytes: u64,
    pub(crate) sha256: [u8; 32],
}
pub(crate) struct PreparedManagedBlob {
    pub(crate) manifest: Manifest,
    pub(crate) manifest_bytes: Vec<u8>,
    pub(crate) manifest_sha256: [u8; 32],
    // The historical catalog shape and independent Lance15 semantic identity
    // authenticate different facts. They are never interchangeable.
    pub(crate) physical_schema_sha256: [u8; 32],
    pub(crate) semantic_schema_sha256: [u8; 32],
    pub(crate) blob_field_id: i32,
    pub(crate) transaction_relative_path: String,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) transaction_sha256: [u8; 32],
    pub(crate) members: Vec<ManagedBlobMember>,
    // The caller receives bounded reads only from this already sealed stage.
    objects: BTreeMap<String, ExactObject>,
    stage: Arc<ManagedBlobStageStore>,
}
impl PreparedManagedBlob {
    pub(crate) fn retire_stage(&self) -> std::result::Result<(), String> { self.stage.retire() }

    pub(crate) async fn read_member_range(
        &self, relative: &str, offset: u64, bytes: usize,
    ) -> Result<bytes::Bytes> {
        let object = self.objects.get(relative).ok_or_else(|| invalid("Blob stage member is not in selected closure"))?;
        if bytes == 0 || bytes > 4 * 1024 * 1024 || offset > object.size()
            || bytes as u64 > object.size() - offset {
            return Err(invalid("Blob stage transfer exceeds original member range"));
        }
        let mut stream = object.stream_range(offset..offset + bytes as u64, bytes).await?;
        let result = stream.try_next().await?.filter(|chunk| chunk.len() == bytes)
            .ok_or_else(|| invalid("Blob stage transfer ended before its exact range"))?;
        if stream.try_next().await?.is_some() { return Err(invalid("Blob stage transfer returned another range")); }
        Ok(result)
    }
}

async fn digest_object(object: &ExactObject) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    let mut stream = object.stream_range(0..object.size(), CHUNK).await?;
    while let Some(bytes) = stream.try_next().await? { hash.update(bytes); }
    Ok(hash.finalize().into())
}

/// Actual official uncommitted InsertBuilder produces the physical data
/// files and managed Blob storage. The candidate writer retains original
/// intent and deterministic version/transaction identity, not SDK retries.
pub(crate) async fn prepare_managed_blob_create(
    parent: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128,
) -> Result<PreparedManagedBlob> {
    if transaction_id.is_nil() || timestamp_nanos == 0 || intent_id.len() != 64
        || !intent_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || input_budget == 0 || input_budget > MAX_STAGE_BYTES as usize
        || stage_budget == 0 || stage_budget > MAX_STAGE_BYTES
        || metadata_budget < CHUNK as u64 || metadata_budget > 8 * 1024 * 1024
    {
        return Err(invalid("Managed Blob CREATE requires bounded original write authority and intent"));
    }
    let schema = input.schema();
    let blob_index = managed_schema(&schema)?;
    let blob_name = schema.fields()[blob_index].name().clone();
    let facts = Arc::new(Mutex::new(InputFacts { rows: Vec::new(), bytes: 0, complete: false }));
    let stage = ManagedBlobStageStore::new(parent, stage_budget).map_err(invalid)?;
    let registry = Arc::new(ObjectStoreRegistry::empty());
    registry.insert("pangrova-blob-stage", Arc::new(ManagedBlobStageProvider(stage.clone())));
    let session = Arc::new(Session::new(0, metadata_budget as usize, registry)
        .with_unregistered_external_blob_policy(UnregisteredExternalBlobPolicy::Deny));
    let params = WriteParams {
        mode: WriteMode::Create,
        session: Some(session),
        commit_handler: Some(Arc::new(RenameCommitHandler)),
        data_storage_version: Some(LanceFileVersion::V2_2),
        enable_stable_row_ids: true,
        allow_external_blob_outside_bases: false,
        max_rows_per_file: MAX_ROWS,
        max_rows_per_group: 64,
        ..Default::default()
    };
    let checked = CheckedInput { input, schema: schema.clone(), blob: blob_index,
        facts: facts.clone(), input_budget };
    let sdk = InsertBuilder::new(STAGE_URI).with_params(&params)
        .execute_uncommitted_stream(RecordBatchIterator::new(checked, schema)).await?;
    let expected = {
        let mut facts = facts.lock().map_err(|_| invalid("Managed Blob input facts unavailable"))?;
        if !facts.complete || facts.rows.is_empty() { return Err(invalid("Managed Blob input is incomplete or empty")); }
        std::mem::take(&mut facts.rows)
    };
    if sdk.read_version != 0 { return Err(invalid("Managed Blob CREATE returned a nonzero source version")); }
    let operation = sdk.operation;
    let Operation::Overwrite { fragments, schema, .. } = &operation else {
        return Err(invalid("Managed Blob CREATE did not produce official overwrite transaction"));
    };
    let staged_files = fragments.iter().flat_map(|fragment| fragment.files.iter())
        .map(|file| file.path.clone()).collect::<HashSet<_>>();
    let expected_rows = fragments.iter().try_fold(0usize, |sum, fragment|
        fragment.physical_rows.and_then(|rows| sum.checked_add(rows)))
        .ok_or_else(|| invalid("Managed Blob SDK fragments lack exact row counts"))?;
    let blob_field = schema.fields.iter().find(|field| field.name == blob_name && field.is_blob_v2())
        .filter(|field| field.id >= 0)
        .ok_or_else(|| invalid("Official managed Blob source event lacks its stable field ID"))?.id;
    // Only the official operation has the actual descriptor schema. Do not
    // fingerprint the incoming client logical bytes/URI Arrow struct.
    let operation_schema: &lance_core::datatypes::Schema = schema;
    let operation_schema = Schema::from(operation_schema);
    let physical_schema_sha256 = crate::physical_file::physical_shape_digest(&operation_schema)?;
    let semantic = SemanticSchemaIdentityV3::from_arrow(&operation_schema);
    if expected_rows != expected.len() || staged_files.is_empty() {
        return Err(invalid("Managed Blob SDK transaction differs from original media schema or rows"));
    }
    validate_operation(None, &operation)?;
    let uuid = transaction_id.hyphenated().to_string();
    let transaction_file = format!("0-{uuid}.txn");
    let transaction = TransactionBuilder::new(0, operation)
        .uuid(uuid).tag(Some(intent_id.to_owned())).build();
    let config = ManifestBuildConfig::new()
        .with_timestamp_nanos(timestamp_nanos).with_use_stable_row_ids(true)
        .with_activate_non_reusable_field_ids(true)
        .with_storage_format(DataStorageFormat::new(ConcreteFileVersion::V2_2))
        .with_disable_transaction_file(false);
    let (mut manifest, indices) = transaction.build_manifest(None, vec![], &transaction_file, &config)?;
    if !indices.is_empty() || manifest.version != 1 || !manifest.has_managed_blobs()
        || !manifest.uses_stable_row_ids() || !manifest.uses_non_reusable_field_ids()
        || manifest.next_row_id != expected.len() as u64 || !manifest.base_paths.is_empty()
        || manifest.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_2
        || manifest.tag.as_deref() != Some(intent_id)
    {
        return Err(invalid("Official managed Blob candidate differs from its original write intent"));
    }

    // Freeze only real SDK metadata bytes, separately from the closed data
    // and media stage; no published version or storage CAS occurs.
    let proto = pb::Transaction::try_from(&transaction)?;
    let manifest_budget = metadata_budget.checked_sub(proto.encoded_len() as u64)
        .filter(|remaining| *remaining > 0).ok_or_else(|| invalid("Blob transaction exceeds metadata grant"))?;
    let transaction_bytes = proto.encode_to_vec();
    drop(proto);
    let manifest_path = stage.root().clone().join("_pangrova").join("prepared").join(format!("{intent_id}.manifest"));
    let metadata = Arc::new(crate::physical_stage::BoundedStore::private_metadata(manifest_path.clone(), manifest_budget));
    let metadata_store = scoped_lance_store(metadata.clone());
    let encoded_txn = lance_table::format::Transaction::try_from(&transaction)?;
    let location = write_manifest_file_to_path(&metadata_store, &mut manifest, None, &manifest_path, Some(encoded_txn)).await?;
    let manifest_stat = observe(metadata.as_ref(), &manifest_path, None).await?;
    if manifest_stat.size != location.size as u64 || manifest_stat.size > manifest_budget {
        return Err(invalid("Managed Blob candidate size differs from its actual SDK metadata output"));
    }
    let manifest_object = ExactObject::new(metadata.clone(), manifest_stat, metadata_budget as usize)?;
    let manifest_sha256 = digest_object(&manifest_object).await?;
    let manifest_bytes = metadata.get(&manifest_path).await?.bytes().await?.to_vec();
    if manifest_bytes.len() as u64 != manifest_object.size()
        || <[u8; 32]>::from(Sha256::digest(&manifest_bytes)) != manifest_sha256
    {
        return Err(invalid("Managed Blob closed manifest differs from original metadata bytes"));
    }
    let reopened = read_manifest(&metadata_store, &manifest_path, Some(manifest_object.size())).await?;
    if reopened.schema.fields != manifest.schema.fields || reopened.schema.metadata != manifest.schema.metadata
        || reopened.fragments != manifest.fragments || reopened.version != manifest.version
        || reopened.tag != manifest.tag || reopened.transaction_file != manifest.transaction_file {
        return Err(invalid("Official managed Blob metadata reopen differs from prepared candidate"));
    }

    // Reopen actual data/Blob output members through exact private stage
    // observations, then independently derive SDK-selected closure from
    // the candidate manifest and every bounded physical Blob descriptor.
    let mut receipts = HashMap::new();
    let mut objects = BTreeMap::new();
    let mut members = Vec::new();
    let closed = stage.seal()?;
    for (path, size) in &closed {
        let stat = observe(stage.as_ref(), path, None).await?;
        if stat.size != *size { return Err(invalid("Managed Blob closed member differs from SDK write ledger")); }
        let exact = ExactObject::new(stage.clone(), stat, (metadata_budget as usize).max(4 * 1024 * 1024))?;
        let relative = stage.relative(path)?;
        let digest = digest_object(&exact).await?;
        members.push(ManagedBlobMember { relative_path: relative.clone(), bytes: *size, sha256: digest });
        receipts.insert((None, path.clone()), exact.clone());
        objects.insert(relative, exact);
    }
    // Bootstrap through the same retained path as an unknown reader: the
    // frozen manifest alone, with no carriers, payloads or supplied V3. One
    // probe suffices for the whole schema. Every descriptor/payload is still
    // checked separately below, without N additional manifest downloads.
    let first = reopened.fragments.first().ok_or_else(|| invalid("Missing managed Blob fragment"))?;
    let rows = first.physical_rows.ok_or_else(|| invalid("Missing managed Blob first fragment row bound"))?;
    let (observed, needs) = SnapshotReadSession::observe_blob_manifest(
        SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: intent_id.to_owned(), schema_sha256: physical_schema_sha256 },
            version: reopened.version, manifest_sha256, manifest: manifest_object.clone(),
            dataset_root: stage.root().clone(), bases: HashMap::new(), objects: HashMap::new(),
        }, first.id, rows as u64, blob_field, metadata_budget,
    ).await?;
    if observed != semantic || needs.iter().any(|need| {
        closed.get(&need.path).is_none_or(|actual| need.expected_bytes.is_some_and(|bytes| bytes != *actual))
    }) {
        return Err(invalid("Managed Blob readback differs from its original SDK operation and closed member facts"));
    }
    let semantic_schema_sha256 = observed.digest();
    let accepted = SnapshotReadSession::open(SnapshotReadInput {
        membership: ReadMembership::CatalogV3 {
            id: intent_id.to_owned(), schema_identity: SemanticSchemaIdentityV3::from_digest(semantic_schema_sha256),
        },
        version: reopened.version, manifest_sha256, manifest: manifest_object,
        dataset_root: stage.root().clone(), bases: HashMap::new(), objects: receipts,
    }, MAX_ROWS as u64, metadata_budget, MAX_BATCH_BYTES).await?;
    let mut selected = HashSet::new();
    let mut seen = HashSet::new();
    for fragment in reopened.fragments.iter() {
        for file in &fragment.files {
            if file.base_id.is_some() { return Err(invalid("Unexpected foreign managed Blob data carrier")); }
            let path = Path::parse(&file.path)?;
            if path.as_ref().is_empty() || path.as_ref() != file.path {
                return Err(invalid("Managed Blob file path is not canonical"));
            }
            selected.insert(Path::from_iter(stage.root().clone().join("data").parts().chain(path.parts())));
        }
        let count = fragment.physical_rows.ok_or_else(|| invalid("Missing managed Blob physical row count"))?;
        let Some(RowIdMeta::Inline(ids)) = fragment.row_id_meta.as_ref() else {
            return Err(invalid("Initial bounded managed Blob candidate requires inline stable row assignment"));
        };
        let sequence = read_row_ids(ids)?;
        if sequence.len() != count as u64 { return Err(invalid("Managed Blob stable row assignment differs")); }
        for offset in 0..count {
            let id = sequence.get(offset).ok_or_else(|| invalid("Missing managed Blob stable row ID"))?;
            let index = usize::try_from(id).map_err(|_| invalid("Managed Blob stable row ID exceeds input"))?;
            let fact = expected.get(index).ok_or_else(|| invalid("Managed Blob stable row ID exceeds input"))?;
            if !seen.insert(id) { return Err(invalid("Managed Blob stable row ID repeats")); }
            let prepared = accepted.prepare_blob_at(manifest_sha256, fragment.id, offset as u32, id, blob_field).await?;
            match (fact, prepared) {
                (None, None) => (),
                (Some(fact), Some(prepared)) => {
                    let required = prepared.requirement();
                    if !matches!(required.placement, BlobPlacement::Inline | BlobPlacement::Managed)
                        || required.base_id.is_some() || required.length != fact.size {
                        return Err(invalid("Managed Blob actual descriptor differs from original input"));
                    }
                    selected.insert(required.object_path.clone());
                    let blob = prepared.open().await?;
                    let mut cursor = blob.cursor(0..blob.size(), CHUNK).await?;
                    let mut digest = Sha256::new();
                    while let Some(bytes) = cursor.next().await? { digest.update(bytes); }
                    if <[u8; 32]>::from(digest.finalize()) != fact.digest {
                        return Err(invalid("Managed Blob actual payload differs from original logical input"));
                    }
                }
                _ => return Err(invalid("Managed Blob actual null/empty semantics differ")),
            }
        }
    }
    if seen.len() != expected.len() || selected != closed.keys().cloned().collect::<HashSet<_>>() {
        return Err(invalid("Official managed Blob dependency closure differs from closed SDK stage"));
    }
    let transaction_sha256 = Sha256::digest(&transaction_bytes).into();
    Ok(PreparedManagedBlob {
        manifest: reopened, manifest_bytes, manifest_sha256, physical_schema_sha256, semantic_schema_sha256,
        blob_field_id: blob_field,
        transaction_relative_path: format!("_transactions/{transaction_file}"), transaction_bytes,
        transaction_sha256, members, objects, stage,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow_array::{Int64Array, UInt64Array};
    use arrow_schema::Field;
    use arrow_buffer::NullBuffer;
    use lance_core::datatypes::BLOB_V2_LOGICAL_FIELDS;

    pub(crate) fn ordinary_media(full_shape: bool) -> Box<dyn RecordBatchReader + Send> {
        // Ordinary media: null, valid empty, small inline and independently
        // addressed managed data. The pinned official Blob logical shape
        // matches the public upstream Arrow API.
        let media = vec![7u8; 2 * 1024 * 1024];
        let data = LargeBinaryArray::from_iter([
            None, Some(b"".as_slice()), Some(b"abc".as_slice()), Some(media.as_slice()),
        ]);
        let uri = StringArray::from(vec![None::<&str>; 4]);
        let position = UInt64Array::from(vec![None::<u64>; 4]);
        let size = UInt64Array::from(vec![None::<u64>; 4]);
        let fields = BLOB_V2_LOGICAL_FIELDS.clone();
        let mut children: Vec<arrow_array::ArrayRef> = vec![Arc::new(data), Arc::new(uri)];
        let fields = if full_shape {
            children.extend([Arc::new(position) as arrow_array::ArrayRef, Arc::new(size)]);
            fields
        } else {
            arrow_schema::Fields::from_iter(fields.iter().take(2).cloned())
        };
        let blob = StructArray::new(fields.clone(), children, Some(NullBuffer::from(vec![false, true, true, true])));
        let field = Field::new("payload", DataType::Struct(fields), true).with_metadata(HashMap::from([
            ("ARROW:extension:name".to_owned(), "lance.blob.v2".to_owned()),
            ("lance-encoding:blob-inline-size-threshold".to_owned(), "16".to_owned()),
        ]));
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("id", DataType::Int64, false), field],
            HashMap::from([(MANAGED_BLOBS_META_KEY.to_owned(), "true".to_owned())])));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from(vec![0, 1, 2, 3])), Arc::new(blob),
        ]).unwrap();
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    #[test]
    fn actual_sdk_managed_blob_create_closes_candidate_and_reads_only_original_members() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap();
        runtime.block_on(async {
            let source = ordinary_media(true);
            let prepared = prepare_managed_blob_create(&std::env::temp_dir(), source,
                16 * 1024 * 1024, 32 * 1024 * 1024, 8 * 1024 * 1024,
                &"7".repeat(64), Uuid::new_v4(), 123_456).await.unwrap();
            assert!(prepared.manifest.has_managed_blobs());
            assert_eq!(prepared.manifest.next_row_id, 4);
            assert_eq!(prepared.manifest.version, 1);
            let actual_schema = Schema::from(&prepared.manifest.schema);
            assert_eq!(prepared.physical_schema_sha256, crate::physical_file::physical_shape_digest(&actual_schema).unwrap());
            assert_eq!(prepared.semantic_schema_sha256, SemanticSchemaIdentityV3::from_arrow(&actual_schema).digest());
            assert_ne!(prepared.physical_schema_sha256, prepared.semantic_schema_sha256);
            assert!(prepared.manifest.schema.fields.iter().any(|field|
                field.id == prepared.blob_field_id && field.name == "payload" && field.is_blob_v2()));
            assert_eq!(prepared.manifest_sha256, <[u8; 32]>::from(Sha256::digest(&prepared.manifest_bytes)));
            assert_eq!(prepared.transaction_sha256, <[u8; 32]>::from(Sha256::digest(&prepared.transaction_bytes)));
            assert!(prepared.transaction_relative_path.starts_with("_transactions/0-"));
            assert!(prepared.members.iter().any(|member| member.relative_path.starts_with("data/")));
            assert!(prepared.members.iter().any(|member| member.relative_path.starts_with("_blobs/")));
            for member in &prepared.members {
                let mut digest = Sha256::new();
                let mut offset = 0;
                while offset < member.bytes {
                    let length = (member.bytes - offset).min(CHUNK as u64) as usize;
                    let bytes = prepared.read_member_range(&member.relative_path, offset, length).await.unwrap();
                    assert_eq!(bytes.len(), length);
                    digest.update(bytes);
                    offset += length as u64;
                }
                assert_eq!(<[u8; 32]>::from(digest.finalize()), member.sha256);
            }
        });
    }
}
