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
use lance::{blob::{BlobDescriptor, BlobDescriptorArrayBuilder, BlobFile, BlobWriteSources},
    dataset::{builder::DatasetBuilder, DataFileTarget, InsertBuilder, WriteMode, WriteParams},
    session::{Session, UnregisteredExternalBlobPolicy}, Dataset};
use lance_core::{datatypes::BlobV2Layout, Error, Result};
use lance_file::{reader::FileReaderOptions, version::{ConcreteFileVersion, LanceFileVersion},
    writer::FileWriterOptions};
use lance_io::object_store::ObjectStoreRegistry;
use lance_table::{
    feature_flags::MANAGED_BLOBS_META_KEY,
    format::{pb, DataStorageFormat, Fragment, Manifest, ManifestBuildConfig},
    io::{commit::{write_manifest_file_to_path, ManifestLocation, ManifestNamingScheme, RenameCommitHandler},
        manifest::read_manifest},
    transaction::{validate_operation, Operation, Transaction, TransactionBuilder},
};
use object_store::{path::Path, ObjectStoreExt};
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    blob::descriptor::{BlobPlacement, BlobRequirement, RETAINED_PREFIX}, table::control_metadata::observe,
    storage::exact_object::{ExactObject, ExactReadOnlyStore, MetadataReadBudget},
    blob::stage_store::{ManagedBlobStageProvider, STAGE_URI},
    read::managed::CatalogReadResolver,
    write::private_generated_stage::{GeneratedStageOverlay, GeneratedStageStore},
    table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession},
    schema::semantic_schema_v3::SemanticSchemaIdentityV3,
    storage::sdk::scoped_lance_store,
};

#[cfg(test)]
use crate::read::row_lineage::{stable_blob_row_addresses, BlobRowAddress};
#[cfg(test)]
use lance_table::format::RowIdMeta;
const MAX_ROWS: usize = crate::read::row_lineage::MAX_DENSE_BLOB_ROWS;
const _: () = assert!(MAX_ROWS as u64 == super::segment_tree_seal::BOUNDED_ROWS);
// Share the original singleton fact capacity across all media fields. This
// keeps the private proof bounded independently of empty/very small media.
const MAX_MEDIA_FACTS: usize = MAX_ROWS;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_STAGE_BYTES: u64 = 256 * 1024 * 1024;
const CHUNK: usize = 64 * 1024;

fn invalid(message: impl Into<String>) -> Error { Error::invalid_input(message.into()) }

fn require_managed_blob_table_policy(metadata: &HashMap<String, String>) -> Result<()> {
    if metadata.get(MANAGED_BLOBS_META_KEY).map(String::as_str) != Some("true")
        || metadata.keys().any(|key| key.starts_with("lance.blob.") && key != MANAGED_BLOBS_META_KEY)
    {
        return Err(invalid("Managed Blob requires its explicit table storage policy"));
    }
    Ok(())
}

fn managed_schema_fields(schema: &Schema) -> Result<Vec<usize>> {
    require_managed_blob_table_policy(schema.metadata())?;
    let mut blobs = Vec::new();
    let mut ordinary = Vec::new();
    for (index, field) in schema.fields().iter().enumerate() {
        if field.metadata().get("ARROW:extension:name").map(String::as_str) == Some("lance.blob.v2") {
            // The initial cohort is actual inline bytes supplied to the
            // official SDK, never an unowned external URI or raw descriptor.
            let DataType::Struct(fields) = field.data_type() else {
                return Err(invalid("Managed Blob logical field is not a struct"));
            };
            if BlobV2Layout::classify(fields) != Some(BlobV2Layout::Logical)
                || !matches!(fields.len(), 2 | 4)
            {
                return Err(invalid("Managed Blob requires qualified logical whole-object fields"));
            }
            blobs.push(index);
        } else {
            ordinary.push(field.clone());
        }
    }
    crate::blob::contract::require_managed_dataset_schema(&Schema::new(ordinary))
        .map_err(invalid)?;
    if blobs.is_empty() { return Err(invalid("Managed Blob requires explicit logical media fields")); }
    Ok(blobs)
}

/// Observe the released SDK's expected manifest shape before a private
/// write is allocated. The SQL ROW input is not the Blob target schema:
/// its Binary offsets must become the official LargeBinary logical field.
pub(crate) fn managed_blob_input_schema(input: &Schema, columns: &[String])
    -> Result<(Schema, [u8; 32])> {
    crate::blob::contract::require_managed_dataset_schema(input).map_err(invalid)?;
    let official = &*lance_core::datatypes::BLOB_V2_LOGICAL_MINIMAL_FIELDS;
    let declared: HashSet<&str> = columns.iter().map(String::as_str).collect();
    if columns.is_empty() || columns.len() > input.fields().len() || declared.len() != columns.len() {
        return Err(invalid("Managed Blob schema requires distinct declared fields"));
    }
    let mut next = columns.iter();
    let mut fields = Vec::with_capacity(input.fields().len());
    for field in input.fields() {
        if !declared.contains(field.name().as_str()) {
            fields.push(field.clone());
            continue;
        }
        let DataType::Struct(children) = field.data_type() else {
            return Err(invalid("Managed Blob input column requires a SQL ROW"));
        };
        if next.next() != Some(field.name()) || children.len() != official.len()
            || children[0].name() != official[0].name()
            || !matches!(children[0].data_type(), DataType::Binary | DataType::LargeBinary)
            || children[1].name() != official[1].name()
            || children[1].data_type() != official[1].data_type()
            || !children[0].is_nullable() || !children[1].is_nullable()
        {
            return Err(invalid("Managed Blob input differs from the official whole-object column"));
        }
        let logical_children: arrow_schema::Fields = official.iter().zip(children.iter())
            .map(|(target, source)| Arc::new(target.as_ref().clone().with_metadata(source.metadata().clone())))
            .collect();
        let mut metadata = field.metadata().clone();
        metadata.insert("ARROW:extension:name".into(), "lance.blob.v2".into());
        fields.push(Arc::new(arrow_schema::Field::new(field.name(), DataType::Struct(logical_children),
            field.is_nullable()).with_metadata(metadata)));
    }
    if next.next().is_some() { return Err(invalid("Managed Blob target column is absent")); }
    let mut metadata = input.metadata().clone();
    metadata.insert(MANAGED_BLOBS_META_KEY.to_owned(), "true".to_owned());
    let logical = Schema::new_with_metadata(fields, metadata);
    if managed_schema_fields(&logical)?.len() != declared.len() {
        return Err(invalid("Unexpected managed Blob field outside the declaration"));
    }
    // The official writer preserves an already logical Blob layout (v15
    // write_fragments/prepared_to_logical_blob_schema). Use its actual SDK
    // schema conversion for the immutable target digest, not a Java field hash.
    let sdk = lance_core::datatypes::Schema::try_from(&logical)?;
    let target = Schema::from(&sdk);
    let digest = crate::read::physical_file::physical_shape_digest(&target)?;
    Ok((logical, digest))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MediaFact { size: u64, digest: [u8; 32] }
type MediaRows = Vec<Option<MediaFact>>;
type FieldMedia<T> = BTreeMap<T, MediaRows>;

struct InputFacts {
    media: FieldMedia<usize>,
    rows: usize,
    bytes: usize,
    complete: bool,
}

fn media_fact_capacity(rows: usize, fields: usize) -> bool {
    rows <= MAX_ROWS && fields > 0 && rows.checked_mul(fields)
        .is_some_and(|cells| cells <= MAX_MEDIA_FACTS)
}

fn field_facts(column: &dyn Array, rows: usize) -> std::result::Result<MediaRows, ArrowError> {
    let bad = |message: &str| ArrowError::InvalidArgumentError(message.to_owned());
    let values = column.as_any().downcast_ref::<StructArray>()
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
    let mut facts = Vec::new();
    facts.try_reserve_exact(rows).map_err(|_| bad("Managed Blob field fact allocation"))?;
    for row in 0..rows {
        if values.is_null(row) {
            facts.push(None);
        } else {
            if data.is_null(row) || !uri.is_null(row) {
                return Err(bad("Managed Blob byte input cannot reference external objects"));
            }
            if range.is_some_and(|(position, size)|
                !position.is_null(row) || !size.is_null(row)) {
                return Err(bad("Lance Blob logical byte values cannot specify an external URI range"));
            }
            let value = data.value(row);
            facts.push(Some(MediaFact { size: value.len() as u64, digest: Sha256::digest(value).into() }));
        }
    }
    Ok(facts)
}

/// Existing RecordBatchReader contract, bounded per batch and aggregate
/// input. Arrow payload memory is not used as the dataset staging store.
struct CheckedInput {
    input: Box<dyn RecordBatchReader + Send>,
    schema: SchemaRef,
    blobs: Vec<usize>,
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
            let mut facts = self.facts.lock().map_err(|_| bad("Managed Blob input facts unavailable"))?;
            let bytes = facts.bytes.checked_add(batch.get_array_memory_size())
                .filter(|bytes| *bytes <= self.input_budget)
                .ok_or_else(|| bad("Managed Blob input byte grant exhausted"))?;
            let rows = facts.rows.checked_add(batch.num_rows())
                .filter(|rows| media_fact_capacity(*rows, self.blobs.len()))
                .ok_or_else(|| bad("Managed Blob input row/field fact grant exhausted"))?;
            // Accumulate each batch only after every declared column has
            // supplied its ordinary NULL/empty/bytes witnesses.
            let batch_facts = self.blobs.iter().map(|&index| {
                Ok((index, field_facts(batch.column(index).as_ref(), batch.num_rows())?))
            }).collect::<std::result::Result<FieldMedia<usize>, ArrowError>>()?;
            for (index, values) in batch_facts {
                let accumulated = facts.media.entry(index).or_default();
                accumulated.try_reserve_exact(values.len())
                    .map_err(|_| bad("Managed Blob aggregate field fact allocation"))?;
                accumulated.extend(values);
            }
            facts.rows = rows;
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
pub(crate) struct PreparedBlobSegmentManifest {
    pub(crate) bytes: Vec<u8>,
    pub(crate) relative_path: String,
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
    blob_field_ids: Vec<i32>,
    segment_roots: BTreeMap<i32, (u32, [u8; 32])>,
    tree_proofs: BTreeMap<i32, super::segment_tree_seal::TreeProof>,
    // Only the explicitly requested bounded first extent conversion retains actual row facts.
    extent_rows: Option<FieldMedia<i32>>,
    extent_successor: Option<ExtentSuccessorFacts>,
    pub(crate) segment_manifest: Option<PreparedBlobSegmentManifest>,
    pub(crate) transaction_relative_path: String,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) transaction_sha256: [u8; 32],
    pub(crate) members: Vec<ManagedBlobMember>,
    // The caller receives bounded reads only from this already sealed stage.
    objects: BTreeMap<String, ExactObject>,
    stage: Arc<GeneratedStageStore>,
}
impl PreparedManagedBlob {
    /// Producer commitment comes from the same original independent local stage reopen.
    pub(crate) fn segment_root(&self, field: i32) -> Result<(u32, [u8; 32])> {
        self.segment_roots.get(&field).copied()
            .ok_or_else(|| invalid("Missing prepared managed Blob segment root"))
    }

    pub(crate) fn tree_root(&self, field: i32) -> Result<(u32, [u8; 32])> {
        self.tree_proofs.get(&field).map(|proof| (proof.peak_count(), proof.digest()))
            .ok_or_else(|| invalid("Missing original managed Blob tree root"))
    }

    /// Actual independently re-opened stable row facts for the bounded first conversion.
    pub(crate) fn extent_rows(&self, field: i32) -> Result<Vec<Option<(u64, [u8; 32])>>> {
        self.extent_rows.as_ref().and_then(|rows| rows.get(&field))
            .map(|rows| rows.iter().map(|fact| fact.as_ref().map(|v| (v.size, v.digest))).collect())
            .ok_or_else(|| invalid("Original Blob extent conversion row facts are absent"))
    }

    /// Independently re-opened selected old tail and actual new SDK suffix.
    pub(crate) fn extent_successor(&self) -> Result<&ExtentSuccessorFacts> {
        self.extent_successor.as_ref().ok_or_else(|| invalid("Missing original typed extent successor facts"))
    }

    /// Stable field IDs in the immutable SDK manifest schema order.
    pub(crate) fn blob_field_ids(&self) -> &[i32] { &self.blob_field_ids }

    // No changes to the existing singleton producer or its eligibility.
    pub(crate) fn qualified_blob_field_id(&self) -> std::result::Result<i32, String> {
        match self.blob_field_ids.as_slice() {
            [field] => Ok(*field),
            _ => Err("Managed Blob publication requires one qualified field".into()),
        }
    }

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
    digest_object_window(object, CHUNK).await
}

/// Range window is selected by the actual object owner's existing read bound.
pub(crate) async fn digest_object_window(object: &ExactObject, window: usize) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    let mut stream = object.stream_range(0..object.size(), window).await?;
    while let Some(bytes) = stream.try_next().await? { hash.update(bytes); }
    Ok(hash.finalize().into())
}

/// A resolved range supplied by the original, retained read owner. Neither a
/// location string nor a client-supplied URI can construct an SDK read here.
pub(crate) struct ResolvedManagedBlobSource {
    pub(crate) external_path: Option<String>,
    pub(crate) row: usize,
    pub(crate) object: ExactObject,
    pub(crate) offset: u64,
    pub(crate) length: u64,
    pub(crate) sha256: [u8; 32],
}

impl ResolvedManagedBlobSource {
    pub(crate) fn external_requirement(&self) -> Result<Option<BlobRequirement>> {
        if self.external_path.is_none() { return Ok(None); }
        let digest = self.object.blob_receipt().ok_or_else(|| invalid("Missing retained Blob receipt"))?;
        Ok(Some(BlobRequirement { placement: BlobPlacement::External(digest), base_id: None,
            object_path: self.object.location().clone(), offset: self.offset, length: self.length,
            expected_object_bytes: None }))
    }
}

/// Convert the original singleton whole-object logical field into official
/// writer-prepared leaves. The same original read grant covers both hashing
/// and the SDK's subsequent bounded copy. Only explicitly resolved cells can
/// use this path; ordinary NULL/empty/inline semantics are unchanged.
pub(crate) async fn prepare_resolved_blob_batch(
    batch: RecordBatch, references: Vec<ResolvedManagedBlobSource>,
    source_budget: &MetadataReadBudget, inline_copy_budget: usize,
) -> Result<(RecordBatch, BlobWriteSources, Vec<Option<MediaFact>>)> {
    let schema = batch.schema();
    let fields = managed_schema_fields(&schema)?;
    if fields.len() != 1 || batch.num_rows() == 0
        || !media_fact_capacity(batch.num_rows(), fields.len())
        || batch.get_array_memory_size() > MAX_BATCH_BYTES
        || inline_copy_budget > MAX_BATCH_BYTES || references.is_empty()
        || references.len() > batch.num_rows() {
        return Err(invalid("Managed Blob resolved input exceeds its original batch grant"));
    }
    let field = fields[0];
    let logical = batch.column(field).as_any().downcast_ref::<StructArray>()
        .ok_or_else(|| invalid("Managed Blob resolved input requires its frozen logical struct"))?;
    let data = logical.column(0).as_any().downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| invalid("Managed Blob resolved input lacks logical bytes"))?;
    let uri = logical.column(1).as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| invalid("Managed Blob resolved input lacks logical URI field"))?;
    let range = if logical.num_columns() == 4 {
        Some((logical.column(2).as_any().downcast_ref::<UInt64Array>()
            .ok_or_else(|| invalid("Managed Blob position is not UInt64"))?,
            logical.column(3).as_any().downcast_ref::<UInt64Array>()
            .ok_or_else(|| invalid("Managed Blob size is not UInt64"))?))
    } else { None };
    let reference_count = references.len();
    let mut references = references.into_iter().map(|source| (source.row, source))
        .collect::<BTreeMap<_, _>>();
    if references.len() != reference_count || references.keys().any(|row| *row >= batch.num_rows()) {
        return Err(invalid("Managed Blob resolved source row is outside its original batch"));
    }
    let mut sources = BlobWriteSources::default();
    let mut descriptors = BlobDescriptorArrayBuilder::for_field(schema.field(field))?;
    let mut witnesses = Vec::new();
    witnesses.try_reserve_exact(batch.num_rows())
        .map_err(|_| invalid("Managed Blob resolved media witness allocation"))?;
    let mut copied = 0usize;
    for row in 0..batch.num_rows() {
        if let Some(source) = references.remove(&row) {
            // The logical cell is an occupied, deliberately payload-free
            // placeholder selected by the original typed reference. It must
            // not conceal inline bytes or carry an external URI.
            if logical.is_null(row) || !data.is_null(row) || !uri.is_null(row)
                || range.is_some_and(|(position, size)| !position.is_null(row) || !size.is_null(row))
                || source.length == 0 || source.length > MAX_STAGE_BYTES {
                return Err(invalid("Managed Blob resolved source conflicts with its original logical cell"));
            }
            let end = source.offset.checked_add(source.length)
                .filter(|end| *end <= source.object.size())
                .ok_or_else(|| invalid("Managed Blob resolved source exceeds its exact object"))?;
            let witness = sha256_exact_blob_range(&source.object, source.offset..end, source_budget).await?;
            if witness != source.sha256 {
                return Err(invalid("Managed Blob resolved payload differs from its original digest"));
            }
            if let Some(relative) = source.external_path {
                // A writer-prepared SDK descriptor never opens its URI. No BlobFile
                // is registered for copying. The observer reselects the same range.
                let digest = source.object.blob_receipt().ok_or_else(|| invalid("Missing retained Blob receipt"))?;
                let uri = format!("{RETAINED_PREFIX}{}/{relative}", crate::write::write_identity::hex_digest(&digest));
                descriptors.push(BlobDescriptor::External { base_id: 0, uri,
                    offset: source.offset, size: source.length })?;
            } else {
                let path = source.object.location().clone();
                let scoped = Arc::new(scoped_lance_store(Arc::new(ExactReadOnlyStore::with_budget(
                    source.object, source_budget.clone()))));
                let blob = BlobFile::new_packed(scoped, path, source.offset, source.length);
                descriptors.push(sources.add_blob_file(blob)?)?;
            }
            witnesses.push(Some(MediaFact { size: source.length, digest: witness }));
        } else if logical.is_null(row) {
            descriptors.push_null()?;
            witnesses.push(None);
        } else {
            if data.is_null(row) || !uri.is_null(row)
                || range.is_some_and(|(position, size)| !position.is_null(row) || !size.is_null(row)) {
                return Err(invalid("Managed Blob inline input cannot reference an undeclared object"));
            }
            let value = data.value(row);
            copied = copied.checked_add(value.len()).filter(|n| *n <= inline_copy_budget)
                .ok_or_else(|| invalid("Managed Blob inline copy exceeds its original decoded grant"))?;
            descriptors.push(BlobDescriptor::Inline { data: bytes::Bytes::copy_from_slice(value) })?;
            witnesses.push(Some(MediaFact { size: value.len() as u64, digest: Sha256::digest(value).into() }));
        }
    }
    let (prepared_field, prepared_values) = descriptors.finish()?.into_parts();
    let mut prepared_fields = schema.fields().iter().cloned().collect::<Vec<_>>();
    prepared_fields[field] = Arc::new(prepared_field);
    let mut values = batch.columns().to_vec();
    values[field] = prepared_values;
    let prepared = RecordBatch::try_new(Arc::new(Schema::new_with_metadata(
        prepared_fields, schema.metadata().clone())), values)?;
    if prepared.get_array_memory_size() > MAX_BATCH_BYTES {
        return Err(invalid("Managed Blob prepared batch exceeds the original Arrow envelope"));
    }
    Ok((prepared, sources, witnesses))
}

async fn sha256_exact_blob_range(object: &ExactObject, range: std::ops::Range<u64>,
        budget: &MetadataReadBudget) -> Result<[u8; 32]> {
    budget.charge(range.end - range.start)?;
    let mut stream = object.stream_range(range, CHUNK).await?;
    let mut digest = Sha256::new();
    while let Some(bytes) = stream.try_next().await? { digest.update(bytes); }
    Ok(digest.finalize().into())
}

/// Exact accepted parent selected by the original V289 owner and reopened
/// through independently retained versioned bytes. Never read current/latest.
pub(crate) struct ManagedBlobParent {
    pub(crate) root: Path,
    pub(crate) manifest: Manifest,
    pub(crate) manifest_object: ExactObject,
    pub(crate) receipts: HashMap<(Option<u32>, Path), ExactObject>,
    rows_digest: Option<[u8; 32]>,
    extent: bool,
    segment_root: Option<(u32, [u8; 32])>,
    tree_root: Option<(u32, [u8; 32])>,
    field_id: i32,
}

pub(crate) struct ManagedBlobParentExpectation<'a> {
    pub(crate) membership: &'a str,
    pub(crate) version: u64,
    pub(crate) rows: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) physical_schema_sha256: [u8; 32],
    pub(crate) semantic_schema_sha256: [u8; 32],
    pub(crate) field_id: i32,
    pub(crate) rows_digest: [u8; 32],
    pub(crate) segment_root: Option<(u32, [u8; 32])>,
    pub(crate) tree_root: Option<(u32, [u8; 32])>,
    pub(crate) metadata_budget: u64,
}

/// The exact original typed accepted manifest, after the caller verifies
/// the current original accepted extent pack and selected sparse tail receipts.
pub(crate) struct ManagedBlobExtentParentExpectation<'a> {
    pub(crate) membership: &'a str,
    pub(crate) version: u64,
    pub(crate) rows: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) physical_schema_sha256: [u8; 32],
    pub(crate) semantic_schema_sha256: [u8; 32],
    pub(crate) field_id: i32,
    pub(crate) metadata_budget: u64,
}

impl ManagedBlobParent {
    pub(crate) async fn reopen(root: Path, manifest_object: ExactObject,
            receipts: HashMap<(Option<u32>, Path), ExactObject>,
            original: &ManagedBlobParentExpectation<'_>) -> Result<Self> {
        let bytes = receipts.values().try_fold(0u64, |sum, object| sum.checked_add(object.size()))
            .ok_or_else(|| invalid("Managed Blob parent member size overflow"))?;
        if original.version == 0 || original.rows == 0 || original.rows >= MAX_ROWS as u64
            || original.field_id < 0 || receipts.is_empty() || receipts.len() >= 256
            || original.tree_root.is_some_and(|(peaks, _)| original.segment_root.is_none()
                || peaks != super::segment_tree_seal::expected_peak_count(original.rows).unwrap_or(0))
            || bytes == 0 || bytes >= MAX_STAGE_BYTES
            || manifest_object.size() > original.metadata_budget
            || digest_object_window(&manifest_object, CHUNK).await? != original.manifest_sha256
            || receipts.iter().any(|((base, path), object)| base.is_some() || path != object.location()
                || !path.prefix_matches(&root)) {
            return Err(invalid("Managed Blob parent differs from its original bounded receipt set"));
        }
        let expectation = ManagedBlobExtentParentExpectation {
            membership: original.membership, version: original.version, rows: original.rows,
            manifest_sha256: original.manifest_sha256, physical_schema_sha256: original.physical_schema_sha256,
            semantic_schema_sha256: original.semantic_schema_sha256, field_id: original.field_id,
            metadata_budget: original.metadata_budget,
        };
        let manifest = Self::reopen_manifest(&manifest_object, &expectation).await?;
        Ok(Self { root, manifest, manifest_object, receipts, extent: false,
            rows_digest: Some(original.rows_digest), segment_root: original.segment_root,
            tree_root: original.tree_root, field_id: original.field_id })
    }

    /// Explicit typed parent; no fabricated legacy full membership or row seal.
    /// The admitted receipts are only the selected old partial semantic leaf.
    pub(crate) async fn reopen_extent(root: Path, manifest_object: ExactObject,
            receipts: HashMap<(Option<u32>, Path), ExactObject>,
            original: &ManagedBlobExtentParentExpectation<'_>) -> Result<Self> {
        let bytes = receipts.values().try_fold(0u64, |sum, object| sum.checked_add(object.size()))
            .ok_or_else(|| invalid("Typed Blob parent selected receipt size overflow"))?;
        if original.version == 0 || original.rows == 0 || original.rows >= 1u64 << 32
            || original.field_id < 0 || receipts.len() > 512 || bytes > MAX_STAGE_BYTES
            || original.metadata_budget < CHUNK as u64 || original.metadata_budget > 8 * 1024 * 1024
            || (original.rows % 256 == 0) != receipts.is_empty()
            || manifest_object.size() > original.metadata_budget
            || digest_object_window(&manifest_object, CHUNK).await? != original.manifest_sha256
            || receipts.iter().any(|((base, path), object)| base.is_some() || path != object.location()
                || !path.prefix_matches(&root)) {
            return Err(invalid("Typed Blob parent differs from its original bounded selected tail"));
        }
        let manifest = Self::reopen_manifest(&manifest_object, original).await?;
        Ok(Self { root, manifest, manifest_object, receipts, extent: true,
            rows_digest: None, segment_root: None, tree_root: None, field_id: original.field_id })
    }

    async fn reopen_manifest(manifest_object: &ExactObject,
            original: &ManagedBlobExtentParentExpectation<'_>) -> Result<Manifest> {
        let sdk = scoped_lance_store(Arc::new(ExactReadOnlyStore::new(
            manifest_object.clone(), original.metadata_budget)));
        let manifest = read_manifest(&sdk, manifest_object.location(), Some(manifest_object.size())).await?;
        let schema = Schema::from(&manifest.schema);
        if manifest.version != original.version || manifest.tag.as_deref() != Some(original.membership)
            || manifest.next_row_id != original.rows || !manifest.has_managed_blobs()
            || !manifest.uses_stable_row_ids() || !manifest.uses_non_reusable_field_ids()
            || !manifest.base_paths.is_empty() || manifest.index_section.is_some()
            || manifest.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_2
            || manifest.fragments.iter().any(|fragment| fragment.deletion_file.is_some()
                || !fragment.overlays.is_empty() || fragment.files.iter().any(|file| file.base_id.is_some()))
            || manifest.schema.fields.iter().filter(|field| field.is_blob_v2())
                .map(|field| field.id).collect::<Vec<_>>() != vec![original.field_id]
            || crate::read::physical_file::physical_shape_digest(&schema)? != original.physical_schema_sha256
            || !SemanticSchemaIdentityV3::from_digest(original.semantic_schema_sha256).matches(&schema) {
            return Err(invalid("Managed Blob parent differs from its original accepted manifest"));
        }
        require_managed_blob_table_policy(schema.metadata())?;
        Ok(manifest)
    }

    pub(crate) fn is_extent(&self) -> bool { self.extent }

    fn overlay(&self, stage: Arc<GeneratedStageStore>, metadata_budget: u64)
            -> Result<Arc<GeneratedStageOverlay>> {
        let mut owners = self.receipts.values().map(|object| (object.location().clone(), object.clone()))
            .collect::<HashMap<_, _>>();
        owners.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        let selected = owners.keys().cloned().collect::<HashSet<_>>();
        let original = selected.clone();
        let exact = Arc::new(ExactReadOnlyStore::with_inventory(owners, metadata_budget)?);
        Ok(Arc::new(GeneratedStageOverlay::new(exact, selected, original, self.root.clone(), stage)))
    }

    async fn dataset(&self, overlay: Arc<GeneratedStageOverlay>, session: Arc<Session>)
            -> Result<Arc<Dataset>> {
        let resolver = Arc::new(CatalogReadResolver::new(self.root.clone(), ManifestLocation {
            version: self.manifest.version, path: self.manifest_object.location().clone(),
            size: Some(self.manifest_object.size()), naming_scheme: ManifestNamingScheme::V2,
            e_tag: None, identity: self.manifest.tag.clone(), last_modified: None,
        }));
        let dataset = DatasetBuilder::load_by_uri(session, Some(self.manifest.clone()),
            Some(FileReaderOptions::default()), "pangrova-exact://selected/".to_owned(),
            Some(self.manifest.version), Arc::new(scoped_lance_store(overlay)),
            self.root.clone(), resolver, None, None).await?;
        if dataset.version_id() != self.manifest.version || dataset.manifest().tag != self.manifest.tag {
            return Err(invalid("Official Blob append differs from the original accepted parent"));
        }
        Ok(Arc::new(dataset))
    }
}

/// Actual official uncommitted InsertBuilder produces the physical data
/// files and managed Blob storage. The candidate writer retains original
/// intent and deterministic version/transaction identity, not SDK retries.
pub(crate) async fn prepare_managed_blob_create(
    parent: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128,
) -> Result<PreparedManagedBlob> {
    // The externally called producer remains strictly singleton, before
    // creation of any private stage object.
    if managed_schema_fields(&input.schema())?.len() != 1 {
        return Err(invalid("Managed Blob CREATE requires one qualified logical whole-object field"));
    }
    prepare_managed_blob_create_fields(parent, input, input_budget, stage_budget,
        metadata_budget, intent_id, transaction_id, timestamp_nanos).await
}

async fn prepare_managed_blob_create_fields(
    parent: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128,
) -> Result<PreparedManagedBlob> {
    prepare_managed_blob_fields(parent, input, input_budget, stage_budget, metadata_budget,
        intent_id, transaction_id, timestamp_nanos, None, None, false).await
}

pub(crate) async fn prepare_managed_blob_append(
    spill: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128, parent: &ManagedBlobParent,
) -> Result<PreparedManagedBlob> {
    if managed_schema_fields(&input.schema())?.len() != 1 {
        return Err(invalid("Managed Blob APPEND requires the original singleton field"));
    }
    prepare_managed_blob_fields(spill, input, input_budget, stage_budget, metadata_budget,
        intent_id, transaction_id, timestamp_nanos, Some(parent), None, false).await
}

/// The resolved cell and its cumulative bounded read grant are already
/// owned by the retained source. Neither URI nor credentials are resolved here.
pub(crate) struct RetainedBlobAppendInput {
    pub(crate) source: ResolvedManagedBlobSource,
    pub(crate) budget: MetadataReadBudget,
}

/// Official prepared Blob v2 part/assembly path for one original selected
/// retained cell. The original candidate owner still publishes the APPEND.
pub(crate) async fn prepare_managed_blob_append_resolved(
    spill: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128,
    parent: &ManagedBlobParent, media: RetainedBlobAppendInput,
) -> Result<PreparedManagedBlob> {
    if managed_schema_fields(&input.schema())?.len() != 1 || media.source.row != 0
        || media.source.length == 0 || media.source.length > 64 * 1024 * 1024 - 64 * 1024
    {
        return Err(invalid("Retained Blob APPEND requires one exact bounded source cell"));
    }
    prepare_managed_blob_fields(spill, input, input_budget, stage_budget, metadata_budget,
        intent_id, transaction_id, timestamp_nanos, Some(parent), Some(media), false).await
}

/// Direct typed CREATE shares the same original official SDK transaction and bounded spool.
pub(crate) async fn prepare_managed_blob_extent_create(
    spill: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128,
) -> Result<PreparedManagedBlob> {
    if managed_schema_fields(&input.schema())?.len() != 1 || metadata_budget < 1024 * 1024 {
        return Err(invalid("Blob extent CREATE requires original singleton and reserved pack budget"));
    }
    prepare_managed_blob_fields(spill, input, input_budget, stage_budget, metadata_budget,
        intent_id, transaction_id, timestamp_nanos, None, None, true).await
}

/// First conversion deliberately reuses the whole original bounded APPEND and
/// its independent V1/V2/V3 inherited payload verification. It does not enable
/// the larger incremental profile or make external retained media a new route.
pub(crate) async fn prepare_managed_blob_extent_migration(
    spill: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128, parent: &ManagedBlobParent,
) -> Result<PreparedManagedBlob> {
    if parent.is_extent() || managed_schema_fields(&input.schema())?.len() != 1
        || metadata_budget < 1024 * 1024 {
        return Err(invalid("Blob extent conversion requires original legacy singleton and reserved pack budget"));
    }
    prepare_managed_blob_fields(spill, input, input_budget, stage_budget, metadata_budget,
        intent_id, transaction_id, timestamp_nanos, Some(parent), None, true).await
}

/// Explicit original typed successor, sharing the actual SDK write and
/// candidate transaction path but consuming only a verified selected tail.
pub(crate) async fn prepare_managed_blob_extent_successor(
    spill: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128, parent: &ManagedBlobParent,
) -> Result<PreparedManagedBlob> {
    if !parent.is_extent() || managed_schema_fields(&input.schema())?.len() != 1
        || metadata_budget < 1024 * 1024 {
        return Err(invalid("Blob extent successor requires original typed singleton and reserved pack budget"));
    }
    prepare_managed_blob_fields(spill, input, input_budget, stage_budget, metadata_budget,
        intent_id, transaction_id, timestamp_nanos, Some(parent), None, true).await
}

/// Same original SDK part/copy path, after exact typed parent and detached MEDIA proof.
pub(crate) async fn prepare_managed_blob_extent_successor_resolved(
    spill: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128,
    parent: &ManagedBlobParent, media: RetainedBlobAppendInput,
) -> Result<PreparedManagedBlob> {
    if !parent.is_extent() || managed_schema_fields(&input.schema())?.len() != 1
        || metadata_budget < 1024 * 1024 || media.source.row != 0
        || media.source.length == 0 || media.source.length > 64 * 1024 * 1024 - 64 * 1024
        {
        return Err(invalid("Typed Blob retained APPEND requires one exact detached managed source"));
    }
    prepare_managed_blob_fields(spill,input,input_budget,stage_budget,metadata_budget,
        intent_id,transaction_id,timestamp_nanos,Some(parent),Some(media),true).await
}

async fn prepare_managed_blob_fields(
    parent: &FsPath, input: Box<dyn RecordBatchReader + Send>,
    input_budget: usize, stage_budget: u64, metadata_budget: u64,
    intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128, base: Option<&ManagedBlobParent>,
    media: Option<RetainedBlobAppendInput>, capture_extent: bool,
) -> Result<PreparedManagedBlob> {
    if transaction_id.is_nil() || timestamp_nanos == 0 || intent_id.len() != 64
        || !intent_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || input_budget == 0 || input_budget > MAX_STAGE_BYTES as usize
        || stage_budget == 0 || stage_budget > MAX_STAGE_BYTES
        || metadata_budget < CHUNK as u64 || metadata_budget > 8 * 1024 * 1024
    {
        return Err(invalid("Managed Blob CREATE requires bounded original write authority and intent"));
    }
    let typed_successor = base.is_some_and(|prior| prior.extent);
    if typed_successor && !capture_extent {
        return Err(invalid("Typed Blob successor requires the explicitly selected eager append profile"));
    }
    let schema = input.schema();
    let fields = managed_schema_fields(&schema)?;
    if !media_fact_capacity(1, fields.len()) {
        return Err(invalid("Managed Blob field count exceeds the shared fact capacity"));
    }
    // Retain the exact logical selection, never infer semantic roles from
    // ordinary Arrow shape or use SDK-generated field IDs before writing.
    let blob_names: Vec<_> = fields.iter().map(|&index| schema.fields()[index].name().clone()).collect();
    let facts = Arc::new(Mutex::new(InputFacts {
        media: BTreeMap::new(), rows: 0, bytes: 0, complete: false,
    }));
    let stage = GeneratedStageStore::new_blob(parent, stage_budget).map_err(invalid)?;
    let registry = Arc::new(ObjectStoreRegistry::empty());
    registry.insert("pangrova-blob-stage", Arc::new(ManagedBlobStageProvider(stage.clone())));
    let session = Arc::new(Session::new(0, metadata_budget as usize, registry)
        .with_unregistered_external_blob_policy(UnregisteredExternalBlobPolicy::Deny));
    let overlay = base.map(|prior| prior.overlay(stage.clone(), metadata_budget)).transpose()?;
    let logical_root = base.map(|prior| &prior.root).unwrap_or_else(|| stage.root());
    let params = WriteParams {
        mode: if base.is_some() { WriteMode::Append } else { WriteMode::Create },
        session: Some(session.clone()),
        commit_handler: Some(Arc::new(RenameCommitHandler)),
        data_storage_version: Some(LanceFileVersion::V2_2),
        enable_stable_row_ids: true,
        allow_external_blob_outside_bases: false,
        max_rows_per_file: MAX_ROWS,
        max_rows_per_group: 64,
        // The Worker reserves this aggregate cache separately from Arrow,
        // retained-read IO and candidate metadata until original retirement.
        file_writer_options: Some(FileWriterOptions {
            data_cache_bytes: Some(4 * 1024 * 1024),
            max_page_bytes: Some(1024 * 1024),
            keep_original_array: Some(false),
        }),
        ..Default::default()
    };
    let external = media.as_ref().map(|input| input.source.external_requirement()).transpose()?.flatten();
    let external_object=if typed_successor&&external.is_some(){
        media.as_ref().map(|input|input.source.object.clone())
    }else{None};
    let (sdk_read_version, operation, scratch) = if let Some(media) = media {
        // A single elected logical row carries a payload-free Blob cell.
        // All physical part/media bytes stay in the original bounded stage.
        let prior = base.ok_or_else(|| invalid("Resolved Blob requires its accepted APPEND parent"))?;
        let owner = overlay.clone().ok_or_else(|| invalid("Resolved Blob requires its original stage overlay"))?;
        let dataset = prior.dataset(owner, session).await?;
        let mut input = input;
        let batch = input.next().transpose()?.ok_or_else(|| invalid("Retained Blob input has no row"))?;
        if batch.num_rows() != 1 || batch.schema() != schema || input.next().transpose()?.is_some()
            || batch.get_array_memory_size() > input_budget {
            return Err(invalid("Retained Blob input differs from its original single-row allocation"));
        }
        let input_bytes = batch.get_array_memory_size();
        let source_bytes = media.source.length;
        if media.budget.remaining() != source_bytes.checked_mul(if external.is_some() { 1 } else { 2 })
            .ok_or_else(|| invalid("Retained Blob read grant exceeds representable range"))? {
            return Err(invalid("Retained Blob read grant differs from original hash and copy"));
        }
        let (prepared, sources, row_facts) = prepare_resolved_blob_batch(batch, vec![media.source],
            &media.budget, 0).await?;
        let target = DataFileTarget::new(None, Arc::new(prior.manifest.schema.clone()), ConcreteFileVersion::V2_2)?;
        let part = dataset.write_data_file_part_with_blob_sources(&target, None,
            futures::stream::iter([Ok((prepared, sources))]), FileWriterOptions {
                data_cache_bytes: Some(4 * 1024 * 1024),
                max_page_bytes: Some(1024 * 1024),
                keep_original_array: Some(false),
            }).await?;
        if part.num_rows() != 1 || media.budget.remaining() != 0 {
            return Err(invalid("Official Blob part differs from its exact retained row and read grant"));
        }
        let scratch = stage.closed_blob_part(part.size_bytes())?;
        let file = dataset.concat_data_file_parts(&target, &[part]).await?;
        let mut fragment = Fragment::new(0).with_physical_rows(1);
        fragment.files.push(file);
        let mut closed = facts.lock().map_err(|_| invalid("Managed Blob input facts unavailable"))?;
        closed.media.insert(fields[0], row_facts);
        closed.rows = 1;
        closed.bytes = input_bytes;
        closed.complete = true;
        (prior.manifest.version, Operation::Append { fragments: vec![fragment] }, Some(scratch))
    } else {
        let checked = CheckedInput { input, schema: schema.clone(), blobs: fields.clone(),
            facts: facts.clone(), input_budget };
        let stream = RecordBatchIterator::new(checked, schema);
        let sdk = if let (Some(prior), Some(owner)) = (base, overlay.clone()) {
            let dataset = prior.dataset(owner, session).await?;
            InsertBuilder::new(dataset).with_params(&params).execute_uncommitted_stream(stream).await?
        } else {
            InsertBuilder::new(STAGE_URI).with_params(&params).execute_uncommitted_stream(stream).await?
        };
        (sdk.read_version, sdk.operation, None)
    };
    let (rows, expected) = {
        let mut facts = facts.lock().map_err(|_| invalid("Managed Blob input facts unavailable"))?;
        if !facts.complete || facts.rows == 0 || facts.media.len() != fields.len()
            || facts.media.values().any(|media| media.len() != facts.rows) {
            return Err(invalid("Managed Blob input is incomplete or empty"));
        }
        (facts.rows, std::mem::take(&mut facts.media))
    };
    let read_version = base.map(|prior| prior.manifest.version).unwrap_or(0);
    let preceding_rows = base.map(|prior| prior.manifest.next_row_id).unwrap_or(0);
    let total_limit = if typed_successor { 1u64 << 32 } else { MAX_ROWS as u64 };
    let total_rows = preceding_rows.checked_add(rows as u64).filter(|rows| *rows <= total_limit)
        .ok_or_else(|| invalid("Managed Blob candidate exceeds original total row grant"))?;
    if sdk_read_version != read_version {
        return Err(invalid("Managed Blob SDK returned a different original source version"));
    }
    let (fragments, schema) = match (&operation, base) {
        (Operation::Overwrite { fragments, schema, .. }, None) => (fragments, schema),
        (Operation::Append { fragments }, Some(prior)) => (fragments, &prior.manifest.schema),
        _ => return Err(invalid("Managed Blob SDK operation differs from the original write")),
    };
    let staged_files = fragments.iter().flat_map(|fragment| fragment.files.iter())
        .map(|file| file.path.clone()).collect::<HashSet<_>>();
    let expected_rows = fragments.iter().try_fold(0usize, |sum, fragment|
        fragment.physical_rows.and_then(|rows| sum.checked_add(rows)))
        .ok_or_else(|| invalid("Managed Blob SDK fragments lack exact row counts"))?;
    let blob_field_ids: Vec<i32> = schema.fields.iter().filter(|field| field.is_blob_v2())
        .map(|field| field.id).collect();
    let sdk_names: Vec<&str> = schema.fields.iter().filter(|field| field.is_blob_v2())
        .map(|field| field.name.as_str()).collect();
    if sdk_names != blob_names.iter().map(String::as_str).collect::<Vec<_>>()
        || blob_field_ids.iter().any(|id| *id < 0)
        || blob_field_ids.iter().copied().collect::<HashSet<_>>().len() != fields.len() {
        return Err(invalid("Official managed Blob fields differ from their declared logical selection"));
    }
    let mut pending = expected;
    let expected = fields.iter().zip(&blob_field_ids).map(|(index, id)| {
        pending.remove(index).map(|facts| (*id, facts))
            .ok_or_else(|| invalid("Missing original managed Blob field facts"))
    }).collect::<Result<FieldMedia<i32>>>()?;
    // Only the official operation has the actual descriptor schema. Do not
    // fingerprint the incoming client logical bytes/URI Arrow struct.
    let operation_schema: &lance_core::datatypes::Schema = schema;
    let operation_schema = Schema::from(operation_schema);
    let physical_schema_sha256 = crate::read::physical_file::physical_shape_digest(&operation_schema)?;
    let semantic = SemanticSchemaIdentityV3::from_arrow(&operation_schema);
    if expected_rows != rows || staged_files.is_empty() {
        return Err(invalid("Managed Blob SDK transaction differs from original media schema or rows"));
    }
    let base_manifest = base.map(|prior| &prior.manifest);
    validate_operation(base_manifest, &operation)?;
    let uuid = transaction_id.hyphenated().to_string();
    let transaction_file = format!("{read_version}-{uuid}.txn");
    let transaction = TransactionBuilder::new(read_version, operation)
        .uuid(uuid).tag(Some(intent_id.to_owned())).build();
    let config = ManifestBuildConfig::new()
        .with_timestamp_nanos(timestamp_nanos).with_use_stable_row_ids(true)
        .with_activate_non_reusable_field_ids(true)
        .with_storage_format(DataStorageFormat::new(ConcreteFileVersion::V2_2))
        .with_disable_transaction_file(false);
    let (mut manifest, indices) = transaction.build_manifest(base_manifest, vec![], &transaction_file, &config)?;
    if !indices.is_empty() || manifest.version != read_version + 1 || !manifest.has_managed_blobs()
        || !manifest.uses_stable_row_ids() || !manifest.uses_non_reusable_field_ids()
        || manifest.next_row_id != total_rows || !manifest.base_paths.is_empty()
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
    let manifest_path = logical_root.clone().join("_pangrova").join("prepared").join(format!("{intent_id}.manifest"));
    let metadata = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(manifest_path.clone(), manifest_budget));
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
    // Reopen actual data/Blob output members through exact private stage
    // observations, then independently derive SDK-selected closure from
    // the candidate manifest and every bounded physical Blob descriptor.
    let mut receipts = base.map(|prior| prior.receipts.clone()).unwrap_or_default();
    if let Some(object)=external_object{
        let key=(None,object.location().clone());
        if let Some(prior)=receipts.get(&key){
            if prior.blob_receipt()!=object.blob_receipt()||prior.size()!=object.size(){
                return Err(invalid("Typed external reference differs from its original exact member"))
            }
        }else{receipts.insert(key,object);}
    }
    let mut objects = BTreeMap::new();
    let mut members = Vec::new();
    let mut closed = stage.seal()?;
    if let Some(part) = scratch {
        // The SDK part remains inside the original byte-charged local stage
        // until original retirement. It is not a manifest-referenced DATA object.
        if closed.remove(&part).is_none() {
            return Err(invalid("Resolved Blob original SDK part is absent after assembly"));
        }
    }
    for (path, size) in &closed {
        let stat = observe(stage.as_ref(), path, None).await?;
        if stat.size != *size { return Err(invalid("Managed Blob closed member differs from SDK write ledger")); }
        let exact = ExactObject::new(stage.clone(), stat, (metadata_budget as usize).max(4 * 1024 * 1024))?;
        let relative = stage.relative(path)?;
        if let Some(file) = relative.strip_prefix("data/") {
            if !staged_files.contains(file) {
                return Err(invalid("Managed Blob stage contains an unselected SDK DATA object"));
            }
        }
        let digest = digest_object(&exact).await?;
        members.push(ManagedBlobMember { relative_path: relative.clone(), bytes: *size, sha256: digest });
        let selected = if let Some(owner) = overlay.as_ref() {
            let relative_path = Path::parse(&relative)?;
            let target = Path::from_iter(logical_root.parts().chain(relative_path.parts()));
            let observation = observe(owner.as_ref(), &target, None).await?;
            ExactObject::new(owner.clone(), observation, (metadata_budget as usize).max(4 * 1024 * 1024))?
        } else { exact.clone() };
        if receipts.insert((None, selected.location().clone()), selected).is_some() {
            return Err(invalid("Managed Blob APPEND cannot replace an original accepted member"));
        }
        objects.insert(relative, exact);
    }
    // The external transaction is a separate exact object, not a replacement
    // for the SDK's embedded transaction. Reopen it through the same
    // immutable-object observer used by an independently retained candidate.
    let transaction_sha256 = Sha256::digest(&transaction_bytes).into();
    let transaction_relative_path = format!("_transactions/{transaction_file}");
    let transaction_path = logical_root.clone().join("_transactions").join(transaction_file.as_str());
    let transaction_store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
        transaction_path.clone(), transaction_bytes.len() as u64));
    transaction_store.put(&transaction_path, transaction_bytes.clone().into()).await?;
    let transaction_stat = observe(transaction_store.as_ref(), &transaction_path, None).await?;
    let transaction_object = ExactObject::new(transaction_store, transaction_stat, metadata_budget as usize)?;
    let semantic_schema_sha256 = semantic.digest();
    let original = ManagedBlobCandidateExpectation {
        external, intent: intent_id, transaction_id, timestamp_nanos, rows: total_rows,
        manifest_sha256, transaction_sha256, physical_schema_sha256, semantic_schema_sha256,
        blob_field_ids: blob_field_ids.clone(), metadata_budget,
    };
    let actual = observe_managed_blob_candidate_profile(logical_root, manifest_object,
        transaction_object, receipts, &original, base, capture_extent).await?;
    if actual.first_row != preceding_rows || expected.iter().any(|(field, facts)| actual.media.get(field)
            .is_none_or(|observed| observed.as_slice() != facts.as_slice())) {
        return Err(invalid("Managed Blob actual payload or null/empty semantics differ from original input"));
    }
    // V3 independently combines the observed whole original prefix
    // (including its partial tail) with the original input suffix. It
    // corroborates V1/V2 and never skips the original inherited I/O.
    if !typed_successor {
        use super::segment_tree_seal::SegmentTreeSeal;
        for (&field, input_facts) in &expected {
            let mut tree = if preceding_rows == 0 {
                SegmentTreeSeal::new(field, total_rows)
            } else {
                let (prior_field, prior_proof, prior_tail) = actual.inherited_tree.as_ref()
                    .ok_or_else(|| invalid("Missing original Blob inherited tree proof"))?;
                if *prior_field != field {
                    return Err(invalid("Original Blob inherited tree field differs"));
                }
                #[cfg(test)]
                {
                    let bytes = prior_proof.encode()
                        .ok_or_else(|| invalid("Invalid original Blob inherited tree codec"))?;
                    if super::segment_tree_seal::TreeProof::decode(&bytes, prior_proof.digest()).as_ref()
                        != Some(prior_proof) {
                        return Err(invalid("Qualification-only inherited tree codec differs"));
                    }
                }
                let mut resumed = SegmentTreeSeal::resume(prior_proof, prior_proof.digest(), total_rows)
                    .ok_or_else(|| invalid("Invalid original Blob inherited tree extent"))?;
                if resumed.next_row().checked_add(prior_tail.len() as u64) != Some(preceding_rows) {
                    return Err(invalid("Original Blob tree partial-tail extent differs"));
                }
                for fact in prior_tail {
                    resumed.push(fact.as_ref().map(|fact| (fact.size, &fact.digest)))
                        .ok_or_else(|| invalid("Invalid original Blob tree partial tail"))?;
                }
                Some(resumed)
            }.ok_or_else(|| invalid("Invalid original Blob producer tree extent"))?;
            for fact in input_facts {
                tree.push(fact.as_ref().map(|fact| (fact.size, &fact.digest)))
                    .ok_or_else(|| invalid("Invalid original Blob input tree fact"))?;
            }
            let proof = tree.finish().ok_or_else(|| invalid("Incomplete original Blob producer tree"))?;
            if actual.tree_proofs.get(&field) != Some(&proof) {
                return Err(invalid("Original Blob producer tree differs from actual retained rows"));
            }
        }
    }
    let segment_manifest = if typed_successor { None } else if let [field] = blob_field_ids.as_slice() {
        let bytes = actual.segment_manifests.get(field).cloned()
            .ok_or_else(|| invalid("Missing actual original segment manifest"))?;
        let sha256: [u8; 32] = Sha256::digest(&bytes).into();
        let relative_path = format!("_pangrova/blob-segments/{intent_id}/{}.bin",
            crate::write::write_identity::hex_digest(&sha256));
        if (manifest_bytes.len() as u64).checked_add(transaction_bytes.len() as u64)
                .and_then(|sum| sum.checked_add(bytes.len() as u64))
                .is_none_or(|sum| sum > metadata_budget) {
            return Err(invalid("Managed Blob segment manifest exceeds the original metadata grant"));
        }
        Some(PreparedBlobSegmentManifest { bytes, relative_path, sha256 })
    } else { None };
    let reopened = actual.manifest;
    if reopened.schema.fields != manifest.schema.fields || reopened.schema.metadata != manifest.schema.metadata
        || reopened.fragments != manifest.fragments || reopened.version != manifest.version
        || reopened.tag != manifest.tag || reopened.transaction_file != manifest.transaction_file {
        return Err(invalid("Official managed Blob metadata reopen differs from prepared candidate"));
    }
    Ok(PreparedManagedBlob {
        manifest: reopened, manifest_bytes, manifest_sha256, physical_schema_sha256, semantic_schema_sha256,
        blob_field_ids, segment_roots: actual.segment_roots,
        tree_proofs: actual.tree_proofs, extent_rows: actual.extent_rows,
        extent_successor: actual.extent_successor, segment_manifest,
        transaction_relative_path, transaction_bytes,
        transaction_sha256, members, objects, stage,
    })
}

/// The immutable facts of one original sealed V269 CREATE. These are not
/// accepted catalog membership or an authority to write any provider object.
pub(crate) struct ManagedBlobCandidateExpectation<'a> {
    pub(crate) external: Option<BlobRequirement>,
    pub(crate) intent: &'a str,
    pub(crate) transaction_id: Uuid,
    pub(crate) timestamp_nanos: u128,
    pub(crate) rows: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) transaction_sha256: [u8; 32],
    pub(crate) physical_schema_sha256: [u8; 32],
    pub(crate) semantic_schema_sha256: [u8; 32],
    pub(crate) blob_field_ids: Vec<i32>,
    pub(crate) metadata_budget: u64,
}

/// Original V1 framing. Two independent hashers are initialized with the
/// actual candidate and inherited row counts; neither digest can be
/// reconstructed by appending to the other.
fn start_rows_sha256(rows: u64) -> Sha256 {
    let mut hash = Sha256::new();
    hash.update(b"pangrova.lance.managed-blob.rows.v1\0");
    hash.update(rows.to_be_bytes());
    hash
}

fn update_rows_sha256(hash: &mut Sha256, fact: &Option<MediaFact>) {
    match fact {
        None => hash.update([0_u8]),
        Some(fact) => {
            hash.update([1_u8]);
            hash.update(fact.size.to_be_bytes());
            hash.update(fact.digest);
        }
    }
}

/// Actual stable-order Blob bytes; old complete rows are represented only
/// through their separately authenticated accepted extent, never a fake hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExtentSuccessorFacts {
    pub(crate) old_tail: Vec<Option<(u64, [u8; 32])>>,
    pub(crate) suffix: Vec<Option<(u64, [u8; 32])>>,
}

pub(crate) struct ObservedManagedBlobCandidate {
    pub(crate) manifest: Manifest,
    /// Original unmodified V1 seal of the complete verified stable-ID domain.
    seals: BTreeMap<i32, [u8; 32]>,
    /// V2 root computed from the same actual independent payload observations.
    segment_roots: BTreeMap<i32, (u32, [u8; 32])>,
    segment_manifests: BTreeMap<i32, Vec<u8>>,
    tree_proofs: BTreeMap<i32, super::segment_tree_seal::TreeProof>,
    extent_rows: Option<FieldMedia<i32>>,
    extent_successor: Option<ExtentSuccessorFacts>,
    // Independently observed original parent proof and bounded partial
    // tail, which the original input-side accumulator must independently feed.
    inherited_tree: Option<(i32, super::segment_tree_seal::TreeProof, MediaRows)>,
    /// Stable ID of the first newly appended fact (zero for CREATE).
    first_row: u64,
    /// Only the newly admitted suffix, including explicit NULL witnesses.
    /// Inherited rows still receive the existing independent payload read.
    media: FieldMedia<i32>,
}

impl ObservedManagedBlobCandidate {
    pub(crate) fn extent_successor(&self) -> Result<&ExtentSuccessorFacts> {
        self.extent_successor.as_ref().ok_or_else(|| invalid("Missing actual observed extent successor facts"))
    }

    pub(crate) fn extent_rows(&self, field: i32) -> Result<Vec<Option<(u64, [u8;32])>>> {
        self.extent_rows.as_ref().and_then(|rows| rows.get(&field))
            .map(|rows| rows.iter().map(|fact| fact.as_ref().map(|v| (v.size, v.digest))).collect())
            .ok_or_else(|| invalid("Original independently observed extent row facts are absent"))
    }

    /// Independently prove the actual appended stable row matches its original selected range.
    pub(crate) fn require_retained_append(&self, field_id: i32, row: u64,
            size: u64, digest: [u8; 32]) -> Result<()> {
        let suffix = row.checked_sub(self.first_row).and_then(|offset| usize::try_from(offset).ok());
        if self.manifest.next_row_id != row.checked_add(1).ok_or_else(|| invalid("Blob row overflow"))?
            || self.media.get(&field_id).and_then(|rows| suffix.and_then(|offset| rows.get(offset)))
                != Some(&Some(MediaFact { size, digest })) {
            return Err(invalid("Observed appended media differs from its original retained range"));
        }
        Ok(())
    }

    /// Return seals in the official manifest schema order, not numeric ID
    /// order and never a field-index surrogate.
    pub(crate) fn field_rows(&self) -> Result<Vec<(i32, [u8; 32])>> {
        self.manifest.schema.fields.iter().filter(|field| field.is_blob_v2()).map(|field| {
            let digest = self.seals.get(&field.id)
                .ok_or_else(|| invalid("Missing observed managed Blob field"))?;
            Ok((field.id, *digest))
        }).collect()
    }

    pub(crate) fn segment_root(&self, field: i32) -> Result<(u32, [u8; 32])> {
        self.segment_roots.get(&field).copied()
            .ok_or_else(|| invalid("Missing observed managed Blob segment root"))
    }

    pub(crate) fn tree_root(&self, field: i32) -> Result<(u32, [u8; 32])> {
        self.tree_proofs.get(&field).map(|proof| (proof.peak_count(), proof.digest()))
            .ok_or_else(|| invalid("Missing original managed Blob tree root"))
    }

    pub(crate) fn require_segment_manifest(&self, field: i32, bytes: &[u8]) -> Result<()> {
        if self.segment_manifests.get(&field).is_none_or(|expected| expected.as_slice() != bytes) {
            return Err(invalid("Retained managed Blob segment manifest differs from actual stable rows"));
        }
        if !super::segment_manifest::verify(bytes, field, self.manifest.next_row_id, self.segment_root(field)?) {
            return Err(invalid("Invalid retained managed Blob segment manifest"));
        }
        Ok(())
    }

    #[cfg(test)]
    fn rows_sha256(rows: &[Option<MediaFact>]) -> [u8; 32] {
        let mut hash = start_rows_sha256(rows.len() as u64);
        for fact in rows {
            update_rows_sha256(&mut hash, fact);
        }
        hash.finalize().into()
    }
}

pub(crate) fn require_parent_segment_manifest(bytes: &[u8], field: i32, rows: u64,
        root: (u32, [u8; 32])) -> Result<()> {
    if !super::segment_manifest::verify(bytes, field, rows, root) {
        return Err(invalid("Original Blob parent segment manifest differs from its retained root"));
    }
    Ok(())
}

/// Independent official SDK read of a complete exact candidate. This owner
/// neither uses the original live SDK stage nor rebuilds its transaction.
/// The caller supplies already admitted immutable provider object receipts.
#[cfg(test)]
pub(crate) async fn observe_managed_blob_candidate_with_parent(
    root: &Path, manifest_object: ExactObject, transaction_object: ExactObject,
    receipts: HashMap<(Option<u32>, Path), ExactObject>, original: &ManagedBlobCandidateExpectation<'_>,
    parent: Option<&ManagedBlobParent>,
) -> Result<ObservedManagedBlobCandidate> {
    observe_managed_blob_candidate_profile(root, manifest_object, transaction_object, receipts, original,
        parent, false).await
}

/// The same actual independent SDK observer, optionally retaining bounded full
/// row facts only for the first extent conversion.
pub(crate) async fn observe_managed_blob_candidate_profile(
    root: &Path, manifest_object: ExactObject, transaction_object: ExactObject,
    receipts: HashMap<(Option<u32>, Path), ExactObject>, original: &ManagedBlobCandidateExpectation<'_>,
    parent: Option<&ManagedBlobParent>, capture_extent: bool,
) -> Result<ObservedManagedBlobCandidate> {
    if capture_extent && (original.blob_field_ids.len() != 1 || (parent.is_none() && original.external.is_some())) {
        return Err(invalid("Blob extent observation requires its original singleton and no parentless external media"));
    }
    let typed_successor = parent.is_some_and(|prior| prior.extent);
    if typed_successor && !capture_extent {
        return Err(invalid("Typed Blob observer requires original eager extent successor"));
    }
    let metadata_budget = original.metadata_budget;
    let read_version = parent.map(|prior| prior.manifest.version).unwrap_or(0);
    let preceding_rows = parent.map(|prior| prior.manifest.next_row_id).unwrap_or(0);
    let total_bytes = receipts.values().try_fold(0u64, |sum, object| sum.checked_add(object.size()))
        .ok_or_else(|| invalid("Managed Blob candidate member size overflow"))?;
    let delta = original.rows.saturating_sub(preceding_rows);
    let total_limit = if typed_successor { 1u64 << 32 } else { MAX_ROWS as u64 };
    let bytes_limit = if typed_successor { 2 * MAX_STAGE_BYTES } else { MAX_STAGE_BYTES };
    let receipt_limit = if typed_successor { 768 } else { 256 };
    let fact_rows = if typed_successor { delta } else { original.rows };
    if original.rows <= preceding_rows || total_bytes > bytes_limit || original.rows == 0
        || original.rows > total_limit || fact_rows > MAX_ROWS as u64
        || !media_fact_capacity(fact_rows as usize, original.blob_field_ids.len())
        || original.blob_field_ids.iter().any(|id| *id < 0)
        || original.blob_field_ids.iter().copied().collect::<HashSet<_>>().len() != original.blob_field_ids.len()
        || original.transaction_id.is_nil()
        || original.timestamp_nanos == 0 || metadata_budget < CHUNK as u64
        || metadata_budget > 8 * 1024 * 1024 || receipts.is_empty() || receipts.len() > receipt_limit
        || manifest_object.size().checked_add(transaction_object.size())
            .is_none_or(|size| size > metadata_budget)
    {
        return Err(invalid("Managed Blob candidate exceeds its original observation grant"));
    }
    if let Some(reference) = &original.external {
        let prior = parent.ok_or_else(|| invalid("External Blob requires its retained parent"))?;
        let selected=if typed_successor{receipts.get(&(None,reference.object_path.clone()))}
            else{prior.receipts.get(&(None,reference.object_path.clone()))};
        if original.rows != preceding_rows + 1 || original.blob_field_ids.as_slice() != [prior.field_id] {
            return Err(invalid("External Blob differs from its retained parent and single-row grant"));
        }
        if selected.is_none_or(|object|!matches!(reference.placement,BlobPlacement::External(digest)
            if object.blob_receipt()==Some(digest))) {
            return Err(invalid("External Blob requires its original retained S3 receipt"));
        }
    }
    let expected_path = root.clone().join("_pangrova").join("prepared").join(format!("{}.manifest", original.intent));
    let transaction_file = format!("{read_version}-{}.txn", original.transaction_id.hyphenated());
    if manifest_object.location() != &expected_path
        || transaction_object.location() != &root.clone().join("_transactions").join(transaction_file.as_str())
        || digest_object(&manifest_object).await? != original.manifest_sha256
        || transaction_object.size() == 0 {
        return Err(invalid("Managed Blob candidate metadata differs from its exact original objects"));
    }
    let mut transaction_bytes = Vec::new();
    transaction_bytes.try_reserve_exact(transaction_object.size() as usize)
        .map_err(|_| invalid("Managed Blob transaction observation allocation"))?;
    let mut transaction_chunks = transaction_object.stream_range(0..transaction_object.size(), CHUNK).await?;
    while let Some(bytes) = transaction_chunks.try_next().await? {
        if transaction_bytes.len().checked_add(bytes.len()).is_none_or(|size| size as u64 > transaction_object.size()) {
            return Err(invalid("Managed Blob observed transaction length differs"));
        }
        transaction_bytes.extend_from_slice(&bytes);
    }
    if transaction_bytes.len() as u64 != transaction_object.size()
        || <[u8; 32]>::from(Sha256::digest(&transaction_bytes)) != original.transaction_sha256 {
        return Err(invalid("Managed Blob observed transaction digest differs"));
    }
    let sidecar = pb::Transaction::decode(transaction_bytes.as_slice())
        .map_err(|error| invalid(error.to_string()))?;
    // Lance 15's canonical Overwrite transaction retains exact field
    // metadata, but its table-level schema_metadata is not serialized.
    // Require that actual wire contract rather than expecting the decoded
    // transaction to contain the manifest's full table schema. The original
    // V3 semantic identity below covers the manifest's complete metadata.
    match (sidecar.operation.as_ref(), parent) {
        (Some(pb::transaction::Operation::Overwrite(encoded_create)), None)
                if encoded_create.schema_metadata.is_empty() => (),
        (Some(pb::transaction::Operation::Append(_)), Some(_)) => (),
        _ => return Err(invalid("Managed Blob differs from the original official transaction contract")),
    }
    let transaction = Transaction::try_from(sidecar.clone())?;
    let sdk = scoped_lance_store(Arc::new(ExactReadOnlyStore::new(manifest_object.clone(), metadata_budget)));
    let actual = read_manifest(&sdk, manifest_object.location(), Some(manifest_object.size())).await?;
    let position = actual.transaction_section.filter(|position| (*position as u64) < manifest_object.size())
        .ok_or_else(|| invalid("Managed Blob candidate lacks its original embedded SDK transaction"))?;
    let reader = sdk.open_with_size(manifest_object.location(), manifest_object.size() as usize).await?;
    let embedded: pb::Transaction = lance_io::utils::read_message(reader.as_ref(), position).await?;
    let (fragments, schema_matches, original_fragments) = match (&transaction.operation, parent) {
        (Operation::Overwrite { fragments, schema, .. }, None) =>
            (fragments, actual.schema.fields == schema.fields && schema.metadata.is_empty(), 0),
        (Operation::Append { fragments }, Some(prior)) => {
            let size = prior.manifest.fragments.len();
            if actual.fragments.len() < size
                || !actual.fragments.iter().take(size).eq(prior.manifest.fragments.iter())
                || original.blob_field_ids != vec![prior.field_id] {
                return Err(invalid("Managed Blob APPEND did not preserve original accepted fragments"));
            }
            (fragments, actual.schema.fields == prior.manifest.schema.fields
                && actual.schema.metadata == prior.manifest.schema.metadata, size)
        },
        _ => return Err(invalid("Managed Blob candidate differs from the original SDK operation")),
    };
    let first_new_id = parent.map(|prior| prior.manifest.fragments.iter().map(|fragment| fragment.id)
        .max().and_then(|id| id.checked_add(1))).unwrap_or(Some(0))
        .ok_or_else(|| invalid("Managed Blob APPEND fragment id overflow"))?;
    if embedded != sidecar || transaction.read_version != read_version
        || transaction.uuid != original.transaction_id.hyphenated().to_string()
        || transaction.tag.as_deref() != Some(original.intent)
        || actual.version != read_version.checked_add(1).ok_or_else(|| invalid("Blob version overflow"))?
        || actual.timestamp_nanos != original.timestamp_nanos
        || actual.tag.as_deref() != Some(original.intent)
        || actual.transaction_file.as_deref() != Some(transaction_file.as_str())
        || !actual.has_managed_blobs() || !actual.uses_stable_row_ids()
        || !actual.uses_non_reusable_field_ids() || actual.next_row_id != original.rows
        || !actual.base_paths.is_empty() || actual.index_section.is_some()
        || actual.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_2
        || !schema_matches || actual.fragments.len() != original_fragments + fragments.len()
        || !actual.fragments.iter().skip(original_fragments).zip(fragments).enumerate()
            .all(|(index, (part, staged))| {
                first_new_id.checked_add(index as u64) == Some(part.id)
                    && part.files == staged.files && part.physical_rows == staged.physical_rows
                    && part.row_id_meta.is_some() && part.created_at_version_meta.is_some()
                    && part.last_updated_at_version_meta.is_some() && part.deletion_file.is_none()
            }) {
        return Err(invalid("Managed Blob observed manifest and transaction differ from original write"));
    }
    let actual_schema = Schema::from(&actual.schema);
    // Full manifest table metadata, including the managed-Blob policy, is
    // required from the original authoritative V3 schema, not from the
    // SDK's narrower transaction representation. Keep both exact checks.
    require_managed_blob_table_policy(actual_schema.metadata())?;
    if crate::read::physical_file::physical_shape_digest(&actual_schema)? != original.physical_schema_sha256
        || !SemanticSchemaIdentityV3::from_digest(original.semantic_schema_sha256).matches(&actual_schema)
        || actual.schema.fields.iter().filter(|field| field.is_blob_v2())
            .map(|field| field.id).collect::<Vec<_>>() != original.blob_field_ids {
        return Err(invalid("Managed Blob observed schema differs from original physical/semantic identity"));
    }
    if typed_successor {
        return observe_extent_successor_rows(root, manifest_object, receipts, original,
            parent.expect("typed successor parent"), actual, original_fragments).await;
    }
    let first = actual.fragments.first().ok_or_else(|| invalid("Missing managed Blob fragment"))?;
    let rows = first.physical_rows.ok_or_else(|| invalid("Missing managed Blob first fragment row bound"))?;
    let (observed, needs) = SnapshotReadSession::observe_blob_manifest(
        SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: original.intent.to_owned(),
                schema_sha256: original.physical_schema_sha256 },
            version: actual.version, manifest_sha256: original.manifest_sha256, manifest: manifest_object.clone(),
            dataset_root: root.clone(), bases: HashMap::new(), objects: HashMap::new(),
        }, first.id, rows as u64, original.blob_field_ids[0], metadata_budget,
    ).await?;
    if observed.digest() != original.semantic_schema_sha256 || needs.iter().any(|need| {
        receipts.get(&(None, need.path.clone())).is_none_or(|object|
            need.expected_bytes.is_some_and(|bytes| bytes != object.size()))
    }) {
        return Err(invalid("Managed Blob observed descriptor dependencies differ from retained receipts"));
    }
    let closure = receipts.keys().map(|(base, path)| {
        if base.is_some() { return Err(invalid("Unexpected foreign managed Blob receipt")); }
        Ok(path.clone())
    }).collect::<Result<HashSet<_>>>()?;
    let accepted = SnapshotReadSession::open(SnapshotReadInput {
        membership: ReadMembership::CatalogV3 {
            id: original.intent.to_owned(), schema_identity: observed,
        },
        version: actual.version, manifest_sha256: original.manifest_sha256, manifest: manifest_object,
        dataset_root: root.clone(), bases: HashMap::new(), objects: receipts,
    }, original.rows, metadata_budget, MAX_BATCH_BYTES).await?;
    let mut selected = HashSet::new();
    // New typed roots require append-order physical stable IDs. Certify
    // the complete first conversion (still bounded by the old cohort);
    // ordinary historical legacy observations continue using their own index.
    let rows = if capture_extent { accepted.managed_blob_extent_window(0,original.rows).await? }
        else { accepted.managed_blob_rows().await? };
    let suffix_rows = usize::try_from(original.rows - preceding_rows)
        .map_err(|_| invalid("Managed Blob suffix row count overflow"))?;
    let mut media = original.blob_field_ids.iter().map(|&field| {
        (field, Vec::with_capacity(suffix_rows))
    }).collect::<FieldMedia<i32>>();
    let mut extent_rows = capture_extent.then(|| original.blob_field_ids.iter().map(|&field| {
        (field, Vec::with_capacity(original.rows as usize))
    }).collect::<FieldMedia<i32>>());
    let mut seals = original.blob_field_ids.iter().map(|&field| {
        (field, start_rows_sha256(original.rows))
    }).collect::<BTreeMap<_, _>>();
    let mut segment_roots = original.blob_field_ids.iter().map(|&field| {
        super::row_segment_seal::RowSegmentSeal::new(field, original.rows)
            .map(|seal| (field, seal)).ok_or_else(|| invalid("Invalid managed Blob segment extent"))
    }).collect::<Result<BTreeMap<_, _>>>()?;
    let mut trees = original.blob_field_ids.iter().map(|&field| {
        super::segment_tree_seal::SegmentTreeSeal::new(field, original.rows)
            .map(|seal| (field, seal)).ok_or_else(|| invalid("Invalid original Blob retained tree extent"))
    }).collect::<Result<BTreeMap<_, _>>>()?;
    let mut inherited_tree = parent.map(|prior| {
        super::segment_tree_seal::SegmentTreeSeal::new(prior.field_id, preceding_rows)
            .map(|seal| (prior.field_id, seal, Vec::new()))
            .ok_or_else(|| invalid("Invalid original Blob inherited tree extent"))
    }).transpose()?;
    let mut segments = original.blob_field_ids.iter().map(|&field| {
        (field, Vec::with_capacity(original.rows.div_ceil(256) as usize))
    }).collect::<BTreeMap<_, _>>();
    let mut inherited = parent.map(|prior| (prior.field_id, start_rows_sha256(preceding_rows)));
    let mut inherited_segments = parent.filter(|prior| prior.segment_root.is_some()).map(|prior| {
        super::row_segment_seal::RowSegmentSeal::new(prior.field_id, preceding_rows)
            .ok_or_else(|| invalid("Invalid managed Blob parent segment extent"))
    }).transpose()?;
    for fragment in actual.fragments.iter() {
        for file in &fragment.files {
            if file.base_id.is_some() { return Err(invalid("Unexpected foreign managed Blob data carrier")); }
            let path = Path::parse(&file.path)?;
            if path.as_ref().is_empty() || path.as_ref() != file.path {
                return Err(invalid("Managed Blob file path is not canonical"));
            }
            let unique = selected.insert(Path::from_iter(root.clone().join("data").parts().chain(path.parts())));
            if capture_extent && !unique {
                return Err(invalid("Typed Blob first conversion requires distinct original DATA carriers"));
            }
        }
    }
    // Stable-ID order, not physical order, defines the original V1 digest.
    // Do not skip any inherited object payload: the original full exact
    // payload and closure checks remain mandatory and budgeted.
    for id in 0..original.rows {
        for (&field, facts) in &mut media {
            let prepared = accepted.prepare_managed_blob_at(&rows, id, field).await?;
            if id >= preceding_rows {
                let external = prepared.as_ref().map(|value| value.requirement())
                    .filter(|value| matches!(value.placement, BlobPlacement::External(_)));
                if external != original.external.as_ref() {
                    return Err(invalid("Observed External Blob differs from its original retained selection"));
                }
            }
            let fact = if let Some(prepared) = prepared {
                let required = prepared.requirement();
                if !matches!(required.placement, BlobPlacement::Inline | BlobPlacement::Managed | BlobPlacement::External(_))
                    || required.base_id.is_some() {
                    return Err(invalid("Observed managed Blob actual descriptor differs from qualified CREATE"));
                }
                selected.insert(required.object_path.clone());
                let blob = prepared.open().await?;
                let mut cursor = blob.cursor(0..blob.size(), CHUNK).await?;
                let mut digest = Sha256::new();
                while let Some(bytes) = cursor.next().await? { digest.update(bytes); }
                Some(MediaFact { size: blob.size(), digest: digest.finalize().into() })
            } else { None };
            if let Some(extents) = extent_rows.as_mut() {
                extents.get_mut(&field).ok_or_else(|| invalid("Missing original extent field"))?
                    .push(fact.clone());
            }
            update_rows_sha256(seals.get_mut(&field)
                .ok_or_else(|| invalid("Missing observed managed Blob field seal"))?, &fact);
            let segment_fact = fact.as_ref().map(|value| (value.size, &value.digest));
            {
                trees.get_mut(&field).and_then(|tree| tree.push(segment_fact))
                    .ok_or_else(|| invalid("Invalid original Blob retained tree fact"))?;
                if id < preceding_rows {
                    if let Some((prior_field, tree, tail)) = inherited_tree.as_mut() {
                        if *prior_field == field {
                            tree.push(segment_fact)
                                .ok_or_else(|| invalid("Invalid original Blob inherited tree fact"))?;
                            if id >= preceding_rows - preceding_rows % super::row_segment_seal::SEGMENT_ROWS {
                                tail.push(fact.clone());
                            }
                        }
                    }
                }
            }
            if let Some(segment) = segment_roots.get_mut(&field).and_then(|seal| seal.push_segment(segment_fact))
                    .ok_or_else(|| invalid("Observed managed Blob segment extent differs"))? {
                segments.get_mut(&field).ok_or_else(|| invalid("Missing original segment field"))?.push(segment);
            }
            if id < preceding_rows {
                if let Some((parent_field, hash)) = inherited.as_mut() {
                    if field == *parent_field {
                        update_rows_sha256(hash, &fact);
                        if let Some(seal) = inherited_segments.as_mut() {
                            seal.push(segment_fact).ok_or_else(|| invalid("Observed parent segment extent differs"))?;
                        }
                    }
                }
            } else {
                facts.push(fact);
            }
        }
    }
    if selected != closure || media.values().any(|facts| facts.len() != suffix_rows) {
        return Err(invalid("Official managed Blob dependency closure differs from exact retained members"));
    }
    if let Some(prior) = parent {
        let (field, hash) = inherited.ok_or_else(|| invalid("Missing original Blob field facts"))?;
        if field != prior.field_id || !seals.contains_key(&field)
            || Some(<[u8; 32]>::from(hash.finalize())) != prior.rows_digest {
            return Err(invalid("Managed Blob APPEND differs from the independently observed inherited row seal"));
        }
    }
    if let Some(prior) = parent {
        if let Some(expected) = prior.segment_root {
            if inherited_segments.and_then(|seal| seal.finish()) != Some(expected) {
                return Err(invalid("Managed Blob APPEND differs from the independently observed inherited segment root"));
            }
        }
    }
    let seals = seals.into_iter().map(|(field, hash)| (field, hash.finalize().into())).collect();
    let segment_roots = segment_roots.into_iter().map(|(field, seal)| seal.finish()
        .map(|root| (field, root)).ok_or_else(|| invalid("Incomplete observed managed Blob segment root")))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let segment_manifests = segments.into_iter().map(|(field, facts)| {
        let root = *segment_roots.get(&field).ok_or_else(|| invalid("Missing observed segment root"))?;
        super::segment_manifest::encode(field, original.rows, &facts, root)
            .map(|bytes| (field, bytes)).ok_or_else(|| invalid("Invalid observed segment manifest"))
    }).collect::<Result<BTreeMap<_, _>>>()?;
    let tree_proofs = trees.into_iter().map(|(field, tree)| tree.finish()
        .map(|proof| (field, proof)).ok_or_else(|| invalid("Incomplete original Blob retained tree")))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let inherited_tree = inherited_tree.map(|(field, tree, tail)| tree.finish()
        .map(|proof| (field, proof, tail))
        .ok_or_else(|| invalid("Incomplete original Blob inherited tree"))).transpose()?;
    if let Some(expected) = parent.and_then(|prior| prior.tree_root) {
        let proof = inherited_tree.as_ref().map(|(_, proof, _)| (proof.peak_count(), proof.digest()))
            .ok_or_else(|| invalid("Missing independently observed original Blob tree root"))?;
        if proof != expected {
            return Err(invalid("Managed Blob APPEND differs from the independently observed inherited tree root"));
        }
    }
    Ok(ObservedManagedBlobCandidate { manifest: actual, seals, segment_roots, segment_manifests,
        tree_proofs, extent_rows, extent_successor: None,
        inherited_tree,
        first_row: preceding_rows, media })
}

/// Reopen selected actual SDK output using the same independent accepted
/// manifest and descriptor reader, but never enumerate or read the old
/// complete prefix. Its exact prior manifest fragments were checked above;
/// its immutable row/member commitment is supplied by the original pack owner.
async fn observe_extent_successor_rows(
        root: &Path, manifest_object: ExactObject,
        receipts: HashMap<(Option<u32>, Path), ExactObject>,
        original: &ManagedBlobCandidateExpectation<'_>, parent: &ManagedBlobParent,
        actual: Manifest, original_fragments: usize) -> Result<ObservedManagedBlobCandidate> {
    let first = parent.manifest.next_row_id;
    let tail_start = first - first % 256;
    let field = parent.field_id;
    let old_paths = parent.receipts.keys().map(|(base,path)| {
        if base.is_some() { return Err(invalid("Typed old tail contains a foreign member")); }
        Ok(path.clone())
    }).collect::<Result<HashSet<_>>>()?;
    let mut new_paths = HashSet::new();
    let mut new_bytes = 0u64;
    for ((base,path),object) in &receipts {
        if base.is_some() || path != object.location() || !path.prefix_matches(root) {
            return Err(invalid("Typed Blob successor contains a foreign member"));
        }
        if let Some(old) = parent.receipts.get(&(*base,path.clone())) {
            // Authenticated provider receipts bind the complete exact revision
            // and digest; the subsequent descriptor read verifies actual bytes.
            // The private local SDK fixture lacks a provider receipt digest.
            if old.blob_receipt() != object.blob_receipt() || old.size() != object.size()
                || (old.blob_receipt().is_none() && old.verify().await? != object.verify().await?) {
                return Err(invalid("Typed Blob successor changed an original selected tail receipt"));
            }
        } else if original.external.as_ref().is_some_and(|reference|reference.object_path==*path) {
            if !matches!(original.external.as_ref().unwrap().placement,BlobPlacement::External(digest)
                if object.blob_receipt()==Some(digest)) {
                return Err(invalid("Typed external reference lacks its original inherited exact member"))
            }
        } else {
            new_paths.insert(path.clone());
            new_bytes = new_bytes.checked_add(object.size())
                .filter(|bytes| *bytes <= MAX_STAGE_BYTES)
                .ok_or_else(|| invalid("Typed Blob successor delta exceeds original byte grant"))?;
        }
    }
    if old_paths.iter().any(|path| !receipts.contains_key(&(None,path.clone())))
        || new_paths.is_empty() || new_paths.len() > 256 || new_bytes == 0 {
        return Err(invalid("Typed Blob successor lacks its exact bounded delta and selected tail"));
    }
    let accepted = SnapshotReadSession::open(SnapshotReadInput {
        membership: ReadMembership::CatalogV3 { id: original.intent.to_owned(),
            schema_identity: SemanticSchemaIdentityV3::from_digest(original.semantic_schema_sha256) },
        version: actual.version, manifest_sha256: original.manifest_sha256, manifest: manifest_object,
        dataset_root: root.clone(), bases: HashMap::new(), objects: receipts.clone(),
    // This is the physical partition bound, not an allocation for a dense
    // global index. The selected window allocates at most 4351 row entries.
    }, crate::read::row_lineage::MAX_PARTITION_ROWS, original.metadata_budget, MAX_BATCH_BYTES).await?;
    let rows = accepted.managed_blob_extent_window(tail_start, original.rows).await?;
    let mut old_selected = HashSet::new();
    let mut new_selected = HashSet::new();
    let mut at = 0u64;
    // Original prefix fragment identity is verified by the exact transaction
    // comparison. Revalidate the old DATA path namespace without any old
    // provider I/O, so no new stage may replace an untouched old carrier.
    for (index, fragment) in actual.fragments.iter().enumerate() {
        if index == original_fragments && at != first {
            return Err(invalid("Typed Blob exact original fragment boundary differs"));
        }
        let count = fragment.physical_rows.ok_or_else(|| invalid("Missing typed original fragment rows"))? as u64;
        let next = at.checked_add(count).ok_or_else(|| invalid("Typed Blob fragment rows overflow"))?;
        for file in &fragment.files {
            let relative = Path::parse(&file.path)?;
            if file.base_id.is_some() || relative.as_ref().is_empty() || relative.as_ref() != file.path {
                return Err(invalid("Invalid typed Blob physical DATA path"));
            }
            let path = Path::from_iter(root.clone().join("data").parts().chain(relative.parts()));
            if index < original_fragments {
                if new_paths.contains(&path) {
                    return Err(invalid("Typed Blob delta replaces an original physical carrier"));
                }
            } else if !new_selected.insert(path.clone()) || !new_paths.contains(&path) {
                return Err(invalid("Typed Blob new DATA closure differs from original delta"));
            }
        }
        // Only descriptor carriers actually required by the selected old
        // partial leaf participate in the inherited exact read roster.
        if index < original_fragments && next > tail_start {
            for need in accepted.blob_descriptor_requirements(original.manifest_sha256, fragment.id, field)? {
                if need.base.is_some() || receipts.get(&(None,need.path.clone())).is_none_or(
                    |object| need.expected_bytes.is_some_and(|bytes| bytes != object.size())) {
                    return Err(invalid("Typed Blob selected old descriptor dependency differs"));
                }
                old_selected.insert(need.path);
            }
        }
        at = next;
    }
    if at != original.rows || old_selected.iter().any(|path| !old_paths.contains(path)) {
        return Err(invalid("Typed Blob original tail descriptor cohort differs"));
    }
    let mut old_tail = Vec::with_capacity((first-tail_start) as usize);
    let mut suffix = Vec::with_capacity((original.rows-first) as usize);
    let mut media = Vec::with_capacity((original.rows-first) as usize);
    for id in tail_start..original.rows {
        let fact = if let Some(prepared) = accepted.prepare_managed_blob_at(&rows,id,field).await? {
            let required = prepared.requirement();
            if required.base_id.is_some()
                || !matches!(required.placement, BlobPlacement::Inline | BlobPlacement::Managed | BlobPlacement::External(_)) {
                return Err(invalid("Typed Blob successor requires original managed or exact inherited payload"));
            }
            if id>=first {
                let external=matches!(required.placement,BlobPlacement::External(_)).then_some(required);
                if external!=original.external.as_ref() {
                    return Err(invalid("Typed Blob external descriptor differs from its original held exact range"));
                }
            }
            if id<first {
                if !old_paths.contains(&required.object_path) {
                    return Err(invalid("Typed Blob old payload is outside its original selected tail"));
                }
                old_selected.insert(required.object_path.clone());
            }else if !matches!(required.placement,BlobPlacement::External(_)){
                if !new_paths.contains(&required.object_path){
                    return Err(invalid("Typed Blob new payload is outside its original delta"));
                }
                new_selected.insert(required.object_path.clone());
            }
            let blob = prepared.open().await?;
            let mut cursor = blob.cursor(0..blob.size(),CHUNK).await?;
            let mut digest = Sha256::new();
            while let Some(bytes) = cursor.next().await? { digest.update(bytes); }
            Some(MediaFact { size: blob.size(), digest: digest.finalize().into() })
        } else { None };
        let entry = fact.as_ref().map(|value| (value.size,value.digest));
        if id < first { old_tail.push(entry); } else { suffix.push(entry); media.push(fact); }
    }
    if old_selected != old_paths || new_selected != new_paths
        || old_tail.len() as u64 != first-tail_start || suffix.len() as u64 != original.rows-first {
        return Err(invalid("Typed Blob exact selected SDK member closure differs"));
    }
    // No legacy row, segment, or tree digest is synthesized for typed roots.
    // Their complete semantic and member commitments are produced only by the
    // separately authenticated prior extent + actual observed delta COW owner.
    Ok(ObservedManagedBlobCandidate { manifest: actual, seals: BTreeMap::new(),
        segment_roots: BTreeMap::new(), segment_manifests: BTreeMap::new(), tree_proofs: BTreeMap::new(),
        extent_rows: None, extent_successor: Some(ExtentSuccessorFacts { old_tail,suffix }),
        inherited_tree: None, first_row: first, media: BTreeMap::from([(field,media)]) })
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

    /// Explicitly fragmented legal reverse-order SDK row IDs must not restart
    /// the codec's segment traversal for each successive physical position.
    #[test]
    fn original_stable_row_address_scan_accepts_every_fragmented_id_once() {
        use lance_table::rowids::{write_row_ids, RowIdSequence};
        fn make(id: u64, stable: Vec<u64>) -> Fragment {
            let count = stable.len();
            let mut sequence = RowIdSequence::new();
            for id in stable {
                sequence.extend(RowIdSequence::try_from_iter(std::iter::once(id)).unwrap());
            }
            assert_eq!(sequence.len(), count as u64);
            let mut fragment = Fragment::new(id).with_physical_rows(count);
            fragment.row_id_meta = Some(RowIdMeta::Inline(write_row_ids(&sequence).into()));
            fragment
        }
        let count = MAX_ROWS as u64;
        let ids = (0..count).rev().collect::<Vec<_>>();
        let fragment = make(17, ids.clone());
        let addresses = stable_blob_row_addresses(&[fragment.clone()], count).unwrap();
        for (id, address) in addresses.into_iter().enumerate() {
            assert_eq!(address, Some(BlobRowAddress { fragment_id: 17,
                offset: (MAX_ROWS - 1 - id) as u32 }));
        }
        let mut duplicate = ids;
        duplicate[MAX_ROWS - 1] = 1;
        assert!(stable_blob_row_addresses(&[make(17, duplicate)], count).is_err());
        let mut out_of_domain = (0..count).rev().collect::<Vec<_>>();
        out_of_domain[0] = count;
        assert!(stable_blob_row_addresses(&[make(17, out_of_domain)], count).is_err());
        assert!(stable_blob_row_addresses(&[fragment], count + 1).is_err());
    }

    /// Real Lance 15 row-ID codec, with legal arbitrary physical sequences.
    /// This does not claim the production SDK writer emits a reordered CREATE.
    fn verify_stable_blob_address_and_v1_order() {
        use lance_table::rowids::{write_row_ids, RowIdSequence};

        fn fragment(id: u64, stable_ids: &[u64]) -> Fragment {
            let sequence = RowIdSequence::try_from_iter(stable_ids.iter().copied()).unwrap();
            let mut fragment = Fragment::new(id).with_physical_rows(stable_ids.len());
            fragment.row_id_meta = Some(RowIdMeta::Inline(write_row_ids(&sequence).into()));
            fragment
        }
        let first = fragment(4, &[2, 0]);
        let second = fragment(7, &[3, 1]);
        let expected = vec![Some(BlobRowAddress { fragment_id: 4, offset: 1 }),
            Some(BlobRowAddress { fragment_id: 7, offset: 1 }),
            Some(BlobRowAddress { fragment_id: 4, offset: 0 }),
            Some(BlobRowAddress { fragment_id: 7, offset: 0 })];
        assert_eq!(stable_blob_row_addresses(&[first.clone(), second.clone()], 4).unwrap(), expected);
        assert_eq!(stable_blob_row_addresses(&[second, first.clone()], 4).unwrap(), expected);
        assert!(stable_blob_row_addresses(&[first.clone(), fragment(7, &[0, 1])], 4).is_err());
        assert!(stable_blob_row_addresses(&[first.clone()], 4).is_err());
        assert!(stable_blob_row_addresses(&[first.clone(), fragment(7, &[3, 4])], 4).is_err());
        assert!(stable_blob_row_addresses(&[first], MAX_ROWS as u64 + 1).is_err());
        let mut full = start_rows_sha256(4);
        let mut prefix = start_rows_sha256(2);
        let facts = vec![None,
            Some(MediaFact { size: 0, digest: Sha256::digest(b"").into() }),
            Some(MediaFact { size: 3, digest: Sha256::digest(b"abc").into() }),
            Some(MediaFact { size: 2 * 1024 * 1024, digest: Sha256::digest(vec![7; 2 * 1024 * 1024]).into() })];
        // Deliberately arrange facts by physical carrier and offset, not ID.
        let physical = BTreeMap::from([((4, 0), facts[2].clone()), ((4, 1), facts[0].clone()),
            ((7, 0), facts[3].clone()), ((7, 1), facts[1].clone())]);
        for (id, address) in stable_blob_row_addresses(
                &[fragment(4, &[2, 0]), fragment(7, &[3, 1])], 4).unwrap().into_iter().enumerate() {
            let address = address.unwrap();
            let fact = &physical[&(address.fragment_id, address.offset)];
            update_rows_sha256(&mut full, fact);
            if id < 2 { update_rows_sha256(&mut prefix, fact); }
        }
        // Original historical V1 golden is already established by the actual
        // independent SDK reopen fixture below. Prefix uses its own row count.
        assert_eq!(crate::write::write_identity::hex_digest(&<[u8; 32]>::from(full.finalize())),
            "54c97892cb79c438af5f02838591405d857ca7a981da5e12f37b6acca6662d60");
        assert_eq!(crate::write::write_identity::hex_digest(&<[u8; 32]>::from(prefix.finalize())),
            "6c0d2082f9891837ad9b93c7cbca2e232d05c5db07224f6c44820b8159f3db42");
        assert_ne!(ObservedManagedBlobCandidate::rows_sha256(&[None]),
            ObservedManagedBlobCandidate::rows_sha256(&[facts[1].clone()]));
    }

    /// Independently re-open the original prepared metadata, exact closed
    /// SDK member objects and original retained parent using new observations.
    /// This is local qualification only, not a simulated provider acknowledgement.
    async fn reopen_qualification_tree(prepared: &PreparedManagedBlob,
            parent: Option<&ManagedBlobParent>, transaction_id: Uuid, timestamp_nanos: u128)
            -> Result<ObservedManagedBlobCandidate> {
        reopen_qualification_tree_external(prepared,parent,transaction_id,timestamp_nanos,None).await
    }

    async fn reopen_qualification_tree_external(prepared: &PreparedManagedBlob,
            parent: Option<&ManagedBlobParent>, transaction_id: Uuid, timestamp_nanos: u128,
            source:Option<(BlobRequirement,ExactObject)>)
            -> Result<ObservedManagedBlobCandidate> {
        let metadata_budget = 4 * 1024 * 1024;
        let root = parent.map(|parent| parent.root.clone()).unwrap_or_else(|| prepared.stage.root().clone());
        let intent = prepared.manifest.tag.as_deref().ok_or_else(|| invalid("Missing original intent"))?;
        let manifest_path = root.clone().join("_pangrova").join("prepared").join(format!("{intent}.manifest"));
        let transaction_path = Path::from_iter(root.parts().chain(Path::parse(
            &prepared.transaction_relative_path)?.parts()));
        async fn exact_metadata(path: Path, bytes: &[u8], budget: u64) -> Result<ExactObject> {
            let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
                path.clone(), bytes.len() as u64));
            store.put(&path, bytes.to_vec().into()).await?;
            let stat = observe(store.as_ref(), &path, None).await?;
            Ok(ExactObject::new(store, stat, budget as usize)?)
        }
        let manifest = exact_metadata(manifest_path, &prepared.manifest_bytes, metadata_budget).await?;
        let transaction = exact_metadata(transaction_path, &prepared.transaction_bytes, metadata_budget).await?;
        let mut receipts = parent.map(|parent| parent.receipts.clone()).unwrap_or_default();
        let overlay = parent.map(|parent| parent.overlay(prepared.stage.clone(), metadata_budget)).transpose()?;
        for member in &prepared.members {
            let relative = Path::parse(&member.relative_path)?;
            let path = Path::from_iter(root.parts().chain(relative.parts()));
            let object = if let Some(overlay) = overlay.as_ref() {
                let stat = observe(overlay.as_ref(), &path, None).await?;
                ExactObject::new(overlay.clone(), stat, metadata_budget as usize)?
            } else {
                let stat = observe(prepared.stage.as_ref(), &path, None).await?;
                ExactObject::new(prepared.stage.clone(), stat, metadata_budget as usize)?
            };
            if object.size() != member.bytes || digest_object(&object).await? != member.sha256
                || receipts.insert((None, path), object).is_some() {
                return Err(invalid("Independent qualification retained member differs"));
            }
        }
        let external=source.map(|(requirement,object)|{
            receipts.insert((None,object.location().clone()),object);
            requirement
        });
        let original = ManagedBlobCandidateExpectation {
            external, intent, transaction_id, timestamp_nanos, rows: prepared.manifest.next_row_id,
            manifest_sha256: prepared.manifest_sha256, transaction_sha256: prepared.transaction_sha256,
            physical_schema_sha256: prepared.physical_schema_sha256,
            semantic_schema_sha256: prepared.semantic_schema_sha256,
            blob_field_ids: prepared.blob_field_ids.clone(), metadata_budget,
        };
        observe_managed_blob_candidate_profile(&root, manifest, transaction, receipts, &original, parent,
            parent.is_some_and(ManagedBlobParent::is_extent)).await
    }

    fn qualification_tree_facts(field: i32, facts: &[Option<MediaFact>]) -> super::super::segment_tree_seal::TreeProof {
        let mut seal = super::super::segment_tree_seal::SegmentTreeSeal::new(field, facts.len() as u64).unwrap();
        for fact in facts {
            seal.push(fact.as_ref().map(|fact| (fact.size, &fact.digest))).unwrap();
        }
        seal.finish().unwrap()
    }

    /// Candidate hierarchy over the actual independently re-observed SDK sidecar.
    /// The local private receipt below is only a fixture identity, never an
    /// authenticated S3/OSS receipt or permission to enable a larger profile.
    async fn qualification_extent(prepared: &PreparedManagedBlob,
            observed: &ObservedManagedBlobCandidate, field: i32, logical_root: &Path)
            -> super::super::hierarchical_extent::Extent {
        use super::super::hierarchical_extent::{Child, Extent, LeafObservation};
        let sidecar = prepared.segment_manifest.as_ref().unwrap();
        let path = prepared.stage.root().clone().join("_pangrova")
            .join("extent-fixture").join(format!("{}.segments", prepared.manifest.version));
        let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
            path.clone(), sidecar.bytes.len() as u64));
        store.put(&path, sidecar.bytes.clone().into()).await.unwrap();
        let stat = observe(store.as_ref(), &path, None).await.unwrap();
        let object = ExactObject::new(store, stat, 64 * 1024).unwrap();
        let content = digest_object(&object).await.unwrap();
        let retained_bytes = object.stream_range(0..object.size(), 64 * 1024).await.unwrap()
            .try_collect::<Vec<_>>().await.unwrap().concat();
        assert_eq!(retained_bytes, sidecar.bytes);
        observed.require_segment_manifest(field, &retained_bytes).unwrap();
        let scope: [u8; 32] = Sha256::digest(logical_root.as_ref().as_bytes()).into();
        let mut fixture_receipt = Sha256::new();
        fixture_receipt.update(b"pangrova.test-only.local-exact-extent-receipt\0");
        fixture_receipt.update(scope);
        fixture_receipt.update(prepared.manifest.version.to_be_bytes());
        fixture_receipt.update(prepared.manifest_sha256);
        fixture_receipt.update(object.size().to_be_bytes());
        fixture_receipt.update(content);
        let receipt = fixture_receipt.finalize().into();
        let child = |proof| Child { first: 0, rows: prepared.manifest.next_row_id,
            version: prepared.manifest.version, bytes: object.size(), receipt, content, proof };
        let producer = Extent { scope, field: field as u32, version: prepared.manifest.version,
            level: 1, first: 0, rows: prepared.manifest.next_row_id,
            children: vec![child(prepared.tree_proofs.get(&field).unwrap().digest())] };
        let reader = Extent { children: vec![child(observed.tree_proofs.get(&field).unwrap().digest())],
            ..producer.clone() };
        let bytes = producer.encode().unwrap();
        let hash = Sha256::digest(&bytes).into();
        assert_eq!(Extent::require_root(&bytes, hash, scope, field as u32, prepared.manifest.version,
            prepared.manifest.next_row_id), Some(reader.clone()));
        let proof = observed.tree_proofs.get(&field).unwrap().digest();
        let original_leaf = LeafObservation { scope, field: field as u32,
            version: observed.manifest.version, first: 0, rows: observed.manifest.next_row_id,
            receipt, bytes: &retained_bytes, proof };
        assert!(reader.require_leaf(0, &original_leaf));
        assert!(!reader.require_leaf(0, &LeafObservation { proof: [0; 32], ..original_leaf }));
        assert!(!reader.require_leaf(0, &LeafObservation { receipt: [0; 32], ..original_leaf }));
        assert!(!reader.require_leaf(0, &LeafObservation { first: 1, ..original_leaf }));
        assert!(!reader.require_leaf(0, &LeafObservation { scope: [0; 32], ..original_leaf }));
        assert_eq!(reader.encode(), Some(bytes));

        // Candidate packs use exactly one original private retained object.
        // The producer and independently observed leaf generate the same directory
        // and root; reopen only the exact bound index and selected member ranges.
        use super::super::extent_pack::{Index, single_leaf};
        let (pack, seal) = single_leaf(scope, field as u32, prepared.manifest.version,
            prepared.manifest.next_row_id, &sidecar.bytes, producer.children[0].proof).unwrap();
        let (independent_pack, independent_seal) = single_leaf(scope, field as u32,
            observed.manifest.version, observed.manifest.next_row_id, &retained_bytes, proof).unwrap();
        assert_eq!(seal, independent_seal);
        assert_eq!(pack, independent_pack);
        let pack_path = prepared.stage.root().clone().join("_pangrova").join("extent-fixture")
            .join(format!("{}.pack", prepared.manifest.version));
        let private = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
            pack_path.clone(), pack.len() as u64));
        private.put(&pack_path, pack.into()).await.unwrap();
        let stat = observe(private.as_ref(), &pack_path, None).await.unwrap();
        let object = ExactObject::new(private, stat, 64 * 1024).unwrap();
        assert_eq!(object.size(), seal.object_bytes);
        async fn range(object: &ExactObject, from: std::ops::Range<u64>) -> Vec<u8> {
            object.stream_range(from, 64 * 1024).await.unwrap().try_collect::<Vec<_>>()
                .await.unwrap().concat()
        }
        let directory = range(&object, 0..seal.index_bytes).await;
        let index = Index::verify(&directory, &independent_seal).unwrap();
        let root_bytes = range(&object, index.range(1).unwrap()).await;
        let packed_leaf = range(&object, index.resolve_root_leaf(&root_bytes, 0, 0).unwrap()).await;
        assert!(index.verify_range(0, &packed_leaf));
        assert_eq!(packed_leaf, retained_bytes);
        let packed_root = index.root(&root_bytes).unwrap();
        assert_eq!(packed_root.children[0].proof, proof);
        // The old and successor sample each contain only a partial tail;
        // do not adopt the old leaf as complete subtree evidence.
        assert!(index.reuse_prior_leaf(&root_bytes, 0, 0, &packed_leaf, receipt,
            scope, field as u32, prepared.manifest.version + 1).is_none());
        reader
    }

    /// Original local stage/retained observer members with actual exact bytes.
    /// The digest below is explicitly fixture-only; an authenticated production
    /// member must use the existing LanceReadObjectReceipt wire digest instead.
    async fn qualification_member_roster(prepared: &PreparedManagedBlob,
            parent: Option<&ManagedBlobParent>, logical_root: &Path)
            -> Vec<super::super::member_root::Member> {
        use super::super::member_root::Member;
        let scope: [u8;32] = Sha256::digest(logical_root.as_ref().as_bytes()).into();
        let intent = prepared.manifest.tag.as_ref().unwrap();
        let mut created_intent = [0_u8;32];
        for (i, byte) in created_intent.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&intent[i*2..i*2+2],16).unwrap();
        }
        let metadata_budget = 4 * 1024 * 1024;
        let overlay = parent.map(|p| p.overlay(prepared.stage.clone(),metadata_budget)).transpose().unwrap();
        let mut members = Vec::new();
        for m in &prepared.members {
            let path = Path::from_iter(logical_root.parts().chain(Path::parse(&m.relative_path).unwrap().parts()));
            let actual = if let Some(overlay) = overlay.as_ref() {
                ExactObject::new(overlay.clone(), observe(overlay.as_ref(),&path,None).await.unwrap(),
                    metadata_budget as usize).unwrap()
            } else {
                ExactObject::new(prepared.stage.clone(), observe(prepared.stage.as_ref(),&path,None).await.unwrap(),
                    metadata_budget as usize).unwrap()
            };
            let actual_digest = digest_object(&actual).await.unwrap();
            let role = if m.relative_path.starts_with("data/") { 3 } else { 4 };
            let member = |bytes: u64, digest: [u8;32]| {
                let mut receipt=Sha256::new();
                receipt.update(b"pangrova.test-only.original-local-member-receipt\0");
                receipt.update(scope);receipt.update(created_intent);
                receipt.update(prepared.manifest.version.to_be_bytes());
                receipt.update((m.relative_path.len() as u32).to_be_bytes());
                receipt.update(m.relative_path.as_bytes());receipt.update(bytes.to_be_bytes());
                receipt.update(digest);
                Member{relative_path:m.relative_path.clone(),role,created_version:prepared.manifest.version,
                    created_intent,size:bytes,receipt:receipt.finalize().into()}
            };
            let producer=member(m.bytes,m.sha256);
            let independent=member(actual.size(),actual_digest);
            assert_eq!(producer,independent);
            members.push(independent);
        }
        members
    }

    async fn qualification_member_pages(old: &PreparedManagedBlob, next: &PreparedManagedBlob,
            scope: [u8;32], old_members: &[super::super::member_root::Member],
            new_members: &[super::super::member_root::Member]) {
        use super::super::member_page::{Plan, Page, PriorPage, retain};
        use super::super::member_root::Reference;
        let old_intent=old_members[0].created_intent;let new_intent=new_members[0].created_intent;
        let mut plan=Plan::new(scope,old.manifest.version,old_intent,1024*1024).unwrap();
        let mut root=None;
        for m in old_members {root=Some(plan.insert(root,m,&[]).unwrap());}
        let root=root.unwrap();
        let old_reference=Reference::build(scope,old.manifest.version,old_intent,old_members).unwrap();
        assert_eq!(root.root_digest(),Some(old_reference.root.tree_digest()));
        async fn private_pack(prepared:&PreparedManagedBlob,pages:&[Vec<u8>])->ExactObject {
            let path=prepared.stage.root().clone().join("_pangrova").join("extent-fixture")
                .join(format!("{}.members",prepared.manifest.version));
            let bytes=pages.concat();
            let store=Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
                path.clone(),bytes.len() as u64));
            store.put(&path,bytes.into()).await.unwrap();
            let stat=observe(store.as_ref(),&path,None).await.unwrap();
            ExactObject::new(store,stat,64*1024).unwrap()
        }
        async fn range(object:&ExactObject,offset:u64,len:u64)->Vec<u8>{
            object.stream_range(offset..offset+len,64*1024).await.unwrap().try_collect::<Vec<_>>()
                .await.unwrap().concat()
        }
        let bytes=plan.bytes().unwrap();
        let object=private_pack(old,&bytes).await;
        let mut fixture_receipt=Sha256::new();
        fixture_receipt.update(b"pangrova.test-only.original-member-pack-receipt\0");
        fixture_receipt.update(scope);fixture_receipt.update(old.manifest.version.to_be_bytes());
        fixture_receipt.update(digest_object(&object).await.unwrap());
        let receipt=fixture_receipt.finalize().into();
        let mut offset=0u64;let mut prior=Vec::new();
        for (i,page) in bytes.iter().enumerate(){
            let actual=range(&object,offset,page.len() as u64).await;
            prior.push(PriorPage::reopen(receipt,offset,&actual,scope,old.manifest.version,old_intent,i as u16,
                Sha256::digest(page).into()).unwrap());
            offset+=page.len() as u64;
        }
        let root=retain(&root,&prior,receipt,scope,old.manifest.version,old_intent).unwrap();
        let mut plan=Plan::new(scope,next.manifest.version,new_intent,1024*1024).unwrap();
        let mut root=Some(root);
        for m in new_members {root=Some(plan.insert(root,m,&prior).unwrap());}
        let root=root.unwrap();
        let all=old_members.iter().chain(new_members).cloned().collect::<Vec<_>>();
        let independent=Reference::build(scope,next.manifest.version,new_intent,&all).unwrap();
        assert_eq!(root.root_digest(),Some(independent.root.tree_digest()));
        let bytes=plan.bytes().unwrap();
        let object=private_pack(next,&bytes).await;
        let mut offset=0u64;let mut found=0;
        for (i,page) in bytes.iter().enumerate(){
            let actual=range(&object,offset,page.len() as u64).await;
            let reopened=Page::decode(&actual,scope,next.manifest.version,new_intent,i as u16,
                Sha256::digest(page).into()).unwrap();
            if reopened.verifies_root(&root){found+=1;}
            offset+=page.len() as u64;
        }
        assert_eq!(found,1);
    }

    fn null_media(rows: usize) -> Box<dyn RecordBatchReader + Send> {
        let schema = ordinary_media(false).schema();
        let DataType::Struct(fields) = schema.field(1).data_type() else { panic!("original Blob shape"); };
        let blob = StructArray::new(fields.clone(), vec![
            Arc::new(LargeBinaryArray::from_iter(vec![None::<&[u8]>; rows])),
            Arc::new(StringArray::from(vec![None::<&str>; rows])),
        ], Some(NullBuffer::from(vec![false; rows])));
        let batch = RecordBatch::try_new(schema.clone(),vec![
            Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i as i64))),
            Arc::new(blob),
        ]).unwrap();
        Box::new(RecordBatchIterator::new([Ok(batch)],schema))
    }

    async fn exact_prepared_manifest(prepared: &PreparedManagedBlob, root: &Path) -> ExactObject {
        let path = root.clone().join("_pangrova").join("prepared").join(
            format!("{}.manifest",prepared.manifest.tag.as_deref().unwrap()));
        let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
            path.clone(),prepared.manifest_bytes.len() as u64));
        store.put(&path,prepared.manifest_bytes.clone().into()).await.unwrap();
        ExactObject::new(store.clone(),observe(store.as_ref(),&path,None).await.unwrap(),
            4 * 1024 * 1024).unwrap()
    }

    async fn exact_delta_objects(prepared:&PreparedManagedBlob,parent:&ManagedBlobParent)
            -> HashMap<(Option<u32>,Path),ExactObject> {
        let overlay=parent.overlay(prepared.stage.clone(),4 * 1024 * 1024).unwrap();
        let mut receipts=HashMap::new();
        for member in &prepared.members {
            let relative=Path::parse(&member.relative_path).unwrap();
            let path=Path::from_iter(parent.root.parts().chain(relative.parts()));
            let object=ExactObject::new(overlay.clone(),observe(overlay.as_ref(),&path,None).await.unwrap(),
                4 * 1024 * 1024).unwrap();
            assert_eq!(digest_object(&object).await.unwrap(),member.sha256);
            receipts.insert((None,path),object);
        }
        receipts
    }

    #[test]
    fn original_typed_successor_observes_only_real_sdk_tail_and_delta_beyond_old_capacity() {
        let runtime=tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(async {
            let spill=std::env::temp_dir();
            let budget=4 * 1024 * 1024;
            let old_intent="31".repeat(32);
            let old=prepare_managed_blob_create(&spill,null_media(4092),budget,budget as u64,budget as u64,
                &old_intent,Uuid::new_v4(),1000).await.unwrap();
            let field=old.qualified_blob_field_id().unwrap();
            let root=old.stage.root().clone();
            let expectation=ManagedBlobParentExpectation { membership:&old_intent,version:1,rows:4092,
                manifest_sha256:old.manifest_sha256,physical_schema_sha256:old.physical_schema_sha256,
                semantic_schema_sha256:old.semantic_schema_sha256,field_id:field,
                rows_digest:ObservedManagedBlobCandidate::rows_sha256(&vec![None;4092]),
                segment_root:Some(old.segment_root(field).unwrap()),tree_root:Some(old.tree_root(field).unwrap()),
                metadata_budget:budget as u64 };
            let old_receipts=old.objects.values().map(|o|((None,o.location().clone()),o.clone())).collect();
            let prior=ManagedBlobParent::reopen(root.clone(),exact_prepared_manifest(&old,&root).await,
                old_receipts,&expectation).await.unwrap();
            let migrated_intent="32".repeat(32);
            let migrated=prepare_managed_blob_extent_migration(&spill,null_media(4),budget,budget as u64,
                budget as u64,&migrated_intent,Uuid::new_v4(),2000,&prior).await.unwrap();
            assert_eq!(migrated.manifest.next_row_id,4096);
            assert_eq!(migrated.extent_rows(field).unwrap().len(),4096);
            let base=ManagedBlobExtentParentExpectation { membership:&migrated_intent,version:2,rows:4096,
                manifest_sha256:migrated.manifest_sha256,physical_schema_sha256:migrated.physical_schema_sha256,
                semantic_schema_sha256:migrated.semantic_schema_sha256,field_id:field,metadata_budget:budget as u64 };
            // No old data receipts are supplied for the complete prior leaf.
            // The real official SDK APPEND must use only the exact old manifest.
            let aligned=ManagedBlobParent::reopen_extent(root.clone(),
                exact_prepared_manifest(&migrated,&root).await,HashMap::new(),&base).await.unwrap();
            let next_intent="33".repeat(32);
            let next_tx=Uuid::new_v4();
            let next=prepare_managed_blob_extent_successor(&spill,ordinary_media(false),budget,8 * budget as u64,
                budget as u64,&next_intent,next_tx,3000,&aligned).await.unwrap();
            assert_eq!(next.manifest.next_row_id,4100);
            assert!(next.extent_successor().unwrap().old_tail.is_empty());
            assert_eq!(next.extent_successor().unwrap().suffix.len(),4);
            assert_eq!(next.extent_successor().unwrap(),reopen_qualification_tree(&next,Some(&aligned),
                next_tx,3000).await.unwrap().extent_successor().unwrap());
            assert!(next.segment_manifest.is_none());
            assert!(next.extent_rows(field).is_err());
            let next_base=ManagedBlobExtentParentExpectation { membership:&next_intent,version:3,rows:4100,
                manifest_sha256:next.manifest_sha256,physical_schema_sha256:next.physical_schema_sha256,
                semantic_schema_sha256:next.semantic_schema_sha256,field_id:field,metadata_budget:budget as u64 };
            let exact_tail=exact_delta_objects(&next,&aligned).await;
            assert!(ManagedBlobParent::reopen_extent(root.clone(),exact_prepared_manifest(&next,&root).await,
                HashMap::new(),&next_base).await.is_err());
            let partial=ManagedBlobParent::reopen_extent(root.clone(),exact_prepared_manifest(&next,&root).await,
                exact_tail,&next_base).await.unwrap();
            let final_tx=Uuid::new_v4();
            let final_stage=prepare_managed_blob_extent_successor(&spill,ordinary_media(false),budget,
                8 * budget as u64,budget as u64,&"34".repeat(32),final_tx,4000,&partial).await.unwrap();
            assert_eq!(final_stage.manifest.next_row_id,4104);
            assert_eq!(final_stage.extent_successor().unwrap().old_tail,next.extent_successor().unwrap().suffix);
            assert_eq!(final_stage.extent_successor().unwrap(),reopen_qualification_tree(&final_stage,
                Some(&partial),final_tx,4000).await.unwrap().extent_successor().unwrap());
            assert!(final_stage.manifest.fragments.iter().take(next.manifest.fragments.len())
                .eq(next.manifest.fragments.iter()));
        });
    }

    #[test]
    fn typed_retained_media_copy_external_and_next_tail_reopen_actual_sdk() {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async{
            let spill=std::env::temp_dir();let budget=4*1024*1024;
            let schema=ordinary_media(false).schema();
            let input=RecordBatchIterator::new(ordinary_media(false).chain(null_media(252)),schema.clone());
            let intent="61".repeat(32);
            let old=prepare_managed_blob_extent_create(&spill,Box::new(input),budget,
                8*budget as u64,budget as u64,&intent,Uuid::new_v4(),1000).await.unwrap();
            let field=old.qualified_blob_field_id().unwrap();
            assert_eq!(old.manifest.next_row_id,256);
            let root=old.stage.root().clone();
            let base=ManagedBlobExtentParentExpectation{membership:&intent,version:1,rows:256,
                manifest_sha256:old.manifest_sha256,physical_schema_sha256:old.physical_schema_sha256,
                semantic_schema_sha256:old.semantic_schema_sha256,field_id:field,metadata_budget:budget as u64};
            let aligned=ManagedBlobParent::reopen_extent(root.clone(),
                exact_prepared_manifest(&old,&root).await,HashMap::new(),&base).await.unwrap();
            let member=old.members.iter().find(|member|member.relative_path.starts_with("_blobs/")).unwrap();
            // Private fixture receipt; separately verified real sparse proof is tested by extent_stage.
            let held=old.objects[&member.relative_path].clone().with_blob_receipt([42;32]);
            let length=2*1024*1024-29;let digest=Sha256::digest(vec![7u8;length as usize]).into();
            let DataType::Struct(fields)=schema.field(1).data_type() else{unreachable!()};
            let logical=StructArray::new(fields.clone(),vec![
                Arc::new(LargeBinaryArray::from_iter([None::<&[u8]>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],Some(NullBuffer::from(vec![true])));
            let input=RecordBatch::try_new(schema.clone(),vec![
                Arc::new(Int64Array::from(vec![256])),Arc::new(logical),
            ]).unwrap();
            for external in [false,true]{
                let source=||ResolvedManagedBlobSource{external_path:external.then(||member.relative_path.clone()),
                    row:0,object:held.clone(),offset:17,length,sha256:digest};
                let tx=Uuid::new_v4();let next_intent=if external{"63"}else{"62"}.repeat(32);
                let prepared=prepare_managed_blob_extent_successor_resolved(&spill,
                    Box::new(RecordBatchIterator::new([Ok(input.clone())],schema.clone())),budget,
                    8*budget as u64,budget as u64,&next_intent,tx,2000,&aligned,RetainedBlobAppendInput{
                        source:source(),budget:MetadataReadBudget::new(length*if external{1}else{2})}).await.unwrap();
                assert_eq!(prepared.manifest.next_row_id,257);
                assert_eq!(prepared.extent_successor().unwrap().suffix,vec![Some((length,digest))]);
                assert!(prepared.extent_successor().unwrap().old_tail.is_empty());
                assert_eq!(prepared.members.iter().filter(|m|m.relative_path.starts_with("_blobs/")).count(),
                    usize::from(!external));
                if !external {
                    assert_eq!(prepared.extent_successor().unwrap(),reopen_qualification_tree(&prepared,
                        Some(&aligned),tx,2000).await.unwrap().extent_successor().unwrap());
                    continue;
                }
                let requirement=source().external_requirement().unwrap().unwrap();
                assert!(reopen_qualification_tree(&prepared,Some(&aligned),tx,2000).await.is_err());
                assert!(reopen_qualification_tree_external(&prepared,Some(&aligned),tx,2000,
                    Some((requirement.clone(),held.clone().with_blob_receipt([43;32])))).await.is_err());
                let observed=reopen_qualification_tree_external(&prepared,Some(&aligned),tx,2000,
                    Some((requirement,held.clone()))).await.unwrap();
                assert_eq!(prepared.extent_successor().unwrap(),observed.extent_successor().unwrap());
                let next_base=ManagedBlobExtentParentExpectation{membership:&next_intent,version:2,rows:257,
                    manifest_sha256:prepared.manifest_sha256,physical_schema_sha256:prepared.physical_schema_sha256,
                    semantic_schema_sha256:prepared.semantic_schema_sha256,field_id:field,metadata_budget:budget as u64};
                let mut tail=exact_delta_objects(&prepared,&aligned).await;
                tail.insert((None,held.location().clone()),held.clone());
                let partial=ManagedBlobParent::reopen_extent(root.clone(),
                    exact_prepared_manifest(&prepared,&root).await,tail,&next_base).await.unwrap();
                let final_tx=Uuid::new_v4();
                let successor=prepare_managed_blob_extent_successor(&spill,null_media(1),budget,8*budget as u64,
                    budget as u64,&"64".repeat(32),final_tx,3000,&partial).await.unwrap();
                assert_eq!(successor.extent_successor().unwrap().old_tail,vec![Some((length,digest))]);
                assert_eq!(successor.extent_successor().unwrap(),reopen_qualification_tree(&successor,
                    Some(&partial),final_tx,3000).await.unwrap().extent_successor().unwrap());
            }
        });
    }

    /// Exercise the same production uncommitted APPEND preparation against
    /// actual exact local CREATE output, not a synthetic manifest. This
    /// fixture is private SDK evidence; provider/PG ownership is separate.
    #[test]
    fn original_blob_append_preserves_exact_parent_members_and_row_facts() {
        verify_stable_blob_address_and_v1_order();
        original_stable_row_address_scan_accepts_every_fragmented_id_once();
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap();
        runtime.block_on(async {
            let old_intent = "1a".repeat(32);
            let old_tx = Uuid::new_v4();
            let old = prepare_managed_blob_create(&std::env::temp_dir(), ordinary_media(false),
                8 * 1024 * 1024, 16 * 1024 * 1024, 4 * 1024 * 1024,
                &old_intent, old_tx, 1000).await.unwrap();
            let root = old.stage.root().clone();
            let manifest_path = root.clone().join("_pangrova").join("prepared")
                .join(format!("{old_intent}.manifest"));
            let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(
                manifest_path.clone(), old.manifest_bytes.len() as u64));
            store.put(&manifest_path, old.manifest_bytes.clone().into()).await.unwrap();
            let stat = observe(store.as_ref(), &manifest_path, None).await.unwrap();
            let manifest = ExactObject::new(store, stat, 4 * 1024 * 1024).unwrap();
            let retained = old.objects.values().map(|object| ((None, object.location().clone()), object.clone()))
                .collect::<HashMap<_, _>>();
            let row_facts = vec![
                None, Some(MediaFact { size: 0, digest: Sha256::digest([]).into() }),
                Some(MediaFact { size: 3, digest: Sha256::digest(b"abc").into() }),
                Some(MediaFact { size: 2 * 1024 * 1024,
                    digest: Sha256::digest(vec![7u8; 2 * 1024 * 1024]).into() }),
            ];
            let old_independent = reopen_qualification_tree(&old, None, old_tx, 1000).await.unwrap();
            let field = old.qualified_blob_field_id().unwrap();
            let expected_tree = qualification_tree_facts(field, &row_facts);
            assert_eq!(old.tree_proofs.get(&field), Some(&expected_tree));
            assert_eq!(old_independent.tree_proofs.get(&field), Some(&expected_tree));
            assert_eq!(old_independent.field_rows().unwrap(), vec![(field,
                ObservedManagedBlobCandidate::rows_sha256(&row_facts))]);
            old_independent.require_segment_manifest(field, &old.segment_manifest.as_ref().unwrap().bytes).unwrap();
            let old_extent = qualification_extent(&old, &old_independent, field, &root).await;
            let base_facts = ManagedBlobParentExpectation {
                membership: &old_intent, version: 1, rows: 4, manifest_sha256: old.manifest_sha256,
                physical_schema_sha256: old.physical_schema_sha256,
                semantic_schema_sha256: old.semantic_schema_sha256,
                field_id: old.qualified_blob_field_id().unwrap(),
                rows_digest: ObservedManagedBlobCandidate::rows_sha256(&row_facts),
                segment_root: None,
                tree_root: None,
                metadata_budget: 4 * 1024 * 1024,
            };
            // Compare the new bounded accepted scope against the original
            // point-read owner on genuine SDK-created retained descriptors.
            let session = SnapshotReadSession::open(SnapshotReadInput {
                membership: ReadMembership::CatalogV3 { id: old_intent.clone(),
                    schema_identity: SemanticSchemaIdentityV3::from_digest(old.semantic_schema_sha256) },
                version: old.manifest.version, manifest_sha256: old.manifest_sha256,
                manifest: manifest.clone(), dataset_root: root.clone(), bases: HashMap::new(),
                objects: retained.clone(),
            }, 4, 4 * 1024 * 1024, MAX_BATCH_BYTES).await.unwrap();
            let scope = session.managed_blob_rows().await.unwrap();
            // Even a predecoded scope charges the original inline metadata
            // when preparing each individual descriptor.
            assert!(scope.resolve(2, &MetadataReadBudget::new(0)).is_err());
            let field = old.qualified_blob_field_id().unwrap();
            for (id, address) in stable_blob_row_addresses(&old.manifest.fragments, 4)
                    .unwrap().into_iter().enumerate() {
                let address = address.unwrap();
                let point = session.prepare_blob_at(old.manifest_sha256, address.fragment_id,
                    address.offset, id as u64, field).await.unwrap();
                let bounded = session.prepare_managed_blob_at(&scope, id as u64, field).await.unwrap();
                assert_eq!(point.as_ref().map(|item| item.selection()),
                    bounded.as_ref().map(|item| item.selection()));
                assert_eq!(point.as_ref().map(|item| item.requirement()),
                    bounded.as_ref().map(|item| item.requirement()));
            }
            assert!(session.prepare_managed_blob_at(&scope, 4, field).await.is_err());
            assert!(session.prepare_managed_blob_at(&scope, 0, -1).await.is_err());
            let other = SnapshotReadSession::open(SnapshotReadInput {
                membership: ReadMembership::CatalogV3 { id: old_intent.clone(),
                    schema_identity: SemanticSchemaIdentityV3::from_digest(old.semantic_schema_sha256) },
                version: old.manifest.version, manifest_sha256: old.manifest_sha256,
                manifest: manifest.clone(), dataset_root: root.clone(), bases: HashMap::new(),
                objects: retained.clone(),
            }, 4, 4 * 1024 * 1024, MAX_BATCH_BYTES).await.unwrap();
            // Identical receipt bytes are not a second session's row admission.
            assert!(other.prepare_managed_blob_at(&scope, 2, field).await.is_err());
            let mut parent = ManagedBlobParent::reopen(root.clone(), manifest, retained, &base_facts).await.unwrap();
            let next_intent = "2b".repeat(32);
            let next_tx = Uuid::new_v4();
            let next = prepare_managed_blob_append(&std::env::temp_dir(), ordinary_media(false),
                8 * 1024 * 1024, 16 * 1024 * 1024, 4 * 1024 * 1024, &next_intent,
                next_tx, 2000, &parent).await.unwrap();
            let next_independent = reopen_qualification_tree(&next, Some(&parent), next_tx, 2000).await.unwrap();
            let mut all_facts = row_facts.clone();
            all_facts.extend(row_facts.iter().cloned());
            let next_expected = qualification_tree_facts(field, &all_facts);
            assert_eq!(next.tree_proofs.get(&field), Some(&next_expected));
            assert_eq!(next_independent.tree_proofs.get(&field), Some(&next_expected));
            assert_eq!(next_independent.field_rows().unwrap(), vec![(field,
                ObservedManagedBlobCandidate::rows_sha256(&all_facts))]);
            next_independent.require_segment_manifest(field, &next.segment_manifest.as_ref().unwrap().bytes).unwrap();
            let next_extent = qualification_extent(&next, &next_independent, field, &root).await;
            // Both versions are partial tails: the successor independently
            // re-observed the original rows and may not reuse the old receipt.
            assert_eq!(old_extent.scope, next_extent.scope);
            assert_ne!(old.stage.root(), next.stage.root());
            assert_ne!(old_extent.children[0].receipt, next_extent.children[0].receipt);
            assert_ne!(old_extent.children[0].proof, next_extent.children[0].proof);
            assert_ne!(old_extent.children[0].content, next_extent.children[0].content);

            // Independently reopen all old bounded members only for the
            // historical conversion fixture. New append membership is proven
            // by absent paths against the authenticated prior commitment.
            use super::super::member_root::{Append, Reference};
            let mut retained_members = qualification_member_roster(&old, None, &root).await;
            let old_intent = retained_members[0].created_intent;
            let old_roster=Reference::build(old_extent.scope,1,old_intent,&retained_members).unwrap();
            let old_seal=old_roster.root.commitment();
            for member in &retained_members {
                let proof=old_roster.prove(&member.relative_path).unwrap();
                assert!(old_roster.root.verify(old_extent.scope,1,old_intent,old_seal,member,&proof));
            }
            let new_members=qualification_member_roster(&next,Some(&parent),&root).await;
            qualification_member_pages(&old,&next,old_extent.scope,&retained_members,&new_members).await;
            let new_intent=new_members[0].created_intent;
            let mut append=Append::begin(&old_roster.root,old_seal,2,new_intent).unwrap();
            for member in new_members {
                let independent=Reference::build(old_extent.scope,2,new_intent,&retained_members).unwrap();
                let proof=independent.prove(&member.relative_path).unwrap();
                assert!(append.add(&member,&proof).is_some());
                assert!(append.add(&member,&proof).is_none());
                retained_members.push(member);
            }
            let independent=Reference::build(old_extent.scope,2,new_intent,&retained_members).unwrap();
            let final_root=append.finish().unwrap();
            assert_eq!(final_root,independent.root);
            let new_seal=final_root.commitment();
            for member in &retained_members {
                let proof=independent.prove(&member.relative_path).unwrap();
                assert!(final_root.verify(old_extent.scope,2,new_intent,new_seal,member,&proof));
                let mut wrong=member.clone();wrong.receipt[0]^=1;
                assert!(!final_root.verify(old_extent.scope,2,new_intent,new_seal,&wrong,&proof));
            }



            assert_eq!(next.manifest.version, 2);
            assert_eq!(next.manifest.next_row_id, 8);
            assert!(next.manifest.fragments.iter().take(old.manifest.fragments.len())
                .eq(old.manifest.fragments.iter()));
            assert_eq!(next.physical_schema_sha256, old.physical_schema_sha256);
            assert_eq!(next.semantic_schema_sha256, old.semantic_schema_sha256);
            assert!(next.transaction_relative_path.starts_with("_transactions/1-"));
            assert!(next.members.iter().all(|member| old.members.iter()
                .all(|prior| prior.relative_path != member.relative_path)));
            assert_eq!(parent.manifest.version, 1);
            let original_parent_digest = parent.rows_digest;
            parent.rows_digest.as_mut().unwrap()[0] ^= 1;
            let rejected = prepare_managed_blob_append(&std::env::temp_dir(), ordinary_media(false),
                8 * 1024 * 1024, 16 * 1024 * 1024, 4 * 1024 * 1024, &"2d".repeat(32),
                Uuid::new_v4(), 2100, &parent).await;
            parent.rows_digest = original_parent_digest;
            let error = rejected.err().expect("Incorrect inherited digest must reject APPEND");
            assert!(error.to_string().contains("independently observed inherited row seal"));
            assert_eq!(parent.manifest.version, 1);

            let mut prior_segments = super::super::row_segment_seal::RowSegmentSeal::new(
                parent.field_id, row_facts.len() as u64).unwrap();
            for fact in &row_facts {
                prior_segments.push(fact.as_ref().map(|fact| (fact.size, &fact.digest))).unwrap();
            }
            let prior_segments = prior_segments.finish().unwrap();
            let mut wrong_segments = prior_segments;
            wrong_segments.1[0] ^= 1;
            parent.segment_root = Some(wrong_segments);
            let rejected = prepare_managed_blob_append(&std::env::temp_dir(), ordinary_media(false),
                8 * 1024 * 1024, 16 * 1024 * 1024, 4 * 1024 * 1024, &"2e".repeat(32),
                Uuid::new_v4(), 2200, &parent).await;
            assert!(rejected.err().expect("Incorrect inherited segment root must reject APPEND")
                .to_string().contains("independently observed inherited segment root"));
            assert_eq!(parent.manifest.version, 1);
            parent.segment_root = Some(prior_segments);
            let prior_tree = old.tree_root(field).unwrap();
            let mut wrong_tree = prior_tree;
            wrong_tree.1[0] ^= 1;
            parent.tree_root = Some(wrong_tree);
            let rejected = prepare_managed_blob_append(&std::env::temp_dir(), ordinary_media(false),
                8 * 1024 * 1024, 16 * 1024 * 1024, 4 * 1024 * 1024, &"2f".repeat(32),
                Uuid::new_v4(), 2300, &parent).await;
            assert!(rejected.err().expect("Incorrect inherited tree root must reject APPEND")
                .to_string().contains("independently observed inherited tree root"));
            parent.tree_root = Some(prior_tree);

            // Actual private generated-stage part and concat over the same
            // retained parent. The selected managed source is its own
            // immutable original carrier; the Arrow cell carries no payload.
            let member = old.members.iter().find(|member| member.relative_path.starts_with("_blobs/"))
                .unwrap();
            let source = old.objects[&member.relative_path].clone();
            let length = 2 * 1024 * 1024 - 29;
            let digest = Sha256::digest(vec![7u8; length as usize]).into();
            let media_budget = MetadataReadBudget::new(length * 2);
            let schema = ordinary_media(false).schema();
            let DataType::Struct(fields) = schema.field(1).data_type() else { unreachable!() };
            let logical = StructArray::new(fields.clone(), vec![
                Arc::new(LargeBinaryArray::from_iter([None::<&[u8]>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ], Some(NullBuffer::from(vec![true])));
            let input = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from(vec![4])), Arc::new(logical),
            ]).unwrap();
            let resolved_intent = "3c".repeat(32);
            let resolved = prepare_managed_blob_append_resolved(&std::env::temp_dir(),
                Box::new(RecordBatchIterator::new(vec![Ok(input.clone())], schema.clone())),
                1024 * 1024, 16 * 1024 * 1024, 4 * 1024 * 1024,
                &resolved_intent, Uuid::new_v4(), 3000, &parent, RetainedBlobAppendInput {
                    source: ResolvedManagedBlobSource { external_path: None, row: 0, object: source, offset: 17, length, sha256: digest },
                    budget: media_budget.clone(),
                }).await.unwrap();
            assert_eq!(resolved.manifest.version, 2);
            assert_eq!(resolved.manifest.next_row_id, 5);
            assert_eq!(media_budget.remaining(), 0);
            assert!(resolved.manifest.fragments.iter().take(old.manifest.fragments.len())
                .eq(old.manifest.fragments.iter()));
            assert_eq!(resolved.members.iter().filter(|member| member.relative_path.starts_with("data/")).count(), 1);
            assert_eq!(resolved.members.iter().filter(|member| member.relative_path.starts_with("_blobs/")).count(), 1);
            assert!(resolved.members.iter().all(|member| old.members.iter()
                .all(|prior| prior.relative_path != member.relative_path)));
            assert!(resolved.stage.seal().unwrap().len() > resolved.members.len());
            resolved.retire_stage().unwrap();

            // Private SDK oracle only. Model the authenticated receipt separately
            // from the content hash so a same-byte replacement cannot pass.
            let held = old.objects[&member.relative_path].clone().with_blob_receipt([42; 32]);
            let key = (None, held.location().clone());
            *parent.receipts.get_mut(&key).unwrap() = held.clone();
            for receipt in [[42; 32], [43; 32]] {
                let budget = MetadataReadBudget::new(length);
                let candidate = prepare_managed_blob_append_resolved(&std::env::temp_dir(),
                    Box::new(RecordBatchIterator::new(vec![Ok(input.clone())], schema.clone())),
                    1024 * 1024, 16 * 1024 * 1024, 4 * 1024 * 1024,
                    &"4d".repeat(32), Uuid::new_v4(), 4000, &parent, RetainedBlobAppendInput {
                        source: ResolvedManagedBlobSource { external_path: Some(member.relative_path.clone()),
                            row: 0, object: held.clone().with_blob_receipt(receipt), offset: 17, length, sha256: digest },
                        budget: budget.clone(),
                    }).await;
                if receipt != [42; 32] {
                    let error = candidate.err().expect("a changed version must not resolve");
                    assert!(error.to_string().contains("original retained S3 receipt"), "{error}");
                    continue;
                }
                let candidate = candidate.unwrap();
                assert_eq!(candidate.manifest.next_row_id, 5);
                assert_eq!(budget.remaining(), 0);
                assert_eq!(candidate.members.len(), 1);
                assert!(candidate.members[0].relative_path.starts_with("data/"));
                assert!(candidate.members[0].bytes < length);
                candidate.retire_stage().unwrap();
            }
            // Source owner is still independent and re-openable after the
            // new candidate is generated. No provider commit is attempted.
            for member in &old.members {
                let actual = old.objects.get(&member.relative_path).unwrap();
                assert_eq!(digest_object(actual).await.unwrap(), member.sha256);
            }
        });
    }

    /// Isolated official SDK proof for a completed payload larger than the entire
    /// inline Arrow batch allowance. It does not qualify the Pangrova source
    /// authority, external URI admission, provider transfer or distributed commit.
    #[test]
    fn official_sdk_uploaded_blob_part_preserves_exact_append_history_with_bounded_batches() {
        sdk_payload_append(false);
    }

    #[test]
    fn official_sdk_exact_held_range_copies_large_blob_with_bounded_arrow_and_preserves_history() {
        sdk_payload_append(true);
    }

    fn sdk_payload_append(copy_from_exact_range: bool) {
        use std::io::Write;
        use lance::{Dataset, blob::{BlobDescriptorArrayBuilder, BlobWriteSources},
            dataset::{CommitBuilder, DataFileTarget}};
        use lance_file::writer::FileWriterOptions;
        use lance_table::format::Fragment;

        struct FixtureRoot(std::path::PathBuf);
        impl Drop for FixtureRoot {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        const PAYLOAD: u64 = 48 * 1024 * 1024 + 17;
        const WINDOW: usize = 64 * 1024;
        let directory = FixtureRoot(std::env::temp_dir().join(format!(
            "pangrova-official-uploaded-blob-{}", Uuid::new_v4())));
        std::fs::create_dir(&directory.0).unwrap();
        let dataset_path = directory.0.join("dataset");
        let dataset_uri = dataset_path.to_str().unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap();
        runtime.block_on(async {
            let initial = ordinary_media(false);
            let logical_schema = initial.schema();
            let base = Arc::new(Dataset::write(initial, dataset_uri, Some(WriteParams {
                mode: WriteMode::Create,
                data_storage_version: Some(LanceFileVersion::V2_2),
                enable_stable_row_ids: true,
                ..Default::default()
            })).await.unwrap());
            assert_eq!(base.manifest.version, 1);
            assert_eq!(base.manifest.next_row_id, 4);
            assert!(base.manifest.has_managed_blobs());
            let inherited = base.manifest.fragments.iter().flat_map(|fragment|
                fragment.files.iter().map(|file| file.path.clone())).collect::<Vec<_>>();

            // Supply an actually completed local immutable upload, never a raw
            // user URI or a LargeBinary containing the large payload.
            let relative = "_blobs/fixture/attempt-one/value.payload";
            let upload = if copy_from_exact_range { directory.0.join("held-source.payload") }
                else { dataset_path.join(relative) };
            let source_offset = if copy_from_exact_range { 137 } else { 0 };
            std::fs::create_dir_all(upload.parent().unwrap()).unwrap();
            let mut window = [0u8; WINDOW];
            let mut digest = Sha256::new();
            let mut offset = 0u64;
            let mut file = std::fs::OpenOptions::new().write(true).create_new(true)
                .open(&upload).unwrap();
            if copy_from_exact_range { file.write_all(&[23u8; 137]).unwrap(); }
            while offset < PAYLOAD {
                let count = (PAYLOAD - offset).min(WINDOW as u64) as usize;
                for (index, value) in window[..count].iter_mut().enumerate() {
                    *value = ((offset + index as u64) % 251) as u8;
                }
                file.write_all(&window[..count]).unwrap();
                digest.update(&window[..count]);
                offset += count as u64;
            }
            if copy_from_exact_range { file.write_all(&[31u8; 127]).unwrap(); }
            file.sync_all().unwrap();
            drop(file);
            let expected: [u8; 32] = digest.finalize().into();
            let original_length = PAYLOAD + if copy_from_exact_range { 264 } else { 0 };
            assert_eq!(std::fs::metadata(&upload).unwrap().len(), original_length);

            let source_budget = MetadataReadBudget::new(PAYLOAD * 2);
            let (batch, sources) = if copy_from_exact_range {
                // The held local fixture object has an actual observed
                // immutable identity; no URI-to-provider resolution occurs.
                // Production must provide a historical provider receipt.
                let path = Path::from_absolute_path(&upload).unwrap();
                let store = Arc::new(object_store::local::LocalFileSystem::new());
                let receipt = observe(store.as_ref(), &path, None).await.unwrap();
                let exact = ExactObject::new(store, receipt,
                    crate::storage::joined_owner::JOINED_RANGE_BYTES).unwrap();
                let DataType::Struct(fields) = logical_schema.field(1).data_type() else { unreachable!() };
                let logical = StructArray::new(fields.clone(), vec![
                    Arc::new(LargeBinaryArray::from_iter([None, None, Some(b"".as_slice())])),
                    Arc::new(StringArray::from(vec![None::<&str>; 3])),
                ], Some(NullBuffer::from(vec![true, false, true])));
                let input = RecordBatch::try_new(logical_schema.clone(), vec![
                    Arc::new(Int64Array::from(vec![4, 5, 6])), Arc::new(logical),
                ]).unwrap();
                let (prepared, sources, facts) = prepare_resolved_blob_batch(input,
                    vec![ResolvedManagedBlobSource { external_path: None, row: 0, object: exact,
                        offset: source_offset, length: PAYLOAD, sha256: expected }],
                    &source_budget, 0).await.unwrap();
                assert_eq!(facts, vec![Some(MediaFact { size: PAYLOAD, digest: expected }),
                    None, Some(MediaFact { size: 0, digest: Sha256::digest([]).into() })]);
                assert_eq!(source_budget.remaining(), PAYLOAD);
                (prepared, sources)
            } else {
                // The official SDK resolves only this actual completed
                // destination object, not a payload embedded in Arrow.
                let mut sources = BlobWriteSources::default();
                let mut descriptors = BlobDescriptorArrayBuilder::for_field(logical_schema.field(1)).unwrap();
                descriptors.push(sources.add_uploaded_blob(Path::parse(relative).unwrap(), PAYLOAD).unwrap()).unwrap();
                descriptors.push_null().unwrap();
                descriptors.push_inline(bytes::Bytes::new()).unwrap();
                let (field, array) = descriptors.finish().unwrap().into_parts();
                let schema = Arc::new(Schema::new_with_metadata(
                    vec![logical_schema.field(0).clone(), field], logical_schema.metadata().clone()));
                let batch = RecordBatch::try_new(schema,
                    vec![Arc::new(Int64Array::from(vec![4, 5, 6])), array]).unwrap();
                (batch, sources)
            };
            assert!(batch.get_array_memory_size() < 1024 * 1024);
            let target = DataFileTarget::new(None, Arc::new(base.schema().clone()),
                ConcreteFileVersion::V2_2).unwrap();
            let options = FileWriterOptions {
                data_cache_bytes: Some(1024 * 1024),
                max_page_bytes: Some(1024 * 1024),
                keep_original_array: Some(false),
            };
            let part = base.write_data_file_part_with_blob_sources(&target, None,
                futures::stream::iter([Ok((batch, sources))]), options).await.unwrap();
            assert_eq!(part.num_rows(), 3);
            assert!(part.size_bytes() < 4 * 1024 * 1024);
            if copy_from_exact_range { assert_eq!(source_budget.remaining(), 0); }
            let data_file = base.concat_data_file_parts(&target, &[part]).await.unwrap();
            assert_eq!(base.latest_version_id().await.unwrap(), 1);

            // SDK commit is confined to the isolated local fixture; the
            // Pangrova production owner must independently supply its CAS.
            let mut fragment = Fragment::new(0).with_physical_rows(3);
            fragment.files.push(data_file);
            let operation = Operation::Append { fragments: vec![fragment] };
            validate_operation(Some(base.manifest.as_ref()), &operation).unwrap();
            let transaction = TransactionBuilder::new(1, operation)
                .uuid(Uuid::new_v4().hyphenated().to_string()).build();
            let appended = Arc::new(CommitBuilder::new(base.clone())
                .with_max_retries(0).execute(transaction).await.unwrap());
            assert_eq!(appended.manifest.version, 2);
            assert_eq!(appended.manifest.next_row_id, 7);
            assert!(appended.manifest.has_managed_blobs());
            assert_eq!(appended.manifest.fragments.iter().take(base.manifest.fragments.len())
                .flat_map(|fragment| fragment.files.iter().map(|file| file.path.clone()))
                .collect::<Vec<_>>(), inherited);
            target.finish(&appended).await.unwrap();
            assert_eq!(std::fs::metadata(&upload).unwrap().len(), original_length);

            let mut actual = appended.take_blobs_by_indices(&[4, 5, 6], "payload").await.unwrap();
            let large = actual[0].take().unwrap();
            assert_eq!(large.size(), PAYLOAD);
            assert!(actual[1].is_none());
            let empty = actual[2].take().unwrap();
            assert_eq!(empty.size(), 0);
            let mut observed = Sha256::new();
            let mut position = 0u64;
            while position < PAYLOAD {
                let end = (position + WINDOW as u64).min(PAYLOAD);
                let range = large.read_range(position..end).await.unwrap();
                assert_eq!(range.len() as u64, end - position);
                observed.update(range);
                position = end;
            }
            assert_eq!(<[u8; 32]>::from(observed.finalize()), expected);
            large.close().await.unwrap();
            empty.close().await.unwrap();

            // Reopen the original immutable history instead of reading latest.
            let history = Arc::new(appended.checkout_version(1).await.unwrap());
            assert_eq!(history.manifest.version, 1);
            assert_eq!(history.manifest.next_row_id, 4);
            let mut before = history.take_blobs_by_indices(&[0, 1, 2, 3], "payload").await.unwrap();
            assert!(before[0].is_none());
            let old_empty = before[1].take().unwrap();
            let old_inline = before[2].take().unwrap();
            let old_managed = before[3].take().unwrap();
            assert_eq!(old_empty.size(), 0);
            assert_eq!(old_inline.read_range(0..3).await.unwrap().as_ref(), b"abc");
            assert_eq!(old_managed.size(), 2 * 1024 * 1024);
            assert_eq!(old_managed.read_range(64 * 1024..128 * 1024).await.unwrap().as_ref(),
                &[7u8; WINDOW]);
            for handle in [old_empty, old_inline, old_managed] {
                handle.close().await.unwrap();
            }
        });
    }

    #[test]
    fn actual_sdk_target_schema_matches_explicit_logical_input_observation() {
        let ordinary = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Struct(vec![
                Field::new("data", DataType::Binary, true),
                Field::new("uri", DataType::Utf8, true),
            ].into()), true),
        ]);
        let (logical, target) = managed_blob_input_schema(&ordinary, &["payload".into()]).unwrap();
        let ordinary_digest = crate::read::physical_file::physical_shape_digest(&ordinary).unwrap();
        assert_ne!(target, ordinary_digest);
        assert_eq!(logical.field(1).metadata().get("ARROW:extension:name").unwrap(), "lance.blob.v2");
        let source = ordinary_media(false);
        // The ordinary media fixture has an explicit inline threshold, which
        // changes semantic metadata but not this physical target shape.
        assert_eq!(source.schema().field(1).data_type(), logical.field(1).data_type());
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap();
        runtime.block_on(async {
            let prepared = prepare_managed_blob_create(&std::env::temp_dir(), source,
                16 * 1024 * 1024, 32 * 1024 * 1024, 8 * 1024 * 1024,
                &"8".repeat(64), Uuid::new_v4(), 123_456).await.unwrap();
            assert_eq!(prepared.physical_schema_sha256, target);
        });
    }

    #[test]
    fn multiple_declared_media_fields_share_one_sdk_schema_and_preserve_ordinary_columns() {
        let fields: arrow_schema::Fields = vec![Field::new("data", DataType::Binary, true),
            Field::new("uri", DataType::Utf8, true)].into();
        let ordinary = Schema::new(vec![Field::new("camera", DataType::Struct(fields.clone()), true),
            Field::new("ordinary", DataType::Struct(fields.clone()), true),
            Field::new("audio", DataType::Struct(fields), true)]);
        let names = ["camera".into(), "audio".into()];
        let (logical, target) = managed_blob_input_schema(&ordinary, &names).unwrap();
        assert_eq!(managed_schema_fields(&logical).unwrap(), [0, 2]);
        assert_eq!(logical.field(1), ordinary.field(1));
        let sdk = lance_core::datatypes::Schema::try_from(&logical).unwrap();
        assert_eq!(target, crate::read::physical_file::physical_shape_digest(&Schema::from(&sdk)).unwrap());
        assert!(managed_blob_input_schema(&ordinary, &["audio".into(), "camera".into()]).is_err());
        assert!(managed_blob_input_schema(&ordinary, &["audio".into(), "audio".into()]).is_err());
    }

    fn two_media_fields() -> Box<dyn RecordBatchReader + Send> {
        let mut input = ordinary_media(false);
        let schema = input.schema();
        let original = input.next().unwrap().unwrap();
        let second_data = LargeBinaryArray::from_iter([
            Some(b"second".as_slice()), None, Some(b"".as_slice()), Some(b"other payload".as_slice()),
        ]);
        let DataType::Struct(children) = schema.field(1).data_type() else { panic!("Fixture must use Blob ROW"); };
        let second = StructArray::new(children.clone(),
            vec![Arc::new(second_data), Arc::new(StringArray::from(vec![None::<&str>; 4]))],
            Some(NullBuffer::from(vec![true, false, true, true])));
        // Preserve a same-shaped ordinary ROW without promoting it to Blob.
        let ordinary = Field::new("ordinary", schema.field(1).data_type().clone(), true);
        let second_field = Field::new("audio", schema.field(1).data_type().clone(), true)
            .with_metadata(schema.field(1).metadata().clone());
        let schema = Arc::new(Schema::new_with_metadata(
            vec![schema.field(0).clone(), schema.field(1).clone(), ordinary, second_field],
            schema.metadata().clone()));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            original.column(0).clone(), original.column(1).clone(),
            original.column(1).clone(), Arc::new(second),
        ]).unwrap();
        Box::new(RecordBatchIterator::new(vec![Ok(batch.slice(0, 2)), Ok(batch.slice(2, 2))], schema))
    }

    #[test]
    fn fact_capacity_counts_cells_not_only_rows() {
        assert!(media_fact_capacity(MAX_ROWS, 1));
        assert!(media_fact_capacity(MAX_ROWS / 2, 2));
        assert!(!media_fact_capacity(MAX_ROWS / 2 + 1, 2));
        assert!(!media_fact_capacity(MAX_ROWS, usize::MAX));
        assert!(!media_fact_capacity(1, 0));
    }

    #[test]
    fn actual_sdk_private_stage_observes_each_declared_field_without_publication() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap();
        runtime.block_on(async {
            let singleton = prepare_managed_blob_create(&std::env::temp_dir(), two_media_fields(),
                16 * 1024 * 1024, 32 * 1024 * 1024, 8 * 1024 * 1024,
                &"9".repeat(64), Uuid::new_v4(), 123_987).await;
            assert!(singleton.is_err());
            let prepared = prepare_managed_blob_create_fields(&std::env::temp_dir(), two_media_fields(),
                16 * 1024 * 1024, 32 * 1024 * 1024, 8 * 1024 * 1024,
                &"9".repeat(64), Uuid::new_v4(), 123_988).await.unwrap();
            // Preparation compares the reopened media facts to both original
            // input columns before returning. The ordinary field is excluded.
            assert_eq!(prepared.manifest.version, 1);
            assert_eq!(prepared.manifest.next_row_id, 4);
            let fields: Vec<_> = prepared.manifest.schema.fields.iter()
                .filter(|field| field.is_blob_v2()).map(|field| (field.name.as_str(), field.id)).collect();
            assert_eq!(fields.iter().map(|(name, _)| *name).collect::<Vec<_>>(), vec!["payload", "audio"]);
            assert_eq!(fields.iter().map(|(_, id)| *id).collect::<Vec<_>>(), prepared.blob_field_ids);
            assert!(prepared.qualified_blob_field_id().is_err());
            prepared.retire_stage().unwrap();
        });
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
            assert_eq!(actual_schema.metadata().get(MANAGED_BLOBS_META_KEY).map(String::as_str), Some("true"));
            let transaction = pb::Transaction::decode(prepared.transaction_bytes.as_slice()).unwrap();
            let Some(pb::transaction::Operation::Overwrite(encoded_create)) = transaction.operation.as_ref() else {
                panic!("Official managed Blob CREATE must serialize an Overwrite transaction");
            };
            assert!(encoded_create.schema_metadata.is_empty());
            let decoded = Transaction::try_from(transaction).unwrap();
            let Operation::Overwrite { schema, .. } = decoded.operation else {
                panic!("Official managed Blob CREATE must retain its transaction fields");
            };
            assert!(schema.metadata.is_empty());
            assert_eq!(schema.fields, prepared.manifest.schema.fields);
            assert_eq!(prepared.physical_schema_sha256, crate::read::physical_file::physical_shape_digest(&actual_schema).unwrap());
            assert_eq!(prepared.semantic_schema_sha256, SemanticSchemaIdentityV3::from_arrow(&actual_schema).digest());
            // The full schema identity retains the original manifest-level
            // policy even though the transaction representation does not.
            let fields_only = Schema::new(actual_schema.fields().clone());
            assert_ne!(prepared.semantic_schema_sha256, SemanticSchemaIdentityV3::from_arrow(&fields_only).digest());
            assert_ne!(prepared.physical_schema_sha256, prepared.semantic_schema_sha256);
            assert!(prepared.manifest.schema.fields.iter().any(|field|
                field.id == prepared.qualified_blob_field_id().unwrap() && field.name == "payload" && field.is_blob_v2()));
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

    #[test]
    fn actual_sdk_reopens_complete_candidate_after_original_stage_retirement() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap();
        runtime.block_on(async {
            let intent = "a".repeat(64);
            let transaction_id = Uuid::new_v4();
            let prepared = prepare_managed_blob_create(&std::env::temp_dir(), ordinary_media(true),
                16 * 1024 * 1024, 32 * 1024 * 1024, 8 * 1024 * 1024,
                &intent, transaction_id, 123_789).await.unwrap();
            let original = ManagedBlobCandidateExpectation {
                external: None,
                intent: &intent, transaction_id, timestamp_nanos: 123_789, rows: 4,
                manifest_sha256: prepared.manifest_sha256, transaction_sha256: prepared.transaction_sha256,
                physical_schema_sha256: prepared.physical_schema_sha256,
                semantic_schema_sha256: prepared.semantic_schema_sha256, blob_field_ids: prepared.blob_field_ids.clone(),
                metadata_budget: 8 * 1024 * 1024,
            };
            // Copy ordinary members into a distinct object owner and relative
            // root, then independently re-open its exact receipts. No original
            // live SDK stage handle is needed by the candidate observer.
            let destination = Arc::new(object_store::memory::InMemory::new());
            let root = Path::parse("separate-retained-root").unwrap();
            let manifest_path = root.clone().join("_pangrova").join("prepared").join(format!("{intent}.manifest"));
            let transaction_path = Path::parse(format!("{root}/{}", prepared.transaction_relative_path)).unwrap();
            destination.put(&manifest_path, prepared.manifest_bytes.clone().into()).await.unwrap();
            destination.put(&transaction_path, prepared.transaction_bytes.clone().into()).await.unwrap();
            let mut objects = HashMap::new();
            for member in &prepared.members {
                let mut output = Vec::new();
                while (output.len() as u64) < member.bytes {
                    let remaining = member.bytes - output.len() as u64;
                    let bytes = prepared.read_member_range(&member.relative_path, output.len() as u64,
                        remaining.min(CHUNK as u64) as usize).await.unwrap();
                    output.extend_from_slice(&bytes);
                }
                let path = Path::parse(format!("{root}/{}", member.relative_path)).unwrap();
                destination.put(&path, output.into()).await.unwrap();
                let stat = observe(destination.as_ref(), &path, None).await.unwrap();
                let exact = ExactObject::new(destination.clone(), stat, 4 * 1024 * 1024).unwrap();
                assert_eq!(digest_object(&exact).await.unwrap(), member.sha256);
                objects.insert((None, path), exact);
            }
            let manifest_stat = observe(destination.as_ref(), &manifest_path, None).await.unwrap();
            let transaction_stat = observe(destination.as_ref(), &transaction_path, None).await.unwrap();
            let manifest = ExactObject::new(destination.clone(), manifest_stat, 4 * 1024 * 1024).unwrap();
            let transaction = ExactObject::new(destination, transaction_stat, 4 * 1024 * 1024).unwrap();
            prepared.retire_stage().unwrap();
            drop(prepared);
            let observed = observe_managed_blob_candidate_with_parent(&root, manifest, transaction, objects,
                &original, None).await.unwrap();
            assert_eq!(observed.manifest.next_row_id, 4);
            assert_eq!(observed.first_row, 0);
            let facts = observed.field_rows().unwrap();
            assert_eq!(facts.len(), 1);
            assert_eq!(facts[0].0, original.blob_field_ids[0]);
            assert_eq!(crate::write::write_identity::hex_digest(&facts[0].1),
                "54c97892cb79c438af5f02838591405d857ca7a981da5e12f37b6acca6662d60");
            assert_eq!(observed.media.values().next().unwrap(), &vec![None,
                Some(MediaFact { size: 0, digest: Sha256::digest(b"").into() }),
                Some(MediaFact { size: 3, digest: Sha256::digest(b"abc").into() }),
                Some(MediaFact { size: 2 * 1024 * 1024, digest: Sha256::digest(vec![7; 2 * 1024 * 1024]).into() }),
            ]);
        });
    }

}
