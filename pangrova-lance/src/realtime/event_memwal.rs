//! The official Lance MemWAL event publication component. The caller owns the
//! existing COMMITTING intent, exact dataset/partition lease and source range.
//! This component neither issues tasks nor acknowledges source offsets.
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::Future,
    sync::Arc,
    time::Duration,
};

use arrow_array::{Array, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;
use futures::TryStreamExt;
use lance::{
    dataset::mem_wal::{scanner::DatasetCache, DatasetMemWalExt, LsmScanner, ShardManifestStore, ShardSnapshot,
        ShardWriterConfig},
    Dataset,
};
use lance_core::{datatypes::LANCE_UNENFORCED_PRIMARY_KEY, Error, Result};
use lance_io::object_store::{ObjectStore as LanceStore, ObjectStoreRegistry};
use lance_table::system_index::mem_wal::ShardManifest;
use object_store::path::Path;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{canonical::pangrova::protocol::v2::AcceptedSourceSnapshotRef,
    write::managed, storage::execution_context::StorageContext};

const EVENT_KEY: &str = "event_id";
pub(crate) const MAX_EVENTS: usize = 10_000;
const POINT_LOOKUP_KEYS: usize = 128;
const MAX_EVENT_BYTES: usize = 64 * 1024 * 1024;

fn invalid(message: &str) -> Error {
    Error::invalid_input(message.to_owned())
}

/// Positive independent reopen facts. Not an acknowledgement or a base-table
/// snapshot: the original commit coordinator joins these with its source range.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct EventPublication {
    pub(crate) base_version: u64,
    pub(crate) shard_version: u64,
    pub(crate) writer_epoch: u64,
    pub(crate) matched_rows: usize,
    pub(crate) inserted_rows: usize,
}

/// The immutable original stage extent. Every decoded source record remains whole,
/// even when control records leave gaps between its offsets.
#[derive(Clone, Copy)]
pub(crate) struct OriginalFragmentExtent {
    pub(crate) rows: usize,
    pub(crate) first_offset: i64,
    pub(crate) last_offset_exclusive: i64,
}

impl OriginalFragmentExtent {
    fn require_batch(self, batch: &RecordBatch) -> Result<()> {
        if self.rows == 0 || self.rows > MAX_EVENTS || batch.num_rows() != self.rows
            || self.first_offset < 0 || self.last_offset_exclusive <= self.first_offset {
            return Err(invalid("Original event fragment row extent differs from its journal"));
        }
        let offsets = column::<Int64Array>(batch, "offset")?;
        let ordinals = column::<Int32Array>(batch, "decode_ordinal")?;
        let mut previous_offset: Option<i64> = None;
        let mut previous_ordinal: i32 = 0;
        for row in 0..self.rows {
            if offsets.is_null(row) || ordinals.is_null(row) {
                return Err(invalid("Original event record position is absent"));
            }
            let offset = offsets.value(row);
            let ordinal = ordinals.value(row);
            if offset < self.first_offset || offset >= self.last_offset_exclusive {
                return Err(invalid("Original event position differs from its staged extent"));
            }
            match previous_offset {
                None if offset == self.first_offset && ordinal == 0 => {}
                Some(previous) if offset == previous
                    && previous_ordinal.checked_add(1) == Some(ordinal) => {}
                Some(previous) if offset > previous && ordinal == 0 => {}
                _ => return Err(invalid("Original event source record is incomplete or out of order")),
            }
            previous_offset = Some(offset);
            previous_ordinal = ordinal;
        }
        if previous_offset.and_then(|offset| offset.checked_add(1)) != Some(self.last_offset_exclusive) {
            return Err(invalid("Original event fragment final position differs from its journal"));
        }
        Ok(())
    }
}

/// One bounded, already admitted source partition. A source event key is the
/// canonical digest of its physical incarnation, topic, partition, offset and
/// decode ordinal. The owning catalog assigns the same shard to every event of
/// that partition across retries; the SDK stores and fences the shard itself.
pub(crate) async fn publish_events<F, Fut>(
    dataset: &Dataset,
    base_path: &Path,
    shard: Uuid,
    expected: RecordBatch,
    extent: OriginalFragmentExtent,
    memory_bytes: usize,
    deadline_epoch_ms: u64,
    mut reopen: F,
) -> Result<EventPublication>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Arc<Dataset>>>,
{
    if memory_bytes == 0 || memory_bytes > MAX_EVENT_BYTES {
        return Err(invalid("Invalid admitted MemWAL memory grant"));
    }
    require_table(dataset, &expected)?;
    extent.require_batch(&expected)?;
    let expected_keys = event_positions(&expected, memory_bytes, shard)?;
    let details = dataset.mem_wal_index_details().await?
        .ok_or_else(|| invalid("Realtime event table has no official MemWAL"))?;
    if !details.sharding_specs.is_empty() {
        return Err(invalid("Realtime event table requires original source-partition routing"));
    }
    // Bound SDK buffers independently of the caller's existing Arrow grant.
    // Production admission must additionally account for SDK index and cache
    // memory, not use these knobs as an exact total node memory claim.
    let row_bytes = memory_bytes.checked_sub(lance::dataset::mem_wal::memtable::pk_bloom_filter_bytes())
        .filter(|bytes| *bytes > 0)
        .ok_or_else(|| invalid("MemWAL grant cannot hold its index and active rows"))?;
    let config = ShardWriterConfig::new(shard)
        .with_durable_write(true)
        .with_enable_memtable(true)
        .with_max_memtable_size(row_bytes)
        .with_max_unflushed_memtable_bytes(memory_bytes)
        .with_max_wal_buffer_size(memory_bytes)
        .with_max_wal_flush_interval(Duration::from_millis(10));
    remaining(deadline_epoch_ms)?;
    let writer = dataset.mem_wal_writer(shard, config).await?;
    let lookup = EventLookup {
        original: dataset, base_path, shard, dir_id: &details.dir_id,
        epoch: writer.epoch(), expected: &expected, expected_keys: &expected_keys, memory_bytes,
    };
    let result = async {
        if writer.config().dir_id != details.dir_id || !writer.config().durable_write
            || !writer.config().enable_memtable
            || writer.config().max_memtable_size > memory_bytes
            || writer.config().max_unflushed_memtable_bytes > memory_bytes
            || writer.config().max_wal_buffer_size > memory_bytes {
            return Err(invalid("Official MemWAL writer differs from its admitted configuration"));
        }
        // A recovered WAL row is not independently visible until its exact
        // frozen generation has joined the official shard manifest.
        wait_for_freeze(deadline_epoch_ms, writer.force_freeze_active().await?.wait()).await?;
        let before = lookup.observe(reopen().await?).await?;
        let mut additions = expected_keys.iter()
            .filter_map(|(key, row)| (!before.found.contains(*key)).then_some(*row as u32))
            .collect::<Vec<_>>();
        additions.sort_unstable();
        if !additions.is_empty() {
            let indices = UInt32Array::from(additions.clone());
            let columns = expected.columns().iter()
                .map(|column| take(column.as_ref(), &indices, None))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let new_events = RecordBatch::try_new(expected.schema(), columns)?;
            remaining(deadline_epoch_ms)?;
            writer.put(vec![new_events]).await?;
            wait_for_freeze(deadline_epoch_ms, writer.force_freeze_active().await?.wait()).await?;
        }
        writer.check_fenced().await?;
        let after = lookup.observe(reopen().await?).await?;
        if after.found.len() != expected_keys.len() {
            return Err(invalid("MemWAL reopen did not prove every admitted event"));
        }
        writer.check_fenced().await?;
        Ok(EventPublication {
            base_version: after.base_version,
            shard_version: after.shard_version,
            writer_epoch: writer.epoch(),
            matched_rows: after.found.len(),
            inserted_rows: additions.len(),
        })
    }.await;
    // Keep the original COMMITTING intent unresolved if closing the official
    // writer cannot join its pending work. Never synthesize a positive receipt.
    let close = writer.close().await;
    match (result, close) {
        (Ok(receipt), Ok(())) => Ok(receipt),
        (Err(error), _) | (Ok(_), Err(error)) => Err(error),
    }
}

fn remaining(deadline_epoch_ms: u64) -> Result<Duration> {
    crate::table::managed_reference::remaining_commit_time(deadline_epoch_ms).map_err(Error::invalid_input)
}

// Only the observer of the SDK durability fence is cancellable. On expiry the
// caller still owns the writer and joins close(), which stops SDK flush retries.
async fn wait_for_freeze(deadline_epoch_ms: u64, fence: impl Future<Output = Result<()>>) -> Result<()> {
    tokio::time::timeout(remaining(deadline_epoch_ms)?, fence).await
        .map_err(|_| invalid("MemWAL durability fence exceeded the publication deadline"))?
}

fn require_table(dataset: &Dataset, batch: &RecordBatch) -> Result<()> {
    require_event_schema(dataset)?;
    let schema = Schema::from(dataset.schema());
    let incoming = batch.schema();
    if !same_fields(&schema, &incoming) {
        return Err(invalid("Realtime event rows differ from the original typed table schema"));
    }
    Ok(())
}

fn same_fields(schema: &Schema, incoming: &Schema) -> bool {
    schema.fields().len() == incoming.fields().len()
        && schema.fields().iter().zip(incoming.fields()).all(|(a, b)|
            a.name() == b.name() && a.data_type() == b.data_type()
                && a.is_nullable() == b.is_nullable())
}

pub(crate) fn event_fields() -> [(&'static str, DataType, bool); 13] {
    [
        (EVENT_KEY, DataType::Utf8, false),
        ("source_provider", DataType::Utf8, false),
        ("source_incarnation", DataType::Utf8, false),
        ("topic", DataType::Utf8, false),
        ("partition", DataType::Int32, false),
        ("offset", DataType::Int64, false),
        ("decode_ordinal", DataType::Int32, false),
        ("operation", DataType::Utf8, false),
        ("before_image", DataType::Binary, true),
        ("after_image", DataType::Binary, true),
        ("source_table", DataType::Utf8, false),
        ("source_schema_sha256", DataType::Utf8, false),
        ("source_record_sha256", DataType::Utf8, false),
    ]
}

/// Apply the explicit declared event profile to an empty ordinary Native schema.
/// Only the official Lance primary-key field annotation and the exact typed
/// event nullability are introduced; the caller's ordered physical types match.
pub(crate) fn event_table_schema(input: &Schema) -> Result<Schema> {
    let required = event_fields();
    if input.fields().len() != required.len()
        || input.fields().iter().zip(required.iter()).any(|(actual, (name, kind, _))|
            actual.name() != *name || actual.data_type() != kind) {
        return Err(invalid("Realtime CREATE requires the original ordered physical event types"));
    }
    let schema = Schema::new(required.into_iter().map(|(name, kind, nullable)| {
        let field = Field::new(name, kind, nullable);
        if name == EVENT_KEY {
            field.with_metadata(HashMap::from([
                (LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string()),
            ]))
        } else {
            field
        }
    }).collect::<Vec<_>>());
    // Have the official schema implementation confirm the primary-key field;
    // the preexisting physical fence deliberately excludes field metadata.
    let lance = lance_core::datatypes::Schema::try_from(&schema)?;
    lance.verify_primary_key()?;
    let keys = lance.unenforced_primary_key();
    if keys.len() != 1 || keys[0].name != EVENT_KEY {
        return Err(invalid("Official Lance event schema has no exact primary key"));
    }
    Ok(schema)
}

pub(crate) fn require_event_schema(dataset: &Dataset) -> Result<()> {
    require_event_lance_schema(dataset.schema())
}

pub(crate) fn require_event_lance_schema(original: &lance_core::datatypes::Schema) -> Result<()> {
    original.verify_primary_key()?;
    let keys = original.unenforced_primary_key();
    if keys.len() != 1 || keys[0].name != EVENT_KEY {
        return Err(invalid("Realtime event dataset has no exact event identity key"));
    }
    let schema = Schema::from(original);
    let required = event_fields();
    if schema.fields().len() != required.len()
        || schema.fields().iter().zip(required).any(|(actual, (name, kind, nullable))|
            actual.name() != name || actual.data_type() != &kind || actual.is_nullable() != nullable) {
        return Err(invalid("Dataset does not declare the exact realtime event schema"));
    }
    Ok(())
}

/// Uses the existing accepted immutable manifest and official SDK index metadata.
/// No current-version lookup, ordinary data append, or catalog publication is involved.
pub(crate) async fn observe_admitted_event_store(storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef, pinned: Option<&managed::PinnedBase>)
        -> std::result::Result<String, String> {
    let dataset = managed::open_for_pinned_write(storage, reference, pinned).await?;
    event_store_incarnation(&dataset).await.map_err(|error| error.to_string())
}

async fn event_store_incarnation(dataset: &Dataset) -> Result<String> {
    require_event_schema(dataset)?;
    let details = dataset.mem_wal_index_details().await?
        .ok_or_else(|| invalid("Realtime event table has no official MemWAL"))?;
    if details.dir_id.trim().is_empty() || !details.sharding_specs.is_empty() {
        return Err(invalid("Realtime event table has no original partition-local MemWAL store"));
    }
    Ok(details.dir_id)
}

/// Native execution of an original pending event intent. The accepted catalog
/// manifest remains frozen; only official MemWAL shard state is writable. Every
/// observation independently reopens that same original accepted manifest.
pub(crate) async fn publish_admitted_events(storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef, pinned: Option<&managed::PinnedBase>,
    original_dir: &str, shard: Uuid,
    expected: RecordBatch, extent: OriginalFragmentExtent, memory_bytes: usize, deadline_epoch_ms: u64)
        -> std::result::Result<EventPublication, String> {
    let dataset = managed::open_for_pinned_write(storage, reference, pinned).await?;
    if event_store_incarnation(&dataset).await.map_err(|error| error.to_string())? != original_dir {
        return Err("Realtime event store differs from its original Native observation".into());
    }
    // Resolve the base path using the identical immutable SDK storage route as
    // the accepted-manifest opener, not a mutable listing or new warehouse.
    let (_, base) = LanceStore::from_uri_and_params(Arc::new(ObjectStoreRegistry::default()),
        &reference.dataset_uri, &storage.static_params()).await.map_err(|error| error.to_string())?;
    publish_events(&dataset, &base, shard, expected, extent, memory_bytes, deadline_epoch_ms, || async {
        managed::open_for_pinned_write(storage, reference, pinned).await.map(Arc::new)
            .map_err(|error| Error::invalid_input(error))
    }).await.map_err(|error| error.to_string())
}

/// Reobserve an already terminal source fragment at the exact immutable SDK shard
/// version. This path never opens a writer or moves the source partition epoch.
pub(crate) async fn observe_admitted_event_version(storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef, pinned: Option<&managed::PinnedBase>,
    original_dir: &str, shard: Uuid,
    expected: RecordBatch, extent: OriginalFragmentExtent, memory_bytes: usize,
    retained_version: u64, retained_epoch: u64) -> std::result::Result<EventPublication, String> {
    // Recovery observation only. The write owner never supplies query output.
    if memory_bytes == 0 || memory_bytes > MAX_EVENT_BYTES || retained_version == 0 || retained_epoch == 0 {
        return Err("Invalid original historical MemWAL observation grant".into());
    }
    let original = managed::open_for_pinned_write(storage, reference, pinned).await?;
    let reader = Arc::new(managed::open_for_pinned_write(storage, reference, pinned).await?);
    let (_, base) = LanceStore::from_uri_and_params(Arc::new(ObjectStoreRegistry::default()),
        &reference.dataset_uri, &storage.static_params()).await.map_err(|error| error.to_string())?;
    observe_retained_events(&original, reader, &base, original_dir, shard, expected, extent,
        memory_bytes, retained_version, retained_epoch, None, None).await.map_err(|error| error.to_string())
}

async fn observe_retained_events(original: &Dataset, reader: Arc<Dataset>, base: &Path,
    original_dir: &str, shard: Uuid, expected: RecordBatch, extent: OriginalFragmentExtent,
    memory_bytes: usize, retained_version: u64, retained_epoch: u64,
    cache: Option<Arc<dyn DatasetCache>>,
    output: Option<&mut (dyn FnMut(&RecordBatch) -> Result<()> + Send)>) -> Result<EventPublication> {
    if event_store_incarnation(original).await? != original_dir {
        return Err(invalid("Historical event store differs from its original Native observation"));
    }
    require_table(original, &expected)?;
    extent.require_batch(&expected)?;
    let keys = event_positions(&expected, memory_bytes, shard)?;
    let lookup = EventLookup {
        original, base_path: base, shard, dir_id: original_dir,
        epoch: retained_epoch, expected: &expected, expected_keys: &keys, memory_bytes,
    };
    let store = lookup.open_store(reader.as_ref()).await?;
    let (_, observation) = lookup.visit_version(reader, &store, retained_version, None, cache, output).await?;
    if observation.found.len() != keys.len() {
        return Err(invalid("Original retained shard version lacks its complete historical stage"));
    }
    Ok(EventPublication {
        base_version: observation.base_version,
        shard_version: observation.shard_version,
        writer_epoch: retained_epoch,
        matched_rows: observation.found.len(),
        inserted_rows: 0,
    })
}

/// The independent history owner has already opened the exact immutable base,
/// exact shard manifest and all member generations through the same read-only
/// receipt inventory. No writable StorageContext or provider is accepted here.
pub(crate) async fn stream_retained_event_sdk(reader: Arc<Dataset>, base: &Path,
    directory: &str, shard: Uuid, expected: RecordBatch, extent: OriginalFragmentExtent,
    memory_bytes: usize, retained_version: u64, retained_epoch: u64,
    cache: Arc<dyn DatasetCache>, output: &mut (dyn FnMut(&RecordBatch) -> Result<()> + Send))
        -> Result<EventPublication> {
    if memory_bytes == 0 || memory_bytes > MAX_EVENT_BYTES
        || retained_version == 0 || retained_epoch == 0 {
        return Err(invalid("Invalid original historical MemWAL read grant"));
    }
    observe_retained_events(reader.as_ref(), reader.clone(), base, directory, shard, expected,
        extent, memory_bytes, retained_version, retained_epoch, Some(cache), Some(output)).await
}

/// Pull cursor over the same exact SDK source and one original event fragment.
/// At most one point-lookup group is retained by this cursor. The original
/// task still owns each exported Arrow page and its actual resource lifetime.
pub(crate) struct RetainedEventCursor {
    reader: Arc<Dataset>,
    base: Path,
    directory: String,
    shard: Uuid,
    expected: RecordBatch,
    memory_bytes: usize,
    version: u64,
    epoch: u64,
    cache: Arc<dyn DatasetCache>,
    next_row: usize,
    pending: VecDeque<RecordBatch>,
}

impl RetainedEventCursor {
    pub(crate) async fn open(reader: Arc<Dataset>, base: Path, directory: String, shard: Uuid,
        expected: RecordBatch, extent: OriginalFragmentExtent, memory_bytes: usize,
        version: u64, epoch: u64, cache: Arc<dyn DatasetCache>) -> Result<Self> {
        if memory_bytes == 0 || memory_bytes > MAX_EVENT_BYTES || version == 0 || epoch == 0
            || event_store_incarnation(reader.as_ref()).await? != directory {
            return Err(invalid("Retained event cursor differs from its fixed original grant"));
        }
        require_table(reader.as_ref(), &expected)?;
        extent.require_batch(&expected)?;
        event_positions(&expected, memory_bytes, shard)?;
        Ok(Self { reader, base, directory, shard, expected, memory_bytes, version, epoch,
            cache, next_row: 0, pending: VecDeque::new() })
    }

    pub(crate) fn schema(&self) -> arrow_schema::SchemaRef {
        self.expected.schema()
    }

    pub(crate) async fn next(&mut self, maximum: usize) -> Result<Option<RecordBatch>> {
        if maximum == 0 {
            return Err(invalid("Retained event read requires a positive original page bound"));
        }
        if self.pending.is_empty() {
            if self.next_row == self.expected.num_rows() {
                return Ok(None);
            }
            let end = self.next_row.saturating_add(POINT_LOOKUP_KEYS).min(self.expected.num_rows());
            let all_keys = column::<StringArray>(&self.expected, EVENT_KEY)?;
            let expected_keys = (self.next_row..end).map(|row| (all_keys.value(row), row))
                .collect::<BTreeMap<_, _>>();
            let lookup = EventLookup {
                original: self.reader.as_ref(), base_path: &self.base, shard: self.shard,
                dir_id: &self.directory, epoch: self.epoch, expected: &self.expected,
                expected_keys: &expected_keys, memory_bytes: self.memory_bytes,
            };
            let store = lookup.open_store(self.reader.as_ref()).await?;
            let mut pending = VecDeque::new();
            let mut sink = |batch: &RecordBatch| {
                // Arc-backed slices carry real SDK arrays. The point group
                // memory bound includes the arrays shared by these slices.
                pending.push_back(batch.clone());
                Ok(())
            };
            let (_, observed) = lookup.visit_version(self.reader.clone(), &store, self.version,
                None, Some(self.cache.clone()), Some(&mut sink)).await?;
            if observed.found.len() != end - self.next_row
                || pending.iter().map(RecordBatch::num_rows).sum::<usize>() != end - self.next_row {
                return Err(invalid("Retained event cursor lacks its full original key group"));
            }
            self.pending = pending;
            self.next_row = end;
        }
        let batch = self.pending.pop_front()
            .ok_or_else(|| invalid("Retained event cursor made no page progress"))?;
        if batch.num_rows() <= maximum {
            Ok(Some(batch))
        } else {
            self.pending.push_front(batch.slice(maximum, batch.num_rows() - maximum));
            Ok(Some(batch.slice(0, maximum)))
        }
    }
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch.column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<T>())
        .ok_or_else(|| invalid("Realtime event lacks an original typed field"))
}

fn partition_digest(domain: &[u8], provider: &str, incarnation: &str, topic: &str,
    partition: i32) -> Sha256 {
    let mut digest = Sha256::new();
    digest.update(domain);
    for value in [provider, incarnation, topic] {
        digest.update((value.len() as u32).to_be_bytes());
        digest.update(value.as_bytes());
    }
    digest.update(partition.to_be_bytes());
    digest
}

fn source_shard(provider: &str, incarnation: &str, topic: &str, partition: i32) -> Uuid {
    let digest = partition_digest(b"pangrova.realtime-shard.v1", provider, incarnation, topic, partition)
        .finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&digest[..16]);
    // RFC 9562 UUIDv8 identifies the same bounded source partition on retries.
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    Uuid::from_bytes(id)
}

fn event_id(provider: &str, incarnation: &str, topic: &str, partition: i32,
    offset: i64, ordinal: i32) -> String {
    let mut digest = partition_digest(b"pangrova.realtime-event.v1", provider, incarnation, topic, partition);
    digest.update(offset.to_be_bytes());
    digest.update(ordinal.to_be_bytes());
    crate::write::write_identity::hex_digest(&digest.finalize())
}

pub(crate) fn event_positions(batch: &RecordBatch, memory_bytes: usize, shard: Uuid) -> Result<BTreeMap<&str, usize>> {
    if batch.num_rows() > MAX_EVENTS || batch.get_array_memory_size() > memory_bytes {
        return Err(invalid("Realtime event batch exceeds its original decoded grant"));
    }
    let keys = column::<StringArray>(batch, EVENT_KEY)?;
    let providers = column::<StringArray>(batch, "source_provider")?;
    let incarnations = column::<StringArray>(batch, "source_incarnation")?;
    let topics = column::<StringArray>(batch, "topic")?;
    let partitions = column::<Int32Array>(batch, "partition")?;
    let offsets = column::<Int64Array>(batch, "offset")?;
    let ordinals = column::<Int32Array>(batch, "decode_ordinal")?;
    let operations = column::<StringArray>(batch, "operation")?;
    let before = column::<BinaryArray>(batch, "before_image")?;
    let after = column::<BinaryArray>(batch, "after_image")?;
    let source_tables = column::<StringArray>(batch, "source_table")?;
    let schema_digests = column::<StringArray>(batch, "source_schema_sha256")?;
    let record_digests = column::<StringArray>(batch, "source_record_sha256")?;
    let mut expected = BTreeMap::new();
    for row in 0..batch.num_rows() {
        if keys.is_null(row) || providers.is_null(row) || incarnations.is_null(row)
            || topics.is_null(row) || partitions.is_null(row) || offsets.is_null(row)
            || ordinals.is_null(row) || operations.is_null(row) || source_tables.is_null(row)
            || schema_digests.is_null(row) || record_digests.is_null(row) {
            return Err(invalid("Realtime event identity or operation is absent"));
        }
        let (key, provider, incarnation, topic) = (
            keys.value(row), providers.value(row), incarnations.value(row), topics.value(row),
        );
        let (partition, offset, ordinal) = (
            partitions.value(row), offsets.value(row), ordinals.value(row),
        );
        let valid_images = match operations.value(row) {
            "INSERT" => before.is_null(row) && !after.is_null(row),
            "UPDATE" => !before.is_null(row) && !after.is_null(row),
            "DELETE" => !before.is_null(row) && after.is_null(row),
            _ => false,
        };
        if provider.trim().is_empty() || incarnation.trim().is_empty() || topic.trim().is_empty()
            || partition < 0 || offset < 0 || ordinal < 0 || !valid_images
            || source_tables.value(row).trim().is_empty()
            || !sha256_hex(schema_digests.value(row)) || !sha256_hex(record_digests.value(row))
            || source_shard(provider, incarnation, topic, partition) != shard
            || key != event_id(provider, incarnation, topic, partition, offset, ordinal)
            || expected.insert(key, row).is_some() {
            return Err(invalid("Realtime event does not match its exact source identity or images"));
        }
    }
    Ok(expected)
}

fn sha256_hex(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

struct Observation {
    base_version: u64,
    shard_version: u64,
    found: HashSet<String>,
}

/// Explicit original shard version/epoch. The official version is immutable
/// only while its original lifecycle holds it; missing history is a failure,
/// never a request to resolve a newer shard or scan the directory.
async fn reopen_original_shard(store: &ShardManifestStore, shard: Uuid, version: u64, epoch: u64)
        -> Result<(ShardManifest, ShardSnapshot)> {
    if version == 0 || epoch == 0 {
        return Err(invalid("Realtime historical observation requires an exact joined shard version"));
    }
    let manifest = store.read_version(version).await?;
    if manifest.shard_id != shard || manifest.version != version
        || manifest.writer_epoch != epoch || manifest.shard_spec_id != 0 {
        return Err(invalid("Official shard manifest differs from its original retained version"));
    }
    let snapshot = manifest.sstables.iter().fold(
        ShardSnapshot::new(shard).with_spec_id(manifest.shard_spec_id)
            .with_current_generation(manifest.current_generation),
        |snapshot, sstable| snapshot.with_sstable(sstable.generation, sstable.path.clone()),
    );
    Ok((manifest, snapshot))
}

struct EventLookup<'a> {
    original: &'a Dataset,
    base_path: &'a Path,
    shard: Uuid,
    dir_id: &'a str,
    epoch: u64,
    expected: &'a RecordBatch,
    expected_keys: &'a BTreeMap<&'a str, usize>,
    memory_bytes: usize,
}

impl EventLookup<'_> {
    async fn open_store(&self, reader: &Dataset) -> Result<ShardManifestStore> {
        require_table(reader, self.expected)?;
        let details = reader.mem_wal_index_details().await?
            .ok_or_else(|| invalid("Reopened realtime event table has no MemWAL"))?;
        if reader.uri() != self.original.uri() || details.dir_id != self.dir_id
            || !details.sharding_specs.is_empty()
            || reader.version_id() != self.original.version_id() {
            return Err(invalid("Reopened realtime event table differs from the admitted incarnation"));
        }
        Ok(ShardManifestStore::new(reader.object_store(None).await?,
            self.base_path, self.dir_id, self.shard, 16))
    }

    async fn observe(&self, reader: Arc<Dataset>) -> Result<Observation> {
        let store = self.open_store(reader.as_ref()).await?;
        let head = store.refresh_latest().await?
            .ok_or_else(|| invalid("Official MemWAL shard manifest is absent"))?;
        let (manifest, observation) = self.observe_version(reader.clone(), &store, head.version,
            Some(&head)).await?;
        // Current writer publication still requires the independent final head fence.
        let final_manifest = store.refresh_latest().await?
            .ok_or_else(|| invalid("MemWAL shard disappeared during independent observation"))?;
        if final_manifest != manifest || reader.version_id() != self.original.version_id() {
            return Err(invalid("MemWAL source changed during independent observation"));
        }
        Ok(observation)
    }

    /// Read only a caller-selected original version under an already checked base and
    /// shard store. Every returned row is compared in its complete typed image domain.
    /// This does not infer active visibility or acquire a retention hold for the version.
    async fn observe_version(&self, reader: Arc<Dataset>, store: &ShardManifestStore, version: u64,
        required_manifest: Option<&ShardManifest>) -> Result<(ShardManifest, Observation)> {
        self.visit_version(reader, store, version, required_manifest, None, None).await
    }

    async fn visit_version(&self, reader: Arc<Dataset>, store: &ShardManifestStore, version: u64,
        required_manifest: Option<&ShardManifest>, cache: Option<Arc<dyn DatasetCache>>,
        mut output: Option<&mut (dyn FnMut(&RecordBatch) -> Result<()> + Send)>)
        -> Result<(ShardManifest, Observation)> {
        let Self { shard, dir_id, epoch, expected, expected_keys, memory_bytes, .. } = self;
        let (shard, epoch, memory_bytes, dir_id) = (*shard, *epoch, *memory_bytes, *dir_id);
        let (manifest, snapshot) = reopen_original_shard(store, shard, version, epoch).await?;
        if required_manifest.is_some_and(|required| required != &manifest) {
            return Err(invalid("Realtime independent observation differs from its selected shard version"));
        }
        let expected_schema = expected.schema();
        let columns = expected_schema.fields().iter()
            .map(|field| field.name().as_str()).collect::<Vec<_>>();
        let mut found = HashSet::new();
        // The official 15.0.0 LsmScanner recognizes this literal IN primary
        // key predicate as point lookup, not a full dataset scan.
        let mut keys = expected_keys.keys().copied().collect::<Vec<_>>();
        if output.is_some() {
            // Point lookup order is intentionally independent of the SDK's
            // physical scan order. The original stage defines source order.
            keys.sort_unstable_by_key(|key| expected_keys.get(key).copied());
        }
        for group in keys.chunks(POINT_LOOKUP_KEYS) {
            let mut returned = Vec::new();
            let mut ordered = Vec::new();
            let mut retained_bytes = expected.get_array_memory_size();
            let literals = group.iter().map(|key| format!("'{}'", key)).collect::<Vec<_>>();
            let filter = format!("{} IN ({})", EVENT_KEY, literals.join(","));
            let scanner = LsmScanner::new(reader.clone(), vec![snapshot.clone()],
                vec![EVENT_KEY.to_owned()]).with_mem_wal_dir_id(dir_id)
                .project(&columns)?.filter(&filter)?;
            let scanner = match &cache {
                Some(cache) => scanner.with_sstable_cache(cache.clone()),
                None => scanner,
            };
            let mut stream = scanner.try_into_stream().await?;
            while let Some(batch) = stream.try_next().await? {
                if batch.get_array_memory_size() > memory_bytes || batch.num_rows() > group.len() {
                    return Err(invalid("MemWAL point lookup exceeds its original observation grant"));
                }
                let actual_keys = event_positions(&batch, memory_bytes, shard)?;
                for (key, actual_row) in actual_keys {
                    let expected_row = expected_keys.get(key)
                        .ok_or_else(|| invalid("MemWAL returned an event outside the original batch"))?;
                    if !group.contains(&key) || !found.insert(key.to_owned()) {
                        return Err(invalid("MemWAL returned repeated or out-of-group event identity"));
                    }
                    compare_row(expected, *expected_row, &batch, actual_row)?;
                    if output.is_some() {
                        ordered.push((*expected_row, returned.len(), actual_row));
                    }
                }
                if output.is_some() {
                    retained_bytes = retained_bytes.checked_add(batch.get_array_memory_size())
                        .filter(|bytes| *bytes <= memory_bytes)
                        .ok_or_else(|| invalid("Historical event stream exceeds its original decoded grant"))?;
                    // Only actual SDK-returned arrays are carried to the sink.
                    // Arrange fields in the original declared order without
                    // copying the complete batch or substituting stage values.
                    let schema = batch.schema();
                    let columns = columns.iter().map(|name| schema.index_of(name))
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    let projected = batch.project(&columns)?;
                    if !same_fields(&expected_schema, &projected.schema()) {
                        return Err(invalid("Historical event stream differs from the declared Arrow profile"));
                    }
                    returned.push(projected);
                }
            }
            if let Some(sink) = output.as_deref_mut() {
                if ordered.len() != group.len() {
                    return Err(invalid("Historical event stream lacks its complete original key group"));
                }
                ordered.sort_unstable_by_key(|row| row.0);
                emit_source_order(&returned, &ordered, sink)?;
            }
        }
        let observation = Observation { base_version: reader.version_id(), shard_version: manifest.version, found };
        Ok((manifest, observation))
    }
}

/// Coalesce consecutive SDK rows without making a second copy of their payloads.
/// The borrowed batch is consumed within the current key-group memory grant.
fn emit_source_order(batches: &[RecordBatch], ordered: &[(usize, usize, usize)],
    sink: &mut (dyn FnMut(&RecordBatch) -> Result<()> + Send)) -> Result<()> {
    let mut next = 0;
    while next < ordered.len() {
        let (source, batch, row) = ordered[next];
        let mut length = 1;
        while next + length < ordered.len()
            && ordered[next + length] == (source + length, batch, row + length) {
            length += 1;
        }
        sink(&batches[batch].slice(row, length))?;
        next += length;
    }
    Ok(())
}

pub(crate) fn compare_row(expected: &RecordBatch, expected_row: usize, actual: &RecordBatch,
    actual_row: usize) -> Result<()> {
    let expected_schema = expected.schema();
    if actual.num_columns() != expected.num_columns() {
        return Err(invalid("MemWAL event projection differs from the original typed schema"));
    }
    for (column, field) in expected_schema.fields().iter().enumerate() {
        let observed = actual.column_by_name(field.name())
            .ok_or_else(|| invalid("MemWAL event projection omitted an original typed field"))?;
        let wanted = expected.column(column);
        if observed.data_type() != wanted.data_type()
            || observed.slice(actual_row, 1).to_data() != wanted.slice(expected_row, 1).to_data() {
            return Err(invalid("MemWAL event differs from its immutable source image"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::RecordBatchIterator;
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::Field;
    use lance::dataset::WriteParams;

    fn deadline(after_ms: u64) -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64 + after_ms
    }

    #[test]
    fn publication_expiry_stops_waiting_for_a_retrying_flush() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            assert!(wait_for_freeze(0, std::future::ready(Ok(()))).await.is_err());
            assert!(wait_for_freeze(deadline(30), std::future::pending()).await.is_err());
            let error = wait_for_freeze(deadline(120_000),
                std::future::ready(Err(invalid("fenced writer")))).await.unwrap_err();
            assert!(error.to_string().contains("fenced writer"));
        });
    }

    fn typed_image(amount: i64) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![Field::new("amount", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![amount]))])
            .unwrap();
        let mut image = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut image, schema.as_ref()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        image
    }

    #[test]
    fn staged_source_extent_keeps_whole_records_across_control_record_gaps() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("offset", DataType::Int64, false),
            Field::new("decode_ordinal", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(vec![10, 10, 13, 13])),
            Arc::new(Int32Array::from(vec![0, 1, 0, 1])),
        ]).unwrap();
        OriginalFragmentExtent { rows: 4, first_offset: 10, last_offset_exclusive: 14 }
            .require_batch(&batch).unwrap();
    }

    #[test]
    fn official_memwal_reopens_the_same_events_and_replay_does_not_rewrite() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let directory = std::env::temp_dir().join(format!("pangrova-events-{}", Uuid::new_v4()));
            let uri = directory.to_string_lossy().into_owned();
            let ordinary = Schema::new(event_fields().into_iter()
                .map(|(name, kind, _)| Field::new(name, kind, true)).collect::<Vec<_>>());
            use arrow_schema::ffi::FFI_ArrowSchema;
            let input = FFI_ArrowSchema::try_from(&ordinary).unwrap();
            let mut output = FFI_ArrowSchema::empty();
            let mut digest = [0u8; 32];
            assert_eq!(unsafe {
                crate::ffi::realtime_memwal::lance_ffi_realtime_event_table_schema(
                    &input, &mut output, digest.as_mut_ptr(), digest.len())
            }, 0);
            let schema = Arc::new(Schema::try_from(&output).unwrap());
            assert_eq!(schema.as_ref(), &event_table_schema(&ordinary).unwrap());
            assert_eq!(digest, crate::schema::physical_schema_identity::try_fingerprint(&schema).unwrap());
            assert_eq!(schema.field(0).metadata().get(LANCE_UNENFORCED_PRIMARY_KEY),
                Some(&"true".to_string()));
            assert!(!schema.field(0).is_nullable());
            assert!(schema.field(8).is_nullable());
            let empty = RecordBatch::new_empty(schema.clone());
            let mut dataset = Dataset::write(RecordBatchIterator::new([Ok(empty)], schema.clone()),
                uri.as_str(), Some(WriteParams::default())).await.unwrap();
            dataset.initialize_mem_wal().execute().await.unwrap();
            let ids = [
                "fca10d5cd253f6fa4cca2cecfd0d439f1822c49df0356b891adaae37052ba567",
                "88d8ba3dd96d3509976aa9a107599ed63c787b1d7b0cdf5c99aa8e9e1a4ffe98",
            ];
            let original = typed_image(100);
            let updated = typed_image(101);
            let events = RecordBatch::try_new(schema, vec![
                Arc::new(StringArray::from(ids.to_vec())),
                Arc::new(StringArray::from(vec!["fixture", "fixture"])),
                Arc::new(StringArray::from(vec!["fixture-physical-source", "fixture-physical-source"])),
                Arc::new(StringArray::from(vec!["orders", "orders"])),
                Arc::new(Int32Array::from(vec![0, 0])),
                Arc::new(Int64Array::from(vec![10, 10])),
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(StringArray::from(vec!["INSERT", "UPDATE"])),
                Arc::new(BinaryArray::from(vec![None, Some(original.as_slice())])),
                Arc::new(BinaryArray::from(vec![Some(original.as_slice()), Some(updated.as_slice())])),
                Arc::new(StringArray::from(vec!["orders", "orders"])),
                Arc::new(StringArray::from(vec![crate::write::write_identity::hex_digest(&Sha256::digest(b"schema")); 2])),
                Arc::new(StringArray::from(vec![crate::write::write_identity::hex_digest(&Sha256::digest(b"record")); 2])),
            ]).unwrap();
            let shard = source_shard("fixture", "fixture-physical-source", "orders", 0);
            assert_eq!(shard.to_string(), "967294a1-93b9-801f-81ae-1dbb76d29447");
            let root = Path::from_filesystem_path(&directory).unwrap();
            let extent = OriginalFragmentExtent { rows: 2, first_offset: 10, last_offset_exclusive: 11 };
            let first = publish_events(&dataset, &root, shard, events.clone(), extent, 4 << 20, deadline(120_000), || {
                let uri = uri.clone();
                async move { Ok(Arc::new(Dataset::open(&uri).await?)) }
            })
                .await.unwrap();
            assert_eq!((first.matched_rows, first.inserted_rows), (2, 2));
            let reopened = Dataset::open(&uri).await.unwrap();
            let replay = publish_events(&reopened, &root, shard, events.clone(), extent, 4 << 20, deadline(120_000),
                || {
                    let uri = uri.clone();
                    async move { Ok(Arc::new(Dataset::open(&uri).await?)) }
                }).await.unwrap();
            assert_eq!((replay.matched_rows, replay.inserted_rows), (2, 0));
            assert!(replay.writer_epoch > first.writer_epoch);
            assert_eq!(replay.base_version, first.base_version);
            // A second source interval physically adds a new event under a genuine
            // later writer. Reopening the first version must still compare the
            // complete old typed images without admitting the new event from head.
            let later_key = event_id("fixture", "fixture-physical-source", "orders", 0, 11, 0);
            let row = events.slice(0, 1);
            let schema = row.schema();
            let mut fields = row.columns().to_vec();
            fields[schema.index_of(EVENT_KEY).unwrap()] = Arc::new(StringArray::from(vec![later_key.clone()]));
            fields[schema.index_of("offset").unwrap()] = Arc::new(Int64Array::from(vec![11]));
            fields[schema.index_of("source_record_sha256").unwrap()] = Arc::new(StringArray::from(vec![
                crate::write::write_identity::hex_digest(&Sha256::digest(b"record-11"))]));
            let later_event = RecordBatch::try_new(schema.clone(), fields).unwrap();
            let later = publish_events(&reopened, &root, shard, later_event.clone(),
                OriginalFragmentExtent { rows: 1, first_offset: 11, last_offset_exclusive: 12 },
                4 << 20, deadline(120_000), || {
                    let uri = uri.clone();
                    async move { Ok(Arc::new(Dataset::open(&uri).await?)) }
                }).await.unwrap();
            assert_eq!((later.matched_rows, later.inserted_rows), (1, 1));
            assert!(later.shard_version > first.shard_version);
            let reader = Arc::new(Dataset::open(&uri).await.unwrap());
            let details = reader.mem_wal_index_details().await.unwrap().unwrap();
            let expected = arrow_select::concat::concat_batches(&schema, [&events, &later_event]).unwrap();
            let expected_keys = event_positions(&expected, 4 << 20, shard).unwrap();
            let historical = EventLookup {
                original: &dataset, base_path: &root, shard, dir_id: &details.dir_id,
                epoch: first.writer_epoch, expected: &expected, expected_keys: &expected_keys,
                memory_bytes: 4 << 20,
            };
            let store = historical.open_store(reader.as_ref()).await.unwrap();
            let (original, observation) = historical.observe_version(reader.clone(), &store,
                first.shard_version, None).await.unwrap();
            assert_eq!(original.version, first.shard_version);
            assert_eq!(original.writer_epoch, first.writer_epoch);
            assert_eq!(observation.base_version, first.base_version);
            assert_eq!(observation.shard_version, first.shard_version);
            assert_eq!(observation.found, ids.into_iter().map(str::to_owned).collect::<HashSet<_>>());
            // Actual historical SDK rows are returned in source-record order,
            // not the point lookup's physical/key order or the latest shard's data.
            let mut returned = Vec::new();
            let mut sink = |batch: &RecordBatch| {
                returned.push(batch.clone());
                Ok(())
            };
            let retained = observe_retained_events(&dataset, reader.clone(), &root, &details.dir_id,
                shard, events.clone(), extent, 4 << 20, first.shard_version, first.writer_epoch,
                None, Some(&mut sink)).await.unwrap();
            let actual = arrow_select::concat::concat_batches(&schema, returned.iter()).unwrap();
            assert_eq!(actual.num_rows(), events.num_rows());
            for row in 0..events.num_rows() {
                compare_row(&events, row, &actual, row).unwrap();
            }
            assert_eq!(retained.base_version, first.base_version);
            assert_eq!(retained.shard_version, first.shard_version);
            assert_eq!(retained.writer_epoch, first.writer_epoch);
            assert_eq!((retained.matched_rows, retained.inserted_rows), (2, 0));
            let current = EventLookup { epoch: later.writer_epoch, ..historical };
            let current_observation = current.observe(reader.clone()).await.unwrap();
            assert_eq!(current_observation.found.len(), 3);
            assert!(current_observation.found.contains(&later_key));

            // Compact only the retained prefix into the base. The later interval
            // must stay visible through its shard, never through the base scan.
            use lance::dataset::{MergeInsertBuilder, WhenNotMatched};
            use lance_table::system_index::mem_wal::CompactedSsTable;
            assert_eq!(original.sstables.len(), 1);
            let prefix = CompactedSsTable::new(shard, original.sstables[0].generation);
            let (committed, _) = MergeInsertBuilder::try_new(reader.clone(), vec![EVENT_KEY.to_owned()])
                .unwrap().when_not_matched(WhenNotMatched::InsertAll)
                .mark_sstables_as_compacted(details.dir_id.clone(), vec![prefix.clone()])
                .try_build().unwrap().execute_batches(vec![actual]).await.unwrap();
            let merged = Arc::new(Dataset::open(&uri).await.unwrap());
            assert_eq!(merged.version_id(), committed.version_id());
            assert!(merged.version_id() > reader.version_id());
            assert_eq!(merged.count_rows(None).await.unwrap(), 2);
            let base = merged.take(&[0, 1], merged.schema().clone()).await.unwrap();
            let positions = event_positions(&base, 4 << 20, shard).unwrap();
            for (row, key) in ids.iter().enumerate() {
                compare_row(&events, row, &base, positions[key]).unwrap();
            }
            let progress = merged.mem_wal_index_details().await.unwrap().unwrap();
            assert_eq!(progress.dir_id, details.dir_id);
            assert_eq!(progress.compacted_sstables, vec![prefix]);
            let after = EventLookup { original: merged.as_ref(), ..current };
            let visible = after.observe(merged.clone()).await.unwrap();
            assert_eq!(visible.found, current_observation.found);
            let replay = publish_events(&merged, &root, shard, events.clone(), extent, 4 << 20, deadline(120_000), || {
                let uri = uri.clone();
                async move { Ok(Arc::new(Dataset::open(&uri).await?)) }
            }).await.unwrap();
            assert_eq!((replay.matched_rows, replay.inserted_rows), (2, 0));
            let historical_base = Arc::new(merged.checkout_version(first.base_version).await.unwrap());
            assert_eq!(historical_base.count_rows(None).await.unwrap(), 0);
            let old = observe_retained_events(&dataset, historical_base, &root, &details.dir_id,
                shard, events.clone(), extent, 4 << 20, first.shard_version, first.writer_epoch,
                None, None).await.unwrap();
            assert_eq!((old.matched_rows, old.inserted_rows), (2, 0));
            std::fs::remove_dir_all(directory).unwrap();
        });
        // The same official retained publication now also exercises its
        // fixed-version independent physical planner and pull reader.
        verify_multi_group_history(false);
    }

    #[test]
    fn exact_retained_stream_crosses_key_groups_and_consumes_borrowed_rows_in_source_order() {
        verify_multi_group_history(false);
    }

    fn event_group(schema: &Arc<Schema>, start: i64, partition: i32) -> RecordBatch {
        let rows = POINT_LOOKUP_KEYS + 2;
        let end = start + rows as i64;
        let offsets = (start..end).collect::<Vec<_>>();
        let ids = offsets.iter().map(|offset| event_id("fixture", "fixture-group-source", "orders", partition,
            *offset, 0)).collect::<Vec<_>>();
        let digests = offsets.iter().map(|offset| crate::write::write_identity::hex_digest(&Sha256::digest(offset.to_be_bytes())))
            .collect::<Vec<_>>();
        let image = typed_image(100);
        RecordBatch::try_new(schema.clone(), vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(vec!["fixture"; rows])),
            Arc::new(StringArray::from(vec!["fixture-group-source"; rows])),
            Arc::new(StringArray::from(vec!["orders"; rows])),
            Arc::new(Int32Array::from(vec![partition; rows])),
            Arc::new(Int64Array::from(offsets)),
            Arc::new(Int32Array::from(vec![0; rows])),
            Arc::new(StringArray::from(vec!["INSERT"; rows])),
            Arc::new(BinaryArray::from(vec![None::<&[u8]>; rows])),
            Arc::new(BinaryArray::from(vec![Some(image.as_slice()); rows])),
            Arc::new(StringArray::from(vec!["orders"; rows])),
            Arc::new(StringArray::from(vec![crate::write::write_identity::hex_digest(&Sha256::digest(b"schema")); rows])),
            Arc::new(StringArray::from(digests)),
        ]).unwrap()
    }

    #[test]
    fn merged_base_publishes_and_reopens_both_shards_and_preserves_original_history() {
        verify_multi_group_history(true);
    }

    fn verify_multi_group_history(merge_first: bool) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let directory = std::env::temp_dir().join(format!("pangrova-event-groups-{}", Uuid::new_v4()));
            let uri = directory.to_string_lossy().into_owned();
            let ordinary = Schema::new(event_fields().into_iter()
                .map(|(name, kind, _)| Field::new(name, kind, true)).collect::<Vec<_>>());
            let schema = Arc::new(event_table_schema(&ordinary).unwrap());
            let empty = RecordBatch::new_empty(schema.clone());
            let mut dataset = Dataset::write(RecordBatchIterator::new([Ok(empty)], schema.clone()),
                uri.as_str(), Some(WriteParams { enable_stable_row_ids: true,
                    ..Default::default() })).await.unwrap();
            dataset.initialize_mem_wal().execute().await.unwrap();
            let start = 20_i64;
            let expected = event_group(&schema, start, 0);
            let rows = expected.num_rows();
            let end = start + rows as i64;
            let root = Path::from_filesystem_path(&directory).unwrap();
            let shard = source_shard("fixture", "fixture-group-source", "orders", 0);
            let extent = OriginalFragmentExtent { rows, first_offset: start, last_offset_exclusive: end };
            let first = publish_events(&dataset, &root, shard, expected.clone(), extent, 4 << 20, deadline(120_000), || {
                let uri = uri.clone();
                async move { Ok(Arc::new(Dataset::open(&uri).await?)) }
            }).await.unwrap();
            assert_eq!((first.matched_rows, first.inserted_rows), (rows, rows));

            if merge_first {
                let grant = crate::table::snapshot::realtime_event_history::RetainedEventReadGrant {
                    directory: event_store_incarnation(&dataset).await.unwrap(), shard,
                    shard_version: first.shard_version, writer_epoch: first.writer_epoch,
                    extent, read_bytes: 64 << 20, decoded_bytes: 4 << 20,
                };
                verify_next_generation(&dataset, &root, &grant, expected).await;
                std::fs::remove_dir_all(directory).unwrap();
                return;
            }

            let mut later_fields = expected.slice(0, 1).columns().to_vec();
            let later_key = event_id("fixture", "fixture-group-source", "orders", 0, end, 0);
            later_fields[schema.index_of(EVENT_KEY).unwrap()] = Arc::new(StringArray::from(vec![later_key]));
            later_fields[schema.index_of("offset").unwrap()] = Arc::new(Int64Array::from(vec![end]));
            later_fields[schema.index_of("source_record_sha256").unwrap()] = Arc::new(StringArray::from(vec![
                crate::write::write_identity::hex_digest(&Sha256::digest(end.to_be_bytes()))]));
            let later_event = RecordBatch::try_new(schema, later_fields).unwrap();
            let later = publish_events(&dataset, &root, shard, later_event,
                OriginalFragmentExtent { rows: 1, first_offset: end, last_offset_exclusive: end + 1 },
                4 << 20, deadline(120_000), || {
                    let uri = uri.clone();
                    async move { Ok(Arc::new(Dataset::open(&uri).await?)) }
                }).await.unwrap();
            assert_eq!((later.matched_rows, later.inserted_rows), (1, 1));
            assert!(later.shard_version > first.shard_version);
            let reader = Arc::new(Dataset::open(&uri).await.unwrap());
            let details = reader.mem_wal_index_details().await.unwrap().unwrap();
            let mut seen = 0;
            let mut batches = 0;
            // Consume and compare the borrowed SDK rows during the callback;
            // do not clone Arrow arrays or retain later group buffers.
            let mut sink = |actual: &RecordBatch| {
                assert!(actual.num_rows() > 0 && actual.num_rows() <= POINT_LOOKUP_KEYS);
                for row in 0..actual.num_rows() {
                    compare_row(&expected, seen, actual, row)?;
                    seen += 1;
                }
                batches += 1;
                Ok(())
            };
            let retained = observe_retained_events(&dataset, reader, &root, &details.dir_id,
                shard, expected.clone(), extent, 4 << 20, first.shard_version, first.writer_epoch,
                None, Some(&mut sink)).await.unwrap();
            assert_eq!(seen, rows);
            assert!(batches > 1);
            assert_eq!(retained.shard_version, first.shard_version);
            assert_eq!(retained.writer_epoch, first.writer_epoch);
            assert_eq!((retained.matched_rows, retained.inserted_rows), (rows, 0));

            // Test the independent read-only task SDK path using the actual
            // historical v1 SSTable carrier receipts instead of writer access.
            use crate::table::snapshot::realtime_event_history::{
                fixture_stream_history, RetainedEventReadGrant,
            };
            let grant = RetainedEventReadGrant {
                directory: details.dir_id.clone(), shard, shard_version: first.shard_version,
                writer_epoch: first.writer_epoch, extent, read_bytes: 64 << 20,
                decoded_bytes: 4 << 20,
            };
            let mut exact_seen = 0usize;
            let mut exact_groups = 0usize;
            let mut exact_sink = |batch: &RecordBatch| {
                assert!(batch.num_rows() > 0 && batch.num_rows() <= POINT_LOOKUP_KEYS);
                for row in 0..batch.num_rows() {
                    compare_row(&expected, exact_seen, batch, row)?;
                    exact_seen += 1;
                }
                exact_groups += 1;
                Ok(())
            };
            let exact = fixture_stream_history(&dataset, &root, &grant, expected.clone(),
                &mut exact_sink).await.unwrap();
            assert_eq!(exact_seen, rows);
            assert!(exact_groups > 1);
            assert_eq!(exact.shard_version, first.shard_version);
            assert_eq!(exact.writer_epoch, first.writer_epoch);
            assert_eq!((exact.matched_rows, exact.inserted_rows), (rows, 0));
            std::fs::remove_dir_all(directory).unwrap();
        });
    }

    async fn verify_next_generation(original: &Dataset, root: &Path,
        first: &crate::table::snapshot::realtime_event_history::RetainedEventReadGrant, prefix: RecordBatch) {
        use crate::table::snapshot::realtime_event_history::{fixture_stream_history, RetainedEventReadGrant};
        use lance::dataset::{MergeInsertBuilder, WhenNotMatched};
        use lance_table::system_index::mem_wal::CompactedSsTable;
        let store = ShardManifestStore::new(original.object_store(None).await.unwrap(),
            root, &first.directory, first.shard, 16);
        let version = store.read_version(first.shard_version).await.unwrap();
        let marker = CompactedSsTable::new(first.shard, version.sstables[0].generation);
        let (merged, _) = MergeInsertBuilder::try_new(Arc::new(original.clone()), vec![EVENT_KEY.to_owned()])
            .unwrap().when_not_matched(WhenNotMatched::InsertAll)
            .mark_sstables_as_compacted(first.directory.clone(), vec![marker])
            .try_build().unwrap().execute_batches(vec![prefix.clone()]).await.unwrap();
        assert_eq!(merged.version_id(), 3);
        let start = first.extent.last_offset_exclusive;
        let uri = merged.uri().to_owned();
        let reopen = || async { Ok(Arc::new(Dataset::open(&uri).await?)) };
        for partition in [0, 1] {
            let batch = event_group(&prefix.schema(), start, partition);
            let shard = source_shard("fixture", "fixture-group-source", "orders", partition);
            let rows = batch.num_rows();
            let extent = OriginalFragmentExtent {
                rows, first_offset: start, last_offset_exclusive: start + rows as i64,
            };
            let written = publish_events(&merged, root, shard, batch.clone(), extent,
                4 << 20, deadline(120_000), reopen).await.unwrap();
            assert_eq!((written.base_version, written.matched_rows, written.inserted_rows), (3, rows, rows));
            let replay = publish_events(&merged, root, shard, batch.clone(), extent,
                4 << 20, deadline(120_000), reopen).await.unwrap();
            assert_eq!((replay.base_version, replay.matched_rows, replay.inserted_rows), (3, rows, 0));
            let grant = RetainedEventReadGrant { directory: first.directory.clone(), shard, extent,
                shard_version: written.shard_version, writer_epoch: written.writer_epoch,
                read_bytes: first.read_bytes, decoded_bytes: first.decoded_bytes };
            let proof = fixture_stream_history(&merged, root, &grant, batch, &mut |_| Ok(())).await.unwrap();
            assert_eq!((proof.base_version, proof.shard_version, proof.writer_epoch),
                (3, written.shard_version, written.writer_epoch));
            assert_eq!(proof.matched_rows, rows);
        }
        let old = fixture_stream_history(original, root, first, prefix, &mut |_| Ok(())).await.unwrap();
        assert_eq!((old.base_version, old.shard_version), (2, first.shard_version));
    }

}
