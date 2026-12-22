//! Exact, bounded deletion-vector read for the independent modern SDK proof.
//! The manifest, not a directory or the latest table, names every deletion
//! object. Overlay semantics are deliberately outside this slice.
use crate::{
    table::accepted_objects::AcceptedObjects,
    storage::exact_object::{ExactObject, MetadataReadBudget},
};
use arrow_array::{Array, UInt32Array};
use arrow_ipc::{
    reader::{read_footer_length, FileReader},
    root_as_footer, root_as_message, BodyCompressionMethod, CompressionType, Endianness, Type,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance_core::{utils::deletion::DeletionVector, Error, Result};
use lance_table::format::{DeletionFile, DeletionFileType, Fragment, Manifest};
use roaring::RoaringBitmap;
use std::{collections::HashSet, io::Cursor};

const MAX_ENCODED_DELETION_BYTES: u64 = 8 * 1024 * 1024;
// Keep the original decoded deletion memory envelope independent of the
// physical span. Sparse deletions may refer to offsets well above one million.
const MAX_DECODED_OFFSETS: usize = 1_048_576;
const MAX_BITMAP_CONTAINERS: usize = MAX_DECODED_OFFSETS.div_ceil(65_536);
const READ_CHUNK: usize = 64 * 1024;
fn invalid(message: &'static str) -> Error {
    Error::invalid_input(message)
}
fn checked_range(bytes: &[u8], start: usize, length: usize) -> Result<&[u8]> {
    let end = start
        .checked_add(length)
        .ok_or_else(|| invalid("Deletion metadata byte range overflow"))?;
    bytes
        .get(start..end)
        .ok_or_else(|| invalid("Deletion metadata byte range exceeds exact object"))
}
fn unsigned(value: i64) -> Result<usize> {
    usize::try_from(value).map_err(|_| invalid("Invalid deletion metadata length"))
}

pub(crate) async fn read_exact_deletion(
    manifest: &Manifest,
    fragment: &Fragment,
    objects: &AcceptedObjects,
    physical_rows: u64,
    metadata: &MetadataReadBudget,
) -> Result<DeletionVector> {
    read_exact_deletion_with_receipt(manifest, fragment, objects, physical_rows, metadata)
        .await
        .map(|(vector, _)| vector)
}

pub(crate) async fn read_exact_deletion_with_receipt(
    manifest: &Manifest,
    fragment: &Fragment,
    objects: &AcceptedObjects,
    physical_rows: u64,
    metadata: &MetadataReadBudget,
) -> Result<(DeletionVector, Option<ExactObject>)> {
    let Some(deletion) = fragment.deletion_file.as_ref() else {
        return Ok((DeletionVector::NoDeletions, None));
    };
    objects.require_manifest(manifest)?;
    if deletion.inline.is_some() {
        // The verified manifest itself owns these bytes. A separate object
        // does not exist, even when a shallow clone carries a source base.
        let vector = read_manifest_inline_deletion(deletion, physical_rows, manifest.version, metadata)?;
        return Ok((vector, None));
    }
    let expected = expected_deletion_count(deletion, physical_rows, manifest.version)?;
    deletion.validate_location()?;
    let path = objects.deletion_path(manifest, fragment.id, deletion)?;
    let exact = objects.require(deletion.base_id, &path)?;
    let size = exact.size();
    if size == 0 || size > MAX_ENCODED_DELETION_BYTES {
        return Err(invalid(
            "Deletion file exceeds independent encoded byte budget",
        ));
    }
    // Deletion metadata and all hidden lineage carriers share one total bound.
    metadata.charge(size)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size as usize)
        .map_err(|_| invalid("Deletion metadata allocation exceeds its byte budget"))?;
    let mut chunks = exact.stream_range(0..size, READ_CHUNK).await?;
    while let Some(chunk) = chunks.try_next().await? {
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64 != size {
        return Err(invalid("Deletion file is not the exact accepted size"));
    }
    let vector = match deletion.file_type {
        DeletionFileType::Array => decode_array(bytes, expected)?,
        DeletionFileType::Bitmap => decode_bitmap(&bytes, expected, physical_rows)?,
    };
    if vector.len() != expected
        || vector
            .iter()
            .any(|offset| u64::from(offset) >= physical_rows)
    {
        return Err(invalid(
            "Deletion cardinality or physical offsets differ from accepted manifest",
        ));
    }
    Ok((vector, Some(exact.clone())))
}

fn expected_deletion_count(
    deletion: &DeletionFile,
    physical_rows: u64,
    manifest_version: u64,
) -> Result<usize> {
    if physical_rows == 0 || physical_rows > u64::from(u32::MAX) || deletion.read_version > manifest_version {
        return Err(invalid("Deletion file has invalid accepted row count or read version"));
    }
    deletion.num_deleted_rows
        .filter(|count| *count > 0 && *count <= MAX_DECODED_OFFSETS && *count as u64 <= physical_rows)
        .ok_or_else(|| invalid("Missing or invalid accepted deletion count"))
}

/// Decode only bytes already authenticated by the caller's verified exact
/// manifest. This does not admit a storage object or an external deletion
/// carrier. The publication owner and the selected read path share this
/// decoder and the same aggregate metadata budget.
pub(crate) fn read_manifest_inline_deletion(
    deletion: &DeletionFile,
    physical_rows: u64,
    manifest_version: u64,
    metadata: &MetadataReadBudget,
) -> Result<DeletionVector> {
    let expected = expected_deletion_count(deletion, physical_rows, manifest_version)?;
    deletion.validate_location()?;
    let bytes = deletion.inline.as_ref()
        .ok_or_else(|| invalid("Inline deletion cannot access an external carrier"))?;
    if deletion.file_type != DeletionFileType::Bitmap
        || bytes.is_empty() || bytes.len() as u64 > MAX_ENCODED_DELETION_BYTES
    {
        return Err(invalid("Inline deletion requires a bounded SDK bitmap"));
    }
    metadata.charge(bytes.len() as u64)?;
    decode_bitmap(bytes, expected, physical_rows)
}

/// Add only approved live offsets to a partial fragment. An external vector
/// would need another retained object and is outside this mutation contract.
#[cfg(any(feature = "official-candidate", all(feature = "ordinary-row-delete", feature = "qualification")))]
pub(crate) async fn extend_inline_deletion(
    local: &lance_io::object_store::ObjectStore, fragment_id: u64, version: u64,
    before: &DeletionVector, offsets: &[u32], max_inline_bytes: usize, budget: &mut u64,
) -> Result<DeletionFile> {
    use lance_table::io::deletion::write_deletion_file;
    let root = object_store::path::Path::from("inline");
    let count = before.len().checked_add(offsets.len())
        .ok_or_else(|| invalid("Row delete count overflow"))?;
    let mut bitmap = RoaringBitmap::from(before);
    bitmap.extend(offsets.iter().copied());
    let size = bitmap.serialized_size();
    if bitmap.len() != count as u64 || size > max_inline_bytes || size as u64 > *budget {
        return Err(invalid("Row deletion requires an external deletion-vector allocation"));
    }
    *budget -= size as u64;
    let after = write_deletion_file(
        &root, fragment_id, version, &DeletionVector::Bitmap(bitmap.clone()), local, size,
    ).await?.ok_or_else(|| invalid("SDK did not return the inline deletion vector"))?;
    after.validate_location()?;
    if !after.is_inline()
        || after.num_deleted_rows != Some(count)
        || after.inline.as_ref().map(|bytes| bytes.len()) != Some(size)
    {
        return Err(invalid("SDK deletion receipt differs from the original selection"));
    }
    // Read the actual SDK inline carrier, not merely its reported
    // length/cardinality. This is ordinary selected-row semantics.
    let encoded = after.inline.as_ref()
        .ok_or_else(|| invalid("SDK inline deletion carrier is missing"))?;
    let mut cursor = std::io::Cursor::new(encoded.as_ref());
    let decoded = RoaringBitmap::deserialize_from(&mut cursor)
        .map_err(|_| invalid("SDK inline deletion bitmap could not be read"))?;
    if cursor.position() != encoded.len() as u64 || decoded != bitmap {
        return Err(invalid("SDK inline deletion carrier differs from selected stable rows"));
    }
    Ok(after)
}

/// Every partition page must choose the same evidence mode. Never report
/// some partitions as visible and others as physical for the same snapshot.
/// Manifest-only enumeration can prove inline, but not external carriers.
pub(crate) fn manifest_has_inline_visibility(manifest: &Manifest) -> bool {
    use lance_table::feature_flags::{FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS};
    let mask = FLAG_DELETION_FILES | FLAG_INLINE_DELETIONS;
    let mut expected = 0;
    for fragment in manifest.fragments.iter() {
        if !fragment.overlays.is_empty() {
            return false;
        }
        if let Some(deletion) = &fragment.deletion_file {
            if !deletion.is_inline() {
                return false;
            }
            expected = mask;
        }
    }
    manifest.reader_feature_flags & mask == expected
        && manifest.writer_feature_flags & mask == expected
}

/// Independently decode the original manifest-owned inline deletion vector
/// for one page entry. The complete snapshot must have selected this mode
/// before any entry is emitted; no data object is opened or inferred.
pub(crate) fn manifest_partition_visible_rows(
    fragment: &Fragment,
    manifest_version: u64,
    metadata: &MetadataReadBudget,
) -> Result<u64> {
    let physical = fragment.physical_rows
        .ok_or_else(|| invalid("Accepted partition lacks physical rows"))? as u64;
    let deleted = match &fragment.deletion_file {
        None => 0,
        Some(deletion) => read_manifest_inline_deletion(deletion, physical, manifest_version, metadata)?.len() as u64,
    };
    physical.checked_sub(deleted)
        .ok_or_else(|| invalid("Visible partition rows exceed their physical bounds"))
}

/// The upstream writer emits one non-null UInt32 Arrow IPC batch, optionally
/// ZSTD buffer compression. Bound official FlatBuffer metadata and decoded
/// buffer sizes BEFORE invoking Arrow's decompressor, not after allocation.
fn preflight_array(bytes: &[u8], count: usize) -> Result<()> {
    if bytes.len() < 18 || &bytes[..6] != b"ARROW1" {
        return Err(invalid("Deletion array is not an Arrow IPC file"));
    }
    let tail: [u8; 10] = bytes[bytes.len() - 10..].try_into().unwrap();
    let footer_len = read_footer_length(tail)?;
    let footer_start = bytes
        .len()
        .checked_sub(10)
        .and_then(|size| size.checked_sub(footer_len))
        .filter(|start| *start >= 8)
        .ok_or_else(|| invalid("Invalid Arrow deletion footer length"))?;
    let footer = root_as_footer(checked_range(bytes, footer_start, footer_len)?)
        .map_err(|_| invalid("Invalid Arrow deletion footer"))?;
    let schema = footer
        .schema()
        .ok_or_else(|| invalid("Missing Arrow deletion schema"))?;
    if schema.endianness() != Endianness::Little {
        return Err(invalid("Unqualified Arrow deletion endianness"));
    }
    let fields = schema
        .fields()
        .ok_or_else(|| invalid("Missing Arrow deletion field"))?;
    if fields.len() != 1 || footer.dictionaries().is_some_and(|d| !d.is_empty()) {
        return Err(invalid(
            "Deletion array requires exactly one non-dictionary field",
        ));
    }
    let field = fields.get(0);
    if field.name() != Some("row_id")
        || field.nullable()
        || field.type_type() != Type::Int
        || !field
            .type_as_int()
            .is_some_and(|int| int.bitWidth() == 32 && !int.is_signed())
        || field.dictionary().is_some()
        || field
            .children()
            .is_some_and(|children| !children.is_empty())
    {
        return Err(invalid(
            "Deletion array field is not non-null UInt32 row_id",
        ));
    }
    let blocks = footer
        .recordBatches()
        .ok_or_else(|| invalid("Missing Arrow deletion record batch"))?;
    if blocks.len() != 1 {
        return Err(invalid("Deletion array must contain one record batch"));
    }
    let block = blocks.get(0);
    let offset = unsigned(block.offset())?;
    let metadata_len = unsigned(i64::from(block.metaDataLength()))?;
    let body_len = unsigned(block.bodyLength())?;
    if offset < 8 || metadata_len < 4 {
        return Err(invalid("Invalid Arrow deletion block"));
    }
    let total = metadata_len
        .checked_add(body_len)
        .ok_or_else(|| invalid("Arrow deletion block overflow"))?;
    if offset
        .checked_add(total)
        .is_none_or(|end| end > footer_start)
    {
        return Err(invalid("Arrow deletion block exceeds accepted file"));
    }
    let header = checked_range(bytes, offset, metadata_len)?;
    let prefix = if header.starts_with(&[0xff; 4]) { 8 } else { 4 };
    let meta_size = i32::from_le_bytes(checked_range(header, prefix - 4, 4)?.try_into().unwrap());
    let meta_size = unsigned(i64::from(meta_size))?;
    let message = root_as_message(checked_range(header, prefix, meta_size)?)
        .map_err(|_| invalid("Invalid Arrow deletion record metadata"))?;
    if unsigned(message.bodyLength())? != body_len {
        return Err(invalid("Arrow deletion body length mismatch"));
    }
    let batch = message
        .header_as_record_batch()
        .ok_or_else(|| invalid("Deletion message is not a record batch"))?;
    let nodes = batch
        .nodes()
        .ok_or_else(|| invalid("Missing Arrow deletion field node"))?;
    let buffers = batch
        .buffers()
        .ok_or_else(|| invalid("Missing Arrow deletion buffers"))?;
    if unsigned(batch.length())? != count
        || nodes.len() != 1
        || unsigned(nodes.get(0).length())? != count
        || nodes.get(0).null_count() != 0
        || buffers.len() != 2
        || batch.variadicBufferCounts().is_some_and(|v| !v.is_empty())
    {
        return Err(invalid(
            "Arrow deletion batch differs from accepted cardinality or layout",
        ));
    }
    let compressed = match batch.compression() {
        None => false,
        Some(c)
            if c.codec() == CompressionType::ZSTD
                && c.method() == BodyCompressionMethod::BUFFER =>
        {
            true
        }
        _ => return Err(invalid("Unqualified deletion array compression codec")),
    };
    let body = checked_range(bytes, offset + metadata_len, body_len)?;
    let expected_data = count
        .checked_mul(4)
        .ok_or_else(|| invalid("Deletion array decoded size overflow"))?;
    let mut prior_end = 0_usize;
    for (index, (minimum, maximum)) in [
        (0, count.div_ceil(8) + 7),
        (expected_data, expected_data + 7),
    ]
    .into_iter()
    .enumerate()
    {
        let buffer = buffers.get(index);
        let start = unsigned(buffer.offset())?;
        let length = unsigned(buffer.length())?;
        let encoded = checked_range(body, start, length)?;
        if length != 0 {
            if start < prior_end {
                return Err(invalid("Overlapping Arrow deletion buffers"));
            }
            prior_end = start
                .checked_add(length)
                .ok_or_else(|| invalid("Deletion buffer range overflow"))?;
        }
        let decoded = if compressed && !encoded.is_empty() {
            let length = i64::from_le_bytes(checked_range(encoded, 0, 8)?.try_into().unwrap());
            if length == -1 {
                encoded.len() - 8
            } else {
                unsigned(length)?
            }
        } else {
            encoded.len()
        };
        if decoded < minimum || decoded > maximum || (decoded == 0 && !encoded.is_empty()) {
            return Err(invalid(
                "Deletion array decoded buffer exceeds its row-derived bound",
            ));
        }
    }
    Ok(())
}

fn decode_array(bytes: Vec<u8>, count: usize) -> Result<DeletionVector> {
    preflight_array(&bytes, count)?;
    let mut reader = FileReader::try_new(Cursor::new(bytes), None)?;
    let schema = Schema::new(vec![Field::new("row_id", DataType::UInt32, false)]);
    if reader.num_batches() != 1 || reader.schema().as_ref() != &schema {
        return Err(invalid(
            "Deletion array schema differs from official contract",
        ));
    }
    let batch = reader
        .next()
        .transpose()?
        .ok_or_else(|| invalid("Missing deletion array batch"))?;
    let column = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .ok_or_else(|| invalid("Deletion array is not UInt32"))?;
    if column.len() != count || column.null_count() != 0 || reader.next().is_some() {
        return Err(invalid("Deletion array count or nullability differs"));
    }
    let mut offsets = HashSet::new();
    offsets
        .try_reserve(count)
        .map_err(|_| invalid("Deletion offset set exceeds row budget"))?;
    for value in column.values() {
        if !offsets.insert(*value) {
            return Err(invalid("Duplicate physical offset in deletion array"));
        }
    }
    Ok(DeletionVector::Set(offsets))
}

/// Bound the official portable Roaring header before the checked decoder
/// allocates containers. The maximum key/cardinality comes from the exact
/// physical row count, not from the encoded file's claimed dimensions.
fn preflight_bitmap(bytes: &[u8], count: usize, rows: u64) -> Result<()> {
    // Portable Roaring format cookie constants; actual container decoding
    // remains the upstream checked roaring crate, not a local implementation.
    const NO_RUN: u32 = 12_346;
    const RUN: u16 = 12_347;
    let cookie = u32::from_le_bytes(checked_range(bytes, 0, 4)?.try_into().unwrap());
    let (containers, descriptions) = if cookie == NO_RUN {
        (
            u32::from_le_bytes(checked_range(bytes, 4, 4)?.try_into().unwrap()) as usize,
            8,
        )
    } else if cookie as u16 == RUN {
        let containers = ((cookie >> 16) + 1) as usize;
        (containers, 4 + containers.div_ceil(8))
    } else {
        return Err(invalid("Unknown portable deletion bitmap header"));
    };
    if containers == 0 || containers > MAX_BITMAP_CONTAINERS || containers as u64 > rows.div_ceil(65_536) {
        return Err(invalid(
            "Deletion bitmap container count exceeds physical row bound",
        ));
    }
    let mut sum = 0_usize;
    let mut prior = None;
    for descriptor in checked_range(bytes, descriptions, containers * 4)?.chunks_exact(4) {
        let key = u16::from_le_bytes(descriptor[..2].try_into().unwrap());
        let cardinality = u16::from_le_bytes(descriptor[2..].try_into().unwrap()) as usize + 1;
        let base = u64::from(key) * 65_536;
        if prior.is_some_and(|previous| previous >= key)
            || base >= rows
            || cardinality as u64 > (rows - base).min(65_536)
        {
            return Err(invalid(
                "Deletion bitmap container key or cardinality exceeds physical rows",
            ));
        }
        prior = Some(key);
        sum = sum
            .checked_add(cardinality)
            .filter(|sum| *sum <= count)
            .ok_or_else(|| invalid("Deletion bitmap cardinality exceeds accepted count"))?;
    }
    if sum != count {
        return Err(invalid(
            "Deletion bitmap header count differs from accepted count",
        ));
    }
    Ok(())
}

fn decode_bitmap(bytes: &[u8], count: usize, rows: u64) -> Result<DeletionVector> {
    preflight_bitmap(bytes, count, rows)?;
    let size = bytes.len() as u64;
    let mut reader = Cursor::new(bytes);
    let bitmap = RoaringBitmap::deserialize_from(&mut reader)?;
    if reader.position() != size || bitmap.len() != count as u64 || bitmap.max().is_some_and(|v| u64::from(v) >= rows) {
        return Err(invalid(
            "Deletion bitmap has trailing bytes or wrong cardinality",
        ));
    }
    Ok(DeletionVector::Bitmap(bitmap))
}
