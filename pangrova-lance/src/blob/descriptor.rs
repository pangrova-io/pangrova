//! Typed interpretation of the official physical Blob v2 descriptor. Format
//! semantics select a range in an already accepted object inventory; they do
//! not construct storage providers, scan a URI, or confer deletion authority.
#[cfg(all(test, feature = "physical-fixtures"))]
use std::collections::HashMap;
use std::ops::Range;

use arrow_array::{Array, StringArray, StructArray, UInt32Array, UInt64Array, UInt8Array};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use futures::stream::BoxStream;
use lance_core::{
    datatypes::{BlobKind, BlobV2Layout},
    utils::{
        address::RowAddress,
        blob::{blob_path, validate_managed_reference},
    },
    Error, Result,
};
use object_store::path::Path;

use crate::{
    table::accepted_objects::{AcceptedObjects, DataFileLocation}, storage::exact_object::ExactObject, read::row_lineage::SnapshotRow,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Descriptor {
    Inline(Range<u64>),
    Packed {
        blob_id: u32,
        range: Range<u64>,
    },
    Dedicated {
        blob_id: u32,
        size: u64,
    },
    External {
        base_id: u32,
        uri: String,
        position: u64,
        size: u64,
    },
    Managed {
        explicit_base: Option<u32>,
        relative: Path,
        range: Range<u64>,
    },
}

fn invalid(message: &'static str) -> Error {
    Error::invalid_input(message)
}

fn checked_range(position: u64, size: u64) -> Result<Range<u64>> {
    Ok(position
        ..position
            .checked_add(size)
            .ok_or_else(|| invalid("Blob range overflow"))?)
}

fn column<'a, A: Array + 'static>(values: &'a StructArray, index: usize) -> Result<&'a A> {
    values
        .column(index)
        .as_any()
        .downcast_ref::<A>()
        .ok_or_else(|| invalid("Blob descriptor column has unexpected physical type"))
}

/// The upstream descriptor layout permits historical nullable children. Null
/// parent or nullable kind is null; a valid zero-size descriptor is not null.
pub(crate) fn decode(
    field: &Field,
    values: &StructArray,
    row: usize,
) -> Result<Option<Descriptor>> {
    let DataType::Struct(children) = field.data_type() else {
        return Err(invalid("Blob descriptor field is not a struct"));
    };
    if BlobV2Layout::classify(children) != Some(BlobV2Layout::Descriptor)
        || values.data_type() != field.data_type()
        || field
            .metadata()
            .get("lance-encoding:blob")
            .map(String::as_str)
            != Some("true")
        || row >= values.len()
    {
        return Err(invalid(
            "Column is not an exact tagged physical Blob v2 descriptor",
        ));
    }
    let kinds = column::<UInt8Array>(values, 0)?;
    if values.is_null(row) || kinds.is_null(row) {
        return Ok(None);
    }
    let positions = column::<UInt64Array>(values, 1)?;
    let sizes = column::<UInt64Array>(values, 2)?;
    let ids = column::<UInt32Array>(values, 3)?;
    let uris = column::<StringArray>(values, 4)?;
    if positions.is_null(row) || sizes.is_null(row) || ids.is_null(row) || uris.is_null(row) {
        return Err(invalid("Non-null Blob descriptor is incomplete"));
    }
    let kind = BlobKind::try_from(kinds.value(row))?;
    let position = positions.value(row);
    let size = sizes.value(row);
    let id = ids.value(row);
    let uri = uris.value(row);
    let range = checked_range(position, size)?;
    let descriptor = match kind {
        BlobKind::Inline if id == 0 && uri.is_empty() => Descriptor::Inline(range),
        BlobKind::Packed if id != 0 && uri.is_empty() => Descriptor::Packed { blob_id: id, range },
        BlobKind::Dedicated if id != 0 && position == 0 && uri.is_empty() => {
            Descriptor::Dedicated { blob_id: id, size }
        }
        BlobKind::External if !uri.is_empty() => Descriptor::External {
            base_id: id,
            uri: uri.to_owned(),
            position,
            size,
        },
        BlobKind::Managed | BlobKind::ManagedWithBase => {
            if kind == BlobKind::Managed && id != 0 {
                return Err(invalid(
                    "Implicit Managed Blob cannot select an explicit base",
                ));
            }
            let relative = validate_managed_reference(uri, position, size)?;
            Descriptor::Managed {
                explicit_base: (kind == BlobKind::ManagedWithBase).then_some(id),
                relative,
                range,
            }
        }
        _ => {
            return Err(invalid(
                "Blob descriptor contains inconsistent storage-kind fields",
            ))
        }
    };
    Ok(Some(descriptor))
}

/// Positive receipt inventory for the scope, supplied by the caller. An
/// unknown reference is not an object and must not be looked up by listing.
/// This proof has no producer or mutable catalog/retention operations.
#[cfg(all(test, feature = "physical-fixtures"))]
pub(crate) struct SnapshotInventory {
    pub(crate) snapshot: String,
    pub(crate) files: HashMap<(u32, u32), DataFileLocation>,
    pub(crate) objects: AcceptedObjects,
}

pub(crate) struct ResolvedBlob {
    pub(crate) object: ExactObject,
    pub(crate) range: Range<u64>,
}

impl ResolvedBlob {
    pub(crate) fn size(&self) -> u64 {
        self.range.end - self.range.start
    }

    pub(crate) async fn stream_range(
        &self,
        relative: Range<u64>,
        chunk_size: usize,
    ) -> Result<BoxStream<'static, object_store::Result<Bytes>>> {
        if relative.start > relative.end || relative.end > self.size() {
            return Err(invalid("Requested bytes exceed the selected Blob descriptor"));
        }
        // Both sums fit within the admitted descriptor's absolute end.
        let start = self.range.start + relative.start;
        let end = self.range.start + relative.end;
        Ok(self.object.stream_range(start..end, chunk_size).await?)
    }
}

#[cfg(all(test, feature = "physical-fixtures"))]
impl SnapshotInventory {
    pub(crate) fn resolve(
        &self,
        row: &SnapshotRow,
        field_id: u32,
        descriptor: &Descriptor,
    ) -> Result<ResolvedBlob> {
        let file = self
            .files
            .get(&(row.address().fragment_id(), field_id))
            .ok_or_else(|| invalid("No accepted data file for physical Blob row and field"))?;
        resolve_from_file(&self.objects, &self.snapshot, row, file, descriptor)
    }
}

/// Typed storage placement selected from an actual official Blob v2 descriptor.
/// No external URI or provider credentials cross this private read contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlobPlacement {
    Inline,
    Packed,
    Dedicated,
    Managed,
    ManagedWithBase,
    External([u8; 32]),
}

/// Exact format-selected dependency (not an ownership or provider receipt).
/// Its payload range cannot be widened after the descriptor was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BlobRequirement {
    pub(crate) placement: BlobPlacement,
    pub(crate) base_id: Option<u32>,
    pub(crate) object_path: Path,
    pub(crate) offset: u64,
    pub(crate) length: u64,
    pub(crate) expected_object_bytes: Option<u64>,
}

pub(crate) struct BlobTarget {
    requirement: BlobRequirement,
    range: Range<u64>,
}

impl BlobTarget {
    pub(crate) fn requirement(&self) -> &BlobRequirement {
        &self.requirement
    }

    /// The caller-accepted exact inventory must contain this same object.
    /// A format requirement never authorizes a current-path observation.
    pub(crate) fn resolve(&self, objects: &AcceptedObjects) -> Result<ResolvedBlob> {
        let object = objects.require(self.requirement.base_id, &self.requirement.object_path)?;
        if let BlobPlacement::External(expected) = self.requirement.placement {
            if object.blob_receipt() != Some(expected) {
                return Err(invalid("External Blob requires its original retained S3 receipt"));
            }
        }
        if self.range.start > self.range.end || self.range.end > object.size()
            || self.requirement.expected_object_bytes.is_some_and(|size| size != object.size())
        {
            return Err(invalid("Blob range exceeds the accepted physical object or dedicated size"));
        }
        Ok(ResolvedBlob { object: object.clone(), range: self.range.clone() })
    }
}

// A private locator, never a provider URL. Decode only the spelling emitted by
// the retained writer. Resolution still requires the same accepted receipt.
pub(crate) const RETAINED_PREFIX: &str = "pangrova-retained://v1/";

fn retained_locator(uri: &str, offset: u64, size: u64) -> Result<([u8; 32], Path)> {
    let (seal, path) = uri.strip_prefix(RETAINED_PREFIX).and_then(|value| value.split_once('/'))
        .ok_or_else(|| invalid("External Blob requires separate exact external read authority"))?;
    if size == 0 || seal.len() != 64 || !seal.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || !path.starts_with("_blobs/")
        || !path.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-/=".contains(&b)) {
        return Err(invalid("Invalid retained Blob receipt or path"));
    }
    let relative = validate_managed_reference(path, offset, size)?;
    if relative.as_ref() != path {
        return Err(invalid("Retained Blob path must be canonical"));
    }
    let mut digest = [0_u8; 32];
    for (index, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&seal[index * 2..index * 2 + 2], 16)
            .map_err(|_| invalid("Invalid retained Blob receipt"))?;
    }
    Ok((digest, relative))
}

/// The exact file must be selected by the manifest field-ID mapping before
/// this call. One path for Blob descriptor resolution, independent of the
/// caller's indexing or scan shape.
pub(crate) fn resolve_from_file(
    objects: &AcceptedObjects,
    snapshot: &str,
    row: &SnapshotRow,
    file: &DataFileLocation,
    descriptor: &Descriptor,
) -> Result<ResolvedBlob> {
    select_from_file(objects, snapshot, row, file, descriptor)?.resolve(objects)
}

/// Resolve the format dependency before opening the payload. This enables a
/// catalog caller to request the original exact receipt by its selected path,
/// without an SDK list or external URI fallback.
pub(crate) fn select_from_file(
    objects: &AcceptedObjects,
    snapshot: &str,
    row: &SnapshotRow,
    file: &DataFileLocation,
    descriptor: &Descriptor,
) -> Result<BlobTarget> {
    if !row.belongs_to(objects)
        || row.snapshot() != snapshot
        || row.address().fragment_id() == RowAddress::TOMBSTONE_FRAG
        || u64::from(row.address().row_offset()) >= file.physical_rows
    {
        return Err(invalid(
            "Physical Blob row differs from accepted snapshot or physical bounds",
        ));
    }
    if !file.path.prefix_matches(objects.root(file.base)?) {
        return Err(invalid(
            "Accepted data file lies outside its authorized base",
        ));
    }
    let (placement, base, path, range, expected_object_bytes) = match descriptor {
        Descriptor::Inline(range) =>
            (BlobPlacement::Inline, file.base, file.path.clone(), range.clone(), None),
        Descriptor::Packed { blob_id, range } => {
            let path = sidecar(file, *blob_id)?;
            (BlobPlacement::Packed, file.base, path, range.clone(), None)
        }
        Descriptor::Dedicated { blob_id, size } => {
            let path = sidecar(file, *blob_id)?;
            (BlobPlacement::Dedicated, file.base, path, 0..*size, Some(*size))
        }
        Descriptor::Managed { explicit_base, relative, range } => {
            let base = explicit_base.or(file.base);
            let root = objects.root(base)?;
            let path = Path::from_iter(root.parts().chain(relative.parts()));
            let placement = if explicit_base.is_some() { BlobPlacement::ManagedWithBase }
                else { BlobPlacement::Managed };
            (placement, base, path, range.clone(), None)
        }
        Descriptor::External { base_id, uri, position, size } => {
            if *base_id != 0 || file.base.is_some() {
                return Err(invalid("External Blob requires separate exact external read authority"));
            }
            let (digest, relative) = retained_locator(uri, *position, *size)?;
            let path = Path::from_iter(objects.root(None)?.parts().chain(relative.parts()));
            (BlobPlacement::External(digest), None, path, checked_range(*position, *size)?, None)
        }
    };
    let length = range.end.checked_sub(range.start)
        .ok_or_else(|| invalid("Blob range ordering"))?;
    Ok(BlobTarget {
        requirement: BlobRequirement {
            placement, base_id: base, object_path: path,
            offset: range.start, length, expected_object_bytes,
        },
        range,
    })
}

fn sidecar(file: &DataFileLocation, blob_id: u32) -> Result<Path> {
    let file_name = file
        .path
        .filename()
        .and_then(|name| name.strip_suffix(".lance"))
        .filter(|name| !name.is_empty())
        .ok_or_else(|| invalid("Accepted Blob data file has no exact Lance file key"))?;
    let parent = file
        .path
        .parent()
        .ok_or_else(|| invalid("Accepted data file has no parent"))?;
    // Follow the official SDK sidecar naming function, not a second
    // provider/business-layer path implementation.
    Ok(blob_path(&parent, file_name, blob_id))
}

#[cfg(all(test, feature = "physical-fixtures"))]
#[path = "../../sdk-tests/modern-catalog/src/blob_descriptor/fixtures.rs"]
mod fixtures;
