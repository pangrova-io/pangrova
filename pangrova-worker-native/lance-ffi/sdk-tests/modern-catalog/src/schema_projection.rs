//! Exact historical schema projection for stable visible row capabilities.
//! The manifest's field identities select the carrier and physical columns;
//! raw names/positions never determine the logical data or a type coercion.
use crate::{
    accepted_objects::{physical_field_map, AcceptedObjects},
    exact_object::MetadataReadBudget,
    physical_file::{open_scoped_file_with_budget, read_accepted_indices, METADATA_BUDGET},
    row_lineage::SnapshotRow,
};
use arrow_array::{new_null_array, ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use arrow_select::{concat::concat_batches, take::take};
use futures::TryStreamExt;
use lance_core::{
    datatypes::{Field, Schema},
    Error, Result,
};
use lance_file::{
    reader::{FileReader, ReaderProjection},
    version::ConcreteFileVersion,
    versions,
};
use lance_table::format::{DataFile, Fragment, Manifest};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

const MAX_SELECTED_ROWS: usize = 4096;
const MAX_FIELDS: usize = 256;
const MAX_DECODED_BUDGET: usize = 64 * 1024 * 1024;
fn invalid(message: &'static str) -> Error {
    Error::invalid_input(message)
}

struct CarrierProjection {
    file: usize,
    positions: Vec<usize>,
    schema: Schema,
    projection: ReaderProjection,
}

struct FragmentProjection {
    carriers: Vec<CarrierProjection>,
    absent: Vec<usize>,
}

fn ordinary_field(field: &Field) -> bool {
    !field.is_blob()
        && !field.is_packed_struct()
        && field.dictionary.is_none()
        && field.children.iter().all(ordinary_field)
}

pub(crate) fn select_schema(manifest: &Manifest, columns: &[&str]) -> Result<Schema> {
    if columns.is_empty() || columns.len() > MAX_FIELDS {
        return Err(invalid("Invalid bounded logical projection"));
    }
    manifest.schema.validate()?;
    let mut ids = HashSet::new();
    for field in manifest.schema.fields_pre_order() {
        if field.id < 0 || !ids.insert(field.id) {
            return Err(invalid(
                "Invalid or repeated accepted logical field identity",
            ));
        }
    }
    let mut requested = HashSet::new();
    let mut fields = Vec::with_capacity(columns.len());
    for name in columns {
        if !requested.insert(*name) {
            return Err(invalid("Duplicate projected column name"));
        }
        let field = manifest
            .schema
            .fields
            .iter()
            .find(|field| field.name == *name)
            .ok_or_else(|| invalid("Column is absent from the exact accepted schema"))?;
        if !ordinary_field(field) {
            return Err(invalid(
                "Specialized Blob, packed or dictionary projection is not qualified here",
            ));
        }
        fields.push(field.clone());
    }
    Ok(Schema {
        fields,
        metadata: manifest.schema.metadata.clone(),
    })
}

fn field_map(file: &DataFile) -> Result<BTreeMap<u32, u32>> {
    Ok(physical_field_map(file)?
        .into_iter()
        .filter_map(|(id, column)| u32::try_from(id).ok().map(|id| (id, column)))
        .collect())
}

fn plan_fragment(
    manifest: &Manifest,
    fragment: &Fragment,
    schema: &Schema,
) -> Result<FragmentProjection> {
    if !fragment.overlays.is_empty() {
        return Err(invalid("Schema projection rejects unsupported overlays"));
    }
    let physical: Vec<Schema> = fragment
        .files
        .iter()
        .map(|file| file.schema(&manifest.schema))
        .collect();
    let mut groups = BTreeMap::<usize, Vec<(usize, Field)>>::new();
    let mut absent = Vec::new();
    for (position, expected) in schema.fields.iter().enumerate() {
        let mut carriers = physical.iter().enumerate().filter_map(|(index, physical)| {
            physical
                .fields
                .iter()
                .find(|field| field.id == expected.id)
                .map(|field| (index, field))
        });
        match carriers.next() {
            Some((index, field)) if field == expected && carriers.next().is_none() => {
                groups
                    .entry(index)
                    .or_default()
                    .push((position, expected.clone()));
            }
            Some(_) => {
                return Err(invalid(
                    "Partial nested or ambiguous field carrier is not qualified",
                ))
            }
            None if expected.nullable
                && expected.children.is_empty()
                && !fragment
                    .files
                    .iter()
                    .any(|file| file.fields.contains(&expected.id)) =>
            {
                // Only an actual metadata-only absent nullable scalar can
                // become typed null; no same-name old field or bad map fallback.
                absent.push(position);
            }
            None => {
                return Err(invalid(
                    "Required or declared physical field has no exact carrier",
                ))
            }
        }
    }
    let mut carriers = Vec::new();
    for (index, fields) in groups {
        let file = &fragment.files[index];
        let version = file.file_version()?;
        if !matches!(
            version,
            ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_1 | ConcreteFileVersion::V2_2
        ) {
            return Err(invalid("Unqualified schema projection physical grammar"));
        }
        let (positions, fields): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
        let carrier_schema = Schema {
            fields,
            metadata: schema.metadata.clone(),
        };
        let projection = versions::reader_projection_from_field_ids(
            version,
            &carrier_schema,
            &field_map(file)?,
        )?;
        let expected_columns: usize = carrier_schema
            .fields
            .iter()
            .map(|field| versions::physical_column_count(version, field))
            .sum();
        if projection.column_indices.len() != expected_columns || expected_columns == 0 {
            return Err(invalid(
                "Accepted carrier does not supply every projected physical column",
            ));
        }
        carriers.push(CarrierProjection {
            file: index,
            positions,
            schema: carrier_schema,
            projection,
        });
    }
    Ok(FragmentProjection { carriers, absent })
}

/// Do not trust an old same-name raw schema or simply decode bytes as the
/// requested logical type. The upstream version-specific physical mapping
/// locates the raw field for each selected column; compare type and ancestry
/// without names, which can legitimately change on metadata-only rename.
fn verify_physical_types(reader: &FileReader, file: &DataFile, expected: &Schema) -> Result<()> {
    let raw = reader.schema();
    if raw.fields.iter().any(|field| !ordinary_field(field)) {
        return Err(invalid(
            "Specialized raw grammar not supported by ordinary schema projection",
        ));
    }
    let (raw_ids, raw_indices) = versions::data_file_columns(reader.version(), raw);
    let mut by_column = HashMap::new();
    for (id, column) in raw_ids.into_iter().zip(raw_indices) {
        if column >= 0 && by_column.insert(column as u32, id).is_some() {
            return Err(invalid("Ambiguous raw physical column"));
        }
    }
    let mapping = physical_field_map(file)?;
    for field in expected.fields_pre_order() {
        if let Some(column) = mapping.get(&field.id) {
            let raw_id = by_column.get(column).ok_or_else(|| {
                invalid("Accepted field has no corresponding raw physical column")
            })?;
            let raw_path = raw
                .field_ancestry_by_id(*raw_id)
                .ok_or_else(|| invalid("Missing raw field ancestry"))?;
            let expected_path = expected
                .field_ancestry_by_id(field.id)
                .ok_or_else(|| invalid("Missing accepted field ancestry"))?;
            if raw_path.len() != expected_path.len()
                || raw_path.iter().zip(expected_path).any(|(actual, wanted)| {
                    actual.logical_type != wanted.logical_type || actual.metadata != wanted.metadata
                })
            {
                return Err(invalid("Accepted logical field type or structural ancestry differs from physical carrier"));
            }
        }
    }
    Ok(())
}

struct DecodedBudget {
    remaining: usize,
}
impl DecodedBudget {
    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or_else(|| invalid("Selected projection exceeds decoded byte budget"))?;
        Ok(())
    }
    fn reserve_copy(&self, bytes: usize) -> Result<()> {
        if bytes > self.remaining {
            return Err(invalid(
                "Selected projection copy exceeds decoded byte budget",
            ));
        }
        Ok(())
    }
}

async fn read_carrier(
    reader: &FileReader,
    schema: SchemaRef,
    offsets: &[u32],
    budget: &mut DecodedBudget,
) -> Result<RecordBatch> {
    let mut batches = Vec::new();
    let mut count = 0_usize;
    let mut bytes = 0_usize;
    let mut stream = read_accepted_indices(reader, offsets).await?;
    while let Some(batch) = stream.try_next().await? {
        if batch.schema().as_ref() != schema.as_ref() {
            return Err(invalid(
                "Decoded carrier schema differs from accepted projection",
            ));
        }
        count = count
            .checked_add(batch.num_rows())
            .filter(|count| *count <= offsets.len())
            .ok_or_else(|| invalid("Carrier rows exceed accepted selection"))?;
        let size = batch.get_array_memory_size();
        budget.charge(size)?;
        bytes = bytes
            .checked_add(size)
            .ok_or_else(|| invalid("Decoded carrier byte count overflow"))?;
        batches.push(batch);
    }
    if count != offsets.len() {
        return Err(invalid("Carrier selection ended before all accepted rows"));
    }
    if batches.len() == 1 {
        return Ok(batches.pop().unwrap());
    }
    budget.reserve_copy(bytes)?;
    let output = concat_batches(&schema, &batches)?;
    budget.charge(output.get_array_memory_size())?;
    Ok(output)
}

/// Bounded scatter selection, grouped by physical fragment and carrier.
/// Outputs retain the exact requested logical field order and stable-ID input
/// order (including duplicate requests), regardless of historical file order.
pub(crate) async fn read_visible_projection(
    manifest: &Manifest,
    objects: &AcceptedObjects,
    rows: &[SnapshotRow],
    columns: &[&str],
    metadata_budget: u64,
    decoded_budget: usize,
) -> Result<RecordBatch> {
    objects.require_manifest(manifest)?;
    if rows.is_empty()
        || rows.len() > MAX_SELECTED_ROWS
        || decoded_budget == 0
        || decoded_budget > MAX_DECODED_BUDGET
        || metadata_budget == 0
        || metadata_budget > METADATA_BUDGET
    {
        return Err(invalid("Invalid exact visible projection budget"));
    }
    let schema = select_schema(manifest, columns)?;
    let output_schema = Arc::new(ArrowSchema::from(&schema));
    let mut groups = BTreeMap::<u32, BTreeMap<u32, Vec<usize>>>::new();
    for (position, row) in rows.iter().enumerate() {
        if !row.belongs_to(objects) {
            return Err(invalid(
                "Visible row capability belongs to a different exact manifest",
            ));
        }
        let address = row.address();
        groups
            .entry(address.fragment_id())
            .or_default()
            .entry(address.row_offset())
            .or_default()
            .push(position);
    }
    let metadata = MetadataReadBudget::new(metadata_budget);
    let mut budget = DecodedBudget {
        remaining: decoded_budget,
    };
    let mut output_batches = Vec::new();
    let mut reordered = vec![0_u32; rows.len()];
    let mut unique_rows = 0_usize;
    let mut unique_bytes = 0_usize;
    for (fragment_id, requested) in groups {
        let fragment = manifest
            .fragments
            .iter()
            .find(|fragment| fragment.id == u64::from(fragment_id))
            .ok_or_else(|| invalid("Visible row has no accepted fragment"))?;
        let physical_rows = fragment
            .physical_rows
            .ok_or_else(|| invalid("Missing accepted physical row count"))?
            as u64;
        let offsets = requested.keys().copied().collect::<Vec<_>>();
        if offsets
            .last()
            .is_some_and(|offset| u64::from(*offset) >= physical_rows)
        {
            return Err(invalid("Visible row offset outside accepted fragment"));
        }
        let plan = plan_fragment(manifest, fragment, &schema)?;
        let mut values = vec![None::<ArrayRef>; schema.fields.len()];
        for carrier in plan.carriers {
            let file = &fragment.files[carrier.file];
            let exact = objects.file(manifest, file)?;
            let reader = open_scoped_file_with_budget(
                exact,
                file.file_version()?,
                physical_rows,
                Some(carrier.projection),
                metadata.clone(),
            )
            .await?;
            verify_physical_types(&reader, file, &carrier.schema)?;
            let carrier_schema = Arc::new(ArrowSchema::from(&carrier.schema));
            let batch = read_carrier(&reader, carrier_schema, &offsets, &mut budget).await?;
            for (position, column) in carrier.positions.into_iter().zip(batch.columns()) {
                if values[position].replace(column.clone()).is_some() {
                    return Err(invalid("Ambiguous decoded logical field"));
                }
            }
        }
        for position in plan.absent {
            let array = new_null_array(output_schema.field(position).data_type(), offsets.len());
            budget.charge(array.get_array_memory_size())?;
            values[position] = Some(array);
        }
        let arrays = values
            .into_iter()
            .map(|value| value.ok_or_else(|| invalid("Unresolved accepted projected column")))
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(output_schema.clone(), arrays)?;
        unique_bytes = unique_bytes
            .checked_add(batch.get_array_memory_size())
            .ok_or_else(|| invalid("Visible output byte count overflow"))?;
        for (offset, requests) in requested.into_values().enumerate() {
            let index = u32::try_from(unique_rows + offset)
                .map_err(|_| invalid("Selected row output ordinal overflow"))?;
            for request in requests {
                reordered[request] = index;
            }
        }
        unique_rows += offsets.len();
        output_batches.push(batch);
    }
    let unique = if output_batches.len() == 1 {
        output_batches.pop().unwrap()
    } else {
        budget.reserve_copy(unique_bytes)?;
        let output = concat_batches(&output_schema, &output_batches)?;
        budget.charge(output.get_array_memory_size())?;
        output
    };
    if unique.num_rows() != unique_rows {
        return Err(invalid("Unique visible output count differs"));
    }
    // Request duplicates can expand the output, conservatively bound the
    // output allocation before Arrow take. No full-fragment materialization.
    let multiplicity = reordered
        .iter()
        .fold(HashMap::new(), |mut counts, index| {
            *counts.entry(*index).or_insert(0_usize) += 1;
            counts
        })
        .into_values()
        .max()
        .unwrap_or(1);
    budget.reserve_copy(
        unique
            .get_array_memory_size()
            .checked_mul(multiplicity)
            .ok_or_else(|| invalid("Visible output duplication bound overflow"))?,
    )?;
    let indices = UInt32Array::from(reordered);
    let columns = unique
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &indices, None).map_err(Error::from))
        .collect::<Result<Vec<_>>>()?;
    let output = RecordBatch::try_new(output_schema, columns)?;
    budget.charge(output.get_array_memory_size())?;
    if output.num_rows() != rows.len() {
        return Err(invalid("Visible output count differs from request"));
    }
    Ok(output)
}

#[cfg(test)]
mod fixtures;
