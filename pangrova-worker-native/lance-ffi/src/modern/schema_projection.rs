//! Exact historical schema projection for stable visible row capabilities.
//! The manifest's field identities select the carrier and physical columns;
//! raw names/positions never determine the logical data or a type coercion.
use crate::{
    accepted_objects::{physical_field_map, AcceptedObjects, SnapshotAuthority},
    exact_object::{ExactObject, MetadataReadBudget},
    physical_file::{open_scoped_file_with_budget, read_accepted_indices, METADATA_BUDGET},
    row_lineage::{PartitionPage, SnapshotRow},
    semantic_schema_v3::SemanticSchemaIdentityV3,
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

fn ordinary_field_node(field: &Field) -> bool {
    !field.is_blob() && !field.is_packed_struct() && field.dictionary.is_none()
}

fn ordinary_field(field: &Field) -> bool {
    ordinary_field_node(field) && field.children.iter().all(ordinary_field)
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

/// Use the exact same logical field-ID planner as the data reader to select
/// carrier requirements before opening any object. This is a format requirement
/// only, not an accepted provider receipt or authority to read.
pub(crate) fn projected_file_indices(
    manifest: &Manifest,
    fragment: &Fragment,
    schema: &Schema,
) -> Result<Vec<usize>> {
    Ok(plan_fragment(manifest, fragment, schema)?
        .carriers
        .into_iter()
        .map(|carrier| carrier.file)
        .collect())
}

/// Separate the existing ordinary raw grammar from the narrow typed V3
/// contract. Semantic identity is not a request to decode Blob as SQL data.
#[derive(Clone, Copy)]
pub(crate) enum ProjectionSchemaContract {
    Ordinary,
    SemanticV3(SemanticSchemaIdentityV3),
}

/// Do not trust an old same-name raw schema or simply decode bytes as the
/// requested logical type. The upstream version-specific physical mapping
/// locates the raw field for each selected column; compare type and ancestry
/// without names, which can legitimately change on metadata-only rename.
fn verify_physical_types(
    reader: &FileReader,
    file: &DataFile,
    expected: &Schema,
    accepted: &Schema,
    contract: ProjectionSchemaContract,
) -> Result<()> {
    let raw = reader.schema();
    if matches!(contract, ProjectionSchemaContract::Ordinary)
        && raw.fields.iter().any(|field| !ordinary_field(field))
    {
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
    if matches!(contract, ProjectionSchemaContract::SemanticV3(_)) {
        let selected = expected
            .fields_pre_order()
            .map(|field| field.id)
            .collect::<HashSet<_>>();
        // Build the accepted raw-ID index once, rather than searching the
        // manifest schema for each co-resident field.
        let mut unselected_blobs = HashMap::new();
        for field in accepted
            .fields
            .iter()
            .filter(|field| field.is_blob_v2() && !selected.contains(&field.id))
        {
            if let Some(raw_id) = mapping
                .get(&field.id)
                .and_then(|column| by_column.get(column))
            {
                if unselected_blobs.insert(*raw_id, field).is_some() {
                    return Err(invalid("Ambiguous accepted semantic carrier field"));
                }
            }
        }
        for raw_field in raw.fields.iter().filter(|field| !ordinary_field(field)) {
            // Only an actual top-level unselected Blob v2 in its qualified
            // V2.2 physical grammar may coexist with an ordinary projection.
            // Resolve its original accepted field by exact physical column,
            // not by its current name or a broad special-encoding allowlist.
            let known_blob = reader.version() == ConcreteFileVersion::V2_2
                && raw_field.is_blob_v2()
                && unselected_blobs.get(&raw_field.id).is_some_and(|field| {
                    let mut descriptor = (**field).clone();
                    descriptor.unload_blobs_recursive();
                    let raw_type = raw_field.data_type();
                    raw_type == field.data_type() || raw_type == descriptor.data_type()
                });
            if !known_blob {
                return Err(invalid("Unqualified specialized semantic carrier field"));
            }
        }
    }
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
                    !ordinary_field_node(actual)
                        || actual.logical_type != wanted.logical_type
                        || actual.metadata != wanted.metadata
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

/// Official Lance's declared stream schema retains the requested table
/// metadata, but its decoder converts a StructArray into each RecordBatch.
/// That Arrow conversion has no schema-level metadata. Restore the exact
/// accepted table metadata only for V3, never field metadata or a partial or
/// conflicting batch schema. The historical ordinary contract stays strict.
fn accepted_batch_schema(
    batch: RecordBatch,
    schema: &SchemaRef,
    contract: ProjectionSchemaContract,
) -> Result<RecordBatch> {
    let actual = batch.schema();
    if actual.as_ref() == schema.as_ref() {
        return Ok(batch);
    }
    if matches!(contract, ProjectionSchemaContract::SemanticV3(_))
        && actual.fields() == schema.fields()
        && actual.metadata().is_empty()
    {
        return Ok(batch.with_schema(schema.clone())?);
    }
    Err(invalid(
        "Decoded carrier schema differs from accepted projection",
    ))
}

async fn read_carrier(
    reader: &FileReader,
    schema: SchemaRef,
    offsets: &[u32],
    budget: &mut DecodedBudget,
    contract: ProjectionSchemaContract,
) -> Result<RecordBatch> {
    let mut batches = Vec::new();
    let mut count = 0_usize;
    let mut bytes = 0_usize;
    let (declared, mut stream) = read_accepted_indices(reader, offsets).await?;
    if declared.as_ref() != schema.as_ref() {
        return Err(invalid(
            "Declared carrier schema differs from accepted projection",
        ));
    }
    while let Some(batch) = stream.try_next().await? {
        let batch = accepted_batch_schema(batch, &schema, contract)?;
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

struct OpenedCarrier {
    positions: Vec<usize>,
    schema: SchemaRef,
    exact: ExactObject,
    reader: FileReader,
    contract: ProjectionSchemaContract,
}

/// Exact field-ID plan and already opened file readers for one immutable
/// partition. All carrier metadata is charged once into the caller's shared
/// metadata budget. Each page still reads exact revision ranges and owns its
/// own decoded byte budget. No cross-partition reader/cache is retained.
pub(crate) struct OpenedFragmentProjection {
    authority: SnapshotAuthority,
    fragment: u32,
    physical_rows: u64,
    schema: SchemaRef,
    carriers: Vec<OpenedCarrier>,
    absent: Vec<usize>,
}

impl OpenedFragmentProjection {
    #[cfg(test)]
    pub(crate) fn carrier_count(&self) -> usize {
        self.carriers.len()
    }

    pub(crate) async fn open(
        manifest: &Manifest,
        objects: &AcceptedObjects,
        fragment: &Fragment,
        schema: &Schema,
        metadata: &MetadataReadBudget,
        contract: ProjectionSchemaContract,
    ) -> Result<Self> {
        objects.require_manifest(manifest)?;
        if let ProjectionSchemaContract::SemanticV3(identity) = contract {
            if !identity.matches(&ArrowSchema::from(&manifest.schema)) {
                return Err(invalid(
                    "Semantic projection identity differs from accepted manifest",
                ));
            }
        }
        if !manifest
            .fragments
            .iter()
            .any(|accepted| std::ptr::eq(accepted, fragment))
        {
            return Err(invalid(
                "Projection fragment is not the exact admitted manifest member",
            ));
        }
        let physical_rows = fragment
            .physical_rows
            .ok_or_else(|| invalid("Missing accepted physical row count"))?
            as u64;
        let plan = plan_fragment(manifest, fragment, schema)?;
        let mut carriers = Vec::with_capacity(plan.carriers.len());
        for carrier in plan.carriers {
            let file = &fragment.files[carrier.file];
            let exact = objects.file(manifest, file)?;
            let reader = open_scoped_file_with_budget(
                exact.clone(),
                file.file_version()?,
                physical_rows,
                Some(carrier.projection),
                metadata.clone(),
            )
            .await?;
            verify_physical_types(&reader, file, &carrier.schema, &manifest.schema, contract)?;
            carriers.push(OpenedCarrier {
                positions: carrier.positions,
                schema: Arc::new(ArrowSchema::from(&carrier.schema)),
                exact,
                reader,
                contract,
            });
        }
        Ok(Self {
            authority: objects.authority.clone(),
            fragment: u32::try_from(fragment.id)
                .map_err(|_| invalid("Invalid accepted partition ID"))?,
            physical_rows,
            schema: Arc::new(ArrowSchema::from(schema)),
            carriers,
            absent: plan.absent,
        })
    }

    /// The partition cursor already supplies strictly increasing visible
    /// address capabilities. There is no scatter or Arrow take-copy on this
    /// path and no carrier metadata reopening for later pages.
    pub(crate) async fn read_ordered(
        &self,
        page: &PartitionPage,
        decoded_budget: usize,
    ) -> Result<RecordBatch> {
        if decoded_budget == 0 || decoded_budget > MAX_DECODED_BUDGET {
            return Err(invalid("Invalid bounded accepted partition page"));
        }
        if !page.belongs_to(&self.authority, self.fragment) {
            return Err(invalid(
                "Visible page capability differs from the opened partition",
            ));
        }
        let mut budget = DecodedBudget {
            remaining: decoded_budget,
        };
        self.read_offsets(page.offsets(), &mut budget).await
    }

    async fn read_offsets(
        &self,
        offsets: &[u32],
        budget: &mut DecodedBudget,
    ) -> Result<RecordBatch> {
        if offsets.is_empty()
            || offsets.len() > MAX_SELECTED_ROWS
            || offsets.windows(2).any(|pair| pair[0] >= pair[1])
            || offsets
                .last()
                .is_some_and(|offset| u64::from(*offset) >= self.physical_rows)
        {
            return Err(invalid("Invalid ordered accepted physical offsets"));
        }
        let mut values = vec![None::<ArrayRef>; self.schema.fields().len()];
        for carrier in &self.carriers {
            // A retained reader is not a new provider authority. Revalidate its
            // exact receipt, even if the SDK can satisfy a page from cache.
            carrier.exact.verify().await?;
            let batch = read_carrier(
                &carrier.reader,
                carrier.schema.clone(),
                offsets,
                budget,
                carrier.contract,
            )
            .await?;
            for (&position, column) in carrier.positions.iter().zip(batch.columns()) {
                if values[position].replace(column.clone()).is_some() {
                    return Err(invalid("Ambiguous decoded logical field"));
                }
            }
        }
        for &position in &self.absent {
            let array = new_null_array(self.schema.field(position).data_type(), offsets.len());
            budget.charge(array.get_array_memory_size())?;
            values[position] = Some(array);
        }
        let arrays = values
            .into_iter()
            .map(|value| value.ok_or_else(|| invalid("Unresolved accepted projected column")))
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(self.schema.clone(), arrays)?;
        if batch.num_rows() != offsets.len() {
            return Err(invalid(
                "Decoded partition page differs from accepted visibility",
            ));
        }
        Ok(batch)
    }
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
        let plan = OpenedFragmentProjection::open(
            manifest,
            objects,
            fragment,
            &schema,
            &metadata,
            ProjectionSchemaContract::Ordinary,
        )
        .await?;
        let batch = plan.read_offsets(&offsets, &mut budget).await?;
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
    if unique_rows == rows.len()
        && reordered
            .iter()
            .enumerate()
            .all(|(position, index)| position == *index as usize)
    {
        return Ok(unique);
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

#[cfg(all(test, feature = "schema-fixtures"))]
#[path = "../../sdk-tests/modern-catalog/src/schema_projection/fixtures.rs"]
mod fixtures;

#[test]
fn semantic_batch_preserves_declared_table_metadata_without_changing_fields() {
    use arrow_array::Int32Array;
    use arrow_schema::{DataType, Field};
    let fields = vec![Field::new("key", DataType::Int32, false)
        .with_metadata(HashMap::from([("unit".into(), "count".into())]))];
    let schema = Arc::new(ArrowSchema::new_with_metadata(
        fields.clone(),
        HashMap::from([("dataset-policy".into(), "owned".into())]),
    ));
    let contract =
        ProjectionSchemaContract::SemanticV3(SemanticSchemaIdentityV3::from_arrow(schema.as_ref()));
    let batch = |schema| {
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap()
    };
    let field_only = Arc::new(ArrowSchema::new(fields.clone()));
    let output = accepted_batch_schema(batch(field_only.clone()), &schema, contract).unwrap();
    assert_eq!(output.schema(), schema);
    assert_eq!(
        output.column(0).as_ref(),
        batch(field_only.clone()).column(0).as_ref()
    );
    assert!(accepted_batch_schema(
        batch(field_only),
        &schema,
        ProjectionSchemaContract::Ordinary
    )
    .is_err());
    let no_field_metadata = Arc::new(ArrowSchema::new(vec![Field::new(
        "key",
        DataType::Int32,
        false,
    )]));
    assert!(accepted_batch_schema(batch(no_field_metadata), &schema, contract).is_err());
    let other_table_policy = Arc::new(ArrowSchema::new_with_metadata(
        fields,
        HashMap::from([("dataset-policy".into(), "different".into())]),
    ));
    assert!(accepted_batch_schema(batch(other_table_policy), &schema, contract).is_err());
}
