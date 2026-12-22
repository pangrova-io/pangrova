//! Private Native read output contract shared across Lance/Arrow SDK cohorts.
//! No SDK-specific storage, planning or C symbols belong here.
use arrow_array::{ffi, Array, RecordBatch, StructArray};
use arrow_schema::ffi::FFI_ArrowSchema;

pub(crate) const MAX_BATCH_ROWS: u64 = 1_048_576;
const DEFAULT_BATCH_ROWS: usize = 8192;
pub(crate) const ROW_POSITION: &str = "$pangrova$row_position";
pub(crate) const STABLE_ROW_ID: &str = "$pangrova$stable_row_id";

pub(crate) type ExportedBatch = (ffi::FFI_ArrowArray, FFI_ArrowSchema);

/// The old Lance SDK applies deletion vectors after decoding each batch.
/// A fully deleted physical batch is a legitimate empty RecordBatch even
/// when later batches contain live rows. Only None means source EOF.
pub(crate) fn next_nonempty<E>(
    mut next: impl FnMut() -> Option<Result<RecordBatch, E>>,
) -> Option<Result<RecordBatch, E>> {
    loop {
        match next() {
            Some(Ok(batch)) if batch.num_rows() == 0 => continue,
            result => return result,
        }
    }
}

pub(crate) fn bounded_batch(batch: RecordBatch, requested: usize) -> (RecordBatch, Option<RecordBatch>) {
    let returned = batch.num_rows().min(requested);
    let remainder = (returned < batch.num_rows()).then(|| batch.slice(returned, batch.num_rows() - returned));
    (batch.slice(0, returned), remainder)
}

/// The existing physical ABI keeps its historical metadata-free root;
/// semantic identities require the actual RecordBatch schema on the wire.
enum SchemaExport {
    Physical,
    #[cfg(any(test, pangrova_sdk_semantic_output))]
    Semantic,
}

#[derive(Debug, Default, PartialEq, Eq)]
enum State {
    #[default]
    Pristine,
    Started,
    Failed,
    Exhausted,
}

/// One C reader owns one forward-only cursor. A failed SDK read or export may
/// have consumed source rows; it must not silently resume at the next batch.
/// Mark it failed before fallible work (including a caught panic), and advance
/// only after the owned Arrow C Data pair was successfully prepared.
#[derive(Debug, Default)]
pub(crate) struct ReadProgress {
    state: State,
}

impl ReadProgress {
    pub(crate) fn projection_mutable(&self) -> bool {
        self.state == State::Pristine
    }

    /// Preserve the ABI's 0 = default and hard maximum. Backends may return
    /// fewer rows according to their own qualified bounded-page limits.
    pub(crate) fn begin(
        &mut self,
        max_rows: u64,
        backend_limit: usize,
    ) -> Result<Option<usize>, String> {
        if max_rows > MAX_BATCH_ROWS || backend_limit == 0 {
            return Err(format!(
                "max_rows exceeds the Lance FFI limit of {MAX_BATCH_ROWS} or backend bound is invalid"
            ));
        }
        match self.state {
            State::Failed => {
                Err("Lance reader failed; close and reopen its exact read unit".into())
            }
            State::Exhausted => Ok(None),
            State::Pristine | State::Started => {
                self.state = State::Failed;
                let rows = if max_rows == 0 {
                    DEFAULT_BATCH_ROWS
                } else {
                    max_rows as usize
                };
                Ok(Some(rows.min(backend_limit)))
            }
        }
    }

    pub(crate) fn emit(&mut self, batch: RecordBatch) -> Result<ExportedBatch, String> {
        self.emit_with_schema(batch, SchemaExport::Physical)
    }

    #[cfg(any(test, pangrova_sdk_semantic_output))]
    pub(crate) fn emit_semantic(&mut self, batch: RecordBatch) -> Result<ExportedBatch, String> {
        self.emit_with_schema(batch, SchemaExport::Semantic)
    }

    fn emit_with_schema(
        &mut self,
        batch: RecordBatch,
        schema_export: SchemaExport,
    ) -> Result<ExportedBatch, String> {
        if self.state != State::Failed {
            return Err("Lance reader has no in-progress read".into());
        }
        if batch.num_rows() == 0 {
            return Err("Lance reader cannot emit an empty successful batch".into());
        }
        let pair = match schema_export {
            SchemaExport::Physical => ffi::to_ffi(&StructArray::from(batch).into_data())
                .map_err(|error| format!("Arrow FFI export error: {error}"))?,
            #[cfg(any(test, pangrova_sdk_semantic_output))]
            SchemaExport::Semantic => {
                // Export the actual schema once, rather than building then
                // discarding the metadata-free StructArray root schema.
                let schema = FFI_ArrowSchema::try_from(batch.schema().as_ref())
                    .map_err(|error| format!("Arrow FFI schema export error: {error}"))?;
                let data = StructArray::from(batch).into_data();
                (ffi::FFI_ArrowArray::new(&data), schema)
            }
        };
        self.state = State::Started;
        Ok(pair)
    }

    pub(crate) fn exhausted(&mut self) {
        self.state = State::Exhausted;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn physical_batch_limit_preserves_the_remaining_rows_without_copy() {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        let source = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
        let (first, rest) = bounded_batch(source, 1);
        assert_eq!(first.num_rows(), 1);
        let rest = rest.unwrap();
        assert_eq!(rest.num_rows(), 2);
        assert_eq!(rest.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[2, 3]);
    }

    #[test]
    fn empty_sdk_batches_are_not_eof_and_do_not_hide_next_error_or_data() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![7, 8]))]).unwrap();
        let empty = batch.slice(0, 0);
        let mut stream = [
            Ok(empty.clone()),
            Ok(empty.clone()),
            Ok(batch.clone()),
            Ok(empty.clone()),
            Err("SDK read failed"),
            Ok(empty.clone()),
        ]
        .into_iter();
        assert_eq!(next_nonempty(|| stream.next()).unwrap().unwrap(), batch);
        assert_eq!(
            next_nonempty(|| stream.next()).unwrap().unwrap_err(),
            "SDK read failed"
        );
        assert!(next_nonempty(|| stream.next()).is_none());
        let mut progress = ReadProgress::default();
        assert_eq!(progress.begin(1, 4096).unwrap(), Some(1));
        assert!(progress.emit(empty).is_err());
        assert!(progress.begin(1, 4096).is_err());
    }

    #[test]
    fn semantic_output_preserves_complete_schema_with_existing_array_ownership() {
        use std::collections::HashMap;

        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("id", DataType::Int64, false)
                .with_metadata(HashMap::from([("unit".into(), "count".into())]))],
            HashMap::from([("dataset-policy".into(), "original".into())]),
        ));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7, 8]))])
                .unwrap();

        let mut legacy = ReadProgress::default();
        legacy.begin(2, 4096).unwrap();
        let (legacy_array, legacy_schema) = legacy.emit(batch.clone()).unwrap();
        let legacy_type = Schema::try_from(&legacy_schema).unwrap();
        assert_eq!(legacy_type.fields(), schema.fields());
        assert!(legacy_type.metadata().is_empty());

        let mut semantic = ReadProgress::default();
        semantic.begin(2, 4096).unwrap();
        let (array, actual_schema) = semantic.emit_semantic(batch).unwrap();
        drop(legacy);
        drop(semantic);
        assert_eq!(Schema::try_from(&actual_schema).unwrap(), *schema);
        for (array, c_schema) in [(legacy_array, legacy_schema), (array, actual_schema)] {
            let data = unsafe { ffi::from_ffi(array, &c_schema) }.unwrap();
            let output = RecordBatch::from(StructArray::from(data));
            assert_eq!(output.schema().fields(), schema.fields());
            assert_eq!(
                output
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[7, 8]
            );
        }
    }

    #[test]
    fn exact_native_read_batch_ownership_and_terminal_progress() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_POSITION, DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        let full = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![i64::MIN, 7, i64::MAX])),
                Arc::new(StringArray::from(vec![Some("first"), None, Some("末")])),
            ],
        )
        .unwrap();
        let mut reader = ReadProgress::default();
        assert!(reader.projection_mutable());
        assert!(reader.begin(MAX_BATCH_ROWS + 1, 4096).is_err());
        assert!(reader.projection_mutable());
        assert_eq!(reader.begin(0, 4096).unwrap(), Some(4096));
        let (first_array, first_schema) = reader.emit(full.slice(0, 1)).unwrap();
        assert!(!reader.projection_mutable());
        assert_eq!(reader.begin(2, 4096).unwrap(), Some(2));
        let (second_array, second_schema) = reader.emit(full.slice(1, 2)).unwrap();
        assert_eq!(reader.begin(1, 4096).unwrap(), Some(1));
        reader.exhausted();
        assert_eq!(reader.begin(1, 4096).unwrap(), None);
        drop(reader);
        drop(full);
        // Actual C Data slots own their buffers after both source and reader close.
        let first = unsafe { ffi::from_ffi(first_array, &first_schema) }.unwrap();
        let second = unsafe { ffi::from_ffi(second_array, &second_schema) }.unwrap();
        let first = RecordBatch::from(StructArray::from(first));
        let second = RecordBatch::from(StructArray::from(second));
        assert_eq!(first.schema().field(0).name(), ROW_POSITION);
        assert_eq!(first.num_rows(), 1);
        assert_eq!(
            first
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[i64::MIN]
        );
        assert_eq!(
            first
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "first"
        );
        assert_eq!(second.num_rows(), 2);
        assert_eq!(
            second
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[7, i64::MAX]
        );
        let words = second
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(words.is_null(0));
        assert_eq!(words.value(1), "末");
        let mut failed = ReadProgress::default();
        assert_eq!(failed.begin(1, 4096).unwrap(), Some(1));
        // Simulate actual SDK failure/panic after consuming a source batch.
        assert!(failed.begin(1, 4096).is_err());
        assert!(!failed.projection_mutable());
    }
}
