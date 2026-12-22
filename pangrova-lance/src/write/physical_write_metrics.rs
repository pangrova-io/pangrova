//! Physical encoder observations, never a provider publication receipt.
//! Share one definition of input and converted-buffer accounting across the
//! ordinary writer and SDK migration; neither SDK owns Pangrova's metrics.
use arrow_array::RecordBatch;

#[derive(Debug, Clone)]
pub(crate) struct WriteMetrics {
    pub(crate) rows: u64,
    pub(crate) input_bytes: u64,
    pub(crate) columnar_conversion_copied_bytes: u64,
    pub(crate) null_counts: Vec<u64>,
}

impl WriteMetrics {
    pub(crate) fn new(columns: usize) -> Self {
        Self {
            rows: 0,
            input_bytes: 0,
            columnar_conversion_copied_bytes: 0,
            null_counts: vec![0; columns],
        }
    }

    /// Account only an ordinary batch whose SDK write already succeeded.
    /// Bytes count the original incoming Arrow buffers, not the adapted
    /// representation. Nulls count rows in the actual encoded top-level columns.
    pub(crate) fn record(&mut self, encoded: &RecordBatch, input_bytes: u64) -> Result<(), String> {
        if encoded.num_columns() != self.null_counts.len() {
            return Err("Physical statistics differ from encoded columns".into());
        }
        let rows = self.rows.checked_add(encoded.num_rows() as u64)
            .ok_or("Physical row count overflow")?;
        let bytes = self.input_bytes.checked_add(input_bytes)
            .ok_or("Physical input buffer bytes overflow")?;
        // A failed count must not leave a partly updated observation.
        if self.null_counts.iter().zip(encoded.columns()).any(|(count, column)|
            count.checked_add(column.null_count() as u64).is_none()) {
            return Err("Physical null count overflow".into());
        }
        self.rows = rows;
        self.input_bytes = bytes;
        for (count, column) in self.null_counts.iter_mut().zip(encoded.columns()) {
            *count += column.null_count() as u64;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn multi_batch_metrics_use_original_input_bytes_and_encoded_nulls() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        let first = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("first"), None, Some("third")])),
        ]).unwrap();
        let last = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from(vec![4, 5])),
            Arc::new(StringArray::from(vec![None, Some("last")])),
        ]).unwrap();
        let mut metrics = WriteMetrics::new(2);
        metrics.record(&first, 512).unwrap();
        metrics.record(&RecordBatch::new_empty(schema), 0).unwrap();
        metrics.record(&last, 256).unwrap();
        assert_eq!(metrics.rows, 5);
        assert_eq!(metrics.input_bytes, 768);
        assert_eq!(metrics.null_counts, [0, 2]);
        assert_eq!(metrics.columnar_conversion_copied_bytes, 0);
    }
}
