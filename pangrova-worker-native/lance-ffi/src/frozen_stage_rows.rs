//! Exact FILE projection witness. No path resolution, new provider calls or publication authority.
use arrow_array::{Array, Int64Array, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, TimeUnit};
use futures::TryStreamExt;
use lance_core::{Error, Result};
use lance_file::reader::FileReader;
use sha2::{Digest, Sha256};

const ROW_DOMAIN: &[u8] = b"PANGROVA_STAGE_EXACT_ROW_V1";
const MULTISET_DOMAIN: &[u8] = b"PANGROVA_STAGE_EXACT_ROW_MULTISET_V1";
const MAX_ROWS: usize = 4096;
const BATCH_ROWS: u32 = 64;

fn invalid() -> Error {
    Error::invalid_input("Invalid frozen Stage FILE column or physical projection")
}

fn frame(digest: &mut Sha256, value: &str) -> Result<()> {
    let length = u32::try_from(value.len()).map_err(|_| invalid())?;
    digest.update(length.to_be_bytes());
    digest.update(value.as_bytes());
    Ok(())
}

fn row_digest(uri: &str, mime: &str, size: i64, checksum: &str, micros: i64) -> Result<[u8; 32]> {
    if !uri.starts_with("pangrova-blob://exact/") || uri.len() > 512 || mime.is_empty()
        || mime.len() > 255 || size < 0 || checksum.len() != 64
    {
        return Err(invalid());
    }
    let mut digest = Sha256::new();
    digest.update(ROW_DOMAIN);
    frame(&mut digest, uri)?;
    frame(&mut digest, mime)?;
    digest.update(size.to_be_bytes());
    frame(&mut digest, checksum)?;
    let seconds = micros.div_euclid(1_000_000);
    let nanos = (micros.rem_euclid(1_000_000) as u32) * 1_000;
    digest.update(seconds.to_be_bytes());
    digest.update(nanos.to_be_bytes());
    Ok(digest.finalize().into())
}

/// Accumulates only hashes of independently reopened, elected physical FILE rows.
pub(crate) struct FrozenStageRows {
    expected: usize,
    actual: Vec<[u8; 32]>,
}

impl FrozenStageRows {
    pub(crate) fn new(expected_rows: u64) -> Result<Self> {
        let expected = usize::try_from(expected_rows).map_err(|_| invalid())?;
        if expected == 0 || expected > MAX_ROWS {
            return Err(invalid());
        }
        Ok(Self {
            expected,
            actual: Vec::with_capacity(expected),
        })
    }

    /// The caller supplies the current official FileReader on the already validated exact DATA receipt.
    pub(crate) async fn read_file(&mut self, reader: &FileReader, column: &str) -> Result<()> {
        let rows = usize::try_from(reader.num_rows()).map_err(|_| invalid())?;
        if rows == 0 || rows > self.expected - self.actual.len() {
            return Err(invalid());
        }
        let before = self.actual.len();
        let mut batches =
            crate::physical_file::read_projected(reader, &[column], 0..reader.num_rows(), BATCH_ROWS)
                .await?;
        while let Some(batch) = batches.try_next().await? {
            self.observe(&batch, column)?;
        }
        if self.actual.len() - before != rows {
            return Err(invalid());
        }
        Ok(())
    }

    fn observe(&mut self, batch: &RecordBatch, column: &str) -> Result<()> {
        if batch.num_columns() != 1 || batch.num_rows() > self.expected - self.actual.len() {
            return Err(invalid());
        }
        let file = batch
            .column_by_name(column)
            .and_then(|value| value.as_any().downcast_ref::<StructArray>())
            .ok_or_else(invalid)?;
        if file.num_columns() != 5 || file.null_count() != 0 {
            return Err(invalid());
        }
        fn child<'a, T: Array + 'static>(file: &'a StructArray, name: &str) -> Result<&'a T> {
            let value = file
                .column_by_name(name)
                .and_then(|value| value.as_any().downcast_ref::<T>())
                .ok_or_else(invalid)?;
            if value.null_count() != 0 {
                return Err(invalid());
            }
            Ok(value)
        }
        let uri = child::<StringArray>(file, "uri")?;
        let mime = child::<StringArray>(file, "mime_type")?;
        let bytes = child::<Int64Array>(file, "size")?;
        let checksum = child::<StringArray>(file, "checksum")?;
        let created = child::<TimestampMicrosecondArray>(file, "created_at")?;
        if created.data_type() != &DataType::Timestamp(TimeUnit::Microsecond, None) {
            return Err(invalid());
        }
        for i in 0..batch.num_rows() {
            self.actual.push(row_digest(
                uri.value(i),
                mime.value(i),
                bytes.value(i),
                checksum.value(i),
                created.value(i),
            )?);
        }
        Ok(())
    }

    /// Stable across physical writer order and sensitive to the multiplicity of every FILE value.
    pub(crate) fn finish(mut self) -> Result<[u8; 32]> {
        if self.actual.len() != self.expected {
            return Err(invalid());
        }
        self.actual.sort_unstable();
        let mut digest = Sha256::new();
        digest.update(MULTISET_DOMAIN);
        digest.update((self.expected as u32).to_be_bytes());
        for row in self.actual {
            digest.update(row);
        }
        Ok(digest.finalize().into())
    }
}

/// One original FILE column and its bounded projection, supplied by the registered publication owner.
pub(crate) struct FrozenStageRowExpectation<'a> {
    pub(crate) column: &'a str,
    pub(crate) expected_sha256: [u8; 32],
    pub(crate) rows: FrozenStageRows,
}

impl FrozenStageRowExpectation<'_> {
    pub(crate) async fn observe(&mut self, reader: &FileReader) -> Result<()> {
        self.rows.read_file(reader, self.column).await
    }

    pub(crate) fn require_match(self) -> Result<[u8; 32]> {
        let observed = self.rows.finish()?;
        if observed != self.expected_sha256 {
            return Err(invalid());
        }
        Ok(observed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_canonical_vector_preserves_negative_timestamp_and_duplicate_rows() {
        let uri = format!(
            "pangrova-blob://exact/{}/00000000-0000-0000-0000-000000000011/00000000-0000-0000-0000-000000000022/{}/{}",
            "b".repeat(64), "c".repeat(64), "a".repeat(64)
        );
        let row = row_digest(&uri, "application/octet-stream", 15, &"a".repeat(64), -1).unwrap();
        let mut rows = FrozenStageRows::new(2).unwrap();
        rows.actual.extend([row, row]);
        let hex: String = rows.finish().unwrap().iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(hex, "1fb0a2cab952effa01b54ed195941c09f7d97cc75a090ed8f948459049a9f123");
    }
}
