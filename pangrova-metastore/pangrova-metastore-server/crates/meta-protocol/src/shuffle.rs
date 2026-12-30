//! Canonical ordinary data payload of a Shuffle batch.
//! The selected typed transaction supplies the batch scope and existing
//! publication facts. This value does not select, write, publish or expose
//! a batch and has no independent keyspace or storage entry point.
use crate::codec::{CodecError, Cursor};
mod page;
pub mod budget;
pub mod ledger;
pub mod record;
pub mod proof;
pub mod registration;
pub use page::{AttemptPage, AttemptPageBuilder, AttemptPageProgress};

const MAX_OBJECT_KEY_CHARS: usize = 2048;
const MAX_OBJECT_KEY_BYTES: usize = MAX_OBJECT_KEY_CHARS * 4;
const MAX_BIGINT: u64 = i64::MAX as u64;

/// The ordinary persisted columns of the existing Shuffle batch contract.
/// The object key and existing checksum are carried unchanged. Neither is
/// interpreted here. The optional output sequence is absence, not zero.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchData {
    pub batch_sequence: u64,
    pub output_sequence: Option<u64>,
    pub object_key: String,
    pub size_bytes: u64,
    pub row_count: u64,
    pub checksum: [u8; 32],
}

impl BatchData {
    /// Canonical payload to embed in the formal typed persisted record.
    pub fn encode_payload(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let len = u32::try_from(self.object_key.len()).map_err(|_| CodecError::Bounds)?;
        let mut bytes = Vec::with_capacity(8 + 1 + 8 + 4 + self.object_key.len() + 8 + 8 + 32);
        bytes.extend_from_slice(&self.batch_sequence.to_be_bytes());
        match self.output_sequence {
            Some(sequence) => {
                bytes.push(1);
                bytes.extend_from_slice(&sequence.to_be_bytes());
            }
            None => bytes.push(0),
        }
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(self.object_key.as_bytes());
        bytes.extend_from_slice(&self.size_bytes.to_be_bytes());
        bytes.extend_from_slice(&self.row_count.to_be_bytes());
        bytes.extend_from_slice(&self.checksum);
        Ok(bytes)
    }

    pub fn decode_payload(payload: &[u8]) -> Result<Self, CodecError> {
        let mut cursor = Cursor::new(payload);
        let batch_sequence = cursor.u64()?;
        let output_sequence = match cursor.u8()? {
            0 => None,
            1 => Some(cursor.u64()?),
            _ => return Err(CodecError::NonCanonical),
        };
        let len = usize::try_from(cursor.u32()?).map_err(|_| CodecError::Bounds)?;
        if len > MAX_OBJECT_KEY_BYTES {
            return Err(CodecError::Bounds);
        }
        let object_key = std::str::from_utf8(cursor.take(len)?)
            .map_err(|_| CodecError::Utf8)?
            .to_owned();
        let size_bytes = cursor.u64()?;
        let row_count = cursor.u64()?;
        let checksum = cursor
            .take(32)?
            .try_into()
            .map_err(|_| CodecError::Truncated)?;
        cursor.finish()?;
        let value = Self {
            batch_sequence,
            output_sequence,
            object_key,
            size_bytes,
            row_count,
            checksum,
        };
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<(), CodecError> {
        if self.batch_sequence > MAX_BIGINT
            || self
                .output_sequence
                .is_some_and(|sequence| sequence > MAX_BIGINT)
            || !(1..=MAX_BIGINT).contains(&self.size_bytes)
            || !(1..=MAX_BIGINT).contains(&self.row_count)
            || self.object_key.len() > MAX_OBJECT_KEY_BYTES
            || self.object_key.chars().count() > MAX_OBJECT_KEY_CHARS
            || self.object_key.contains('\0')
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data() -> BatchData {
        BatchData {
            batch_sequence: 0,
            output_sequence: None,
            object_key: String::from("data/倉庫/é/e\u{301}/batch.bin"),
            size_bytes: 1,
            row_count: 1,
            checksum: std::array::from_fn(|i| i as u8),
        }
    }

    #[test]
    fn exact_ordinary_values_round_trip_without_narrowing_or_normalization() {
        let mut value = data();
        let absent = value.encode_payload().unwrap();
        assert_eq!(BatchData::decode_payload(&absent).unwrap(), value);
        value.output_sequence = Some(0);
        let zero = value.encode_payload().unwrap();
        assert_ne!(absent, zero);
        assert_eq!(BatchData::decode_payload(&zero).unwrap(), value);
        value.batch_sequence = MAX_BIGINT;
        value.output_sequence = Some(MAX_BIGINT);
        value.size_bytes = (1_u64 << 53) + 1;
        value.row_count = MAX_BIGINT;
        let encoded = value.encode_payload().unwrap();
        assert_eq!(BatchData::decode_payload(&encoded).unwrap(), value);
        assert_eq!(
            BatchData::decode_payload(&encoded)
                .unwrap()
                .encode_payload()
                .unwrap(),
            encoded
        );
    }

    #[test]
    fn accepts_the_original_text_and_bigint_column_bounds() {
        let mut value = data();
        value.object_key = "一".repeat(MAX_OBJECT_KEY_CHARS);
        assert_eq!(
            BatchData::decode_payload(&value.encode_payload().unwrap()).unwrap(),
            value
        );
        value.object_key.push('x');
        assert_eq!(value.encode_payload(), Err(CodecError::Bounds));
        value = data();
        value.size_bytes = 0;
        assert_eq!(value.encode_payload(), Err(CodecError::Bounds));
        value = data();
        value.row_count = MAX_BIGINT + 1;
        assert_eq!(value.encode_payload(), Err(CodecError::Bounds));
        value = data();
        value.batch_sequence = MAX_BIGINT + 1;
        assert_eq!(value.encode_payload(), Err(CodecError::Bounds));
        value = data();
        value.output_sequence = Some(MAX_BIGINT + 1);
        assert_eq!(value.encode_payload(), Err(CodecError::Bounds));
    }

    #[test]
    fn payload_has_one_exact_representation() {
        let mut value = data();
        value.object_key = String::from("k");
        value.output_sequence = Some(7);
        value.batch_sequence = 3;
        value.size_bytes = 11;
        value.row_count = 2;
        let encoded = value.encode_payload().unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&3_u64.to_be_bytes());
        expected.push(1);
        expected.extend_from_slice(&7_u64.to_be_bytes());
        expected.extend_from_slice(&1_u32.to_be_bytes());
        expected.push(b'k');
        expected.extend_from_slice(&11_u64.to_be_bytes());
        expected.extend_from_slice(&2_u64.to_be_bytes());
        expected.extend_from_slice(&value.checksum);
        assert_eq!(encoded, expected);
        assert_eq!(BatchData::decode_payload(&encoded).unwrap(), value);
        assert!(BatchData::decode_payload(&encoded[..encoded.len() - 1]).is_err());
        let mut extra = encoded;
        extra.push(0);
        assert_eq!(
            BatchData::decode_payload(&extra),
            Err(CodecError::NonCanonical)
        );
    }
}
