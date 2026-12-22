//! The canonical frozen FILE projection is exact microsecond wall time.
use arrow_array::{Array, TimestampMicrosecondArray, TimestampNanosecondArray};
use arrow_schema::{DataType, TimeUnit};

/// The Velox Arrow bridge may carry the same wall time in nanoseconds.
/// Accept only an exact representation, without rounding or inventing a timezone.
pub(crate) enum FileTimestamp<'a> {
    Microseconds(&'a TimestampMicrosecondArray),
    Nanoseconds(&'a TimestampNanosecondArray),
}

impl<'a> FileTimestamp<'a> {
    pub(crate) fn from_array(value: &'a dyn Array) -> Option<Self> {
        if value.null_count() != 0 {
            return None;
        }
        match value.data_type() {
            DataType::Timestamp(TimeUnit::Microsecond, None) => value
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .map(Self::Microseconds),
            DataType::Timestamp(TimeUnit::Nanosecond, None) => value
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .map(Self::Nanoseconds),
            _ => None,
        }
    }

    pub(crate) fn micros(&self, index: usize) -> Option<i64> {
        match self {
            Self::Microseconds(value) => Some(value.value(index)),
            Self::Nanoseconds(value) => {
                let nanos = value.value(index);
                (nanos % 1_000 == 0).then(|| nanos / 1_000)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_zero_and_negative_microseconds_are_preserved() {
        let microseconds = TimestampMicrosecondArray::from(vec![-1, 0, i64::MAX]);
        let values = FileTimestamp::from_array(&microseconds).unwrap();
        assert_eq!(values.micros(0), Some(-1));
        assert_eq!(values.micros(1), Some(0));
        assert_eq!(values.micros(2), Some(i64::MAX));
    }

    #[test]
    fn native_nanoseconds_are_exact_without_rounding_or_timezone() {
        let nanoseconds = TimestampNanosecondArray::from(vec![-1_000, 2_000, -1]);
        let values = FileTimestamp::from_array(&nanoseconds).unwrap();
        assert_eq!(values.micros(0), Some(-1));
        assert_eq!(values.micros(1), Some(2));
        assert_eq!(values.micros(2), None);
        let zoned = nanoseconds.with_timezone("UTC");
        assert!(FileTimestamp::from_array(&zoned).is_none());
        let missing = TimestampMicrosecondArray::from(vec![Some(0), None]);
        assert!(FileTimestamp::from_array(&missing).is_none());
    }
}
