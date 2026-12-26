//! Shared timestamp representation. The wire preserves nanoseconds. A
//! domain requiring microsecond precision must request it explicitly.
use super::{CodecError, Cursor};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct InstantValue {
    pub epoch_second: i64,
    pub nano: u32,
}
impl InstantValue {
    pub fn validate(self) -> Result<(), CodecError> {
        if !(-31557014167219200..=31556889864403199).contains(&self.epoch_second)
            || self.nano >= 1_000_000_000
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn append(self, p: &mut Vec<u8>) {
        p.extend(self.epoch_second.to_be_bytes());
        p.extend(self.nano.to_be_bytes());
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let t = Self {
            epoch_second: r.u64()? as i64,
            nano: r.u32()?,
        };
        t.validate()?;
        Ok(t)
    }

    pub fn validate_micros(self) -> Result<(), CodecError> {
        self.validate()?;
        if self.nano % 1_000 != 0 {
            return Err(CodecError::NonCanonical);
        }
        Ok(())
    }

    /// Add a non-negative interval without rounding or changing precision.
    /// Callers enforce their own lease minimum and timestamp granularity.
    pub(crate) fn checked_add_millis(self, millis: u64) -> Result<Self, CodecError> {
        self.validate()?;
        let nanos = u64::from(self.nano) + (millis % 1_000) * 1_000_000;
        let seconds = i64::try_from(millis / 1_000).map_err(|_| CodecError::Bounds)?;
        let epoch_second = self
            .epoch_second
            .checked_add(seconds)
            .and_then(|value| value.checked_add((nanos / 1_000_000_000) as i64))
            .ok_or(CodecError::Bounds)?;
        let next = Self {
            epoch_second,
            nano: (nanos % 1_000_000_000) as u32,
        };
        next.validate()?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nanosecond_values_round_trip_without_becoming_lease_times() {
        let raw = InstantValue {
            epoch_second: -1,
            nano: 999_999_999,
        };
        let mut bytes = Vec::new();
        raw.append(&mut bytes);
        assert_eq!(
            bytes,
            [255, 255, 255, 255, 255, 255, 255, 255, 59, 154, 201, 255]
        );
        let mut cursor = Cursor::new(&bytes);
        assert_eq!(InstantValue::read(&mut cursor), Ok(raw));
        cursor.finish().unwrap();
        assert_eq!(raw.validate_micros(), Err(CodecError::NonCanonical));
        assert_eq!(raw.checked_add_millis(0), Ok(raw));
        assert_eq!(
            raw.checked_add_millis(1),
            Ok(InstantValue {
                epoch_second: 0,
                nano: 999_999
            })
        );
    }

    #[test]
    fn duration_and_clock_precision_fail_closed_at_the_timestamp_limit() {
        let last = InstantValue {
            epoch_second: 31_556_889_864_403_199,
            nano: 999_999_000,
        };
        assert_eq!(last.validate_micros(), Ok(()));
        assert_eq!(last.checked_add_millis(1), Err(CodecError::Bounds));
        assert_eq!(last.checked_add_millis(u64::MAX), Err(CodecError::Bounds));
        let invalid = InstantValue {
            nano: 1_000_000_000,
            ..last
        };
        assert_eq!(invalid.checked_add_millis(0), Err(CodecError::Bounds));
        assert_eq!(invalid.validate_micros(), Err(CodecError::Bounds));
        for n in [-1, 0] {
            assert_eq!(
                crate::state_model::plus_millis(last, n),
                Err(CodecError::Bounds)
            );
        }
    }
}
