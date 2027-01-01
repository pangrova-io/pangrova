//! Quota reserved by Root for the custody records of a single Raft group.
//! The budget and clock rows themselves are accounted for at provisioning.
use super::registration::REQUIRED_FEATURES;
use crate::{
    command::framed,
    root::directory::SHUFFLE_CUSTODY_SCOPE,
    state,
    storage::{self, CodecError, Cursor, Kind},
};
use serde::{Deserialize, Serialize};

pub const TAG: u8 = 93;
pub const MAX_ROW: usize = 24 * 1024;
const SIZE: usize = 1 + 4 * 8;

pub fn key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut p = state::generation_prefix(generation)?;
    p.extend([TAG, 1]);
    framed(&mut p, SHUFFLE_CUSTODY_SCOPE)?;
    Ok(p)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShuffleBudget {
    pub max_records: u64,
    pub max_bytes: u64,
    pub records: u64,
    pub bytes: u64,
}

impl ShuffleBudget {
    pub fn new(max_records: u64, max_bytes: u64) -> Result<Self, CodecError> {
        let budget = Self {
            max_records,
            max_bytes,
            records: 0,
            bytes: 0,
        };
        budget.validate()?;
        Ok(budget)
    }

    pub fn validate(self) -> Result<(), CodecError> {
        if !(1..=i64::MAX as u64).contains(&self.max_records)
            || !(1..=i64::MAX as u64).contains(&self.max_bytes)
            || self.records > self.max_records
            || self.bytes > self.max_bytes
            || self.records > self.bytes
            || (self.records == 0) != (self.bytes == 0)
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    pub fn encode(self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        if revision == 0 {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::with_capacity(SIZE);
        p.push(0);
        for n in [self.max_records, self.max_bytes, self.records, self.bytes] {
            p.extend(n.to_be_bytes());
        }
        storage::encode(Kind::ShuffleCustody, revision, REQUIRED_FEATURES, &p, SIZE)
    }

    pub fn decode(value: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, raw) =
            storage::decode(Kind::ShuffleCustody, value, REQUIRED_FEATURES, SIZE)?;
        if features != REQUIRED_FEATURES {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(raw);
        if r.u8()? != 0 {
            return Err(CodecError::Kind);
        }
        let b = Self {
            max_records: r.u64()?,
            max_bytes: r.u64()?,
            records: r.u64()?,
            bytes: r.u64()?,
        };
        r.finish()?;
        if b.encode(revision)? != value {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, b))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_caps_and_contents_are_independent() {
        assert!(ShuffleBudget::new(0, 100).is_err());
        let mut q = ShuffleBudget::new(2, 100).unwrap();
        assert_eq!(
            ShuffleBudget::decode(&q.encode(1).unwrap()).unwrap(),
            (1, q)
        );
        q.records = 2;
        assert!(q.encode(2).is_err());
        q.bytes = 100;
        let mut raw = q.encode(3).unwrap();
        assert_eq!(ShuffleBudget::decode(&raw).unwrap(), (3, q));
        raw.push(0);
        assert!(ShuffleBudget::decode(&raw).is_err());
        q.records += 1;
        assert!(q.encode(4).is_err());
        q.records -= 1;
        q.bytes += 1;
        assert!(q.encode(4).is_err());
    }
}
