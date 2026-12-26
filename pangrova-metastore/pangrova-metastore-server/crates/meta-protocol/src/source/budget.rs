//! Bounded authoritative M-domain occupancy. Native/object payloads remain
//! outside Meta. Every source-domain primary mutation reserves its exact
//! canonical key+value byte delta in the same sole apply batch.
use crate::{
    command::framed,
    managed::format::MANAGED_SOURCE_FEATURES,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    storage::{self, CodecError, Cursor, Kind},
};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceDomainBudget {
    pub max_records: u64,
    pub max_bytes: u64,
    pub used_records: u64,
    pub used_bytes: u64,
    pub max_catalog_records: u64,
    pub max_catalog_bytes: u64,
    pub used_catalog_records: u64,
    pub used_catalog_bytes: u64,
    pub native_identity_highwater: u64,
    pub reserved_native_bytes: u64,
}
impl SourceDomainBudget {
    pub fn validate(self) -> Result<(), CodecError> {
        if self.max_records == 0
            || self.max_bytes == 0
            || self.used_records > self.max_records
            || self
                .used_bytes
                .checked_add(self.reserved_native_bytes)
                .is_none_or(|n| n > self.max_bytes)
            || self.used_records == 0 && self.reserved_native_bytes != 0
            || (self.used_records == 0) != (self.used_bytes == 0)
            || self.max_catalog_records == 0
            || self.max_catalog_bytes == 0
            || self.max_catalog_records > self.max_records
            || self.max_catalog_bytes > self.max_bytes
            || self.used_catalog_records > self.max_catalog_records
            || self.used_catalog_bytes > self.max_catalog_bytes
            || self.used_catalog_records > self.used_records
            || self.used_catalog_bytes > self.used_bytes
            || (self.used_catalog_records == 0) != (self.used_catalog_bytes == 0)
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn encode(self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        if revision == 0
            && (self.used_records != 0
                || self.used_bytes != 0
                || self.native_identity_highwater != 0
                || self.reserved_native_bytes != 0)
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        for value in [
            self.max_records,
            self.max_bytes,
            self.used_records,
            self.used_bytes,
            self.max_catalog_records,
            self.max_catalog_bytes,
            self.used_catalog_records,
            self.used_catalog_bytes,
            self.native_identity_highwater,
            self.reserved_native_bytes,
        ] {
            p.extend(value.to_be_bytes());
        }
        storage::encode(
            Kind::SourceDomainBudget,
            revision,
            MANAGED_SOURCE_FEATURES,
            &p,
            80,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, feature, p) =
            storage::decode(Kind::SourceDomainBudget, bytes, MANAGED_SOURCE_FEATURES, 80)?;
        if feature != MANAGED_SOURCE_FEATURES {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self {
            max_records: r.u64()?,
            max_bytes: r.u64()?,
            used_records: r.u64()?,
            used_bytes: r.u64()?,
            max_catalog_records: r.u64()?,
            max_catalog_bytes: r.u64()?,
            used_catalog_records: r.u64()?,
            used_catalog_bytes: r.u64()?,
            native_identity_highwater: r.u64()?,
            reserved_native_bytes: r.u64()?,
        };
        r.finish()?;
        if v.encode(revision)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
    pub fn issue_paimon_reference(
        self,
    ) -> Result<(Self, crate::managed::format::PaimonReferenceRevision), CodecError> {
        self.validate()?;
        let next = self
            .native_identity_highwater
            .checked_add(1)
            .ok_or(CodecError::Bounds)?;
        Ok((
            Self {
                native_identity_highwater: next,
                ..self
            },
            crate::managed::format::PaimonReferenceRevision::from_sequence(next)?,
        ))
    }
    pub fn issue_native_slot(
        self,
    ) -> Result<(Self, crate::managed::slots::NativeSlotId), CodecError> {
        self.validate()?;
        let next = self
            .native_identity_highwater
            .checked_add(1)
            .ok_or(CodecError::Bounds)?;
        Ok((
            Self {
                native_identity_highwater: next,
                ..self
            },
            crate::managed::slots::NativeSlotId::from_sequence(next)?,
        ))
    }
    pub fn apply(
        self,
        changes: &[(Option<u64>, Option<u64>, bool)],
    ) -> Result<Option<Self>, CodecError> {
        self.apply_with_native_reserve(changes, 0, 0)
    }
    pub fn apply_with_native_reserve(
        self,
        changes: &[(Option<u64>, Option<u64>, bool)],
        old_reserve: u64,
        new_reserve: u64,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        let reserve = self
            .reserved_native_bytes
            .checked_sub(old_reserve)
            .ok_or(CodecError::Inconsistent)?
            .checked_add(new_reserve)
            .ok_or(CodecError::Bounds)?;
        let (mut removed_count, mut added_count, mut removed_bytes, mut added_bytes) =
            (0u64, 0u64, 0u64, 0u64);
        let (
            mut removed_catalog_count,
            mut added_catalog_count,
            mut removed_catalog_bytes,
            mut added_catalog_bytes,
        ) = (0u64, 0u64, 0u64, 0u64);
        for &(before, after, catalog) in changes {
            if before == Some(0) || after == Some(0) || before.is_none() && after.is_none() {
                return Err(CodecError::Inconsistent);
            }
            if let Some(bytes) = before {
                removed_count = removed_count.checked_add(1).ok_or(CodecError::Bounds)?;
                removed_bytes = removed_bytes.checked_add(bytes).ok_or(CodecError::Bounds)?;
                if catalog {
                    removed_catalog_count = removed_catalog_count
                        .checked_add(1)
                        .ok_or(CodecError::Bounds)?;
                    removed_catalog_bytes = removed_catalog_bytes
                        .checked_add(bytes)
                        .ok_or(CodecError::Bounds)?;
                }
            }
            if let Some(bytes) = after {
                added_count = added_count.checked_add(1).ok_or(CodecError::Bounds)?;
                added_bytes = added_bytes.checked_add(bytes).ok_or(CodecError::Bounds)?;
                if catalog {
                    added_catalog_count = added_catalog_count
                        .checked_add(1)
                        .ok_or(CodecError::Bounds)?;
                    added_catalog_bytes = added_catalog_bytes
                        .checked_add(bytes)
                        .ok_or(CodecError::Bounds)?;
                }
            }
        }
        let next = Self {
            reserved_native_bytes: reserve,
            used_records: self
                .used_records
                .checked_sub(removed_count)
                .ok_or(CodecError::Inconsistent)?
                .checked_add(added_count)
                .ok_or(CodecError::Bounds)?,
            used_bytes: self
                .used_bytes
                .checked_sub(removed_bytes)
                .ok_or(CodecError::Inconsistent)?
                .checked_add(added_bytes)
                .ok_or(CodecError::Bounds)?,
            used_catalog_records: self
                .used_catalog_records
                .checked_sub(removed_catalog_count)
                .ok_or(CodecError::Inconsistent)?
                .checked_add(added_catalog_count)
                .ok_or(CodecError::Bounds)?,
            used_catalog_bytes: self
                .used_catalog_bytes
                .checked_sub(removed_catalog_bytes)
                .ok_or(CodecError::Inconsistent)?
                .checked_add(added_catalog_bytes)
                .ok_or(CodecError::Bounds)?,
            ..self
        };
        if next.used_records > next.max_records
            || next
                .used_bytes
                .checked_add(next.reserved_native_bytes)
                .is_none_or(|n| n > next.max_bytes)
            || next.used_catalog_records > next.max_catalog_records
            || next.used_catalog_bytes > next.max_catalog_bytes
        {
            return Ok(None);
        }
        next.validate()?;
        Ok(Some(next))
    }
}
pub fn source_domain_budget_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut p = crate::state::generation_prefix(generation)?;
    p.extend([41, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(p)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shared_native_global_sequence_and_future_byte_reservation() {
        let b = SourceDomainBudget {
            max_records: 3,
            max_bytes: 100,
            used_records: 1,
            used_bytes: 20,
            max_catalog_records: 1,
            max_catalog_bytes: 50,
            used_catalog_records: 0,
            used_catalog_bytes: 0,
            native_identity_highwater: 0,
            reserved_native_bytes: 0,
        };
        let (a, reference) = b.issue_paimon_reference().unwrap();
        let (a, slot) = a.issue_native_slot().unwrap();
        assert_eq!(reference.sequence().unwrap(), Some(1));
        assert_eq!(slot.sequence().unwrap(), Some(2));
        assert_ne!(reference.0, slot.0);
        let reserved = a
            .apply_with_native_reserve(&[(Some(20), Some(30), false)], 0, 70)
            .unwrap()
            .unwrap();
        assert!(reserved.apply(&[(None, Some(1), false)]).unwrap().is_none());
        let ack = reserved
            .apply_with_native_reserve(&[(Some(30), Some(70), false)], 70, 30)
            .unwrap()
            .unwrap();
        assert_eq!(ack.used_bytes + ack.reserved_native_bytes, 100);
        assert!(ack.apply_with_native_reserve(&[], 31, 0).is_err());
        let freed = ack
            .apply_with_native_reserve(&[(Some(70), Some(30), false)], 30, 0)
            .unwrap()
            .unwrap();
        assert_eq!(freed.reserved_native_bytes, 0);
        let exhausted = SourceDomainBudget {
            native_identity_highwater: u64::MAX,
            ..freed
        };
        assert!(exhausted.issue_native_slot().is_err());
        assert!(exhausted.issue_paimon_reference().is_err());
    }
    #[test]
    fn canonical_full_key_value_net_delta_no_transient_overcount() {
        let b = SourceDomainBudget {
            max_records: 2,
            max_bytes: 100,
            used_records: 1,
            used_bytes: 60,
            max_catalog_records: 1,
            max_catalog_bytes: 75,
            used_catalog_records: 1,
            used_catalog_bytes: 60,
            native_identity_highwater: 0,
            reserved_native_bytes: 0,
        };
        let next = b
            .apply(&[(Some(60), Some(70), true), (None, Some(30), false)])
            .unwrap()
            .unwrap();
        assert_eq!(
            next,
            SourceDomainBudget {
                used_records: 2,
                used_bytes: 100,
                used_catalog_bytes: 70,
                ..b
            }
        );
        assert_eq!(next.apply(&[(None, Some(1), false)]).unwrap(), None);
        assert_eq!(
            next.apply(&[(Some(30), None, false), (Some(70), Some(75), true)])
                .unwrap()
                .unwrap()
                .used_bytes,
            75
        );
        assert_eq!(
            next.apply(&[(Some(70), Some(76), true), (Some(30), None, false)])
                .unwrap(),
            None
        );
        assert_eq!(
            SourceDomainBudget::decode(&b.encode(2).unwrap()).unwrap(),
            (2, b)
        );
        assert!(b.encode(0).is_err());
        assert!(b.apply(&[(Some(61), None, true)]).is_err());
        assert!(b.apply(&[(None, None, false)]).is_err());
    }
}
