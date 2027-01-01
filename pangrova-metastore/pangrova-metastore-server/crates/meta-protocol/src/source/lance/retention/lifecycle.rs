// SPDX-License-Identifier: Apache-2.0
//! Positive custody of ONE accepted version. Absence on an earlier generation is unknown, not LIVE.
use super::*;
use crate::source::publication::OriginalPublicationReservation;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Live {
    pub table: [u8; 16],
    pub version: u64,
    pub fingerprint: Hash,
    pub root: Hash,
    pub sealed: Hash,
    pub manifest: Hash,
    pub accepted_revision: u64,
}
impl Live {
    pub fn from_accept(
        origin: &Origin,
        r: &OriginalPublicationReservation,
    ) -> Result<Self, CodecError> {
        if !origin.matches(r)? {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            table: origin.table,
            version: origin.version,
            fingerprint: origin.fingerprint,
            root: origin.root,
            sealed: r.seal_receipt_sha256,
            manifest: r.candidate.manifest.content_sha256,
            accepted_revision: origin.accepted_revision,
        };
        v.validate(v.accepted_revision)?;
        Ok(v)
    }
    pub fn matches(
        &self,
        origin: &Origin,
        r: &OriginalPublicationReservation,
    ) -> Result<bool, CodecError> {
        Ok(self == &Self::from_accept(origin, r)?)
    }
    pub fn key_for(g: u64, id: [u8; 16], version: u64) -> Result<Vec<u8>, CodecError> {
        if id == [0; 16] || version == 0 || version > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let mut k = generation_prefix(g)?;
        k.extend([TAG, 9]);
        framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        k.extend(id);
        k.extend(version.to_be_bytes());
        Ok(k)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(g, self.table, self.version)
    }
    fn validate(&self, revision: u64) -> Result<(), CodecError> {
        if self.table == [0; 16]
            || self.version == 0
            || self.version > i64::MAX as u64
            || self.accepted_revision == 0
            || self.accepted_revision != revision
        {
            return Err(CodecError::Inconsistent);
        }
        for h in [&self.fingerprint, &self.root, &self.sealed, &self.manifest] {
            require_hash(h)?;
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>, at: u64) -> Result<(), CodecError> {
        self.validate(at)?;
        p.push(1);
        p.extend(self.table);
        p.extend(self.version.to_be_bytes());
        for h in [self.fingerprint, self.root, self.sealed, self.manifest] {
            p.extend(h);
        }
        p.extend(self.accepted_revision.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            table: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            version: r.u64()?,
            fingerprint: hash(r)?,
            root: hash(r)?,
            sealed: hash(r)?,
            manifest: hash(r)?,
            accepted_revision: r.u64()?,
        };
        v.validate(v.accepted_revision)?;
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_live_is_never_reencoded_under_a_later_custody_revision() {
        use crate::source::publication::SourceCell;
        let v = Live {
            table: [1; 16],
            version: 4,
            fingerprint: [2; 32],
            root: [3; 32],
            sealed: [4; 32],
            manifest: [5; 32],
            accepted_revision: 9,
        };
        let cell = SourceCell::BlobRetentionLive(v.clone());
        let original = cell.encode(9).unwrap();
        assert_eq!(SourceCell::decode(&original).unwrap(), (9, cell.clone()));
        assert!(cell.encode(10).is_err());
        assert_ne!(
            cell.key(1).unwrap(),
            Origin::key_for(1, v.table, v.version).unwrap()
        );
        assert_ne!(
            cell.key(1).unwrap(),
            Live::key_for(1, v.table, v.version + 1).unwrap()
        );
        let mut bad = v.clone();
        bad.sealed = [0; 32];
        assert!(SourceCell::BlobRetentionLive(bad).encode(9).is_err());
        let mut trailing = original;
        trailing.push(0);
        assert!(SourceCell::decode(&trailing).is_err());
    }
}
