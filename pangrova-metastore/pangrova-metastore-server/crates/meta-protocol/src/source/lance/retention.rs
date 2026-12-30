// SPDX-License-Identifier: Apache-2.0
//! One immutable retention origin per accepted Blob version. Only the real publication CAS creates it.
//! Not a pin, provider delete permission, or proof of absence.
use super::{
    framed, generation_prefix, hash, require_hash, CodecError, Cursor, Hash, InstantValue,
    SECURITY_SOURCE_PUBLICATION_SCOPE,
};
use crate::source::publication::{OriginalPublicationReservation, SourceHead, WriteState};

mod custody;
mod coverage;
mod lifecycle;
pub use lifecycle::Live;
pub use coverage::Coverage;
mod window;
pub use window::Window;
pub use custody::Custody;

pub const TAG: u8 = 117;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Origin {
    pub table: [u8; 16],
    pub version: u64,
    pub fingerprint: Hash,
    pub root: Hash,
    pub parent_fingerprint: Option<Hash>,
    pub accepted_at: InstantValue,
    pub accepted_revision: u64,
}

impl Origin {
    pub fn key_for(g: u64, table: [u8; 16], version: u64) -> Result<Vec<u8>, CodecError> {
        if table == [0; 16] || version == 0 || version > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(table);
        p.extend(version.to_be_bytes());
        Ok(p)
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(g, self.table, self.version)
    }

    pub fn accepted(
        before: &SourceHead,
        r: &OriginalPublicationReservation,
        accepted_at: InstantValue,
        revision: u64,
    ) -> Result<Self, CodecError> {
        if before.source != r.source
            || before.ordinary.is_some()
            || r.state != WriteState::Accepted
            || before.version != r.base_version
            || before.head_revision != r.base_head_revision
            || before.version.checked_add(1) != Some(r.candidate.version)
            || r.candidate.membership_id != r.fingerprint
            || r.candidate.parent_pack_sha256
                != before
                    .accepted
                    .as_ref()
                    .map(|p| p.extent_pack.content_sha256)
            || before
                .accepted
                .as_ref()
                .is_some_and(|root| root.version != before.version)
            || (before.version == 0) != before.accepted.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        let out = Self {
            table: r.source.table_uuid()?,
            version: r.candidate.version,
            fingerprint: r.fingerprint,
            root: r.candidate.commitment(&r.source)?,
            parent_fingerprint: before.accepted.as_ref().map(|p| p.membership_id),
            accepted_at,
            accepted_revision: revision,
        };
        out.append(&mut Vec::new(), revision)?;
        Ok(out)
    }

    pub fn matches(&self, r: &OriginalPublicationReservation) -> Result<bool, CodecError> {
        Ok(r.state == WriteState::Accepted
            && r.fingerprint == self.fingerprint
            && r.candidate.membership_id == self.fingerprint
            && r.candidate.version == self.version
            && r.source.table_uuid()? == self.table
            && r.candidate.commitment(&r.source)? == self.root)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.key(1)?;
        self.accepted_at.validate()?;
        if revision == 0
            || revision != self.accepted_revision
            || (self.version == 1) != self.parent_fingerprint.is_none()
            || self.parent_fingerprint == Some(self.fingerprint)
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.fingerprint)?;
        require_hash(&self.root)?;
        p.extend(self.table);
        p.extend(self.version.to_be_bytes());
        p.extend(self.fingerprint);
        p.extend(self.root);
        if let Some(parent) = self.parent_fingerprint {
            require_hash(&parent)?;
            p.push(1);
            p.extend(parent);
        } else {
            p.push(0);
        }
        self.accepted_at.append(p);
        p.extend(revision.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            version: r.u64()?,
            fingerprint: hash(r)?,
            root: hash(r)?,
            parent_fingerprint: match r.u8()? {
                0 => None,
                1 => Some(hash(r)?),
                _ => return Err(CodecError::NonCanonical),
            },
            accepted_at: InstantValue::read(r)?,
            accepted_revision: r.u64()?,
        })
    }
}
