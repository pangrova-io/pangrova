// SPDX-License-Identifier: Apache-2.0
//! Immutable predecessor of a signed native writer delegation. Historical
//! policy evidence can identify old publications but never permit a new write.
use super::*;
use crate::storage::PersistedLogId;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativePriorPolicy {
    pub policy: SignedNativeProofPolicy,
    pub installed_revision: u64,
    pub retired_at: PersistedLogId,
    pub successor_sha256: Hash,
    pub custody_sha256: Hash,
    pub custody_changed_at: PersistedLogId,
}

impl NativePriorPolicy {
    fn validate(&self) -> Result<(), CodecError> {
        nz(&self.successor_sha256)?;
        nz(&self.custody_sha256)?;
        if self.installed_revision == 0
            || self.installed_revision >= self.retired_at.index
            || self.custody_changed_at.index == 0
            || self.custody_changed_at.index >= self.retired_at.index
            || !self.custody_changed_at.at_or_before(self.retired_at)
            || self.successor_sha256 == self.policy.body.commitment()?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub fn require_successor(&self, next: &SignedNativeProofPolicy, installed_revision: u64)
        -> Result<(), CodecError>
    {
        self.validate()?;
        if self.retired_at.index != installed_revision || next.body.commitment()? != self.successor_sha256 {
            return Err(CodecError::Inconsistent);
        }
        require_writer_only(&self.policy, next)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.validate()?;
        if revision != self.retired_at.index {
            return Err(CodecError::Inconsistent);
        }
        self.policy.append(p)?;
        p.extend(self.installed_revision.to_be_bytes());
        self.retired_at.append_payload(p);
        p.extend(self.successor_sha256);
        p.extend(self.custody_sha256);
        self.custody_changed_at.append_payload(p);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            policy: SignedNativeProofPolicy::read(r)?,
            installed_revision: r.u64()?,
            retired_at: PersistedLogId::read_payload(r)?,
            successor_sha256: hash(r)?,
            custody_sha256: hash(r)?,
            custody_changed_at: PersistedLogId::read_payload(r)?,
        };
        value.validate()?;
        Ok(value)
    }
}

pub(super) fn require_writer_only(
    previous: &SignedNativeProofPolicy,
    next: &SignedNativeProofPolicy,
) -> Result<(), CodecError> {
    let mut expected = previous.body.clone();
    expected.writer = next.body.writer.clone();
    if next.body != expected
        || next.operator_key != previous.operator_key
        || next.release_key != previous.release_key
        || next.body.writer.certificate_sha256 == previous.body.writer.certificate_sha256
        || next.body.writer.permanent_process_sha256 == previous.body.writer.permanent_process_sha256
        || next.original == previous.original
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
