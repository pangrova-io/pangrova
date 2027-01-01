// SPDX-License-Identifier: Apache-2.0
//! A refresh over the first positive native snapshot. There is no
//! before-snapshot to open. Keep the exact prior declaration and use the
//! ordinary one-input writer, with actual FULL history and a distinct seed.
use super::*;
use crate::{index::Hash, source::session::hash};

const MARKER: u8 = 0x74;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FirstSnapshot {
    pub kind: IntervalKind,
    pub base_generation: [u8; 16],
    pub before_retained_use_sha256: Hash,
    pub target_snapshot: u64,
    pub target_head_sha256: Hash,
}

impl FirstSnapshot {
    /// The previous execution may have completed. Its immutable evidence, not
    /// its old grant, must still identify this definition and empty source.
    pub fn matches_original(&self, request: &Request, definition: Hash, base: &Capture,
            prior: &RetainedSourceUse) -> Result<bool, CodecError> {
        let original = &base.refresh.request;
        Ok(base.refresh.generation() == self.base_generation
            && original.identity == request.identity && original.epoch < request.epoch
            && base.refresh.definition_sha256 == definition
            && base.retained_target_sha256 == Some(self.before_retained_use_sha256)
            && prior.role == RetainedRole::Target && prior.owner == original.owner
            && prior.acceptance == original.acceptance && prior.subject == original.identity.subject
            && prior.incarnation == original.identity.incarnation && prior.matches_refresh(&base.refresh)
            && prior.head_revision == 1 && prior.snapshot.is_none()
            && matches!(&prior.proof, OriginalSourceProof::Empty { .. })
            && prior.held_at.index < base.applied.index && prior.held_at.at_or_before(base.applied)
            && base.history_origin.is_some_and(|origin| origin.definition_revision == prior.definition_revision)
            && prior.original_digest()? == self.before_retained_use_sha256)
    }

    fn validate(&self, request: &Request, heads: &[u64], exclusive: bool) -> Result<(), CodecError> {
        if !exclusive || !(self.kind == IntervalKind::AppendOnly || self.kind.grouped())
            || request.epoch < 2 || request.initial_lag_ms.is_some() || heads != [2]
            || request.identity.sources.len() != 1 || request.identity.sources[0].ordinary().is_none()
            || self.base_generation == [0; 16] || self.base_generation == refresh::execution_generation(&request.owner.execution_id)
            || self.target_snapshot == 0 || self.target_snapshot > i64::MAX as u64
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.before_retained_use_sha256)?;
        require_hash(&self.target_head_sha256)
    }

    pub(super) fn append(&self, p: &mut Vec<u8>, request: &Request, heads: &[u64], exclusive: bool)
        -> Result<(), CodecError>
    {
        self.validate(request, heads, exclusive)?;
        p.extend([MARKER, self.kind as u8]);
        p.extend(self.base_generation);
        p.extend(self.before_retained_use_sha256);
        p.extend(self.target_snapshot.to_be_bytes());
        p.extend(self.target_head_sha256);
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>, request: &Request, heads: &[u64], exclusive: bool)
        -> Result<Option<Self>, CodecError>
    {
        if r.rest.first() != Some(&MARKER) {
            return Ok(None);
        }
        r.u8()?;
        let value = Self {
            kind: IntervalKind::read(r)?,
            base_generation: id(r)?,
            before_retained_use_sha256: hash(r)?,
            target_snapshot: r.u64()?,
            target_head_sha256: hash(r)?,
        };
        value.validate(request, heads, exclusive)?;
        Ok(Some(value))
    }
}
