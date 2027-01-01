//! One original member's single START, immutable acknowledgement and verification.
use super::{
    CurrentStageWorker, OriginalPublicationAllocation, OriginalStageIssue, digest_field,
    encode_original_receipt,
};
use super::{MAX_OBJECT_BYTES, OriginalStageSlot, SlotState, nonzero};
use crate::{index::Hash, object::ImmutableObjectRef, storage::CodecError};
use prost::Message;
impl OriginalStageSlot {
    pub fn start(&self, original_start_sha256: Hash) -> Result<Self, CodecError> {
        nonzero(&original_start_sha256)?;
        if self.state != SlotState::Reserved {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            state: SlotState::Started {
                original_start_sha256,
            },
            ..self.clone()
        })
    }

    pub fn acknowledge(
        &self,
        original_start_sha256: Hash,
        revision: ImmutableObjectRef,
    ) -> Result<Self, CodecError> {
        self.target.require_matches(&revision, MAX_OBJECT_BYTES)?;
        match &self.state {
            SlotState::Started {
                original_start_sha256: original,
            } if original == &original_start_sha256 => Ok(Self {
                state: SlotState::Acknowledged {
                    original_start_sha256,
                    revision,
                },
                ..self.clone()
            }),
            SlotState::Acknowledged {
                original_start_sha256: original,
                revision: prior,
            }
            | SlotState::Verified {
                original_start_sha256: original,
                revision: prior,
                ..
            } if original == &original_start_sha256 && prior == &revision => Ok(self.clone()),
            _ => Err(CodecError::Inconsistent),
        }
    }

    pub fn original_member_result(
        &self,
        issue: &OriginalStageIssue,
        a: &OriginalPublicationAllocation,
        current: &CurrentStageWorker<'_>,
        original_start_sha256: Hash,
        verify: bool,
        raw: &[u8],
    ) -> Result<Self, CodecError> {
        use meta_capability::original_v2::pangrova::protocol::v2::LanceBlobStageMemberResult;
        let owner = if verify && (a.base_version == 0 || self.verifier.is_some()) {
            let verifier = self.verifier.as_deref().ok_or(CodecError::Inconsistent)?;
            if verifier.certificate_sha256 == issue.producer.certificate_sha256
                || verifier.fence.identity == issue.producer.fence.identity
            {
                return Err(CodecError::Inconsistent);
            }
            verifier
        } else {
            &issue.producer
        };
        current.require(owner, a, false)?;
        if current.selected_signed_source_release.acceptance_sha256 != issue.signed_release_sha256
            || raw.is_empty()
            || raw.len() > 4096
        {
            return Err(CodecError::Inconsistent);
        }
        let v = LanceBlobStageMemberResult::decode(raw).map_err(|_| CodecError::NonCanonical)?;
        if v.encode_to_vec() != raw
            || v.invocation_id != issue.invocation_id
            || v.request_sha256 != issue.request_sha256
            || v.ordinal != u32::from(self.ordinal)
            || v.state != if verify { 3 } else { 2 }
            || v.sha256 != self.target.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let r = v.revision.ok_or(CodecError::Inconsistent)?;
        let provider = match r.provider {
            1 => crate::object::ObjectProvider::S3,
            2 => crate::object::ObjectProvider::Oss,
            _ => return Err(CodecError::Inconsistent),
        };
        let revision = ImmutableObjectRef {
            provider,
            scope_sha256: digest_field(&r.scope_sha256)?,
            object_key: r.object_key,
            version_id: r.version_id,
            size_bytes: i64::try_from(r.size_bytes.ok_or(CodecError::Inconsistent)?)
                .map_err(|_| CodecError::Bounds)?,
            content_sha256: digest_field(&v.sha256)?,
        };
        if verify {
            self.verify(
                original_start_sha256,
                &revision,
                &self.target.content_sha256,
            )
        } else {
            self.acknowledge(original_start_sha256, revision)
        }
    }

    /// The actual original provider transfer owner must independently verify
    /// canonical receipt bytes against this exact ACK and positive readback.
    /// This pure predicate cannot mint a provider VERIFY.
    pub fn verify(
        &self,
        original_start_sha256: Hash,
        revision: &ImmutableObjectRef,
        observed_sha256: &Hash,
    ) -> Result<Self, CodecError> {
        self.target.require_matches(revision, MAX_OBJECT_BYTES)?;
        let canonical = encode_original_receipt(&self.member, revision)?;
        if observed_sha256 != &revision.content_sha256
            || canonical.is_empty()
            || canonical.len() > 4096
        {
            return Err(CodecError::Inconsistent);
        }
        match &self.state {
            SlotState::Acknowledged {
                original_start_sha256: original,
                revision: prior,
            } if original == &original_start_sha256 && prior == revision => Ok(Self {
                state: SlotState::Verified {
                    original_start_sha256,
                    revision: revision.clone(),
                },
                ..self.clone()
            }),
            SlotState::Verified {
                original_start_sha256: original,
                revision: prior,
            } if original == &original_start_sha256 && prior == revision => Ok(self.clone()),
            _ => Err(CodecError::Inconsistent),
        }
    }
}
