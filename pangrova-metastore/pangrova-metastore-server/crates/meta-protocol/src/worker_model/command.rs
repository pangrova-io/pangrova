//! Admission context and stable intent binding for the routed Worker command.
use super::authority::WorkerAdmissionAuthority;
use super::intent::WorkerIntent;
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::command_model::MetaScopeRoute;
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerCommand {
    pub authority: WorkerAdmissionAuthority,
    pub archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
    pub route: MetaScopeRoute,
    pub intent: WorkerIntent,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
}
impl WorkerCommand {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.validated_intent().map(|_| ())
    }

    fn validate_context(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        self.observed_at.validate()?;
        self.authority.validate()?;
        if self.observed_at.nano % 1_000 != 0 {
            return Err(CodecError::Bounds);
        }
        if self.route.scope_id != self.intent.scope_id {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    // Callers supply only the bytes produced by canonical_bytes or accepted
    // by decode_canonical after a strict round trip.
    fn require_binding(&self, canonical: &[u8]) -> Result<(), CodecError> {
        if sha256(canonical) != self.intent_sha256
            || self.authority.registry_authority_epoch != self.route.authority_epoch
            || self.activation_version == 0
            || self.observed_at >= self.intent.absolute_deadline
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    fn validated_intent(&self) -> Result<Vec<u8>, CodecError> {
        self.validate_context()?;
        let bytes = self.intent.canonical_bytes()?;
        self.require_binding(&bytes)?;
        Ok(bytes)
    }

    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        let intent = self.validated_intent()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        p.extend(
            u32::try_from(intent.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        p.extend(intent);
        p.extend(self.intent_sha256);
        self.observed_at.append(&mut p);
        self.authority.append(&mut p)?;
        crate::receipt::archive::retention::ArchiveAdmissionEvidence::append_optional(
            self.archive_evidence.as_ref(),
            &mut p,
            max,
        )?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        bytes: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if bytes.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let route = MetaScopeRoute::read(&mut r)?;
        let n = r.u32()? as usize;
        let canonical = r.take(n)?;
        let intent = WorkerIntent::decode_canonical(canonical)?;
        let intent_sha256 = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let observed_at = InstantValue::read(&mut r)?;
        let authority = WorkerAdmissionAuthority::read(&mut r)?;
        let archive_evidence =
            crate::receipt::archive::retention::ArchiveAdmissionEvidence::read_optional(
                &mut r, max,
            )?;
        r.finish()?;
        let v = Self {
            authority,
            route,
            intent,
            intent_sha256,
            observed_at,
            activation_version,
            archive_evidence,
        };
        v.validate_context()?;
        v.require_binding(canonical)?;
        Ok(v)
    }
}
