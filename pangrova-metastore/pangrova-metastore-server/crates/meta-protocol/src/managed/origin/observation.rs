// SPDX-License-Identifier: Apache-2.0
//! A bounded, expiring read-only reservation. This row does not install an
//! exclusive name root, clear an unknown effect, or grant any SDK PUT.
use super::*;
use crate::{command::InstantValue, storage::PersistedLogId};

const OBSERVATION_DOMAIN: &[u8] = b"PANGROVA-META-NATIVE-ORIGIN-INSPECTION-V17\0";
const BYTE_DOMAIN: &[u8] = b"PANGROVA-META-NATIVE-ORIGINAL-BYTE-WITNESS-V17\0";

impl InstallNativeProofPolicy {
    pub fn inspection_wire(&self) -> Result<Vec<u8>, CodecError> {
        let mut b = Vec::new();
        self.append(&mut b)?;
        if b.len() > 60 * 1024 {
            return Err(CodecError::Bounds);
        }
        Ok(b)
    }
    pub fn inspection_operation(&self) -> Result<Option<Hash>, CodecError> {
        match self.action {
            NativeProofPolicyInstallAction::ReserveOriginalObservation { .. }
            | NativeProofPolicyInstallAction::WitnessOriginalBytes { .. }
            | NativeProofPolicyInstallAction::WitnessFreshAllocation(_) => {
                let mut b = OBSERVATION_DOMAIN.to_vec();
                b.extend(self.inspection_wire()?);
                Ok(Some(sha(&b)))
            }
            _ => Ok(None),
        }
    }
    /// Distinct operation domains for initial allocation and subsequent writer delegation.
    pub fn install_operation(&self) -> Result<Option<Hash>, CodecError> {
        let mut b = match &self.action {
            NativeProofPolicyInstallAction::Initial { origin }
                if super::fresh::has_fresh_commitments(origin, &self.qualification.body)? =>
                    b"PANGROVA-NATIVE-FRESH-INITIAL-INSTALL-V17\0".to_vec(),
            NativeProofPolicyInstallAction::Refresh { .. } =>
                    b"PANGROVA-NATIVE-WRITER-REFRESH-V17\0".to_vec(),
            _ => return Ok(None),
        };
        b.extend(self.inspection_wire()?);
        Ok(Some(sha(&b)))
    }
    pub fn read_original_plan(&self) -> Option<&SignedNativeOriginalNamespaceProof> {
        match &self.action {
            NativeProofPolicyInstallAction::ReserveOriginalObservation { origin } => Some(origin),
            _ => None,
        }
    }

    /// Commitment to the exact finite set of versions *after* each full
    /// version has been reopened. Its expected value alone proves nothing.
    pub fn physical_commitment(&self) -> Result<Hash, CodecError> {
        let o = self.read_original_plan().ok_or(CodecError::Kind)?;
        let mut b = BYTE_DOMAIN.to_vec();
        b.extend(self.inspection_operation()?.ok_or(CodecError::Kind)?);
        for (object, cap) in [
            (
                &self.qualification.original,
                crate::managed::policy::MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES,
            ),
            (&o.original, MAX_NATIVE_ORIGIN_WIRE_BYTES),
            (
                &o.body.allocation.owner_roster,
                MAX_ORIGINAL_OWNER_ROSTER_BYTES,
            ),
            (
                &o.body.allocation.provider_authority_evidence,
                MAX_ORIGINAL_OWNER_ROSTER_BYTES,
            ),
            (
                &o.body.complete_original_name_evidence,
                MAX_ORIGINAL_OWNER_ROSTER_BYTES,
            ),
        ] {
            object.append(&mut b, cap)?;
        }
        match &o.body.baseline {
            NativeOriginalNameBaseline::FreshExclusive => b.push(0),
            NativeOriginalNameBaseline::CompleteHistorical { root } => {
                b.push(1);
                root.object.append(&mut b, MAX_PAGE_BYTES as u64)?;
            }
        }
        Ok(sha(&b))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeOriginInspection {
    pub original: InstallNativeProofPolicy,
    pub reserved_at: PersistedLogId,
    pub valid_through: InstantValue,
    pub witnessed_at: Option<PersistedLogId>,
}
impl NativeOriginInspection {
    pub fn current_revision(&self) -> u64 {
        self.witnessed_at.unwrap_or(self.reserved_at).index
    }
    pub(crate) fn append(&self, out: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        if self.original.read_original_plan().is_none()
            || self.reserved_at.index == 0
            || self.current_revision() != revision
        {
            return Err(CodecError::Inconsistent);
        }
        let raw = self.original.inspection_wire()?;
        framed(out, &raw)?;
        self.reserved_at.append_payload(out);
        self.valid_through.validate()?;
        self.valid_through.append(out);
        match self.witnessed_at {
            Some(at) if at.index > self.reserved_at.index && self.reserved_at.at_or_before(at) => {
                out.push(1);
                at.append_payload(out);
            }
            None => out.push(0),
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let bytes = read_frame(r, 60 * 1024)?;
        let mut c = Cursor::new(&bytes);
        let original = InstallNativeProofPolicy::read(&mut c)?;
        c.finish()?;
        let v = Self {
            original,
            reserved_at: PersistedLogId::read_payload(r)?,
            valid_through: InstantValue::read(r)?,
            witnessed_at: match r.u8()? {
                0 => None,
                1 => Some(PersistedLogId::read_payload(r)?),
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new(), v.current_revision())?;
        Ok(v)
    }
    pub fn require_witness(&self, witness: &InstallNativeProofPolicy) -> Result<(), CodecError> {
        let NativeProofPolicyInstallAction::WitnessOriginalBytes {
            reservation_sha256,
            reservation_revision,
            physical_sha256,
        } = witness.action
        else {
            return Err(CodecError::Kind);
        };
        if self.witnessed_at.is_some()
            || self.original.inspection_operation()? != Some(reservation_sha256)
            || self.reserved_at.index != reservation_revision
            || self.original.physical_commitment()? != physical_sha256
            || witness.administrator_certificate_sha256
                != self.original.administrator_certificate_sha256
            || witness.administrator_enrollment_revision
                != self.original.administrator_enrollment_revision
            || witness.qualification != self.original.qualification
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

/// An observer cannot supply an object URI, version or hash to be fetched.
pub struct ObservationQuery {
    pub reservation: Hash,
    pub revision: u64,
    pub physical_witness_revision: Option<u64>,
}
/// Exact original signed plan, not authority to issue or alter an object.
pub struct OriginalObservation {
    pub exact: Vec<u8>,
    pub valid_through: InstantValue,
}
