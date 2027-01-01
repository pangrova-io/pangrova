// SPDX-License-Identifier: Apache-2.0
//! The scheduler can report an interruption. Only Apply selects evidence and time.
//! Neither a report nor this receipt can authorize work or prove a measurement.
use super::{framed, identifier, positive, string};
use crate::{
    command::InstantValue,
    coordinator::{append_fence, read_fence, CoordinatorFence},
    index::Hash,
    root::directory::RootActorRole,
    source::{
        query::scheduled_run_key,
        session::{hash, id, require_hash},
    },
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityAuditIntent {
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
    pub holder: CoordinatorFence,
    pub epoch: i64,
    pub tenant: String,
    pub table_uuid: [u8; 16],
    pub rule_id: u64,
    pub scheduled_epoch_second: i64,
    pub report: u8,
}

impl QualityAuditIntent {
    pub fn occurrence(&self) -> Hash {
        scheduled_run_key(&self.tenant, self.rule_id, self.scheduled_epoch_second)
    }

    pub fn operation_id(&self) -> Vec<u8> {
        let mut bytes = b"PANGROVA-META-QUALITY-AUDIT-V17\0".to_vec();
        bytes.extend(self.occurrence());
        bytes.extend(self.epoch.to_be_bytes());
        Sha256::digest(bytes).to_vec()
    }

    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.certificate_sha256,
            Some(self.enrollment_revision),
        )
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate_sha256)?;
        positive(self.enrollment_revision)?;
        validate(
            self.epoch,
            self.rule_id,
            self.scheduled_epoch_second,
            self.report,
        )?;
        identifier(&self.tenant)?;
        if self.table_uuid == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        append_fence(&self.holder, p)?;
        p.extend(self.epoch.to_be_bytes());
        framed(p, self.tenant.as_bytes())?;
        p.extend(self.table_uuid);
        p.extend(self.rule_id.to_be_bytes());
        p.extend(self.scheduled_epoch_second.to_be_bytes());
        p.push(self.report);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
            holder: read_fence(r)?,
            epoch: r.u64()? as i64,
            tenant: string(r, 256)?,
            table_uuid: id(r)?,
            rule_id: r.u64()?,
            scheduled_epoch_second: r.u64()? as i64,
            report: r.u8()?,
        })
    }

    pub fn matches_outcome(&self, o: &QualityAuditOutcome) -> bool {
        self.occurrence() == o.occurrence_sha256
            && self.rule_id == o.rule_id
            && self.epoch == o.epoch
            && self.scheduled_epoch_second == o.scheduled_epoch_second
            && self.report == o.report
    }
}

fn validate(epoch: i64, rule_id: u64, second: i64, report: u8) -> Result<(), CodecError> {
    positive(rule_id)?;
    if epoch <= 0 || !(1..=253402300799).contains(&second) || !(1..=3).contains(&report) {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum QualityObservation {
    Retired = 1,
    Inactive = 2,
    Absent = 3,
    Frozen = 4,
    Pending = 5,
    Closed = 6,
    Accepted = 7,
    Failed = 8,
    Cancelled = 9,
    Finished = 10,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityAuditOutcome {
    pub occurrence_sha256: Hash,
    pub epoch: i64,
    pub rule_id: u64,
    pub scheduled_epoch_second: i64,
    pub report: u8,
    pub observed: QualityObservation,
    pub evidence_revision: u64,
    pub observed_at: InstantValue,
}

impl QualityAuditOutcome {
    pub(crate) fn append(
        &self,
        p: &mut Vec<u8>,
        revision: u64,
        deadline: InstantValue,
    ) -> Result<(), CodecError> {
        validate(
            self.epoch,
            self.rule_id,
            self.scheduled_epoch_second,
            self.report,
        )?;
        require_hash(&self.occurrence_sha256)?;
        self.observed_at.validate_micros()?;
        if self.observed_at.epoch_second < self.scheduled_epoch_second
            || self.observed_at >= deadline
            || self.evidence_revision < self.rule_id
            || self.evidence_revision >= revision
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.occurrence_sha256);
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.rule_id.to_be_bytes());
        p.extend(self.scheduled_epoch_second.to_be_bytes());
        p.extend([self.report, self.observed as u8]);
        p.extend(self.evidence_revision.to_be_bytes());
        self.observed_at.append(p);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        use QualityObservation::*;
        Ok(Self {
            occurrence_sha256: hash(r)?,
            epoch: r.u64()? as i64,
            rule_id: r.u64()?,
            scheduled_epoch_second: r.u64()? as i64,
            report: r.u8()?,
            observed: match r.u8()? {
                1 => Retired,
                2 => Inactive,
                3 => Absent,
                4 => Frozen,
                5 => Pending,
                6 => Closed,
                7 => Accepted,
                8 => Failed,
                9 => Cancelled,
                10 => Finished,
                _ => return Err(CodecError::Kind),
            },
            evidence_revision: r.u64()?,
            observed_at: InstantValue::read(r)?,
        })
    }
}

#[cfg(test)]
mod tests;
