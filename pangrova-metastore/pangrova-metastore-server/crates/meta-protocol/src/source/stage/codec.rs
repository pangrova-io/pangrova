//! Canonical Worker and issue fields shared by stage, input-frame and task
//! records, and the durable bytes of one immutable transfer slot.
use super::{
    MAX_OBJECT_BYTES, MAX_PACK_BYTES, MAX_PREFIX, OriginalStageIssue, StageWorker,
    inventory::{MemberRole, OriginalStageMember, OriginalStageSlot, SlotState},
    nonzero,
};
use crate::{
    command::{framed, read_frame, text},
    index::Hash,
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    storage::{CodecError, Cursor},
    worker::{WorkerFence, WorkerIdentity},
};

pub(super) fn read_digest(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}

pub(super) fn string(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > 4096 || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}

pub(super) fn read_string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)?;
    string(&mut Vec::new(), &s)?;
    Ok(s)
}

impl StageWorker {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.fence.validate()?;
        nonzero(&self.certificate_sha256)?;
        if self.enrollment_revision == 0 || self.registration_revision == 0 {
            return Err(CodecError::Bounds);
        }
        for t in [
            &self.fence.identity.worker_id,
            &self.fence.identity.admission_domain_id,
            &self.fence.identity.incarnation_id,
        ] {
            string(p, t)?;
        }
        p.extend(self.fence.generation.to_be_bytes());
        p.extend(self.fence.token.to_be_bytes());
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        p.extend(self.registration_revision.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<StageWorker, CodecError> {
        let v = StageWorker {
            fence: WorkerFence {
                identity: WorkerIdentity {
                    worker_id: read_string(r)?,
                    admission_domain_id: read_string(r)?,
                    incarnation_id: read_string(r)?,
                },
                generation: r.u64()?,
                token: r.u64()? as i64,
            },
            certificate_sha256: read_digest(r)?,
            enrollment_revision: r.u64()?,
            registration_revision: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

pub(super) fn member(v: &OriginalStageMember, p: &mut Vec<u8>) -> Result<(), CodecError> {
    let max = if v.role == MemberRole::ExtentPack {
        MAX_PACK_BYTES
    } else {
        MAX_OBJECT_BYTES
    };
    if v.bytes == 0 || v.bytes > max {
        return Err(CodecError::Bounds);
    }
    p.push(v.role as u8);
    string(p, &v.relative_path)?;
    p.extend(v.bytes.to_be_bytes());
    nonzero(&v.sha256)?;
    p.extend(v.sha256);
    Ok(())
}

pub(super) fn read_member(r: &mut Cursor<'_>) -> Result<OriginalStageMember, CodecError> {
    let role = match r.u8()? {
        1 => MemberRole::Manifest,
        2 => MemberRole::Transaction,
        3 => MemberRole::Data,
        4 => MemberRole::Media,
        6 => MemberRole::ExtentPack,
        _ => return Err(CodecError::Kind),
    };
    let v = OriginalStageMember {
        role,
        relative_path: read_string(r)?,
        bytes: r.u64()?,
        sha256: read_digest(r)?,
    };
    member(&v, &mut Vec::new())?;
    Ok(v)
}

impl OriginalStageIssue {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for f in [
            &self.allocation_sha256,
            &self.signed_release_sha256,
            &self.request_sha256,
        ] {
            nonzero(f)?;
            p.extend(f);
        }
        self.producer.append(p)?;
        string(p, &self.invocation_id)?;
        if self.transaction_uuid == [0; 16]
            || self.timestamp_nanos == 0
            || self.timestamp_nanos > i64::MAX as u64
            || self.stage_bytes == 0
            || self.stage_bytes > 256 * 1024 * 1024
            || self.metadata_bytes < 64 * 1024
            || self.metadata_bytes > 8 * 1024 * 1024
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.transaction_uuid);
        p.extend(self.timestamp_nanos.to_be_bytes());
        p.extend(self.stage_bytes.to_be_bytes());
        p.extend(self.metadata_bytes.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<OriginalStageIssue, CodecError> {
        let allocation_sha256 = read_digest(r)?;
        let signed_release_sha256 = read_digest(r)?;
        let request_sha256 = read_digest(r)?;
        let v = OriginalStageIssue {
            allocation_sha256,
            signed_release_sha256,
            request_sha256,
            producer: StageWorker::read(r)?,
            invocation_id: read_string(r)?,
            transaction_uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            timestamp_nanos: r.u64()?,
            stage_bytes: r.u64()?,
            metadata_bytes: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

impl OriginalStageSlot {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nonzero(&self.fingerprint)?;
        if usize::from(self.ordinal) > MAX_PREFIX {
            return Err(CodecError::Bounds);
        }
        p.extend(self.fingerprint);
        if let Some(v) = &self.verifier {
            if matches!(self.state, SlotState::Reserved) {
                return Err(CodecError::Inconsistent);
            }
            p.extend(u16::MAX.to_be_bytes());
            v.append(p)?;
        }
        p.extend(self.ordinal.to_be_bytes());
        member(&self.member, p)?;
        self.target.append(p, MAX_OBJECT_BYTES)?;
        if self.target.size_bytes != self.member.bytes as i64
            || self.target.content_sha256 != self.member.sha256
        {
            return Err(CodecError::Inconsistent);
        }
        match &self.state {
            SlotState::Reserved => p.push(1),
            SlotState::Started {
                original_start_sha256,
            } => {
                p.push(2);
                nonzero(original_start_sha256)?;
                p.extend(original_start_sha256);
            }
            SlotState::Acknowledged {
                original_start_sha256,
                revision,
            }
            | SlotState::Verified {
                original_start_sha256,
                revision,
            } => {
                p.push(if matches!(self.state, SlotState::Acknowledged { .. }) {
                    3
                } else {
                    4
                });
                nonzero(original_start_sha256)?;
                p.extend(original_start_sha256);
                self.target.require_matches(revision, MAX_OBJECT_BYTES)?;
                revision.append(p, MAX_OBJECT_BYTES)?;
            }
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<OriginalStageSlot, CodecError> {
        let fingerprint = read_digest(r)?;
        let (verifier, ordinal) = match r.u16()? {
            u16::MAX => (Some(Box::new(StageWorker::read(r)?)), r.u16()?),
            v => (None, v),
        };
        let member = read_member(r)?;
        let target = ImmutableObjectTarget::read(r, MAX_OBJECT_BYTES)?;
        let state = match r.u8()? {
            1 => SlotState::Reserved,
            2 => SlotState::Started {
                original_start_sha256: read_digest(r)?,
            },
            phase @ (3 | 4) => {
                let original_start_sha256 = read_digest(r)?;
                let revision = ImmutableObjectRef::read(r, MAX_OBJECT_BYTES)?;
                if phase == 3 {
                    SlotState::Acknowledged {
                        original_start_sha256,
                        revision,
                    }
                } else {
                    SlotState::Verified {
                        original_start_sha256,
                        revision,
                    }
                }
            }
            _ => return Err(CodecError::Kind),
        };
        let v = OriginalStageSlot {
            verifier,
            fingerprint,
            ordinal,
            member,
            target,
            state,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
