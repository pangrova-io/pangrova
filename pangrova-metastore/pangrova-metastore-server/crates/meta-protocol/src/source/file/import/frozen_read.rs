// SPDX-License-Identifier: Apache-2.0
//! The original authenticated Stage read is a single-use journal entry, never a SQL write grant.
use super::*;
use crate::worker::{WorkerIdentity, WorkerRegistration};
use meta_capability::original_v2::pangrova::protocol::v2::{
    CapabilityInventory, TaskAdmissionSealRequest,
};
use prost::Message;

const MAX_SEAL: usize = 65_536;
const MAX_ROW: usize = 72 * 1024;
fn invalid() -> CodecError {
    CodecError::Inconsistent
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenIssue {
    pub job: [u8; 16],
    pub event: [u8; 16],
    pub source: Hash,
    pub rows: Hash,
    pub budget: u64,
    pub timestamp: u64,
    pub acceptance: Hash,
    pub inventory: Hash,
    pub identity: WorkerIdentity,
    pub host: String,
    pub port: u16,
    pub tls: u16,
    pub coordinator: String,
    pub incarnation: String,
    pub fence: u64,
    pub epoch: u64,
    pub deadline: u64,
    raw: Vec<u8>,
    seal: TaskAdmissionSealRequest,
}
impl FrozenIssue {
    pub fn original(&self) -> &[u8] {
        &self.raw
    }
    pub fn digest(&self) -> Hash {
        Sha256::digest(&self.raw).into()
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) {
        p.extend((self.raw.len() as u32).to_be_bytes());
        p.extend(&self.raw);
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let len = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        if len == 0 || len > MAX_ROW - 16 {
            return Err(CodecError::Bounds);
        }
        let raw = r.take(len)?.to_vec();
        let mut c = Cursor::new(&raw);
        if c.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let job = id(&mut c)?;
        let event = id(&mut c)?;
        let source = hash(&mut c)?;
        let rows = hash(&mut c)?;
        require_hash(&source)?;
        require_hash(&rows)?;
        let budget = c.u64()?;
        let timestamp = positive(&mut c)?;
        let acceptance = hash(&mut c)?;
        let inventory = hash(&mut c)?;
        require_hash(&acceptance)?;
        require_hash(&inventory)?;
        let worker_id = text(&mut c, 64)?;
        let host = text(&mut c, 1024)?;
        let port = c.u16()?;
        let tls = c.u16()?;
        let n = usize::try_from(c.u32()?).map_err(|_| CodecError::Bounds)?;
        if n == 0 || n > MAX_SEAL || port == 0 || tls == 0 || budget > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let bytes = c.take(n)?;
        let seal = TaskAdmissionSealRequest::decode(bytes).map_err(|_| invalid())?;
        c.finish()?;
        let a = seal.attempt.as_ref().ok_or_else(invalid)?;
        let owner = a.execution_owner.as_ref().ok_or_else(invalid)?;
        let peer = a.worker_execution_identity.as_ref().ok_or_else(invalid)?;
        let identity = WorkerIdentity {
            worker_id,
            admission_domain_id: peer.admission_domain_id.clone(),
            incarnation_id: peer.incarnation_id.clone(),
        };
        identity.validate()?;
        let deadline = seal.deadline_epoch_ms;
        if seal.encode_to_vec() != bytes
            || seal.protocol.is_none()
            || seal.canonical_request_checksum.is_none()
            || deadline <= timestamp
            || deadline > i64::MAX as u64
            || deadline - timestamp > 600_000
            || a.query_or_job_id != execution(&job)
            || a.task_id != format!("stage-frozen-read-{}", id_text(&event))
            || a.stage_id != 0
            || a.partition_id != 0
            || a.attempt_id != 0
            || a.plan_epoch != 1
            || a.fencing_token != (1u64 << 32) | 1
            || a.control_epoch == 0
            || owner.fencing_token == 0
            || owner.fencing_token > i64::MAX as u64
        {
            return Err(invalid());
        }
        Ok(Self {
            job,
            event,
            source,
            rows,
            budget,
            timestamp,
            acceptance,
            inventory,
            identity,
            host,
            port,
            tls,
            coordinator: owner.owner_id.clone(),
            incarnation: owner.owner_incarnation.clone(),
            fence: owner.fencing_token,
            epoch: a.control_epoch,
            deadline,
            raw,
            seal,
        })
    }
    pub fn eligible(&self, worker: &WorkerRegistration) -> bool {
        let Some(protocol) = &self.seal.protocol else {
            return false;
        };
        self.identity == worker.identity
            && worker.host == self.host
            && worker.http_port == self.port
            && worker.copy_tls_port == self.tls
            && protocol.major == 2
            && protocol.minor == 0
            && protocol.rollout_epoch == "ai-native-function-resource-r3"
            && protocol.descriptor_set_sha256.len() == 32
            && Sha256::digest(&worker.capability_inventory).as_slice() == self.inventory
            && CapabilityInventory::decode(worker.capability_inventory.as_slice())
                .is_ok_and(|i| i.protocol.as_ref() == Some(protocol))
    }
    /// Validate the original seal against the frozen business roster, independent of the request's digest.
    pub fn require_manifest(&self, job: &Job) -> Result<u64, CodecError> {
        let p = &job.progress;
        let binding = p.lifecycle.binding.as_ref().ok_or_else(invalid)?;
        if self.job != job.original.import_id
            || !job.original.exact
            || self.rows != binding.rows
            || p.open.is_some()
            || p.discovered.is_empty()
            || !(0..p.discovered.len()).all(|i| p.joined(i))
        {
            return Err(invalid());
        }
        let (source, _) =
            preparation::manifest(job, p.sealed.ok_or_else(invalid)?, "EXACT_VERSIONED", 0)?;
        if source != encode_lower(&self.source) {
            return Err(invalid());
        }
        let total = p
            .discovered
            .iter()
            .try_fold(0u64, |sum, head| sum.checked_add(head.size))
            .ok_or_else(invalid)?;
        if total > self.budget {
            return Err(invalid());
        }
        let mut draft = self.seal.clone();
        let checksum = draft
            .canonical_request_checksum
            .take()
            .ok_or_else(invalid)?;
        let mut h = Sha256::new();
        h.update(b"pangrova.stage-frozen-file-read.v1");
        h.update(self.job);
        h.update((p.discovered.len() as u32).to_be_bytes());
        h.update(self.budget.to_be_bytes());
        h.update(self.source);
        h.update(self.rows);
        h.update(job.original.backend);
        h.update(draft.encode_to_vec());
        if checksum.algorithm != 1 || checksum.digest.as_slice() != h.finalize().as_slice() {
            return Err(invalid());
        }
        Ok(total)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FrozenChange {
    Issue(Box<FrozenIssue>),
    Claim(Hash),
    Join(Hash, u64),
    StopBefore(Hash),
    StopAfter(Hash),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenRead {
    pub issue: Box<FrozenIssue>,
    pub phase: u8,
    pub bytes: u64,
}
impl FrozenRead {
    pub fn bytes(&self) -> Result<Vec<u8>, CodecError> {
        if !(1..=5).contains(&self.phase)
            || self.phase != 3 && self.bytes != 0
            || self.bytes > self.issue.budget
        {
            return Err(invalid());
        }
        let p = self.wire();
        if p.len() > MAX_ROW {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn wire(&self) -> Vec<u8> {
        let mut p = vec![1, self.phase];
        p.extend(self.bytes.to_be_bytes());
        self.issue.append(&mut p);
        p
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            phase: r.u8()?,
            bytes: r.u64()?,
            issue: Box::new(FrozenIssue::read(r)?),
        };
        v.bytes()?;
        Ok(v)
    }
}
impl FrozenChange {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let (tag, d) = match self {
            Self::Issue(i) => {
                p.push(1);
                i.append(p);
                return Ok(());
            }
            Self::Claim(h) => (2, h),
            Self::Join(h, _) => (3, h),
            Self::StopBefore(h) => (4, h),
            Self::StopAfter(h) => (5, h),
        };
        require_hash(d)?;
        p.push(tag);
        p.extend(d);
        if let Self::Join(_, n) = self {
            p.extend(n.to_be_bytes());
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        if tag == 1 {
            return Ok(Self::Issue(Box::new(FrozenIssue::read(r)?)));
        }
        let d = hash(r)?;
        require_hash(&d)?;
        match tag {
            2 => Ok(Self::Claim(d)),
            3 => Ok(Self::Join(d, r.u64()?)),
            4 => Ok(Self::StopBefore(d)),
            5 => Ok(Self::StopAfter(d)),
            _ => Err(CodecError::Kind),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_capability::original_v2::pangrova::protocol::v2::{
        Checksum, ExecutionOwnerIdentity, ProtocolVersion, TaskAttemptId, WorkerExecutionIdentity,
    };

    fn original() -> Vec<u8> {
        let job = [1; 16];
        let event = [2; 16];
        let seal = TaskAdmissionSealRequest {
            protocol: Some(ProtocolVersion {
                major: 2,
                ..Default::default()
            }),
            attempt: Some(TaskAttemptId {
                query_or_job_id: execution(&job),
                task_id: format!("stage-frozen-read-{}", id_text(&event)),
                plan_epoch: 1,
                fencing_token: (1u64 << 32) | 1,
                control_epoch: 17,
                execution_owner: Some(ExecutionOwnerIdentity {
                    owner_id: "coord".into(),
                    owner_incarnation: "process-a".into(),
                    fencing_token: 9,
                }),
                worker_execution_identity: Some(WorkerExecutionIdentity {
                    admission_domain_id: "12345678-1234-4567-9abc-def123456789".into(),
                    incarnation_id: "12345678-1234-4567-9abc-def123456788".into(),
                }),
                ..Default::default()
            }),
            deadline_epoch_ms: 10000,
            canonical_request_checksum: Some(Checksum {
                algorithm: 1,
                digest: vec![6; 32],
            }),
        }
        .encode_to_vec();
        let mut raw = vec![1];
        raw.extend(job);
        raw.extend(event);
        raw.extend([3; 32]);
        raw.extend([4; 32]);
        raw.extend(11u64.to_be_bytes());
        raw.extend(1000u64.to_be_bytes());
        raw.extend([5; 32]);
        raw.extend([8; 32]);
        framed(&mut raw, b"worker").unwrap();
        framed(&mut raw, b"localhost").unwrap();
        raw.extend(8090u16.to_be_bytes());
        raw.extend(9443u16.to_be_bytes());
        raw.extend((seal.len() as u32).to_be_bytes());
        raw.extend(seal);
        raw
    }

    fn framed_issue(raw: &[u8]) -> Vec<u8> {
        let mut frame = (raw.len() as u32).to_be_bytes().to_vec();
        frame.extend(raw);
        frame
    }

    #[test]
    fn stage_native_dispatch_distinguishes_unknown_unissued_and_authorized_after_reopen() {
        let issue = FrozenIssue::read(&mut Cursor::new(&framed_issue(&original()))).unwrap();
        let read = FrozenRead {
            issue: Box::new(issue.clone()),
            phase: 3,
            bytes: 11,
        };
        let claim = NativeClaim {
            child: [9; 16],
            read_event: issue.event,
            rows: issue.rows,
            projection: [10; 32],
            acceptance: [11; 32],
            inventory: [12; 32],
            worker: issue.identity.worker_id.clone(),
            domain: [13; 16],
            incarnation: [14; 16],
        };
        for (phase, dispatch) in [(21, None), (22, Some(false)), (23, Some(true))] {
            let mut p = vec![];
            p.extend(1u16.to_be_bytes());
            framed(&mut p, b"version").unwrap();
            framed(&mut p, b"etag").unwrap();
            p.extend(11u64.to_be_bytes());
            p.push(phase);
            InstantValue {
                epoch_second: 1,
                nano: 0,
            }
            .append(&mut p);
            framed(&mut p, &[1]).unwrap();
            framed(&mut p, &[1]).unwrap();
            p.extend([0, 1]);
            Binding {
                child: id_text(&claim.child),
                base: 0,
                rows: claim.rows,
                sql: [15; 32],
            }
            .append(&mut p)
            .unwrap();
            p.extend([1, 0, 0]);
            p.extend(read.bytes().unwrap());
            p.extend(claim.bytes().unwrap());
            let mut r = Cursor::new(&p);
            let original = Progress::read(&mut r).unwrap();
            r.finish().unwrap();
            assert_eq!(original.dispatch_authorized, dispatch);
            assert_eq!(original.native, Some(claim.clone()));
        }
        let once = Change {
            fence: 9,
            action: Action::AuthorizeNative(claim.digest().unwrap()),
        };
        let mut wire = vec![];
        once.append(&mut wire).unwrap();
        assert_eq!(Change::read(&mut Cursor::new(&wire)).unwrap(), once);
        let zero = Change {
            fence: 9,
            action: Action::AuthorizeNative([0; 32]),
        };
        assert!(zero.append(&mut vec![]).is_err());
    }

    #[test]
    fn frozen_read_canonical_original_survives_terminal_replay() {
        let original = original();
        let issue = FrozenIssue::read(&mut Cursor::new(&framed_issue(&original))).unwrap();
        assert_eq!(issue.original(), &original);
        assert_eq!((issue.fence, issue.epoch, issue.budget), (9, 17, 11));
        for phase in 1..=5 {
            let row = FrozenRead {
                issue: Box::new(issue.clone()),
                phase,
                bytes: if phase == 3 { 11 } else { 0 },
            };
            let bytes = row.bytes().unwrap();
            let mut r = Cursor::new(&bytes);
            assert_eq!(FrozenRead::read(&mut r).unwrap(), row);
            r.finish().unwrap();
        }
        let key = issue.digest();
        for change in [
            FrozenChange::Claim(key),
            FrozenChange::Join(key, 11),
            FrozenChange::StopBefore(key),
            FrozenChange::StopAfter(key),
        ] {
            let mut wire = vec![];
            change.append(&mut wire).unwrap();
            let mut r = Cursor::new(&wire);
            assert_eq!(FrozenChange::read(&mut r).unwrap(), change);
            r.finish().unwrap();
        }
    }

    #[test]
    fn frozen_read_rejects_foreign_event_oversize_and_malformed_terminal() {
        let mut changed = original();
        changed[17] ^= 1; // eventId must be exactly the task ID inside the original seal
        assert!(FrozenIssue::read(&mut Cursor::new(&framed_issue(&changed))).is_err());
        assert!(
            FrozenIssue::read(&mut Cursor::new(&((MAX_ROW as u32 + 1).to_be_bytes()))).is_err()
        );
        let issue = FrozenIssue::read(&mut Cursor::new(&framed_issue(&original()))).unwrap();
        for (phase, bytes) in [(1, 1), (2, 1), (3, 12), (4, 1), (5, 1), (0, 0), (6, 0)] {
            assert!(FrozenRead {
                issue: Box::new(issue.clone()),
                phase,
                bytes
            }
            .bytes()
            .is_err());
        }
    }
}
