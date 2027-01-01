// SPDX-License-Identifier: Apache-2.0
//! One retained Stage FILE window, claimed by its original Worker before provider access.
use super::*;
use crate::worker::{WorkerIdentity, WorkerRegistration};
use meta_capability::original_v2::pangrova::protocol::v2::{
    CapabilityInventory, TaskAdmissionSealRequest,
};
use prost::Message;
use retained::{Pin, Root};

fn check(v: bool) -> Result<(), CodecError> {
    v.then_some(()).ok_or(CodecError::Inconsistent)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Window {
    pub event: [u8; 16],
    pub checksum: Hash,
    pub offset: u64,
    pub size: u32,
    pub identity: WorkerIdentity,
}
impl Window {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.validate()?;
        require_hash(&self.checksum)?;
        check(
            self.event != [0; 16]
                && (1..=1_048_576).contains(&self.size)
                && self.offset <= i64::MAX as u64 - u64::from(self.size),
        )?;
        p.extend(self.event);
        p.extend(self.checksum);
        p.extend(self.offset.to_be_bytes());
        p.extend(self.size.to_be_bytes());
        for s in [
            &self.identity.worker_id,
            &self.identity.admission_domain_id,
            &self.identity.incarnation_id,
        ] {
            framed(p, s.as_bytes())?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            event: id(r)?,
            checksum: hash(r)?,
            offset: r.u64()?,
            size: r.u32()?,
            identity: WorkerIdentity {
                worker_id: text(r, 512)?,
                admission_domain_id: text(r, 36)?,
                incarnation_id: text(r, 36)?,
            },
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Original {
    pub timestamp: u64,
    pub host: String,
    pub port: u16,
    pub tls: u16,
    pub inventory: Hash,
    pub seal: TaskAdmissionSealRequest,
}
impl Original {
    pub fn execution(&self) -> Result<&str, CodecError> {
        self.seal
            .attempt
            .as_ref()
            .map(|a| a.query_or_job_id.as_str())
            .ok_or(CodecError::Inconsistent)
    }
    fn append(&self, p: &mut Vec<u8>, w: &Window) -> Result<(), CodecError> {
        let a = self.seal.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
        let peer = a
            .worker_execution_identity
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let owner = a.execution_owner.as_ref().ok_or(CodecError::Inconsistent)?;
        let checksum = self
            .seal
            .canonical_request_checksum
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let deadline = self.seal.deadline_epoch_ms;
        let name = format!("retained-stage-file-v1:{}", self.execution()?);
        check(
            a.task_id
                == format!(
                    "retained-stage-file-{}",
                    encode_lower(&Sha256::digest(name.as_bytes()))
                )
                && a.stage_id == 0
                && a.partition_id == 0
                && a.attempt_id == 0
                && a.plan_epoch == 1
                && a.fencing_token == ((1u64 << 32) | 1)
                && a.control_epoch != 0
                && owner.fencing_token > 0
                && peer.admission_domain_id == w.identity.admission_domain_id
                && peer.incarnation_id == w.identity.incarnation_id
                && self.seal.protocol.is_some()
                && checksum.algorithm == 1
                && checksum.digest.as_slice() == w.checksum
                && self.timestamp > 0
                && deadline > self.timestamp
                && deadline - self.timestamp <= 120_000
                && deadline <= i64::MAX as u64
                && self.port != 0
                && self.tls != 0,
        )?;
        valid_named_text(&self.host, 1024)?;
        p.extend(self.timestamp.to_be_bytes());
        framed(p, self.host.as_bytes())?;
        p.extend(self.port.to_be_bytes());
        p.extend(self.tls.to_be_bytes());
        require_hash(&self.inventory)?;
        p.extend(self.inventory);
        let seal = self.seal.encode_to_vec();
        check(seal.len() <= 65_536)?;
        p.extend((seal.len() as u32).to_be_bytes());
        p.extend(seal);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let timestamp = positive(r)?;
        let host = text(r, 1024)?;
        let port = r.u16()?;
        let tls = r.u16()?;
        let inventory = hash(r)?;
        let n = r.u32()? as usize;
        check((1..=65_536).contains(&n))?;
        let raw = r.take(n)?;
        let seal = TaskAdmissionSealRequest::decode(raw).map_err(|_| CodecError::Inconsistent)?;
        check(seal.encode_to_vec() == raw)?;
        Ok(Self {
            timestamp,
            host,
            port,
            tls,
            inventory,
            seal,
        })
    }
    pub fn eligible(&self, w: &Window, worker: &WorkerRegistration) -> bool {
        let Some(protocol) = &self.seal.protocol else {
            return false;
        };
        w.identity == worker.identity
            && self.host == worker.host
            && self.port == worker.http_port
            && self.tls == worker.copy_tls_port
            && protocol.major == 2
            && protocol.minor == 0
            && protocol.descriptor_set_sha256.len() == 32
            && Sha256::digest(&worker.capability_inventory).as_slice() == self.inventory
            && CapabilityInventory::decode(worker.capability_inventory.as_slice())
                .is_ok_and(|i| i.protocol == self.seal.protocol)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Issue(Box<Original>),
    Claim,
    Close,
    StopBeforeGrant,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub certificate: Hash,
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    pub window: Window,
    pub action: Action,
}
impl Command {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        check(self.enrollment > 0 && self.enrollment <= i64::MAX as u64)?;
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        for v in [&self.coordinator, &self.incarnation] {
            valid_named_text(v, MAX_COORDINATOR_TEXT)?;
            framed(p, v.as_bytes())?;
        }
        p.extend(u64::MAX.to_be_bytes());
        p.extend(4u16.to_be_bytes());
        self.window.append(p)?;
        match &self.action {
            Action::Issue(v) => {
                p.push(1);
                v.append(p, &self.window)?;
            }
            Action::Claim => p.push(2),
            Action::Close => p.push(3),
            Action::StopBeforeGrant => p.push(4),
        }
        Ok(())
    }
    pub(super) fn read(
        r: &mut Cursor<'_>,
        certificate: Hash,
        enrollment: u64,
        coordinator: String,
        incarnation: String,
    ) -> Result<Self, CodecError> {
        let window = Window::read(r)?;
        let action = match r.u8()? {
            1 => Action::Issue(Box::new(Original::read(r)?)),
            2 => Action::Claim,
            3 => Action::Close,
            4 => Action::StopBeforeGrant,
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            certificate,
            enrollment,
            coordinator,
            incarnation,
            window,
            action,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Issued,
    Claimed,
    Closed,
    StoppedBeforeGrant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Audit {
    pub pin: Pin,
    pub window: Window,
    pub original: Original,
    pub generation: u64,
    pub token: i64,
    pub phase: Phase,
}
impl Audit {
    pub fn outstanding(&self) -> bool {
        self.phase == Phase::Claimed
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        check(self.pin.read == Some(self.window.event))?;
        self.pin.append(p)?;
        self.window.append(p)?;
        self.original.append(p, &self.window)?;
        check(self.generation > 0 && self.token > 0)?;
        p.extend(self.generation.to_be_bytes());
        p.extend(self.token.to_be_bytes());
        p.push(match self.phase {
            Phase::Issued => 1,
            Phase::Claimed => 2,
            Phase::Closed => 3,
            Phase::StoppedBeforeGrant => 4,
        });
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            pin: Pin::read(r)?,
            window: Window::read(r)?,
            original: Original::read(r)?,
            generation: r.u64()?,
            token: positive(r)? as i64,
            phase: match r.u8()? {
                1 => Phase::Issued,
                2 => Phase::Claimed,
                3 => Phase::Closed,
                4 => Phase::StoppedBeforeGrant,
                _ => return Err(CodecError::Kind),
            },
        })
    }
    pub fn validate(&self, root: &Root) -> Result<(), CodecError> {
        let q = &self.pin.selection;
        let s = &q.source;
        let t = &s.table;
        let w = &self.window;
        let target = &root.winner.target;
        let rev = &root.winner.version;
        let backend = match target.provider {
            1 => "S3",
            2 => "OSS",
            _ => return Err(CodecError::Kind),
        };
        check(
            w.offset
                .checked_add(u64::from(w.size))
                .is_some_and(|end| end <= root.bytes)
                && self.original.execution()? == q.owner.execution_id,
        )?;
        let attempt = self
            .original
            .seal
            .attempt
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let owner = attempt
            .execution_owner
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        check(
            owner.owner_id == q.owner.owner_id
                && owner.owner_incarnation == q.owner.owner_incarnation
                && owner.fencing_token == q.owner.fence as u64,
        )?;
        let components = serde_json::json!([
            "pangrova.retained-stage-file-window.v1",
            t.catalog,
            s.deployment_incarnation,
            s.deployment_revision,
            t.tenant,
            t.schema,
            t.table,
            q.version,
            encode_lower(&q.fingerprint),
            encode_lower(&q.manifest),
            encode_lower(&q.schema),
            q.field,
            id_text(&q.publication),
            encode_lower(&Sha256::digest(root.locator.as_bytes())),
            encode_lower(&target.content),
            backend,
            encode_lower(&root.backend),
            target.key,
            rev,
            root.bytes,
            w.offset,
            w.size
        ]);
        let mut draft = self.original.seal.clone();
        draft.canonical_request_checksum = None;
        let mut h = Sha256::new();
        h.update(serde_json::to_vec(&components).map_err(|_| CodecError::Inconsistent)?);
        h.update(draft.encode_to_vec());
        check(h.finalize().as_slice() == w.checksum)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_peer_window_and_transition_are_bound_to_one_receipt() {
        let mut q = Command {
            certificate: [0x11; 32],
            enrollment: 3,
            coordinator: "coord".into(),
            incarnation: "inc".into(),
            window: Window {
                event: 0x11111111222233334444555555555555u128.to_be_bytes(),
                checksum: [0x21; 32],
                offset: 9,
                size: 12,
                identity: WorkerIdentity {
                    worker_id: "worker".into(),
                    admission_domain_id: "01010101-0202-0303-0404-050505050505".into(),
                    incarnation_id: "11111111-2222-3333-4444-555555555555".into(),
                },
            },
            action: Action::Claim,
        };
        let original = Request::Reader(Box::new(q.clone()));
        let mut bytes = vec![];
        original.append(&mut bytes).unwrap();
        let mut cursor = Cursor::new(&bytes);
        assert_eq!(Request::read(&mut cursor).unwrap(), original);
        cursor.finish().unwrap();
        let digest = original.digest().unwrap();
        assert_eq!(
            encode_lower(&digest),
            "3db0cf93787d89bdb6d0e0e818a3eb975ac6385ae72514f003061d640238c487"
        );
        q.action = Action::Close;
        let close = Request::Reader(Box::new(q.clone())).digest().unwrap();
        assert_ne!(digest, close);
        q.action = Action::StopBeforeGrant;
        assert_ne!(
            Request::Reader(Box::new(q.clone())).digest().unwrap(),
            close
        );
        q.action = Action::Close;
        q.window.identity.incarnation_id = q.window.identity.admission_domain_id.clone();
        assert_ne!(
            Request::Reader(Box::new(q.clone())).digest().unwrap(),
            close
        );
        q.window.offset = i64::MAX as u64;
        assert!(Request::Reader(Box::new(q)).digest().is_err());
    }
}
