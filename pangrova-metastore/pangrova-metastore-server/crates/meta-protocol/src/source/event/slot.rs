// SPDX-License-Identifier: Apache-2.0
//! One-shot custody of a private realtime Arrow fragment. Only immutable
//! metadata is replicated. Late ACK never grants permission to issue a PUT.
use super::*;
use super::posting::{Permit,ResultVersion};
use crate::{
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE, state::generation_prefix,
    task::window::TaskWindowIdentity,
};
pub use meta_capability::original_v2::pangrova::protocol::v2::{
    RealtimeEventStageReceipt, TaskAdmissionSealRequest,
};
use prost::Message;
use sha2::{Digest, Sha256};

pub const TAG: u8 = 84;
const MAX_FILE: u64 = 16 * 1024 * 1024;
const MAX_FRAME: usize = 8192;
const SLOT_DOMAIN: &[u8] = b"PANGROVA-META-EVENT-SLOT-V17\0";

pub(super) fn digest(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}
pub(super) fn encode(p: &mut Vec<u8>, value: &str) -> Result<(), CodecError> {
    text(value)?;
    if value.len() > 1024 || value.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, value.as_bytes())
}
pub(super) fn decode(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)
}

pub fn prefix(g: u64, seal: &Hash) -> Result<Vec<u8>, CodecError> {
    if *seal == [0; 32] {
        return Err(CodecError::Inconsistent);
    }
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(seal);
    Ok(p)
}

pub fn key(g: u64, seal: &Hash, template: &Hash) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, seal)?;
    p.extend(template);
    Ok(p)
}

fn shard(fragment: &RealtimeEventStageReceipt) -> Result<[u8; 16], CodecError> {
    let mut p = b"pangrova.realtime-shard.v1".to_vec();
    for field in [
        &fragment.source_provider,
        &fragment.source_incarnation,
        &fragment.topic,
    ] {
        text(field)?;
        if field.len() > 1024 || field.chars().any(char::is_control) {
            return Err(CodecError::Bounds);
        }
        p.extend((field.len() as u32).to_be_bytes());
        p.extend(field.as_bytes());
    }
    p.extend(fragment.partition.to_be_bytes());
    let mut id = [0; 16];
    id.copy_from_slice(&digest(&p)[..16]);
    id[6] = (id[6] & 15) | 128;
    id[8] = (id[8] & 63) | 128;
    Ok(id)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Issue {
    pub tenant: String,
    pub principal: String,
    pub stream: String,
    pub checkpoint: [u8; 16],
    pub epoch: u64,
    pub term: i64,
    pub max_bytes: u64,
    pub table_id: String,
    pub catalog_revision: u64,
    pub membership: Hash,
    pub manifest: Hash,
    pub store: String,
    pub target: crate::object::ImmutableObjectTarget,
    pub seal: Vec<u8>,
    pub fragment: Vec<u8>,
}

impl Issue {
    pub fn template(&self) -> Result<Hash, CodecError> {
        let mut original = self.fragment.clone();
        self.target.append(&mut original, MAX_FILE)?;
        Ok(digest(&original))
    }
    pub fn fingerprint(&self) -> Hash {
        digest(&self.seal)
    }
    pub fn id(&self) -> [u8; 16] {
        crate::source::file::derived_uuid(
            SLOT_DOMAIN,
            &[self.fingerprint(), self.target.content_sha256].concat(),
        )
    }
    pub fn window(&self, execution: String) -> TaskWindowIdentity {
        let mut id = b"realtime-event/v1/".to_vec();
        id.extend(self.fingerprint());
        TaskWindowIdentity {
            execution_id: execution,
            window_id: id,
            attempt_number: 1,
        }
    }
    pub fn originals(
        &self,
    ) -> Result<(TaskAdmissionSealRequest, RealtimeEventStageReceipt), CodecError> {
        if self.seal.len() > MAX_FRAME
            || self.fragment.len() > MAX_FRAME
            || self.target.scope_sha256 == [0; 32]
            || self.term <= 0
            || self.max_bytes == 0
            || self.max_bytes > 256 * 1024 * 1024
            || self.target.size_bytes as u64 > self.max_bytes
            || self.checkpoint == [0; 16]
            || self.epoch > i64::MAX as u64
            || self.membership == [0; 32]
            || self.manifest == [0; 32]
            || self.catalog_revision == 0
            || self.catalog_revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        let seal =
            TaskAdmissionSealRequest::decode(&*self.seal).map_err(|_| CodecError::NonCanonical)?;
        let f = RealtimeEventStageReceipt::decode(&*self.fragment)
            .map_err(|_| CodecError::NonCanonical)?;
        let a = seal.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
        let request: Hash = f
            .canonical_request_sha256
            .as_slice()
            .try_into()
            .map_err(|_| CodecError::Bounds)?;
        let content: Hash = f
            .content_sha256
            .as_slice()
            .try_into()
            .map_err(|_| CodecError::Bounds)?;
        if seal.encode_to_vec() != self.seal
            || f.encode_to_vec() != self.fragment
            || seal.attempt != f.attempt
            || a.execution_owner.is_none()
            || a.worker_execution_identity.is_none()
            || a.task_id.is_empty()
            || seal.protocol.is_none()
            || seal.deadline_epoch_ms == 0
            || seal.deadline_epoch_ms > i64::MAX as u64
            || !seal
                .canonical_request_checksum
                .as_ref()
                .is_some_and(|c| c.algorithm == 1 && c.digest == request)
            || request == [0; 32]
            || content == [0; 32]
            || self.target.content_sha256 != content
            || !self
                .target
                .object_key
                .ends_with(&format!("/{}", f.relative_path))
            || f.empty
            || f.original_revision.is_some()
            || f.partition < 0
            || f.first_offset < 0
            || f.last_offset_exclusive <= f.first_offset
            || !(1..=10_000).contains(&f.rows)
            || !canonical_uuid(&f.allocation_id)
            || f.shard_id != shard(&f)?
            || f.relative_path
                != format!(
                    "_pangrova/realtime-staging/{}/attempt-{}/fragment-{}.arrow",
                    f.allocation_id,
                    hex(&request),
                    hex(&content)
                )
        {
            return Err(CodecError::Inconsistent);
        }
        self.window(a.query_or_job_id.clone()).validate()?;
        Ok((seal, f))
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.originals()?;
        for value in [
            &self.tenant,
            &self.principal,
            &self.stream,
            &self.table_id,
            &self.store,
        ] {
            encode(p, value)?;
        }
        p.extend(self.checkpoint);
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.term.to_be_bytes());
        p.extend(self.max_bytes.to_be_bytes());
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.membership);
        p.extend(self.manifest);
        self.target.append(p, MAX_FILE)?;
        framed(p, &self.seal)?;
        framed(p, &self.fragment)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: decode(r)?,
            principal: decode(r)?,
            stream: decode(r)?,
            table_id: decode(r)?,
            store: decode(r)?,
            checkpoint: bytes(r)?,
            epoch: r.u64()?,
            term: r.u64()? as i64,
            max_bytes: r.u64()?,
            catalog_revision: r.u64()?,
            membership: bytes(r)?,
            manifest: bytes(r)?,
            target: crate::object::ImmutableObjectTarget::read(r, MAX_FILE)?,
            seal: read_frame(r, MAX_FRAME)?,
            fragment: read_frame(r, MAX_FRAME)?,
        })
    }
}

pub(super) fn bytes<const N: usize>(r: &mut Cursor<'_>) -> Result<[u8; N], CodecError> {
    r.take(N)?.try_into().map_err(|_| CodecError::Truncated)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Phase {
    Reserved,
    Started,
    Acknowledged(ImmutableObjectRef),
    Verified(ImmutableObjectRef),
    Publishing(ImmutableObjectRef, Box<Permit>),
    Published(ImmutableObjectRef, Box<ResultVersion>),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Slot {
    pub issue: Issue,
    pub phase: Phase,
}
impl Slot {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        key(g, &self.issue.fingerprint(), &self.issue.template()?)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.issue.append(p)?;
        match &self.phase {
            Phase::Publishing(v, permit) => {
                self.issue.target.require_matches(v, MAX_FILE)?;
                p.push(5);
                v.append(p, MAX_FILE)?;
                permit.append(p)?;
            }
            Phase::Published(v, result) => {
                self.issue.target.require_matches(v, MAX_FILE)?;
                if result.inserted > self.issue.originals()?.1.rows as u64 {
                    return Err(CodecError::Inconsistent);
                }
                p.push(6);
                v.append(p, MAX_FILE)?;
                result.append(p)?;
            }
            Phase::Reserved => p.push(1),
            Phase::Started => p.push(2),
            Phase::Acknowledged(v) | Phase::Verified(v) => {
                self.issue.target.require_matches(v, MAX_FILE)?;
                p.push(if matches!(self.phase, Phase::Verified(_)) {
                    4
                } else {
                    3
                });
                v.append(p, MAX_FILE)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let issue = Issue::read(r)?;
        let phase = match r.u8()? {
            1 => Phase::Reserved,
            2 => Phase::Started,
            3 => Phase::Acknowledged(ImmutableObjectRef::read(r, MAX_FILE)?),
            5 => Phase::Publishing(ImmutableObjectRef::read(r, MAX_FILE)?, Box::new(Permit::read(r)?)),
            6 => Phase::Published(ImmutableObjectRef::read(r, MAX_FILE)?, Box::new(ResultVersion::read(r)?)),
            4 => Phase::Verified(ImmutableObjectRef::read(r, MAX_FILE)?),
            _ => return Err(CodecError::Kind),
        };
        let row = Self { issue, phase };
        row.append(&mut Vec::new())?;
        Ok(row)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Admit(Box<dispatch::Dispatch>),
    Publish(Box<Permit>),
    Terminal(Box<ResultVersion>),
    Commit(Box<posting::Commit>),
    Reserve(Box<Issue>),
    Start,
    Acknowledge(ImmutableObjectRef),
    Verify(ImmutableObjectRef, Hash),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub certificate: Hash,
    pub enrollment: u64,
    pub actor: String,
    pub incarnation: String,
    pub fingerprint: Hash,
    pub template_sha256: Hash,
    pub action: Action,
}

impl Command {
    pub fn commit(&self) -> Option<&posting::Commit> {
        if let Action::Commit(v) = &self.action {Some(v)} else {None}
    }

    pub fn custody_only(&self) -> bool {
        matches!(self.action, Action::Acknowledge(_))
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-EVENT-EFFECT-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(digest(&p).to_vec())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.certificate == [0; 32]
            || self.enrollment == 0
            || self.enrollment > i64::MAX as u64
            || self.fingerprint == [0; 32]
            || self.template_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        encode(p, &self.actor)?;
        encode(p, &self.incarnation)?;
        p.extend(self.fingerprint);
        p.extend(self.template_sha256);
        match &self.action {
            Action::Admit(value) => {
                if value.seal_hash() != self.fingerprint
                    || value.commitment()? != self.template_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                value.append(p)?;
            }
            Action::Reserve(value) => {
                if !self.matches(value) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                value.append(p)?;
            }
            Action::Commit(value) => {
                let owner = &value.query.owner;
                if owner.owner_id != self.actor || owner.owner_incarnation != self.incarnation
                    || owner.coordinator_certificate_sha256 != self.certificate
                    || owner.coordinator_enrollment_revision != self.enrollment {
                    return Err(CodecError::Inconsistent);
                }
                p.push(8);
                value.append(p)?;
            }
            Action::Publish(value) => {
                p.push(6);
                value.append(p)?;
            }
            Action::Terminal(value) => {
                p.push(7);
                value.append(p)?;
            }
            Action::Start => p.push(2),
            Action::Acknowledge(v) => {
                p.push(3);
                v.append(p, MAX_FILE)?;
            }
            Action::Verify(v, h) => {
                if *h != v.content_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                p.push(4);
                v.append(p, MAX_FILE)?;
                p.extend(h)
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate: bytes(r)?,
            enrollment: r.u64()?,
            actor: decode(r)?,
            incarnation: decode(r)?,
            fingerprint: bytes(r)?,
            template_sha256: bytes(r)?,
            action: match r.u8()? {
                8 => Action::Commit(Box::new(posting::Commit::read(r)?)),
                6 => Action::Publish(Box::new(Permit::read(r)?)),
                7 => Action::Terminal(Box::new(ResultVersion::read(r)?)),
                5 => Action::Admit(Box::new(dispatch::Dispatch::read(r)?)),
                1 => Action::Reserve(Box::new(Issue::read(r)?)),
                2 => Action::Start,
                3 => Action::Acknowledge(ImmutableObjectRef::read(r, MAX_FILE)?),
                4 => Action::Verify(ImmutableObjectRef::read(r, MAX_FILE)?, bytes(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }

    pub fn matches(&self, original: &Issue) -> bool {
        self.fingerprint == original.fingerprint()
            && original.template().is_ok_and(|d| d == self.template_sha256)
            && !matches!(&self.action,Action::Reserve(v) if v.as_ref()!=original)
    }

    pub fn apply(&self, old: Option<&Slot>) -> Result<Slot, CodecError> {
        let issue = match (&self.action, old) {
            (Action::Reserve(value), None) => value.as_ref(),
            (_, Some(current)) => &current.issue,
            _ => return Err(CodecError::Inconsistent),
        };
        if !self.matches(issue) {
            return Err(CodecError::Inconsistent);
        }
        let phase = match (&self.action, old.map(|s| &s.phase)) {
            (Action::Reserve(_), None) => Phase::Reserved,
            (Action::Start, Some(Phase::Reserved)) => Phase::Started,
            (Action::Publish(permit), Some(Phase::Verified(v))) =>
                Phase::Publishing(v.clone(), permit.clone()),
            (Action::Terminal(result), Some(Phase::Publishing(v, permit)))
                if result.permit == **permit => Phase::Published(v.clone(),result.clone()),
            (Action::Acknowledge(v), Some(Phase::Started)) => Phase::Acknowledged(v.clone()),
            (
                Action::Acknowledge(v),
                Some(p @ (Phase::Acknowledged(old) | Phase::Verified(old) | Phase::Publishing(old, _) | Phase::Published(old, _))),
            ) if v == old => p.clone(),
            (Action::Verify(v, h), Some(Phase::Acknowledged(old) | Phase::Verified(old)))
                if v == old && *h == old.content_sha256 =>
            {
                Phase::Verified(v.clone())
            }
            _ => return Err(CodecError::Inconsistent),
        };
        let next = Slot {
            issue: issue.clone(),
            phase,
        };
        next.append(&mut Vec::new())?;
        Ok(next)
    }
}

impl Issue {
    pub fn participant(&self) -> Result<(Hash, Hash), CodecError> {
        let (seal, _) = self.originals()?;
        let a = seal.attempt.ok_or(CodecError::Inconsistent)?;
        let worker = a
            .worker_execution_identity
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        Ok((digest(&a.encode_to_vec()), digest(&worker.encode_to_vec())))
    }
    pub fn require_base(&self, head: &Head) -> Result<(), CodecError> {
        let (_, f) = self.originals()?;
        let source = &head.source;
        if self.table_id != source.table_id
            || self.tenant != source.table.tenant
            || self.catalog_revision != source.deployment_revision
            || self.manifest != head.manifest.content_sha256
            || self.membership != head.membership
            || self.store != head.store_incarnation
            || self.target.provider != source.provider()
            || self.target.scope_sha256 != source.exact_storage_scope_sha256
            || self.target.object_key != source.source_object_key(&f.relative_path)?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query {
    pub actor: String,
    pub incarnation: String,
    pub fingerprint: Hash,
    pub template_sha256: Hash,
}

pub struct Observation {
    pub valid_through: crate::command::InstantValue,
    pub reservation: [u8; 16],
    pub phase: Phase,
}

mod inventory;
pub use inventory::Inventory;
#[cfg(test)]
mod tests;
