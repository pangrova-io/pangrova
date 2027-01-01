// SPDX-License-Identifier: Apache-2.0
//! Ordinary Lance file custody. A seal owns one ordered DATA prefix and
//! exactly one mutually exclusive TRANSACTION or EMPTY_TRANSACTION.
use crate::{
    command::{canonical_uuid, framed, read_frame, text},
    index::Hash,
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        publication::{hex, SourceIdentity},
        task::frames::TaskAdmissionSealRequest,
    },
    state::generation_prefix,
    storage::{CodecError, Cursor},
    task::window::TaskWindowIdentity,
};
use prost::Message;
use sha2::{Digest, Sha256};

mod command;
mod publication;
pub use publication::*;
#[cfg(test)]
mod tests;
pub use command::{Action, Command, Observation, Query};

pub const TAG: u8 = 90;
const MAX_FILES: u32 = 256;
const MAX_FILE: u64 = 64 * 1024 * 1024;
const MAX_TRANSACTION: u64 = 1024 * 1024;
const MAX_SEAL: usize = 8192;
const ID_DOMAIN: &[u8] = b"PANGROVA-META-LANCE-ORDINARY-SLOT-V17\0";

fn digest(value: &[u8]) -> Hash {
    Sha256::digest(value).into()
}
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn encode(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > 1024 || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn decode(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)
}

/// Index zero always names the transaction, DATA indices are one-based.
/// The key deliberately excludes the content digest so a changed output
/// cannot allocate a second permission for an original physical location.
pub fn key(g: u64, seal: &Hash, index: u32) -> Result<Vec<u8>, CodecError> {
    if *seal == [0; 32] || index > MAX_FILES {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(seal);
    p.extend(index.to_be_bytes());
    Ok(p)
}

/// Original assignment projection. No plan, schema payload, storage credential
/// or opaque connector handle enters a slot or its recovery image.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Allocation {
    pub source: SourceIdentity,
    pub principal: String,
    pub write_id: String,
    pub revision: u64,
    pub schema: Hash,
    pub authorization: Hash,
    pub source_digest: Hash,
    pub manifest: Option<ImmutableObjectRef>,
    pub base_version: u64,
    pub files: u32,
    pub data_limit: u64,
    pub transaction_limit: u64,
    pub seal: Vec<u8>,
}
impl Allocation {
    pub fn decode(input: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(input);
        let allocation = Self::read(&mut r)?;
        r.finish()?;
        let mut canonical = Vec::new();
        allocation.append(&mut canonical)?;
        if canonical != input {
            return Err(CodecError::NonCanonical);
        }
        Ok(allocation)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(digest(&p))
    }
    pub fn original(&self) -> Result<TaskAdmissionSealRequest, CodecError> {
        if self.seal.len() > MAX_SEAL
            || !canonical_uuid(&self.write_id)
            || !(1..=i64::MAX as u64).contains(&self.revision)
            || self.base_version > i64::MAX as u64
            || (self.base_version > 0) != self.manifest.is_some()
            || !(1..=MAX_FILES).contains(&self.files)
            || !(1..=MAX_FILE).contains(&self.data_limit)
            || !(1..=MAX_TRANSACTION).contains(&self.transaction_limit)
            || [self.schema, self.source_digest, self.authorization].contains(&[0; 32])
        {
            return Err(CodecError::Bounds);
        }
        let seal =
            TaskAdmissionSealRequest::decode(&*self.seal).map_err(|_| CodecError::NonCanonical)?;
        let a = seal.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
        let owner = a.execution_owner.as_ref().ok_or(CodecError::Inconsistent)?;
        let peer = a
            .worker_execution_identity
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        if seal.encode_to_vec() != self.seal
            || seal.protocol.is_none()
            || !(1..=i64::MAX as u64).contains(&seal.deadline_epoch_ms)
            || a.control_epoch == 0
            || a.plan_epoch == 0
            || a.fencing_token == 0
            || !(1..=i64::MAX as u64).contains(&owner.fencing_token)
            || [
                &a.query_or_job_id,
                &a.task_id,
                &peer.admission_domain_id,
                &peer.incarnation_id,
                &owner.owner_id,
                &owner.owner_incarnation,
            ]
            .iter()
            .any(|s| s.is_empty())
            || !seal
                .canonical_request_checksum
                .as_ref()
                .is_some_and(|c| c.algorithm == 1 && c.digest.len() == 32 && c.digest != [0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(seal)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.original()?;
        self.source.append(p)?;
        encode(p, &self.principal)?;
        encode(p, &self.write_id)?;
        p.extend(self.revision.to_be_bytes());
        p.extend(self.schema);
        p.extend(self.authorization);
        p.extend(self.source_digest);
        p.extend(self.base_version.to_be_bytes());
        if let Some(v) = &self.manifest {
            v.append(p, 8 * 1024 * 1024)?;
        }
        p.extend(self.files.to_be_bytes());
        p.extend(self.data_limit.to_be_bytes());
        p.extend(self.transaction_limit.to_be_bytes());
        framed(p, &self.seal)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let principal = decode(r)?;
        let write_id = decode(r)?;
        let revision = r.u64()?;
        let schema = hash(r)?;
        let authorization = hash(r)?;
        let source_digest = hash(r)?;
        let base_version = r.u64()?;
        let manifest = (base_version > 0)
            .then(|| ImmutableObjectRef::read(r, 8 * 1024 * 1024))
            .transpose()?;
        Ok(Self {
            source,
            principal,
            write_id,
            revision,
            schema,
            authorization,
            source_digest,
            base_version,
            manifest,
            files: r.u32()?,
            data_limit: r.u64()?,
            transaction_limit: r.u64()?,
            seal: read_frame(r, MAX_SEAL)?,
        })
    }
    pub fn fingerprint(&self) -> Hash {
        digest(&self.seal)
    }
    pub fn window(&self, execution_id: String) -> Result<TaskWindowIdentity, CodecError> {
        let mut window_id = b"lance-ordinary/v1/".to_vec();
        window_id.extend(self.commitment()?);
        Ok(TaskWindowIdentity {
            execution_id,
            window_id,
            attempt_number: 1,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Issue {
    pub allocation: Allocation,
    pub index: u32,
    pub empty: bool,
    pub target: ImmutableObjectTarget,
}
impl Issue {
    pub fn template(&self) -> Result<Hash, CodecError> {
        let a = self
            .allocation
            .original()?
            .attempt
            .ok_or(CodecError::Inconsistent)?;
        let worker = a
            .worker_execution_identity
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let mut p = vec![];
        for s in [
            &a.task_id,
            &worker.admission_domain_id,
            &worker.incarnation_id,
        ] {
            encode(&mut p, s)?;
        }
        p.extend(self.index.to_be_bytes());
        p.push(self.empty as u8);
        self.target.append(&mut p, MAX_FILE)?;
        Ok(digest(&p))
    }
    pub fn id(&self) -> Result<[u8; 16], CodecError> {
        Ok(crate::source::file::derived_uuid(
            ID_DOMAIN,
            &[self.allocation.fingerprint(), self.template()?].concat(),
        ))
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.allocation.append(p)?;
        let a = self
            .allocation
            .original()?
            .attempt
            .ok_or(CodecError::Inconsistent)?;
        let attempt = hex(&digest(&a.encode_to_vec()));
        let source = &self.allocation.source;
        let (relative, limit) = if self.index == 0 {
            (
                format!(
                    "_pangrova/write-staging/{}/attempt-{attempt}/transaction-{}.pb",
                    self.allocation.write_id,
                    hex(&self.target.content_sha256)
                ),
                self.allocation.transaction_limit,
            )
        } else {
            if self.index > self.allocation.files || self.empty {
                return Err(CodecError::Bounds);
            }
            let suffix = if self.index == 1 {
                String::new()
            } else {
                format!("-{:03}", self.index - 1)
            };
            (
                format!("data/attempt-{attempt}{suffix}.lance"),
                self.allocation.data_limit,
            )
        };
        if self.target.provider != source.provider()
            || self.target.scope_sha256 != source.exact_storage_scope_sha256
            || self.target.object_key != source.source_object_key(&relative)?
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.index.to_be_bytes());
        p.push(self.empty as u8);
        self.target.append(p, limit)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            allocation: Allocation::read(r)?,
            index: r.u32()?,
            empty: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
            target: ImmutableObjectTarget::read(r, MAX_FILE)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Phase {
    Reserved,
    Started,
    Acknowledged(ImmutableObjectRef),
    Verified(ImmutableObjectRef),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Slot {
    pub issue: Issue,
    pub phase: Phase,
    /// Only DATA #1 maintains the last reserved DATA index. Other rows use zero.
    pub tail: u32,
    pub certificate: Hash,
    pub enrollment: u64,
}
impl Slot {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        key(g, &self.issue.allocation.fingerprint(), self.issue.index)
    }
    pub fn owns(&self, other: &Self) -> bool {
        self.issue.allocation == other.issue.allocation
            && self.certificate == other.certificate
            && self.enrollment == other.enrollment
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.issue.append(p)?;
        if (self.tail > 0) != (self.issue.index == 1)
            || self.tail > self.issue.allocation.files
            || self.certificate == [0; 32]
            || !(1..=i64::MAX as u64).contains(&self.enrollment)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.tail.to_be_bytes());
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        match &self.phase {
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
        let row = Self {
            issue: Issue::read(r)?,
            tail: r.u32()?,
            certificate: hash(r)?,
            enrollment: r.u64()?,
            phase: match r.u8()? {
                1 => Phase::Reserved,
                2 => Phase::Started,
                3 => Phase::Acknowledged(ImmutableObjectRef::read(r, MAX_FILE)?),
                4 => Phase::Verified(ImmutableObjectRef::read(r, MAX_FILE)?),
                _ => return Err(CodecError::Kind),
            },
        };
        row.append(&mut Vec::new())?;
        Ok(row)
    }
}
