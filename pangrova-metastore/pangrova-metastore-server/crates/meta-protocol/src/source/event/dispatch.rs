// SPDX-License-Identifier: Apache-2.0
//! The first sealed network task owns this source interval. The opaque handle never enters Meta.
use super::{
    slot::{bytes, decode, digest, encode, Issue, TaskAdmissionSealRequest},
    *,
};
use crate::{root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE, state::generation_prefix};
use prost::Message;

pub const TAG: u8 = 88;
pub fn key(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    encode(&mut p, execution)?;
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Dispatch {
    pub tenant: String,
    pub principal: String,
    pub stream: String,
    pub target: String,
    pub table_id: String,
    pub store: String,
    pub catalog_incarnation: String,
    pub provider: String,
    pub incarnation: String,
    pub topic: String,
    pub allocation: String,
    pub checkpoint: [u8; 16],
    pub epoch: u64,
    pub term: i64,
    pub maximum: u64,
    pub revision: u64,
    pub version: u64,
    pub partition: u32,
    pub start: u64,
    pub end: u64,
    pub membership: Hash,
    pub manifest: Hash,
    pub scope: Hash,
    pub seal: Vec<u8>,
}

impl Dispatch {
    pub fn original(&self) -> Result<TaskAdmissionSealRequest, CodecError> {
        if self.seal.len() > 8192
            || self.term <= 0
            || !(1..=256 * 1024 * 1024).contains(&self.maximum)
            || self.start >= self.end
            || self.end > i64::MAX as u64
            || self.partition > i32::MAX as u32
            || self.epoch > i64::MAX as u64
            || !(1..=i64::MAX as u64).contains(&self.revision)
            || !matches!(self.version, 2 | 3)
            || self.checkpoint == [0; 16]
            || !canonical_uuid(&self.allocation)
            || [self.membership, self.manifest, self.scope].contains(&[0; 32])
        {
            return Err(CodecError::Bounds);
        }
        let seal =
            TaskAdmissionSealRequest::decode(&*self.seal).map_err(|_| CodecError::NonCanonical)?;
        let a = seal.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
        let owner = a.execution_owner.as_ref().ok_or(CodecError::Inconsistent)?;
        if seal.encode_to_vec() != self.seal
            || seal.protocol.is_none()
            || seal.deadline_epoch_ms == 0
            || a.worker_execution_identity.is_none()
            || a.control_epoch == 0
            || a.plan_epoch == 0
            || owner.fencing_token == 0
            || owner.fencing_token > i64::MAX as u64
            || a.query_or_job_id.is_empty()
            || a.task_id.is_empty()
            || !seal
                .canonical_request_checksum
                .as_ref()
                .is_some_and(|v| v.algorithm == 1 && v.digest.len() == 32 && v.digest != [0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(seal)
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let a = self.original()?.attempt.ok_or(CodecError::Inconsistent)?;
        key(g, &a.query_or_job_id)
    }
    pub fn seal_hash(&self) -> Hash {
        digest(&self.seal)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(digest(&p))
    }
    pub fn enrolled(&self, row: &crate::source::stream::checkpoint::Enrollment) -> bool {
        let id = &row.identity;
        let table = &id.table;
        id.subject.tenant == self.tenant
            && id.subject.principal == self.principal
            && id.name == self.stream
            && self.target == format!("{}.{}.{}", table.catalog, table.schema, table.table)
            && id.checkpoint == self.checkpoint
            && row.provider == self.provider
            && row.incarnation == self.incarnation
            && row.partitions.iter().any(|p| {
                p.topic == self.topic && p.partition == self.partition && p.next <= self.start
            })
    }
    pub fn owns(&self, issue: &Issue) -> Result<(), CodecError> {
        let (_, f) = issue.originals()?;
        if self.tenant != issue.tenant
            || self.principal != issue.principal
            || self.stream != issue.stream
            || self.table_id != issue.table_id
            || self.store != issue.store
            || self.checkpoint != issue.checkpoint
            || self.epoch != issue.epoch
            || self.term != issue.term
            || self.maximum != issue.max_bytes
            || self.revision != issue.catalog_revision
            || self.manifest != issue.manifest
            || self.membership != issue.membership
            || self.scope != issue.target.scope_sha256
            || self.seal != issue.seal
            || f.allocation_id != self.allocation
            || self.provider != f.source_provider
            || self.incarnation != f.source_incarnation
            || self.topic != f.topic
            || self.partition != f.partition as u32
            || self.start > f.first_offset as u64
            || self.end < f.last_offset_exclusive as u64
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.original()?;
        for v in [
            &self.tenant,
            &self.principal,
            &self.stream,
            &self.target,
            &self.table_id,
            &self.store,
            &self.catalog_incarnation,
            &self.provider,
            &self.incarnation,
            &self.topic,
            &self.allocation,
        ] {
            encode(p, v)?;
        }
        p.extend(self.checkpoint);
        for n in [
            self.epoch,
            self.term as u64,
            self.maximum,
            self.revision,
            self.version,
        ] {
            p.extend(n.to_be_bytes());
        }
        p.extend(self.partition.to_be_bytes());
        p.extend(self.start.to_be_bytes());
        p.extend(self.end.to_be_bytes());
        p.extend(self.membership);
        p.extend(self.manifest);
        p.extend(self.scope);
        framed(p, &self.seal)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: decode(r)?,
            principal: decode(r)?,
            stream: decode(r)?,
            target: decode(r)?,
            table_id: decode(r)?,
            store: decode(r)?,
            catalog_incarnation: decode(r)?,
            provider: decode(r)?,
            incarnation: decode(r)?,
            topic: decode(r)?,
            allocation: decode(r)?,
            checkpoint: bytes(r)?,
            epoch: r.u64()?,
            term: r.u64()? as i64,
            maximum: r.u64()?,
            revision: r.u64()?,
            version: r.u64()?,
            partition: u32::from_be_bytes(bytes(r)?),
            start: r.u64()?,
            end: r.u64()?,
            membership: bytes(r)?,
            manifest: bytes(r)?,
            scope: bytes(r)?,
            seal: read_frame(r, 8192)?,
        })
    }
}
