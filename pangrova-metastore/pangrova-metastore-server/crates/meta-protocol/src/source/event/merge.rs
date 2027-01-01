// SPDX-License-Identifier: Apache-2.0
//! Typed selection of one retained stream commit, dataset pin and immutable event base.
use super::{
    slot::{bytes, decode, encode},
    *,
};
use crate::source::{publication::DdlExecutionOwner, training};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub revision: u64,
    pub principal: String,
    pub source: SourceIdentity,
    pub membership: Hash,
    pub manifest: Hash,
    pub checkpoint: [u8; 16],
    pub ordinal: u64,
    pub fingerprint: Hash,
    pub pin: String,
    pub dataset: training::Key,
    pub dataset_manifest: Hash,
    pub schema: Hash,
    pub stream: String,
    pub source_provider: String,
    pub source_incarnation: String,
}

/// Paging only selects evidence for reading. It is never a merge selection.
#[derive(Clone, Debug)]
pub struct RetainedRead {
    pub selection: Selection,
    pub page: Option<StagePage>,
}

#[derive(Clone, Debug)]
pub struct StagePage {
    pub after: Option<Hash>,
    pub limit: u16,
}

impl RetainedRead {
    pub fn decode(body: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(body.strip_prefix(&[0, 0]).ok_or(CodecError::Kind)?);
        let tag = r.u8()?;
        let selection = Selection::read(&mut r)?;
        let page = match tag {
            4 => None,
            7 => {
                let limit = u16::from_be_bytes(bytes(&mut r)?);
                if !(1..=1024).contains(&limit) {
                    return Err(CodecError::Bounds);
                }
                let after = match r.u8()? {
                    0 => None,
                    1 => Some(digest(&mut r)?),
                    _ => return Err(CodecError::Kind),
                };
                Some(StagePage { after, limit })
            }
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        Ok(Self { selection, page })
    }
}

impl Selection {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.dataset.tenant != self.source.table.tenant
            || self.source.provider() != ObjectProvider::S3
            || self.checkpoint == [0; 16]
            || self.revision == 0
            || self.ordinal == 0
            || [
                self.membership,
                self.manifest,
                self.acceptance,
                self.fingerprint,
                self.schema,
            ]
            .contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        p.extend(self.acceptance);
        p.extend(self.revision.to_be_bytes());
        encode(p, &self.principal)?;
        self.source.append(p)?;
        p.extend(self.membership);
        p.extend(self.manifest);
        p.extend(self.checkpoint);
        p.extend(self.ordinal.to_be_bytes());
        p.extend(self.fingerprint);
        encode(p, &self.pin)?;
        self.dataset.append(p)?;
        p.extend(self.dataset_manifest);
        p.extend(self.schema);
        encode(p, &self.stream)?;
        encode(p, &self.source_provider)?;
        encode(p, &self.source_incarnation)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let selection = Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: bytes(r)?,
            revision: r.u64()?,
            principal: decode(r)?,
            source: SourceIdentity::read(r)?,
            membership: bytes(r)?,
            manifest: bytes(r)?,
            checkpoint: r.take(16)?.try_into().map_err(|_| CodecError::Bounds)?,
            ordinal: r.u64()?,
            fingerprint: bytes(r)?,
            pin: decode(r)?,
            dataset: training::Key::read(r)?,
            dataset_manifest: bytes(r)?,
            schema: bytes(r)?,
            stream: decode(r)?,
            source_provider: decode(r)?,
            source_incarnation: decode(r)?,
        };
        selection.append(&mut Vec::new())?;
        Ok(selection)
    }
}

/// Append one exact original to a single-stage proof or a bounded history page.
pub fn append_stage(
    p: &mut Vec<u8>,
    slot: &slot::Slot,
    terminal: &crate::source::stream::history::Terminal,
) -> Result<(), CodecError> {
    let slot::Phase::Published(original, _) = &slot.phase else {
        return Err(CodecError::Inconsistent);
    };
    framed(p, &slot.issue.fragment)?;
    framed(p, original.object_key.as_bytes())?;
    framed(p, original.version_id.as_bytes())?;
    p.extend(original.size_bytes.to_be_bytes());
    p.extend(slot.issue.max_bytes.to_be_bytes());
    p.extend(terminal.shard);
    p.extend(terminal.version.to_be_bytes());
    p.extend(terminal.epoch.to_be_bytes());
    p.extend(terminal.stage);
    p.extend(terminal.rows.to_be_bytes());
    if p.len() > 1024 * 1024 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

pub fn retained_frame(declaration: &[u8]) -> Result<Vec<u8>, CodecError> {
    let mut p = vec![0, 0, 4];
    framed(&mut p, declaration)?;
    Ok(p)
}

pub fn stage_page_frame(count: usize, more: bool) -> Result<Vec<u8>, CodecError> {
    let count = u16::try_from(count).map_err(|_| CodecError::Bounds)?;
    let mut p = vec![0, 0, 7];
    p.extend(count.to_be_bytes());
    p.push(u8::from(more));
    Ok(p)
}

use crate::{
    command::InstantValue, root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    state::generation_prefix, worker::WorkerIdentity,
};
use publication::Issuer;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Product {
    key: String,
    size: i64,
    digest: Hash,
    version: Option<String>,
}

fn digest(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    let v = bytes(r)?;
    if v == [0; 32] {
        return Err(CodecError::Inconsistent);
    }
    Ok(v)
}

fn read_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let value = decode(r)?;
    encode(&mut Vec::new(), &value)?;
    Ok(value)
}

impl Product {
    fn read(
        r: &mut Cursor<'_>,
        source: &SourceIdentity,
        path: &str,
        limit: u64,
    ) -> Result<Self, CodecError> {
        let size = r.u64()?;
        if size == 0 || size > limit {
            return Err(CodecError::Bounds);
        }
        Ok(Self {
            key: source.source_object_key(path)?,
            size: size as i64,
            digest: digest(r)?,
            version: None,
        })
    }
    fn confirm(&mut self, r: &mut Cursor<'_>) -> Result<(), CodecError> {
        let version = read_text(r)?;
        crate::object::require_object_version(&version)?;
        self.version = Some(version);
        Ok(())
    }
    fn object(&self, source: &SourceIdentity) -> Result<ImmutableObjectRef, CodecError> {
        Ok(ImmutableObjectRef {
            provider: source.provider(),
            scope_sha256: source.exact_storage_scope_sha256,
            object_key: self.key.clone(),
            size_bytes: self.size,
            content_sha256: self.digest,
            version_id: self.version.clone().ok_or(CodecError::Inconsistent)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Candidate {
    data: Product,
    transaction: Product,
    manifest: Product,
}

/// The cursor advances by one confirmed effect or issuance only. Each new
/// command includes the exact validated prefix, including all provider versions.
/// The private wire slices are retained so a stale caller cannot rewrite an ACK.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    selection: Selection,
    header: Vec<u8>,
    step: u8,
    evidence: Vec<u8>,
    membership: Hash,
    epoch: u64,
    stage: Hash,
    deadline: InstantValue,
    issuer: Issuer,
    candidate: Option<Candidate>,
}

impl Command {
    pub fn selection(&self) -> &Selection {
        &self.selection
    }
    pub fn deadline(&self) -> InstantValue {
        self.deadline
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn stage(&self) -> Hash {
        self.stage
    }
    pub fn entered(&self) -> bool {
        matches!(self.step, 1 | 3 | 5 | 7 | 9 | 11)
    }
    pub fn adopted(&self) -> bool {
        self.step == 13
    }
    pub(super) fn issuer(&self) -> &Issuer {
        &self.issuer
    }
    pub fn contains(&self, other: &Self) -> bool {
        self.step >= other.step
            && self.header == other.header
            && self.evidence.starts_with(&other.evidence)
    }
    pub fn advances(&self, previous: Option<&Self>) -> bool {
        match previous {
            None => self.step == 1,
            Some(old) => self.step == old.step + 1 && self.contains(old),
        }
    }
    pub fn key_for(g: u64, source: &SourceIdentity) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([publication::TAG, 6]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(source.table_uuid()?);
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(g, &self.selection.source)
    }

    pub fn head(&self, base: &Head, rows: u64) -> Result<Head, CodecError> {
        let q = &self.selection;
        if !self.adopted()
            || base.version() != 2
            || base.source != q.source
            || base.membership != q.membership
            || base.schema != q.schema
            || base.manifest.content_sha256 != q.manifest
            || rows == 0
        {
            return Err(CodecError::Inconsistent);
        }
        let c = self.candidate.as_ref().ok_or(CodecError::Inconsistent)?;
        let head = Head {
            source: q.source.clone(),
            store_incarnation: base.store_incarnation.clone(),
            membership: self.membership,
            schema: q.schema,
            rows,
            data: Some(c.data.object(&q.source)?),
            transaction: c.transaction.object(&q.source)?,
            manifest: c.manifest.object(&q.source)?,
        };
        head.append(&mut Vec::new())?;
        Ok(head)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.extend_from_slice(&self.header);
        p.push(self.step);
        p.extend_from_slice(&self.evidence);
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let start = r.rest;
        let selection = Selection::read(r)?;
        let _plan = digest(r)?;
        let membership = digest(r)?;
        let tx = read_text(r)?;
        let millis = r.u64()?;
        let epoch = r.u64()?;
        let stage = digest(r)?;
        let worker = WorkerIdentity {
            worker_id: read_text(r)?,
            admission_domain_id: read_text(r)?,
            incarnation_id: read_text(r)?,
        };
        worker.validate()?;
        if membership == selection.membership
            || selection.dataset_manifest == [0; 32]
            || !canonical_uuid(&tx)
            || tx == "00000000-0000-0000-0000-000000000000"
            || !(1..=i64::MAX as u64).contains(&millis)
            || !(1..=i64::MAX as u64).contains(&epoch)
        {
            return Err(CodecError::Inconsistent);
        }
        let deadline = InstantValue {
            epoch_second: (millis / 1000) as i64,
            nano: (millis % 1000) as u32 * 1_000_000,
        };
        deadline.validate()?;
        let header = start[..start.len() - r.rest.len()].to_vec();
        let step = r.u8()?;
        if !(1..=13).contains(&step) {
            return Err(CodecError::Kind);
        }
        let proof = r.rest;
        let mut issuer = Issuer {
            worker,
            request: digest(r)?,
        };
        let candidate = if step >= 2 {
            let _result = digest(r)?;
            let _prepared = digest(r)?;
            let path = read_text(r)?;
            if !path
                .strip_prefix("data/")
                .and_then(|s| s.strip_suffix(".lance"))
                .is_some_and(|leaf| !leaf.is_empty() && !leaf.contains('/'))
            {
                return Err(CodecError::Inconsistent);
            }
            let source = &selection.source;
            let mut data = Product::read(r, source, &path, MAX_DATA_BYTES)?;
            let mut transaction = Product::read(
                r,
                source,
                &format!("_transactions/2-{tx}.txn"),
                MAX_METADATA_BYTES,
            )?;
            let mut manifest = Product::read(
                r,
                source,
                &format!("_pangrova/prepared/{}.manifest", hex(&membership)),
                MAX_METADATA_BYTES - transaction.size as u64,
            )?;
            if manifest.digest == selection.manifest {
                return Err(CodecError::Inconsistent);
            }
            if step >= 3 {
                issuer.request = digest(r)?;
            }
            if step >= 4 {
                let _put = digest(r)?;
                data.confirm(r)?;
            }
            if step >= 6 {
                transaction.confirm(r)?;
            }
            if step >= 8 {
                manifest.confirm(r)?;
            }
            if step >= 9 {
                let observer = Issuer::read(r)?;
                observer.append(&mut Vec::new())?;
                if observer.worker.worker_id == issuer.worker.worker_id
                    || observer.worker.incarnation_id == issuer.worker.incarnation_id
                {
                    return Err(CodecError::Inconsistent);
                }
                if step <= 10 {
                    issuer = observer
                }
            }
            if step >= 10 {
                let _observation = digest(r)?;
            }
            if step >= 11 {
                issuer.request = digest(r)?;
            }
            if step >= 12 {
                let _retirement = digest(r)?;
            }
            Some(Candidate {
                data,
                transaction,
                manifest,
            })
        } else {
            None
        };
        let evidence = proof[..proof.len() - r.rest.len()].to_vec();
        Ok(Self {
            selection,
            header,
            step,
            evidence,
            membership,
            epoch,
            stage,
            deadline,
            issuer,
            candidate,
        })
    }
}

/// The authority derives the fragment template from the committed checkpoint.
/// Store it alongside the approved command for point validation during restore.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub command: Box<Command>,
    pub template: Hash,
}
impl Record {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.template == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.template);
        self.command.append(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            template: digest(r)?,
            command: Box::new(Command::read(r)?),
        })
    }
}

#[cfg(test)]
mod tests;
