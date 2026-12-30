// SPDX-License-Identifier: Apache-2.0
//! Immutable SDK custody. The visible pointer is created only by the final,
//! journal-bound compare on the originally authorized schema generation.
use super::*;
use crate::{
    object::{
        transfer::{OriginalAction, OriginalProof, OriginalTransferCuts},
        ImmutableObjectRef, ImmutableObjectTarget,
    },
    source::{
        input::FrameTransferPhase,
        quality::{QualityScope, QualityTarget, WriteQualityQuery},
    },
    storage::PersistedLogId,
};

pub mod empty;

type Result<T> = std::result::Result<T, CodecError>;
const LIMIT: u64 = i64::MAX as u64;
pub const TAG: u8 = 105;
pub const CHUNK: usize = 48 * 1024;
pub const MAX_MEMBERS: usize = 512;
pub const PAGE_MEMBERS: usize = 8;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub compact: bool,
    pub reference: PaimonReferenceRevision,
    pub parent: PaimonReferenceRevision,
    pub snapshot: u64,
    pub applied: u64,
    pub fingerprint: Hash,
    pub request_sha256: Hash,
    pub membership: Hash,
    pub request_size: u32,
    pub member_count: u32,
    pub ordinal: u32,
    pub chunk: Vec<u8>,
    pub members: Vec<Vec<u8>>,
}
impl Page {
    pub fn push(&mut self, object: &ImmutableObjectRef) -> Result<()> {
        if self.members.len() >= PAGE_MEMBERS {
            return Err(CodecError::Bounds);
        }
        let mut body = Vec::new();
        object.append(&mut body, LIMIT)?;
        self.members.push(body);
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Commit {
    pub parent: PaimonReferenceRevision,
    pub parent_snapshot: u64,
    pub request_sha256: Hash,
    pub request_size: u32,
    pub membership: Option<Hash>,
    pub slots: Vec<Hash>,
}
impl Commit {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.request_size == 0
            || self.request_size > 4 * 1024 * 1024
            || self.slots.is_empty() != self.membership.is_none()
            || self.slots.len() > MAX_MEMBERS
        {
            return Err(CodecError::Bounds);
        }
        if self.parent.sequence()?.is_none() {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.parent.0);

        if self.parent_snapshot >= i64::MAX as u64
            || self.membership.is_none() && self.request_size > 65_536 + 256
        {
            return Err(CodecError::Bounds);
        }
        require_hash(&self.request_sha256)?;
        p.extend(self.request_sha256);
        p.extend(self.request_size.to_be_bytes());
        let Some(membership) = self.membership else {
            return Ok(());
        };
        require_hash(&membership)?;
        p.extend(membership);
        p.extend((self.slots.len() as u16).to_be_bytes());
        for digest in &self.slots {
            require_hash(digest)?;
            p.extend(digest);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, empty: bool, parent_snapshot: u64) -> Result<Self> {
        let parent =
            PaimonReferenceRevision(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?);

        let request_sha256 = hash(r)?;
        let request_size = r.u32()?;
        if empty {
            return Ok(Self {
                parent,
                parent_snapshot,
                request_sha256,
                request_size,
                membership: None,
                slots: Vec::new(),
            });
        }
        let membership = Some(hash(r)?);
        let n = r.u16()? as usize;
        if n > MAX_MEMBERS {
            return Err(CodecError::Bounds);
        }
        let slots = (0..n).map(|_| hash(r)).collect::<Result<_>>()?;
        Ok(Self {
            parent,
            parent_snapshot,
            request_sha256,
            request_size,
            membership,
            slots,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Transfer(ImmutableObjectTarget, OriginalAction),
    Adopt(ImmutableObjectRef),
    Chunk(u32, Vec<u8>),
    Commit(Commit),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub query: WriteQualityQuery,
    pub rule_revision: u64,
    pub parent_snapshot: u64,
    pub quality: Option<crate::source::quality::WriteQualityProof>,
    pub mutation_fragment: Option<Hash>,
    pub action: Action,
}
impl Intent {
    pub fn digest(&self) -> Result<Hash> {
        let mut p = b"PANGROVA-META-PAIMON-PUBLICATION-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(&p).into())
    }
    pub fn commit(&self) -> Option<&Commit> {
        match &self.action {
            Action::Commit(c) => Some(c),
            _ => None,
        }
    }
    pub fn custody_only(&self) -> bool {
        matches!(&self.action, Action::Transfer(_, OriginalAction::Ack(_)))
    }
    pub fn publication_sha256(&self) -> Option<Hash> {
        self.commit().map(|c| c.request_sha256)
    }
    pub fn empty(&self) -> bool {
        self.commit().is_some_and(|c| c.membership.is_none())
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        let o = &self.query.owner;
        (
            RootActorRole::Coordinator,
            o.coordinator_certificate_sha256,
            Some(o.coordinator_enrollment_revision),
        )
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        let q = &self.query;
        q.statement_sha256()?;
        q.owner.append(p)?;
        p.extend(q.acceptance_sha256);
        framed(p, q.scope.principal.as_bytes())?;
        p.extend(q.scope.authorization_revision.to_be_bytes());
        q.scope.target.append(p)?;
        p.extend(q.scope.catalog_revision.to_be_bytes());
        p.extend(q.expected_head_revision.to_be_bytes());
        p.extend(q.commit_fingerprint);
        p.extend(self.rule_revision.to_be_bytes());
        if self.parent_snapshot >= i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.parent_snapshot.to_be_bytes());
        if let Some(proof) = &self.quality {
            if self.parent_snapshot == 0 { return Err(CodecError::Inconsistent); }
            p.push(0);
            require_hash(&proof.event_sha256)?;
            revision(proof.applied_revision)?;
            require_hash(&proof.content_sha256)?;
            require_hash(&proof.source_sha256)?;
            p.extend(proof.event_sha256);
            p.extend(proof.applied_revision.to_be_bytes());
            p.extend(proof.content_sha256);
            p.extend(proof.source_sha256);
        }
        if let Some(fragment)=self.mutation_fragment{
            require_hash(&fragment)?;
            if self.parent_snapshot==0{return Err(CodecError::Inconsistent)}
            p.push(0xff);p.extend(fragment);
        }
        match &self.action {
            Action::Transfer(target, action) => {
                if matches!(action, OriginalAction::Commit(_)) {
                    return Err(CodecError::Kind);
                }
                p.push(action.number());
                target.append(p, LIMIT)?;
                if let Some(proof) = action.proof() {
                    require_hash(&proof.start_sha256)?;
                    target.require_matches(&proof.revision, LIMIT)?;
                    p.extend(proof.start_sha256);
                    proof.revision.append(p, LIMIT)?;
                }
            }
            Action::Adopt(object) => {
                p.push(5);
                object.append(p, LIMIT)?;
            }
            Action::Chunk(ordinal, bytes) => {
                if bytes.is_empty() || bytes.len() > CHUNK || *ordinal >= 86 {
                    return Err(CodecError::Bounds);
                }
                p.push(6);
                p.extend(ordinal.to_be_bytes());
                framed(p, bytes)?;
            }
            Action::Commit(commit) => {
                if commit.parent_snapshot != self.parent_snapshot {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if commit.membership.is_some() { 7 } else { 8 });
                commit.append(p)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance_sha256 = hash(r)?;
        let principal = String::from_utf8(read_frame(r, 2048)?).map_err(|_| CodecError::Utf8)?;
        let authorization_revision = r.u64()?;
        let target = QualityTarget::read(r)?;
        let catalog_revision = r.u64()?;
        let expected_head_revision = r.u64()?;
        let commit_fingerprint = hash(r)?;
        let rule_revision = r.u64()?;
        let parent_snapshot = r.u64()?;
        let query = WriteQualityQuery {
            owner,
            acceptance_sha256,
            scope: QualityScope {
                target,
                principal,
                authorization_revision,
                catalog_revision,
            },
            expected_head_revision,
            commit_fingerprint,
        };
        let mut tag=r.u8()?;
        let quality=if tag==0 {
            let proof=crate::source::quality::WriteQualityProof{
                event_sha256:hash(r)?,applied_revision:r.u64()?,content_sha256:hash(r)?,source_sha256:hash(r)?,
            };
            tag=r.u8()?;
            Some(proof)
        } else {None};
        let mutation_fragment=if tag==0xff {let fragment=hash(r)?;tag=r.u8()?;Some(fragment)}else{None};
        let action = match tag {
            tag @ (1..=4) => {
                let t = ImmutableObjectTarget::read(r, LIMIT)?;
                let act = match tag {
                    1 => OriginalAction::Reserve,
                    2 => OriginalAction::Start,
                    _ => {
                        let proof = OriginalProof {
                            start_sha256: hash(r)?,
                            revision: ImmutableObjectRef::read(r, LIMIT)?,
                        };
                        if tag == 3 {
                            OriginalAction::Ack(proof)
                        } else {
                            OriginalAction::Verify(proof)
                        }
                    }
                };
                Action::Transfer(t, act)
            }
            5 => Action::Adopt(ImmutableObjectRef::read(r, LIMIT)?),
            6 => Action::Chunk(r.u32()?, read_frame(r, CHUNK)?),
            tag @ (7 | 8) => Action::Commit(Commit::read(r, tag == 8, parent_snapshot)?),
            _ => return Err(CodecError::Kind),
        };
        let value = Self {
            query,
            rule_revision,
            parent_snapshot,
            quality,
            mutation_fragment,
            action,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        match &self.action {
            // A zero-row outcome is durable under the original commit identity and
            // must not consume the unpublished declaration or create a table snapshot.
            Action::Commit(c) if c.membership.is_none() => {
                key(g, 4, &self.query.commit_fingerprint)
            }
            Action::Commit(commit) => version_key(
                g,
                &self.query.scope.target.table_uuid,
                commit
                    .parent_snapshot
                    .checked_add(1)
                    .ok_or(CodecError::Bounds)?,
            ),
            Action::Chunk(n, _) => chunk_key(g, &self.query.commit_fingerprint, *n),
            Action::Transfer(t, _) => slot_key(g, &slot_id(t.scope_sha256, &t.object_key)),
            Action::Adopt(v) => slot_key(g, &slot_id(v.scope_sha256, &v.object_key)),
        }
    }
}
pub fn slot_id(namespace: Hash, object: &str) -> Hash {
    let mut d = Sha256::new();
    d.update(namespace);
    d.update(object.as_bytes());
    d.finalize().into()
}
pub(super) fn key(g: u64, kind: u8, suffix: &[u8]) -> Result<Vec<u8>> {
    let mut k = generation_prefix(g)?;
    k.extend([TAG, 1]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    k.push(kind);
    k.extend(suffix);
    Ok(k)
}
pub fn slot_key(g: u64, id: &Hash) -> Result<Vec<u8>> {
    key(g, 1, id)
}
pub fn chunk_key(g: u64, fp: &Hash, n: u32) -> Result<Vec<u8>> {
    let mut k = key(g, 2, fp)?;
    k.extend(n.to_be_bytes());
    Ok(k)
}
pub fn head_key(g: u64, uuid: &[u8; 16]) -> Result<Vec<u8>> {
    key(g, 3, uuid)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Slot {
    pub reserved: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Cell {
    pub original: Intent,
    pub published: Option<PaimonReferenceRevision>,
    pub slot: Option<Slot>,
}
impl Cell {
    pub fn create(intent: &Intent, at: PersistedLogId) -> Result<Self> {
        let slot = match &intent.action {
            Action::Transfer(_, OriginalAction::Reserve) => Some(Slot {
                reserved: at,
                phase: FrameTransferPhase::Reserved,
                cuts: OriginalTransferCuts::reserved(),
            }),
            Action::Transfer(..) => return Err(CodecError::Inconsistent),
            _ => None,
        };
        Ok(Self {
            original: intent.clone(),
            published: None,
            slot,
        })
    }
    pub fn advance(&mut self, i: &Intent, digest: Hash, at: PersistedLogId) -> Result<()> {
        let Action::Transfer(target, action) = &i.action else {
            return Err(CodecError::Kind);
        };
        let slot = self.slot.as_mut().ok_or(CodecError::Kind)?;
        if i.query != self.original.query
            || i.rule_revision != self.original.rule_revision
            || self.original.action != Action::Transfer(target.clone(), OriginalAction::Reserve)
        {
            return Err(CodecError::Inconsistent);
        }
        let (phase, cuts) = slot
            .phase
            .advance_original(slot.cuts, action, digest, at, target, LIMIT)?;
        cuts.require_reservation(slot.reserved, at)?;
        slot.phase = phase;
        slot.cuts = cuts;
        Ok(())
    }
    pub fn object(&self) -> Option<&ImmutableObjectRef> {
        match (&self.original.action, &self.slot) {
            (Action::Adopt(o), None) => Some(o),
            (
                _,
                Some(Slot {
                    phase: FrameTransferPhase::Verified { revision, .. },
                    ..
                }),
            ) => Some(revision),
            _ => None,
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        self.original.key(g)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.original.append(p)?;
        match (self.original.commit(), self.published) {
            (Some(commit), Some(reference)) if commit.membership.is_some() => {
                if reference.sequence()? <= commit.parent.sequence()? {
                    return Err(CodecError::Inconsistent);
                }
                p.extend(reference.0);
            }
            (Some(commit), None) if commit.membership.is_none() => {}
            (None, None) => {}
            _ => return Err(CodecError::Inconsistent),
        }
        match (&self.original.action, &self.slot) {
            (Action::Transfer(t, OriginalAction::Reserve), Some(s)) => {
                s.reserved.append_payload(p);
                s.phase.append(p, t, LIMIT)?;
                s.cuts.append(s.phase.chronology(), p)?;
                let last = s
                    .cuts
                    .verified_cut()
                    .or(s.cuts.ack_cut())
                    .or(s.cuts.start_cut())
                    .unwrap_or(s.reserved);
                s.cuts.require_reservation(s.reserved, last)
            }
            (Action::Transfer(..), _) | (_, Some(_)) => Err(CodecError::Inconsistent),
            _ => Ok(()),
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let original = Intent::read(r)?;
        let slot = if matches!(original.action, Action::Transfer(..)) {
            let reserved = PersistedLogId::read_payload(r)?;
            let phase = FrameTransferPhase::read(r, LIMIT)?;
            let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
            Some(Slot {
                reserved,
                phase,
                cuts,
            })
        } else {
            None
        };
        let published = if original.commit().is_some_and(|c| c.membership.is_some()) {
            Some(PaimonReferenceRevision(
                r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            ))
        } else {
            None
        };
        let value = Self {
            original,
            slot,
            published,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

pub fn version_key(g: u64, uuid: &[u8; 16], snapshot: u64) -> Result<Vec<u8>> {
    if snapshot == 0 || snapshot > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    let mut k = key(g, 5, uuid)?;
    k.extend(snapshot.to_be_bytes());
    Ok(k)
}

/// Only the pointer can move. The original journal and committed versions remain immutable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pointer {
    pub uuid: [u8; 16],
    pub snapshot: u64,
    pub reference: PaimonReferenceRevision,
    pub digest: Hash,
}
impl Pointer {
    pub fn for_publication(cell: &Cell) -> Result<Self> {
        let commit = cell.original.commit().ok_or(CodecError::Kind)?;
        Ok(Self {
            uuid: cell.original.query.scope.target.table_uuid,
            snapshot: commit
                .parent_snapshot
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
            reference: cell.published.ok_or(CodecError::Inconsistent)?,
            digest: cell.original.digest()?,
        })
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        head_key(g, &self.uuid)
    }
    pub fn version(&self, g: u64) -> Result<Vec<u8>> {
        version_key(g, &self.uuid, self.snapshot)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.uuid == [0; 16] || self.reference.sequence()?.is_none() {
            return Err(CodecError::Inconsistent);
        }
        self.version(1)?;
        require_hash(&self.digest)?;
        p.extend(self.uuid);
        p.extend(self.snapshot.to_be_bytes());
        p.extend(self.reference.0);
        p.extend(self.digest);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let p = Self {
            uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            snapshot: r.u64()?,
            reference: PaimonReferenceRevision(
                r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            ),
            digest: hash(r)?,
        };
        p.append(&mut Vec::new())?;
        Ok(p)
    }
}

/// Uniform projection for a retained version. The SQL journal and the
/// maintenance terminal remain independent proofs of who published it.
pub struct Version<'a> {
    pub pointer: Pointer,
    pub fingerprint: Hash,
    pub commit: &'a Commit,
    pub compact: Option<&'a crate::source::compaction::PageId>,
}

pub fn maintenance(
    row: &super::super::publication::SourceCell,
) -> Option<&crate::source::compaction::paimon::Record> {
    let super::super::publication::SourceCell::CompactionPage(cell) = row else {
        return None;
    };
    match cell.as_ref() {
        crate::source::compaction::Cell::Paimon(v) => Some(v),
        _ => None,
    }
}

pub fn version(row: &super::super::publication::SourceCell) -> Result<Version<'_>> {
    use crate::source::compaction::paimon::Evidence;
    if let super::super::publication::SourceCell::PaimonPublication(value) = row {
        return Ok(Version {
            pointer: Pointer::for_publication(value)?,
            fingerprint: value.original.query.commit_fingerprint,
            commit: value.original.commit().ok_or(CodecError::Kind)?,
            compact: None,
        });
    }
    let value = maintenance(row).ok_or(CodecError::Kind)?;
    let Evidence::Accepted(commit, reference) = &value.value else {
        return Err(CodecError::Kind);
    };
    Ok(Version {
        pointer: Pointer {
            uuid: value.id.table,
            snapshot: value
                .parent_snapshot
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
            reference: *reference,
            digest: value.digest()?,
        },
        fingerprint: value.fingerprint,
        commit,
        compact: Some(&value.id),
    })
}

pub fn object<'a>(
    row: &'a super::super::publication::SourceCell,
    table: &[u8; 16],
) -> Option<&'a ImmutableObjectRef> {
    if let super::super::publication::SourceCell::PaimonPublication(value) = row {
        return if &value.original.query.scope.target.table_uuid == table {
            value.object()
        } else {
            None
        };
    }
    let record = maintenance(row)?;
    if &record.id.table != table {
        return None;
    }
    match &record.value {
        crate::source::compaction::paimon::Evidence::Object(o) => Some(o),
        _ => None,
    }
}
