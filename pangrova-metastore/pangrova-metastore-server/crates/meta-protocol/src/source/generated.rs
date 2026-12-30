// SPDX-License-Identifier: Apache-2.0
//! One manifest publication per committed generated-column append. The work
//! index remains immutable. Only the transition into START grants an upload.
use crate::{
    command::{framed, read_frame, text},
    coordinator::{append_fence, read_fence, CoordinatorFence},
    index::Hash,
    managed::iceberg::GeneratedWork,
    object::{
        transfer::{OriginalAction, OriginalProof, OriginalTransferCuts},
        ImmutableObjectRef, ImmutableObjectTarget,
    },
    root::directory::{EXECUTION_OWNER_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::{
        input::{FrameProviderPolicy, FrameTransferPhase},
        publication::hex,
        session::{hash, require_hash},
    },
    state::{execution_owner_scope, generation_prefix},
    storage::{CodecError, Cursor, PersistedLogId},
};
use sha2::{Digest, Sha256};

pub const TAG: u8 = 91;
const MAX_MANIFEST: u64 = 1024 * 1024;
const MAX_QUERY: usize = 128;
pub const PURPOSE: u16 = 512;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Manifest {
    pub query: String,
    pub proposal: Hash,
    pub build: Hash,
    pub target: ImmutableObjectTarget,
}

impl Manifest {
    fn suffix(&self) -> String {
        format!(
            "/generated/{}/{}/{}.manifest",
            hex(&self.proposal),
            hex(&self.build),
            hex(&self.target.content_sha256)
        )
    }

    pub fn require_policy(&self, policy: &FrameProviderPolicy) -> Result<(), CodecError> {
        policy.append(&mut Vec::new())?;
        if policy.purpose_mask & PURPOSE == 0
            || self.target.provider != policy.provider
            || self.target.scope_sha256 != policy.scope_sha256
            || self.target.object_key != format!("{}{}", policy.key_prefix, self.suffix())
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        text(&self.query)?;
        if self.query.len() > MAX_QUERY
            || execution_owner_scope(&self.query)? != EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        for h in [
            &self.proposal,
            &self.build,
            &self.target.scope_sha256,
            &self.target.content_sha256,
        ] {
            require_hash(h)?;
        }
        if !self.target.object_key.ends_with(&self.suffix()) {
            return Err(CodecError::Inconsistent);
        }
        framed(p, self.query.as_bytes())?;
        p.extend(self.proposal);
        p.extend(self.build);
        self.target.append(p, MAX_MANIFEST)
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            query: String::from_utf8(read_frame(r, MAX_QUERY)?).map_err(|_| CodecError::Utf8)?,
            proposal: hash(r)?,
            build: hash(r)?,
            target: ImmutableObjectTarget::read(r, MAX_MANIFEST)?,
        })
    }

    pub fn matches(&self, work: &GeneratedWork) -> bool {
        self.query == work.owner.execution_id && self.proposal == work.proposal_sha256
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub certificate: Hash,
    pub enrollment: u64,
    pub holder: CoordinatorFence,
    pub term: i64,
    pub revision: u64,
    pub manifest: Manifest,
    pub action: OriginalAction,
    pub definitions: Option<Vec<u8>>,
}

impl Intent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        if self.term <= 0
            || [self.enrollment, self.revision]
                .iter()
                .any(|n| !(1..=i64::MAX as u64).contains(n))
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        append_fence(&self.holder, p)?;
        p.extend(self.term.to_be_bytes());
        p.extend(self.revision.to_be_bytes());
        self.manifest.append(p)?;
        if let Some(bytes) = &self.definitions {
            if !matches!(self.action, OriginalAction::Reserve)
                || bytes.is_empty()
                || bytes.len() > 448 * 1024
            {
                return Err(CodecError::Bounds);
            }
            p.push(6);
            p.extend((bytes.len() as u32).to_be_bytes());
            p.extend(bytes);
        } else {
            p.push(self.action.number());
        }
        if let Some(proof) = self.action.proof() {
            require_hash(&proof.start_sha256)?;
            self.manifest
                .target
                .require_matches(&proof.revision, MAX_MANIFEST)?;
            p.extend(proof.start_sha256);
            proof.revision.append(p, MAX_MANIFEST)?;
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut intent = Self {
            certificate: hash(r)?,
            enrollment: r.u64()?,
            holder: read_fence(r)?,
            term: r.u64()? as i64,
            revision: r.u64()?,
            manifest: Manifest::read(r)?,
            action: OriginalAction::Reserve,
            definitions: None,
        };
        let kind = r.u8()?;
        intent.action = match kind {
            6 => {
                let n = r.u32()? as usize;
                if n == 0 || n > 448 * 1024 {
                    return Err(CodecError::Bounds);
                }
                intent.definitions = Some(r.take(n)?.to_vec());
                OriginalAction::Reserve
            }

            1 => OriginalAction::Reserve,
            2 => OriginalAction::Start,
            n @ (3..=5) => {
                let proof = OriginalProof {
                    start_sha256: hash(r)?,
                    revision: ImmutableObjectRef::read(r, MAX_MANIFEST)?,
                };
                match n {
                    3 => OriginalAction::Ack(proof),
                    4 => OriginalAction::Verify(proof),
                    _ => OriginalAction::Commit(proof),
                }
            }
            _ => return Err(CodecError::Kind),
        };
        Ok(intent)
    }

    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-GENERATED-PUBLICATION-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).to_vec())
    }
}

pub fn key(g: u64, work: &GeneratedWork) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut p, work.tenant.as_bytes())?;
    p.extend(work.table_uuid);
    p.extend(work.head_revision.to_be_bytes());
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Publication {
    pub work: GeneratedWork,
    pub manifest: Manifest,
    pub reserved: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
    pub published: Option<PersistedLogId>,
}

impl Publication {
    pub fn advance(
        &mut self,
        action: &OriginalAction,
        digest: Hash,
        at: PersistedLogId,
    ) -> Result<(), CodecError> {
        if self.published.is_some()
            || self.latest().index >= at.index
            || !self.latest().at_or_before(at)
        {
            return Err(CodecError::Inconsistent);
        }
        if let OriginalAction::Commit(proof) = action {
            if !matches!(&self.phase, FrameTransferPhase::Verified { start_sha256, revision }
                if *start_sha256 == proof.start_sha256 && *revision == proof.revision)
            {
                return Err(CodecError::Inconsistent);
            }
            self.published = Some(at);
        } else {
            let (phase, cuts) = self.phase.advance_original(
                self.cuts,
                action,
                digest,
                at,
                &self.manifest.target,
                MAX_MANIFEST,
            )?;
            cuts.require_reservation(self.reserved, at)?;
            self.phase = phase;
            self.cuts = cuts;
        }
        Ok(())
    }

    pub fn latest(&self) -> PersistedLogId {
        self.published
            .or(self.cuts.verified_cut())
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        if !self.manifest.matches(&self.work) || self.latest().index != revision {
            return Err(CodecError::Inconsistent);
        }
        self.cuts
            .require_reservation(self.reserved, self.latest())?;
        self.work.append(p)?;
        self.manifest.append(p)?;
        self.reserved.append_payload(p);
        self.phase.append(p, &self.manifest.target, MAX_MANIFEST)?;
        self.cuts.append(self.phase.chronology(), p)?;
        p.push(u8::from(self.published.is_some()));
        if let Some(at) = self.published {
            if !self
                .cuts
                .verified_cut()
                .is_some_and(|v| v.index < at.index && v.at_or_before(at))
            {
                return Err(CodecError::Inconsistent);
            }
            at.append_payload(p);
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let work = GeneratedWork::read(r)?;
        let manifest = Manifest::read(r)?;
        let reserved = PersistedLogId::read_payload(r)?;
        let phase = FrameTransferPhase::read(r, MAX_MANIFEST)?;
        let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
        let published = match r.u8()? {
            0 => None,
            1 => Some(PersistedLogId::read_payload(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        Ok(Self {
            work,
            manifest,
            reserved,
            phase,
            cuts,
            published,
        })
    }
}

#[cfg(test)]
mod tests;

/// The maintenance reader traverses one tenant's stable UUID/head index.
/// Exact queries are used for recovery without scanning through other work.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TenantPosition {
    pub tenant: String,
    pub table: [u8; 16],
    pub head: u64,
}
impl TenantPosition {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        if self.table == [0; 16] || !(2..=i64::MAX as u64).contains(&self.head) {
            return Err(CodecError::Bounds);
        }
        let mut key = GeneratedWork::prefix(g, &self.tenant)?;
        key.extend(self.table);
        key.extend(self.head.to_be_bytes());
        Ok(key)
    }
}
#[derive(Clone, Debug)]
pub struct TenantScan {
    pub after: Option<(u64, TenantPosition)>,
}
pub struct Query {
    pub holder: CoordinatorFence,
    pub term: i64,
    pub tenant: String,
    pub after: Option<[u8; 24]>,
    pub query: Option<String>,
    pub tenants: Option<TenantScan>,
}

impl Query {
    pub fn validate(&self) -> Result<(), CodecError> {
        if let Some(scan) = &self.tenants {
            if self.term <= 0
                || !self.tenant.is_empty()
                || self.query.is_some()
                || self.after.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
            if let Some((rev, pos)) = &scan.after {
                if *rev == 0 {
                    return Err(CodecError::Bounds);
                }
                pos.key(1)?;
            }
            return Ok(());
        }
        GeneratedWork::prefix(1, &self.tenant)?;
        if self.term <= 0
            || self.tenant.trim().is_empty()
            || self.query.is_some() && self.after.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(id) = &self.query {
            if execution_owner_scope(id)? != EXECUTION_OWNER_SCOPE {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(cursor) = self.after {
            let rev = u64::from_be_bytes(cursor[16..].try_into().map_err(|_| CodecError::Bounds)?);
            if cursor[..16] == [0; 16] || !(2..=i64::MAX as u64).contains(&rev) {
                return Err(CodecError::Bounds);
            }
        }
        Ok(())
    }
}

pub struct Selection {
    pub work: GeneratedWork,
    pub principal: String,
    pub catalog: String,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub namespace: String,
    pub table: String,
    pub fingerprint: Hash,
    pub declaration: Hash,
    pub metadata: Hash,
    pub snapshot_id: u64,
    pub slot: Option<Box<Publication>>,
}

pub struct Page {
    pub valid_through: crate::command::InstantValue,
    pub revision: u64,
    pub rows: Vec<Selection>,
    pub next: Option<[u8; 24]>,
    pub tenants: Vec<String>,
    pub next_tenants: Option<TenantPosition>,
}
