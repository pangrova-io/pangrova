// SPDX-License-Identifier: Apache-2.0
//! An authenticated statement names one stream incarnation and one predecessor epoch.
//! The statement binds the reserved target. Only an ACK can introduce an actual object version.
pub mod checkpoint;
mod row;
use crate::{
    command::{framed, read_frame, text, InstantValue},
    index::Hash,
    object::{
        transfer::{OriginalAction, OriginalProof, OriginalTransferCuts},
        ImmutableObjectRef, ImmutableObjectTarget,
    },
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::{
        acl::TableIdentity,
        input::{FrameProviderPolicy, FrameTransferPhase},
        publication::{hex, DdlExecutionOwner},
        session::{hash, require_hash, SqlOwner},
    },
    state::generation_prefix,
    storage::{CodecError, Cursor, PersistedLogId},
};
pub use row::*;
use sha2::{Digest, Sha256};
pub struct SelectedDefinition {
    pub head: Head,
    pub enrollment: Option<Box<checkpoint::Enrollment>>,
}
pub const TAG: u8 = 76;
pub const PURPOSE: u8 = 128;
const MAX_BYTES: u64 = 1024 * 1024;
const MAX_NAME: usize = 255;
pub const MAX_ROWS: usize = 64;
type Id = [u8; 16];

fn name(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.trim().is_empty() || s == "*" || s.len() > MAX_NAME || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn read_name(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, MAX_NAME)?).map_err(|_| CodecError::Utf8)
}
fn positive(n: u64) -> Result<(), CodecError> {
    if n == 0 || n > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
fn id(r: &mut Cursor<'_>) -> Result<Id, CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub subject: SqlOwner,
    pub table: TableIdentity,
    pub name: String,
    pub checkpoint: Id,
}
impl Identity {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.table.tenant != self.subject.tenant || self.checkpoint == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        self.subject.append(p)?;
        self.table.append(p)?;
        name(p, &self.name)?;
        p.extend(self.checkpoint);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            subject: SqlOwner::read(r)?,
            table: TableIdentity::read(r)?,
            name: read_name(r)?,
            checkpoint: id(r)?,
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub revision: u64,
    pub identity: Identity,
    pub epoch: u64,
}
impl Request {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance)?;
        p.extend(self.acceptance);
        positive(self.revision)?;
        p.extend(self.revision.to_be_bytes());
        self.identity.append(p)?;
        // A fresh SQL operation cannot reuse a retired stream's checkpoint.
        if self.epoch == 0
            && self.identity.checkpoint != Sha256::digest(self.owner.execution_id.as_bytes())[..16]
        {
            return Err(CodecError::Inconsistent);
        }
        if self.epoch > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.epoch.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: hash(r)?,
            revision: r.u64()?,
            identity: Identity::read(r)?,
            epoch: r.u64()?,
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Draft {
    pub target: ImmutableObjectTarget,
    pub provider: Hash,
    pub enrollment: u64,
}
impl Draft {
    fn append(&self, p: &mut Vec<u8>, request: &Request) -> Result<(), CodecError> {
        require_hash(&self.target.scope_sha256)?;
        require_hash(&self.target.content_sha256)?;
        self.target.append(p, MAX_BYTES)?;
        require_hash(&self.provider)?;
        if self.provider == request.owner.coordinator_certificate_sha256 {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.provider);
        positive(self.enrollment)?;
        p.extend(self.enrollment.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            target: ImmutableObjectTarget::read(r, MAX_BYTES)?,
            provider: hash(r)?,
            enrollment: r.u64()?,
        })
    }
    pub fn allowed(&self, request: &Request, policy: &FrameProviderPolicy) -> bool {
        let path = format!(
            "{}/streams/definitions/{}/{}/{}.json",
            policy.key_prefix,
            hex(&Sha256::digest(request.identity.subject.tenant.as_bytes()).into()),
            hex(&Sha256::digest(request.owner.execution_id.as_bytes()).into()),
            hex(&self.target.content_sha256)
        );
        policy.purpose_mask & PURPOSE != 0
            && policy.provider == self.target.provider
            && policy.scope_sha256 == self.target.scope_sha256
            && self.target.object_key == path
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Define(Box<Draft>, OriginalAction),
    Suspend,
    Resume,
    Drop,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Intent {
    pub request: Request,
    pub action: Action,
}
impl Intent {
    pub fn number(&self) -> u8 {
        match &self.action {
            Action::Define(_, a) => a.number(),
            Action::Suspend => 6,
            Action::Resume => 7,
            Action::Drop => 8,
        }
    }
    pub fn custody_only(&self) -> bool {
        matches!(&self.action, Action::Define(_, OriginalAction::Ack(_)))
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        if let Action::Define(
            draft,
            OriginalAction::Start | OriginalAction::Ack(_) | OriginalAction::Verify(_),
        ) = &self.action
        {
            return (
                RootActorRole::SemanticDefinitionProvider,
                draft.provider,
                Some(draft.enrollment),
            );
        }
        let owner = &self.request.owner;
        (
            RootActorRole::Coordinator,
            owner.coordinator_certificate_sha256,
            Some(owner.coordinator_enrollment_revision),
        )
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-STREAM-OP-V17\0".to_vec();
        framed(&mut p, self.request.owner.execution_id.as_bytes())?;
        p.push(self.number());
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-STREAM-DDL-V17\0".to_vec();
        if let Action::Define(draft, _) = &self.action {
            p.push(1);
            self.request.append(&mut p)?;
            draft.append(&mut p, &self.request)?;
        } else {
            self.append(&mut p)?;
        }
        Ok(Sha256::digest(p).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.number());
        self.request.append(p)?;
        if let Action::Define(draft, action) = &self.action {
            draft.append(p, &self.request)?;
            if let Some(proof) = action.proof() {
                require_hash(&proof.start_sha256)?;
                p.extend(proof.start_sha256);
                draft.target.require_matches(&proof.revision, MAX_BYTES)?;
                proof.revision.append(p, MAX_BYTES)?;
            }
        } else {
            positive(self.request.epoch)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let n = r.u8()?;
        let request = Request::read(r)?;
        let action = match n {
            1..=5 => {
                let draft = Box::new(Draft::read(r)?);
                let proof = |r: &mut Cursor<'_>| -> Result<OriginalProof, CodecError> {
                    Ok(OriginalProof {
                        start_sha256: hash(r)?,
                        revision: ImmutableObjectRef::read(r, MAX_BYTES)?,
                    })
                };
                Action::Define(
                    draft,
                    match n {
                        1 => OriginalAction::Reserve,
                        2 => OriginalAction::Start,
                        3 => OriginalAction::Ack(proof(r)?),
                        4 => OriginalAction::Verify(proof(r)?),
                        5 => OriginalAction::Commit(proof(r)?),
                        _ => return Err(CodecError::Kind),
                    },
                )
            }
            6 => Action::Suspend,
            7 => Action::Resume,
            8 => Action::Drop,
            _ => return Err(CodecError::Kind),
        };
        Ok(Self { request, action })
    }
    pub fn matches_outcome(&self, o: &Outcome) -> bool {
        if o.action != self.number()
            || o.epoch != self.request.epoch
            || o.checkpoint != self.request.identity.checkpoint
        {
            return false;
        }
        match &self.action {
            Action::Define(_, a) => a.proof().is_none_or(|p| Some(p.start_sha256) == o.start),
            _ => o.start.is_none(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub action: u8,
    pub checkpoint: Id,
    pub epoch: u64,
    pub start: Option<Hash>,
}
impl Outcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=8).contains(&self.action)
            || self.checkpoint == [0; 16]
            || self.epoch > i64::MAX as u64
            || (2..=5).contains(&self.action) != self.start.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(self.action);
        p.extend(self.checkpoint);
        p.extend(self.epoch.to_be_bytes());
        if let Some(h) = self.start {
            require_hash(&h)?;
            p.extend(h);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        Ok(Self {
            action,
            checkpoint: id(r)?,
            epoch: r.u64()?,
            start: (2..=5).contains(&action).then(|| hash(r)).transpose()?,
        })
    }
}
#[derive(Clone, Debug)]
pub struct StreamQuery {
    pub subject: SqlOwner,
    pub revision: u64,
    pub name: Option<String>,
}
impl StreamQuery {
    pub fn valid(&self) -> bool {
        self.subject.append(&mut Vec::new()).is_ok()
            && positive(self.revision).is_ok()
            && self
                .name
                .as_ref()
                .is_none_or(|n| name(&mut Vec::new(), n).is_ok())
    }
}
