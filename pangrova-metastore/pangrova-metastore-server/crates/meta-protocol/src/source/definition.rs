// SPDX-License-Identifier: Apache-2.0
//! One canonical protocol for immutable definition custody. SQL and domain
//! configuration remain in the protected provider, outside the replicated log.
use crate::{
    command::framed,
    index::Hash,
    object::{
        transfer::{OriginalAction, OriginalProof, OriginalTransferCuts},
        ImmutableObjectRef, ImmutableObjectTarget,
    },
    root::directory::RootActorRole,
    source::{
        input::{FrameProviderPolicy, FrameTransferPhase},
        publication::{hex, DdlExecutionOwner},
        session::{hash, id, require_hash, SqlOwner},
    },
    storage::{CodecError, Cursor, PersistedLogId},
};
use sha2::{Digest, Sha256};
type Id = [u8; 16];
const MAX_BYTES: u64 = 1024 * 1024;
pub(crate) fn require_target_lag(millis: u64) -> Result<(), CodecError> {
    if (1..=31_536_000_000).contains(&millis) {
        Ok(())
    } else {
        Err(CodecError::Bounds)
    }
}

fn positive(v: u64) -> Result<(), CodecError> {
    if (1..=i64::MAX as u64).contains(&v) {
        Ok(())
    } else {
        Err(CodecError::Bounds)
    }
}
pub trait Parameters: Sized {
    const TARGET_LAG: bool = false;
    const DROP_CASCADE: bool = false;
    const PURPOSE: u16;
    const PATH: &'static str;
    const OP: &'static [u8];
    const DDL: &'static [u8];
    fn owner(&self) -> &DdlExecutionOwner;
    fn actor(&self) -> &SqlOwner;
    fn incarnation(&self) -> Id;
    fn epoch(&self) -> u64;
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError>;
}
pub(crate) trait Decode: Sized {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError>;
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Draft {
    pub target: ImmutableObjectTarget,
    pub provider: Hash,
    pub enrollment: u64,
}
impl Draft {
    pub(crate) fn append(
        &self,
        p: &mut Vec<u8>,
        request: &impl Parameters,
    ) -> Result<(), CodecError> {
        require_hash(&self.target.scope_sha256)?;
        require_hash(&self.target.content_sha256)?;
        self.target.append(p, MAX_BYTES)?;
        require_hash(&self.provider)?;
        if self.provider == request.owner().coordinator_certificate_sha256 {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.provider);
        positive(self.enrollment)?;
        p.extend(self.enrollment.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            target: ImmutableObjectTarget::read(r, MAX_BYTES)?,
            provider: hash(r)?,
            enrollment: r.u64()?,
        })
    }
    pub fn allowed<R: Parameters>(&self, request: &R, policy: &FrameProviderPolicy) -> bool {
        let path = format!(
            "{}/{}/definitions/{}/{}/{}.json",
            policy.key_prefix,
            R::PATH,
            hex(&Sha256::digest(request.actor().tenant.as_bytes()).into()),
            hex(&Sha256::digest(request.owner().execution_id.as_bytes()).into()),
            hex(&self.target.content_sha256)
        );
        policy.purpose_mask & R::PURPOSE != 0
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
    SetTargetLag(u64),
    DropCascade,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Intent<R> {
    pub request: R,
    pub action: Action,
}
impl<R: Parameters> Intent<R> {
    pub fn number(&self) -> u8 {
        match &self.action {
            Action::Define(_, a) => a.number(),
            Action::Suspend => 6,
            Action::Resume => 7,
            Action::Drop => 8,
            Action::SetTargetLag(_) => 9,
            Action::DropCascade => 10,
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
        let owner = self.request.owner();
        (
            RootActorRole::Coordinator,
            owner.coordinator_certificate_sha256,
            Some(owner.coordinator_enrollment_revision),
        )
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = R::OP.to_vec();
        framed(&mut p, self.request.owner().execution_id.as_bytes())?;
        p.push(self.number());
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut p = R::DDL.to_vec();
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
            positive(self.request.epoch())?;
            if matches!(self.action,Action::DropCascade) && !R::DROP_CASCADE{return Err(CodecError::Kind)}
            if let Action::SetTargetLag(millis) = self.action {
                if !R::TARGET_LAG {
                    return Err(CodecError::Kind);
                }
                require_target_lag(millis)?;
                p.extend(millis.to_be_bytes());
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError>
    where
        R: Decode,
    {
        let n = r.u8()?;
        let request = R::read(r)?;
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
            9 if R::TARGET_LAG => {
                let millis = r.u64()?;
                require_target_lag(millis)?;
                Action::SetTargetLag(millis)
            }
            10 if R::DROP_CASCADE => Action::DropCascade,
            _ => return Err(CodecError::Kind),
        };
        Ok(Self { request, action })
    }
    pub fn matches_outcome(&self, o: &Outcome) -> bool {
        if o.action != self.number()
            || o.epoch != self.request.epoch()
            || o.checkpoint != self.request.incarnation()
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
        if !(1..=10).contains(&self.action)
            || (matches!(self.action,9|10) && self.epoch == 0)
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
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pending<R> {
    pub request: R,
    pub draft: Draft,
    pub reserved: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
}
impl<R: Parameters> Pending<R> {
    pub fn advance(
        &mut self,
        act: &OriginalAction,
        digest: Hash,
        cut: PersistedLogId,
    ) -> Result<(), CodecError> {
        let (phase, cuts) = self.phase.advance_original(
            self.cuts,
            act,
            digest,
            cut,
            &self.draft.target,
            MAX_BYTES,
        )?;
        cuts.require_reservation(self.reserved, cut)?;
        self.phase = phase;
        self.cuts = cuts;
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.request.append(p)?;
        self.draft.append(p, &self.request)?;
        self.reserved.append_payload(p);
        self.phase.append(p, &self.draft.target, MAX_BYTES)?;
        self.cuts.append(self.phase.chronology(), p)?;
        self.cuts.require_reservation(
            self.reserved,
            self.cuts
                .verified_cut()
                .or(self.cuts.ack_cut())
                .or(self.cuts.start_cut())
                .unwrap_or(self.reserved),
        )
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError>
    where
        R: Decode,
    {
        let request = R::read(r)?;
        let draft = Draft::read(r)?;
        let reserved = PersistedLogId::read_payload(r)?;
        let phase = FrameTransferPhase::read(r, MAX_BYTES)?;
        let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
        Ok(Self {
            request,
            draft,
            reserved,
            phase,
            cuts,
        })
    }
}
