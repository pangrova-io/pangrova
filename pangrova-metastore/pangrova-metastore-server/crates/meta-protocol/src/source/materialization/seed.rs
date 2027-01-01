// SPDX-License-Identifier: Apache-2.0
//! Private refresh custody before the provider assigns a metadata version.
use super::*;
use crate::{
    index::Hash,
    managed::iceberg::ManagedIcebergTable,
    object::{
        ImmutableObjectTarget,
        transfer::{OriginalAction, OriginalProof, OriginalTransferCuts},
    },
    source::{definition::Decode, input::FrameTransferPhase, session::hash},
    storage::PersistedLogId,
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seed {
    pub request: Request,
    pub definition_sha256: Hash,
    pub source_heads: Vec<u64>,
    pub prepared: Box<ManagedIcebergTable>,
    pub target: ImmutableObjectTarget,
    pub bootstrap_create_sha256: Option<Hash>,
    pub interval:Option<Interval>,
    pub dependency:Option<DependencySeedBinding>,
    pub mode_change:Option<ModeChangeBinding>,
    pub first_snapshot: Option<FirstSnapshot>,
}

impl Seed {
    fn payload(&self) -> u8 {
        if self.first_snapshot.is_some() { FIRST_SNAPSHOT_SEED_PAYLOAD }
        else if self.mode_change.is_some() { MODE_CHANGE_SEED_PAYLOAD }
        else if self.dependency.is_some() { dependency_reader::DEPENDENCY_SEED_PAYLOAD }
        else if self.interval.is_some() { INTERVAL_SEED_PAYLOAD }
        else if self.bootstrap_create_sha256.is_some() { BOOTSTRAP_SEED_PAYLOAD }
        else { SEED }
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        refresh::append_prepared(
            p,
            &self.request,
            &self.definition_sha256,
            &self.source_heads,
            &self.prepared,
            self.target.provider,
            &self.target.object_key,
        )?;
        require_hash(&self.target.scope_sha256)?;
        require_hash(&self.target.content_sha256)?;
        self.target.append(p, MAX_BODY)?;
        append_bootstrap(p, &self.request, self.bootstrap_create_sha256)?;
        interval::append_interval(p,&self.request,self.bootstrap_create_sha256,self.interval.as_ref())?;
        dependency_reader::append_seed(p,&self.request,self.bootstrap_create_sha256,self.interval.as_ref(),self.dependency.as_ref())?;
        mode_change::append_binding(p,&self.request,self.bootstrap_create_sha256,self.interval.as_ref(),self.dependency.as_ref(),self.mode_change.as_ref())?;
        if let Some(first) = &self.first_snapshot {
            first.append(p, &self.request, &self.source_heads, self.bootstrap_create_sha256.is_none()
                && self.interval.is_none() && self.dependency.is_none() && self.mode_change.is_none())?;
        }
        Ok(())
    }

    fn read(r: &mut Cursor<'_>, suffix: bool) -> Result<Self, CodecError> {
        let request = Request::read(r)?;
        let definition_sha256 = hash(r)?;
        let source_heads: Vec<u64> = (0..request.identity.sources.len())
            .map(|_| r.u64())
            .collect::<Result<_, _>>()?;
        let prepared = Box::new(ManagedIcebergTable::read(r)?);
        let target = ImmutableObjectTarget::read(r, MAX_BODY)?;
        let bootstrap_create_sha256 = if suffix {
            read_bootstrap(r, &request)?
        } else {
            None
        };
        let interval=if suffix {interval::read_interval(r,&request,bootstrap_create_sha256)?}else{None};
        let dependency=if suffix{dependency_reader::read_seed(r,&request,bootstrap_create_sha256,interval.as_ref())?}else{None};
        let mode_change=if suffix{mode_change::read_binding(r,&request,bootstrap_create_sha256,interval.as_ref(),dependency.as_ref())?}else{None};
        let first_snapshot = if suffix { FirstSnapshot::read(r, &request, &source_heads, bootstrap_create_sha256.is_none()
            && interval.is_none() && dependency.is_none() && mode_change.is_none())? } else { None };
        Ok(Self {
            request,
            definition_sha256,
            source_heads,
            prepared,
            target,
            bootstrap_create_sha256,interval,dependency,mode_change,first_snapshot,
        })
    }

    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut Vec::new())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-MATERIALIZATION-SEED-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }

    pub fn subject_statement_sha256(&self) -> Result<Hash, CodecError> {
        if let Some(mode)=&self.mode_change{return Ok(mode.original_statement_sha256)}
        if let Some(dependency)=&self.dependency{return Ok(dependency.original_subject_sha256);}
        if let Some(interval)=&self.interval{return Ok(interval.preparation_sha256);}
        self.bootstrap_create_sha256.map_or_else(||self.statement_sha256(),Ok)
    }

    pub fn operation_id(&self, tag: u8) -> Result<Vec<u8>, CodecError> {
        if !(1..=4).contains(&tag) {
            return Err(CodecError::Kind);
        }
        Ok(Sha256::new()
            .chain_update(b"PANGROVA-META-MATERIALIZATION-SEED-OP-V17\0")
            .chain_update(self.statement_sha256()?)
            .chain_update([tag])
            .finalize()
            .to_vec())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedIntent {
    pub seed: Seed,
    pub action: OriginalAction,
}

impl SeedIntent {
    pub fn number(&self) -> u8 {
        self.action.number()
    }
    pub fn custody_only(&self) -> bool {
        matches!(&self.action, OriginalAction::Ack(_))
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        self.seed.statement_sha256()
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        self.seed.operation_id(self.number())
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut Vec::new())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.seed.append(p)?;
        if matches!(self.action, OriginalAction::Commit(_)) {
            return Err(CodecError::Kind);
        }
        p.push(self.number());
        if let Some(proof) = self.action.proof() {
            require_hash(&proof.start_sha256)?;
            self.seed
                .target
                .require_matches(&proof.revision, MAX_BODY)?;
            p.extend(proof.start_sha256);
            proof.revision.append(p, MAX_BODY)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let seed = Seed::read(r, true)?;
        let action = match r.u8()? {
            1 => OriginalAction::Reserve,
            2 => OriginalAction::Start,
            tag @ (3 | 4) => {
                let proof = OriginalProof {
                    start_sha256: hash(r)?,
                    revision: ImmutableObjectRef::read(r, MAX_BODY)?,
                };
                if tag == 3 {
                    OriginalAction::Ack(proof)
                } else {
                    OriginalAction::Verify(proof)
                }
            }
            _ => return Err(CodecError::Kind),
        };
        Ok(Self { seed, action })
    }

    pub fn matches_outcome(&self, outcome: &Outcome) -> bool {
        let req = &self.seed.request;
        outcome.action == self.number()
            && outcome.checkpoint == req.identity.incarnation
            && outcome.epoch == req.epoch
            && match &self.action {
                OriginalAction::Reserve => outcome.start.is_none(),
                OriginalAction::Start => outcome.start.is_some_and(|h| h != [0; 32]),
                OriginalAction::Ack(p) | OriginalAction::Verify(p) => {
                    outcome.start == Some(p.start_sha256)
                }
                OriginalAction::Commit(_) => false,
            }
    }
}

pub fn seed_key(g: u64, execution_id: &str) -> Result<Vec<u8>, CodecError> {
    if crate::state::execution_owner_scope(execution_id)?
        != crate::root::directory::EXECUTION_OWNER_SCOPE
    {
        return Err(CodecError::Inconsistent);
    }
    let mut key = prefix(g, SEED)?;
    framed(&mut key, execution_id.as_bytes())?;
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SeedSlot {
    pub seed: Seed,
    pub reserved: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
}

impl SeedSlot {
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
            &self.seed.target,
            MAX_BODY,
        )?;
        cuts.require_reservation(self.reserved, cut)?;
        self.phase = phase;
        self.cuts = cuts;
        Ok(())
    }

    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut Vec::new(), i64::MAX as u64)
    }

    pub(super) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.seed.append(p)?;
        self.reserved.append_payload(p);
        self.phase.append(p, &self.seed.target, MAX_BODY)?;
        self.cuts.append(self.phase.chronology(), p)?;
        let latest = self
            .cuts
            .verified_cut()
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved);
        if latest.index > revision {
            return Err(CodecError::Inconsistent);
        }
        self.cuts.require_reservation(self.reserved, latest)
    }
    pub(super) fn payload(&self) -> u8 {
        self.seed.payload()
    }

    pub(super) fn read(r: &mut Cursor<'_>, payload: u8) -> Result<Self, CodecError> {
        let seed = Seed::read(r, payload != SEED)?;
        if seed.payload() != payload {
            return Err(CodecError::Inconsistent);
        }
        let reserved = PersistedLogId::read_payload(r)?;
        let phase = FrameTransferPhase::read(r, MAX_BODY)?;
        let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
        Ok(Self {
            seed,
            reserved,
            phase,
            cuts,
        })
    }
}
