//! Frozen query identity shared by the issuer, journal, and original SQL evidence.
//! Only the session variant selects a revision or authorizes a session assignment.
use super::{
    acl::FEATURE_SOURCE_PUBLICATION,
    session::{
        MAX_RECORD, MAX_REVISION, SessionActor, SqlOwner, SqlProperties, SqlProperty,
        SqlSessionHead, SqlSessionRevision, hash, id, key, require_hash,
    },
    subject::OriginalSqlAdmissionEvidence,
};
use crate::{
    command::{InstantValue, framed, opaque, read_frame},
    index::Hash,
    storage::{self, CodecError, Cursor, Kind},
};
use meta_common::{digest::sha256 as digest, hex::encode_lower};

mod cdc;
mod materialization;
mod scheduled;
pub use cdc::ScheduledCdc;
pub use materialization::ScheduledMaterialization;
pub use scheduled::{ScheduledRun, scheduled_query_id, scheduled_run_key};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryOrigin {
    Session {
        id: [u8; 16],
        revision: u64,
    },
    Ordinary,
    ScheduledRun(ScheduledRun),
    ScheduledCdc(ScheduledCdc),
    ScheduledMaterialization(ScheduledMaterialization),
    ScheduledQuality {
        epoch: i64,
        holder_generation: u64,
        holder_token: i64,
    },
}
impl QueryOrigin {
    pub fn maintenance_term(self) -> Option<(i64, u64, i64)> {
        match self {
            Self::ScheduledQuality {
                epoch,
                holder_generation,
                holder_token,
            } => Some((epoch, holder_generation, holder_token)),
            Self::ScheduledMaterialization(run) => {
                Some((run.epoch, run.holder_generation, run.holder_token))
            }
            Self::ScheduledRun(run) => Some((run.epoch, run.holder_generation, run.holder_token)),
            Self::ScheduledCdc(run) => Some((run.term, run.holder_generation, run.holder_token)),
            _ => None,
        }
    }
    fn require_query(self, owner: &SqlOwner, query: &[u8]) -> Result<(), CodecError> {
        if matches!(self, Self::ScheduledRun(run) if run.query_id(&owner.tenant).as_bytes()!=query)
            || matches!(self, Self::ScheduledCdc(run) if run.query_id(&owner.tenant).as_bytes()!=query)
            || matches!(self, Self::ScheduledMaterialization(run) if run.query_id().as_bytes()!=query)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    fn append(self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Session { id, revision } => {
                if id == [0; 16] || revision > MAX_REVISION {
                    return Err(CodecError::Bounds);
                }
                out.push(1);
                out.extend(id);
                out.extend(revision.to_be_bytes());
            }
            Self::Ordinary => out.push(2),
            Self::ScheduledMaterialization(run) => {
                out.push(6);
                run.append(out)?;
            }
            Self::ScheduledCdc(run) => {
                out.push(5);
                run.append(out)?;
            }
            Self::ScheduledRun(run) => {
                out.push(4);
                run.append(out)?;
            }
            Self::ScheduledQuality {
                epoch,
                holder_generation,
                holder_token,
            } => {
                if epoch <= 0
                    || holder_generation == 0
                    || holder_generation > i64::MAX as u64
                    || holder_token <= 0
                {
                    return Err(CodecError::Bounds);
                }
                out.push(3);
                out.extend(epoch.to_be_bytes());
                out.extend(holder_generation.to_be_bytes());
                out.extend(holder_token.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read(input: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match input.u8()? {
            1 => Ok(Self::Session {
                id: id(input)?,
                revision: input.u64()?,
            }),
            2 => Ok(Self::Ordinary),
            6 => Ok(Self::ScheduledMaterialization(
                ScheduledMaterialization::read(input)?,
            )),
            5 => Ok(Self::ScheduledCdc(ScheduledCdc::read(input)?)),
            4 => Ok(Self::ScheduledRun(ScheduledRun::read(input)?)),
            3 => Ok(Self::ScheduledQuality {
                epoch: input.u64()? as i64,
                holder_generation: input.u64()?,
                holder_token: input.u64()? as i64,
            }),
            _ => Err(CodecError::NonCanonical),
        }
    }
    pub fn scoped_fingerprint(self, owner: &SqlOwner, raw: Hash) -> Hash {
        let request = encode_lower(&raw);
        let scoped = match self {
            Self::Session { id, revision } => format!(
                "pangrova-sql-session-v1\0{}\0{}\0{}\0{}",
                owner.tenant,
                uuid_text(id),
                revision,
                request
            ),
            Self::ScheduledQuality {
                epoch,
                holder_generation,
                holder_token,
            } => format!(
                "pangrova-scheduled-quality-v1\0{}\0{}\0{}\0{}\0{}\0{}",
                owner.tenant, owner.principal, epoch, holder_generation, holder_token, request
            ),
            Self::ScheduledCdc(run) => run.scoped(owner, &request),
            Self::ScheduledMaterialization(run) => run.scoped(owner, &request),
            Self::ScheduledRun(r) => format!(
                "pangrova-scheduled-run-v1\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}",
                owner.tenant,
                owner.principal,
                r.epoch,
                r.holder_generation,
                r.holder_token,
                r.rule_id,
                r.rule_revision,
                r.authorization_revision,
                r.scheduled_epoch_second,
                request
            ),
            Self::Ordinary => format!("pangrova-ordinary-query-v1\0{}\0{}", owner.tenant, request),
        };
        digest(scoped.as_bytes())
    }
}

fn uuid_text(id: [u8; 16]) -> String {
    let h = encode_lower(&id);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}
/// A freeze has one operation across SDK submission, lookup and journal apply.
pub fn freeze_operation_id(query: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(query)?;
    let mut p = b"PANGROVA-META-SQL-QUERY-FREEZE-V17\0".to_vec();
    framed(&mut p, query)?;
    Ok(digest(&p).to_vec())
}

pub fn admission_key(g: u64, query: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(query)?;
    key(g, 37, &[query])
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalQueryAdmission {
    pub owner: SqlOwner,
    pub query_operation_id: Vec<u8>,
    pub origin: QueryOrigin,
    pub admitted_at: InstantValue,
    pub expires_at: InstantValue,
    pub raw_request_fingerprint: Hash,
    pub scoped_request_fingerprint: Hash,
    pub effective_properties_sha256: Hash,
}
impl OriginalQueryAdmission {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        self.origin
            .require_query(&self.owner, &self.query_operation_id)?;
        if matches!(self.origin,QueryOrigin::ScheduledRun(run) if run.occurrence()>self.admitted_at)
            || matches!(self.origin, QueryOrigin::ScheduledMaterialization(run) if run.occurrence>self.admitted_at)
        {
            return Err(CodecError::Inconsistent);
        }
        opaque(&self.query_operation_id)?;
        self.admitted_at.validate()?;
        self.expires_at.validate()?;
        for h in [
            &self.raw_request_fingerprint,
            &self.scoped_request_fingerprint,
            &self.effective_properties_sha256,
        ] {
            require_hash(h)?;
        }
        if self.admitted_at >= self.expires_at
            || self.scoped_request_fingerprint
                != self
                    .origin
                    .scoped_fingerprint(&self.owner, self.raw_request_fingerprint)
            || (!matches!(self.origin, QueryOrigin::Session { .. })
                && self.effective_properties_sha256 != SqlProperties(Vec::new()).commitment()?)
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.query_operation_id)?;
        self.origin.append(p)?;
        self.admitted_at.append(p);
        self.expires_at.append(p);
        p.extend(self.raw_request_fingerprint);
        p.extend(self.scoped_request_fingerprint);
        p.extend(self.effective_properties_sha256);
        Ok(())
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"original-query-sql-admission-v17\0".to_vec();
        self.append(&mut p)?;
        Ok(digest(&p))
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        self.append(&mut p)?;
        storage::encode(
            Kind::SourceSqlQueryAdmission,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_RECORD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::SourceSqlQueryAdmission,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_RECORD,
        )?;
        if f != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self {
            owner: SqlOwner::read(&mut r)?,
            query_operation_id: read_frame(&mut r, 128)?,
            origin: QueryOrigin::read(&mut r)?,
            admitted_at: InstantValue::read(&mut r)?,
            expires_at: InstantValue::read(&mut r)?,
            raw_request_fingerprint: hash(&mut r)?,
            scoped_request_fingerprint: hash(&mut r)?,
            effective_properties_sha256: hash(&mut r)?,
        };
        r.finish()?;
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn require_intent(&self, intent: &FreezeQueryIntent) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.owner != intent.actor.owner
            || self.query_operation_id != intent.query_operation_id
            || self.origin != intent.origin
            || self.raw_request_fingerprint != intent.raw_request_fingerprint
            || self.effective_properties_sha256 != intent.effective_properties.commitment()?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_live(&self, now: InstantValue) -> Result<(), CodecError> {
        now.validate()?;
        if now < self.admitted_at || now >= self.expires_at {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn evidence(&self) -> Result<OriginalSqlAdmissionEvidence<'_>, CodecError> {
        if !matches!(self.origin, QueryOrigin::Session { .. }) {
            return Err(CodecError::Kind);
        }
        self.issued_evidence()
    }

    pub fn subject_evidence(&self, subject: &super::subject::SourceSubjectAttestation)
        -> Result<OriginalSqlAdmissionEvidence<'_>, CodecError> {
        if self.origin != subject.origin() {
            return Err(CodecError::Kind);
        }
        subject.commitment()?;
        self.issued_evidence()
    }

    fn issued_evidence(&self) -> Result<OriginalSqlAdmissionEvidence<'_>, CodecError> {
        Ok(OriginalSqlAdmissionEvidence {
            query_operation_id: &self.query_operation_id,
            tenant: &self.owner.tenant,
            principal: &self.owner.principal,
            origin: self.origin,
            admitted_at: self.admitted_at,
            expires_at: self.expires_at,
            original_query_admission_sha256: self.commitment()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreezeQueryIntent {
    pub actor: SessionActor,
    pub query_operation_id: Vec<u8>,
    pub origin: QueryOrigin,
    pub raw_request_fingerprint: Hash,
    pub effective_properties: SqlProperties,
}
impl FreezeQueryIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.actor.append(p)?;
        self.origin
            .require_query(&self.actor.owner, &self.query_operation_id)?;
        opaque(&self.query_operation_id)?;
        require_hash(&self.raw_request_fingerprint)?;
        if !matches!(self.origin, QueryOrigin::Session { .. })
            && !self.effective_properties.0.is_empty()
        {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.query_operation_id)?;
        self.origin.append(p)?;
        p.extend(self.raw_request_fingerprint);
        self.effective_properties.append(p)
    }
    pub fn shared_operation_id(&self) -> Result<Vec<u8>, CodecError> {
        freeze_operation_id(&self.query_operation_id)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            actor: SessionActor::read(r)?,
            query_operation_id: read_frame(r, 128)?,
            origin: QueryOrigin::read(r)?,
            raw_request_fingerprint: hash(r)?,
            effective_properties: SqlProperties::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

/// The issuer authenticates the foreground principal for both origins. An ordinary
/// request has no session defaults and is valid only through its original deadline.
pub fn plan_freeze(
    intent: &FreezeQueryIntent,
    selected: Option<(&SqlSessionHead, &SqlSessionRevision)>,
    now: InstantValue,
    deadline: InstantValue,
) -> Result<OriginalQueryAdmission, CodecError> {
    intent.append(&mut Vec::new())?;
    let owner = &intent.actor.owner;
    let expires_at = match (intent.origin, selected) {
        (
            QueryOrigin::Ordinary
            | QueryOrigin::ScheduledQuality { .. }
            | QueryOrigin::ScheduledRun(_)
            | QueryOrigin::ScheduledCdc(_),
            None,
        ) => deadline,
        (QueryOrigin::Session { id, revision }, Some((head, cell))) => {
            head.require_active(owner, id, revision, now)?;
            cell.append(&mut Vec::new())?;
            // A foreground override can change a value but cannot omit a session default.
            if cell.session_id != id
                || cell.revision != revision
                || cell.properties.0.iter().any(|p| {
                    intent
                        .effective_properties
                        .0
                        .binary_search_by_key(&p.rank(), SqlProperty::rank)
                        .is_err()
                })
            {
                return Err(CodecError::Inconsistent);
            }
            head.expires_at
        }
        _ => return Err(CodecError::Inconsistent),
    };
    let admission = OriginalQueryAdmission {
        owner: owner.clone(),
        query_operation_id: intent.query_operation_id.clone(),
        origin: intent.origin,
        admitted_at: now,
        expires_at,
        raw_request_fingerprint: intent.raw_request_fingerprint,
        scoped_request_fingerprint: intent
            .origin
            .scoped_fingerprint(owner, intent.raw_request_fingerprint),
        effective_properties_sha256: intent.effective_properties.commitment()?,
    };
    admission.append(&mut Vec::new())?;
    Ok(admission)
}
