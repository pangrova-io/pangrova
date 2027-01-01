// SPDX-License-Identifier: Apache-2.0
//! Receipt replay may retain an existing exact provider version. It cannot reissue START.
use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Reserve(Box<Issue>),
    Start,
    Acknowledge(ImmutableObjectRef),
    Verify(ImmutableObjectRef, Hash),
    Final(Box<Publication>, Finish),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub certificate: Hash,
    pub enrollment: u64,
    pub actor: String,
    pub incarnation: String,
    pub fingerprint: Hash,
    pub index: u32,
    pub template_sha256: Hash,
    pub action: Action,
}
impl Command {
    pub fn publication(&self) -> Option<&Publication> {
        match &self.action {
            Action::Final(p, Finish::Publish(_)) => Some(p),
            _ => None,
        }
    }
    pub fn custody_only(&self) -> bool {
        matches!(
            self.action,
            Action::Acknowledge(_) | Action::Final(_, Finish::Ack(_))
        )
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-LANCE-ORDINARY-EFFECT-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(digest(&p).to_vec())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if [self.certificate, self.fingerprint, self.template_sha256].contains(&[0; 32])
            || self.index > MAX_FILES
            || !(1..=i64::MAX as u64).contains(&self.enrollment)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        encode(p, &self.actor)?;
        encode(p, &self.incarnation)?;
        p.extend(self.fingerprint);
        p.extend(self.index.to_be_bytes());
        p.extend(self.template_sha256);
        match &self.action {
            Action::Reserve(issue) => {
                if !self.matches(issue) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                issue.append(p)?;
            }
            Action::Final(v, step) => {
                let owner = &v.query.owner;
                if owner.owner_id != self.actor
                    || owner.owner_incarnation != self.incarnation
                    || owner.coordinator_certificate_sha256 != self.certificate
                    || owner.coordinator_enrollment_revision != self.enrollment
                    || self.index > 1
                    || self.index != 0
                        && !matches!(step, Finish::Start | Finish::Ack(_) | Finish::Verify(_))
                    || self.fingerprint != v.query.commit_fingerprint
                    || self.template_sha256 != v.commitment()?
                    || (v.joined == [0; 32]) != matches!(step, Finish::Issue)
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                v.append(p)?;
                step.append(p)?;
            }
            Action::Start => p.push(2),
            Action::Acknowledge(v) => {
                p.push(3);
                v.append(p, MAX_FILE)?;
            }
            Action::Verify(v, d) => {
                if v.content_sha256 != *d {
                    return Err(CodecError::Inconsistent);
                }
                p.push(4);
                v.append(p, MAX_FILE)?;
                p.extend(d);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate: hash(r)?,
            enrollment: r.u64()?,
            actor: decode(r)?,
            incarnation: decode(r)?,
            fingerprint: hash(r)?,
            index: r.u32()?,
            template_sha256: hash(r)?,
            action: match r.u8()? {
                1 => Action::Reserve(Box::new(Issue::read(r)?)),
                2 => Action::Start,
                5 => Action::Final(Box::new(Publication::read(r)?), Finish::read(r)?),
                3 => Action::Acknowledge(ImmutableObjectRef::read(r, MAX_FILE)?),
                4 => Action::Verify(ImmutableObjectRef::read(r, MAX_FILE)?, hash(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
    pub fn matches(&self, issue: &Issue) -> bool {
        self.fingerprint == issue.allocation.fingerprint()
            && self.index == issue.index
            && issue.template().is_ok_and(|d| d == self.template_sha256)
            && !matches!(&self.action,Action::Reserve(v) if v.as_ref()!=issue)
    }
    pub fn apply(&self, old: Option<&Slot>) -> Result<Slot, CodecError> {
        let mut row = match (&self.action, old) {
            (Action::Reserve(issue), None) => Slot {
                issue: *issue.clone(),
                phase: Phase::Reserved,
                tail: u32::from(self.index == 1),
                certificate: self.certificate,
                enrollment: self.enrollment,
            },
            (_, Some(existing))
                if existing.certificate == self.certificate
                    && existing.enrollment == self.enrollment =>
            {
                existing.clone()
            }
            _ => return Err(CodecError::Inconsistent),
        };
        if !self.matches(&row.issue) {
            return Err(CodecError::Inconsistent);
        }
        row.phase = match (&self.action, &row.phase) {
            (Action::Reserve(_), p) => p.clone(),
            (Action::Start, Phase::Reserved) => Phase::Started,
            (Action::Acknowledge(v), Phase::Started) => Phase::Acknowledged(v.clone()),
            (Action::Acknowledge(v), p @ (Phase::Acknowledged(o) | Phase::Verified(o)))
                if o == v =>
            {
                p.clone()
            }
            (Action::Verify(v, d), Phase::Acknowledged(o) | Phase::Verified(o))
                if o == v && *d == v.content_sha256 =>
            {
                Phase::Verified(v.clone())
            }
            _ => return Err(CodecError::Inconsistent),
        };
        row.append(&mut vec![])?;
        Ok(row)
    }
}
pub struct Query {
    pub include_data: bool,
    pub actor: String,
    pub incarnation: String,
    pub fingerprint: Hash,
    pub index: u32,
    pub template_sha256: Hash,
}
pub struct Observation {
    pub data: Vec<crate::object::ImmutableObjectRef>,
    pub valid_through: crate::command::InstantValue,
    pub reservation: [u8; 16],
    pub phase: Phase,
}
