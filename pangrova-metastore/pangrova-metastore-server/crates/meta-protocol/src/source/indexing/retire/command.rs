// SPDX-License-Identifier: Apache-2.0
//! Every mutation carries a known exact rank selector plus both independently signed principals.
use super::super::drop_work::Lookup;
use super::authority::Delegate;
use super::*;
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Start {
        ordinal: u8,
        object: Hash,
    },
    Witness {
        ordinal: u8,
        object: Hash,
        started: u64,
        grade: Grade,
        reason: Reason,
    },
    Seal,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub select: Lookup,
    pub actor: Box<Delegate>,
    pub action: Action,
}
impl Command {
    pub fn opcode(&self) -> u8 {
        match self.action {
            Action::Start { .. } => 18,
            Action::Witness { .. } => 19,
            Action::Seal => 20,
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        framed(p, &self.select.encode()?)?;
        self.actor.append(p)?;
        match &self.action {
            Action::Start { ordinal, object }
            | Action::Witness {
                ordinal, object, ..
            } => {
                if *ordinal >= 3 {
                    return Err(CodecError::Bounds);
                }
                require_hash(object)?;
                p.push(*ordinal);
                p.extend(object);
                if let Action::Witness {
                    started,
                    grade,
                    reason,
                    ..
                } = &self.action
                {
                    if *started <= self.select.dropped {
                        return Err(CodecError::Bounds);
                    }
                    p.extend(started.to_be_bytes());
                    p.push(match grade {
                        Grade::AfterDelete => 1,
                        Grade::AlreadyAbsent => 2,
                    });
                    p.push(match reason {
                        Reason::NoSuchKey => 1,
                        Reason::NoSuchVersion => 2,
                    });
                }
            }
            Action::Seal => {}
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, kind: u8) -> Result<Self, CodecError> {
        let select = Lookup::decode(&read_frame(r, 4096)?)?;
        let actor = Box::new(Delegate::read(r)?);
        let action = match kind {
            18 => Action::Start {
                ordinal: r.u8()?,
                object: hash(r)?,
            },
            19 => Action::Witness {
                ordinal: r.u8()?,
                object: hash(r)?,
                started: r.u64()?,
                grade: match r.u8()? {
                    1 => Grade::AfterDelete,
                    2 => Grade::AlreadyAbsent,
                    _ => return Err(CodecError::Kind),
                },
                reason: match r.u8()? {
                    1 => Reason::NoSuchKey,
                    2 => Reason::NoSuchVersion,
                    _ => return Err(CodecError::Kind),
                },
            },
            20 => Action::Seal,
            _ => return Err(CodecError::Kind),
        };
        let s = Self {
            select,
            actor,
            action,
        };
        s.append(&mut Vec::new())?;
        Ok(s)
    }
}

/// Keep both actual issue and currently observed principal for the irreversible outcome.
/// Nothing in a snapshot/import can manufacture a deletion grant from a cursor alone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Execution {
    pub action: Command,
    pub at: InstantValue,
}
impl Execution {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.at.validate()?;
        self.at.append(p);
        p.push(self.action.opcode());
        self.action.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let at = InstantValue::read(r)?;
        let k = r.u8()?;
        Ok(Self {
            at,
            action: Command::read(r, k)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Durable {
    pub row: Cell,
    pub executed: Execution,
    pub started: Option<Box<Execution>>,
}
impl Durable {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.row.key(g)
    }
    pub fn revision(&self) -> u64 {
        self.row.revision()
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        let coordinates = self.row.coordinates();
        let ex = &self.executed;
        let q = &ex.action.select;
        if coordinates.tenant != q.tenant
            || coordinates.id != q.id
            || coordinates.drop != q.dropped
            || coordinates.original != q.original
            || coordinates.manifest != q.manifest
            || ex.at < ex.action.actor.start
            || ex.at >= ex.action.actor.end
        {
            return Err(CodecError::Inconsistent);
        }
        match (&self.row, &ex.action.action, &self.started) {
            (Cell::Reserved(s), Action::Start { ordinal, object }, None)
                if s.at.rank == q.rank
                    && s.at.object == *ordinal
                    && s.object_sha256 == *object
                    && s.authority == ex.action.actor.commitment()? => {}
            (
                Cell::Recorded(s),
                Action::Witness {
                    ordinal,
                    object,
                    started,
                    grade,
                    reason,
                },
                Some(first),
            ) if s.reservation.at.rank == q.rank
                && s.reservation.at.object == *ordinal
                && s.reservation.object_sha256 == *object
                && s.reservation.started == *started
                && s.grade == *grade
                && s.reason == *reason
                && s.at == ex.at
                && first.at <= ex.at =>
            {
                let old = Self {
                    row: Cell::Reserved(s.reservation.clone()),
                    executed: *first.clone(),
                    started: None,
                };
                old.validate()?;
            }
            (Cell::Progress(p), Action::Witness { .. }, None) if p.seal.is_none() => {}
            (Cell::Progress(p), Action::Seal, None) if p.seal == Some(p.last) => {}
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.row.append(p)?;
        self.executed.append(p)?;
        p.push(u8::from(self.started.is_some()));
        if let Some(s) = &self.started {
            s.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let cell = Self {
            row: Cell::read(r)?,
            executed: Execution::read(r)?,
            started: match r.u8()? {
                0 => None,
                1 => Some(Box::new(Execution::read(r)?)),
                _ => return Err(CodecError::Kind),
            },
        };
        cell.validate()?;
        Ok(cell)
    }
}
