// SPDX-License-Identifier: Apache-2.0
//! One stable refresh entry beneath its original object, ordered newest first.
use super::{
    super::{refresh::execution_generation, scoped, Declaration, Refresh},
    AttemptOrigin, AttemptState, CodecError, GcDecision, GcHistory, GcState, HistoryFact, HistoryObject,
    HistoryTime, InstantValue, RefreshHistory, RefreshKind, Trigger,
};
use crate::command::{framed, read_frame};
use crate::source::acl::TableIdentity;
use crate::storage::Cursor;

pub(crate) const ATTEMPT: u8 = 14;
pub(crate) const DEFERRAL: u8 = 15;

pub(crate) fn descending(mut p: Vec<u8>, created: InstantValue, id: [u8; 16]) -> Vec<u8> {
    p.extend((!(created.epoch_second ^ i64::MIN)).to_be_bytes());
    p.extend((!created.nano).to_be_bytes());
    p.extend(id.map(|byte| !byte));
    p
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attempt {
    pub execution: String,
    pub fact: RefreshHistory,
}
impl Attempt {
    pub fn selected(
        refresh: &Refresh,
        accepted: InstantValue,
        published: Option<InstantValue>,
    ) -> Self {
        Self::selected_origin(refresh,accepted,published,None)
    }
    pub fn selected_origin(refresh:&Refresh,accepted:InstantValue,published:Option<InstantValue>,
        origin:Option<AttemptOrigin>)->Self {
        let request = &refresh.request;
        let id = &request.identity;
        Self {
            execution: request.owner.execution_id.clone(),
            fact: RefreshHistory {
                attempt_id: refresh.generation(),
                object: HistoryObject {
                    name: id.name.clone(),
                    catalog_incarnation: id.catalog_incarnation.clone(),
                    incarnation: id.incarnation,
                },
                definition_revision: origin.map_or(1,|v|v.definition_revision),
                kind: refresh.interval.as_ref().map_or(RefreshKind::Full, |interval| interval.kind.history()),
                trigger: origin.map_or(Trigger::Manual,|v|v.trigger),
                state: if published.is_some() {
                    AttemptState::Published
                } else {
                    AttemptState::Building
                },
                error_code: None,
                requesting: id.subject.principal.clone(),
                definer: id.subject.principal.clone(),
                time: HistoryTime {
                    created: accepted,
                    updated: published.unwrap_or(accepted),
                },
            },
        }
    }
    pub fn prefix(g: u64, tenant: &str, incarnation: [u8; 16]) -> Result<Vec<u8>, CodecError> {
        let mut p = scoped(g, ATTEMPT, tenant)?;
        p.extend(incarnation);
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let row = &self.fact;
        let p = Self::prefix(g, &row.object.name.tenant, row.object.incarnation)?;
        Ok(descending(p, row.time.created, row.attempt_id))
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        super::super::refresh_key(1, &self.execution)?;
        if self.execution.is_empty()
            || self.execution.len() > 1024
            || self.fact.attempt_id != execution_generation(&self.execution)
            || !(1..=i64::MAX as u64).contains(&self.fact.definition_revision)
            // Only the kinds derivable from the original materialization Refresh
            // (FULL without an interval, or one of the four original interval
            // kinds) are valid here. Restore also compares the entire Attempt
            // against the exact original Refresh/Capture at its persisted cut,
            // so a mismatched kind cannot be reconstructed from an interval origin.
            || !RefreshKind::ALL.contains(&self.fact.kind)
            || (self.fact.trigger == Trigger::Creation && self.fact.kind != RefreshKind::Full)
            || !matches!(self.fact.trigger,Trigger::Manual|Trigger::Scheduled|Trigger::Creation)
            || self.fact.error_code.is_some()
            || self.fact.requesting != self.fact.definer
            || (self.fact.state == AttemptState::Building
                && self.fact.time.created != self.fact.time.updated)
            || self.execution.contains('\0')
            || !matches!(
                self.fact.state,
                AttemptState::Building | AttemptState::Published
            )
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, self.execution.as_bytes())?;
        framed(p, &HistoryFact::Refresh(self.fact.clone()).encode()?)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let execution = String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?;
        let HistoryFact::Refresh(fact) = HistoryFact::decode(&read_frame(r, super::MAX_CELL)?)?
        else {
            return Err(CodecError::Kind);
        };
        Ok(Self { execution, fact })
    }
}

/// A predecessor can lose its serving head only once. Its generation is
/// the stable ID for that deferral. The citing successor (or the terminal
/// archive for DROP) supplies the authoritative cut on recovery.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Deferral {
    pub successor: Option<[u8; 16]>,
    pub fact: GcHistory,
}
impl Deferral {
    pub fn retiring(
        row: &Declaration,
        successor: Option<[u8; 16]>,
        at: InstantValue,
    ) -> Option<Self> {
        let active = row.active.as_ref()?;
        let id = &row.identity;
        Some(Self {
            successor,
            fact: GcHistory {
                object: HistoryObject {
                    name: id.name.clone(),
                    catalog_incarnation: id.catalog_incarnation.clone(),
                    incarnation: id.incarnation,
                },
                generation_id: active.id,
                entry_id: active.id,
                state: GcState::Pending,
                decision: GcDecision::Defer,
                evidence: Self::evidence(successor).into(),
                time: HistoryTime {
                    created: at,
                    updated: at,
                },
            },
        })
    }
    fn evidence(successor: Option<[u8; 16]>) -> &'static str {
        if successor.is_some() {
            "Generation superseded, retention and reader clearance pending"
        } else {
            "Declaration dropped, retention and reader clearance pending"
        }
    }
    pub fn prefix(g: u64, tenant: &str, incarnation: [u8; 16]) -> Result<Vec<u8>, CodecError> {
        let mut key = scoped(g, DEFERRAL, tenant)?;
        key.extend(incarnation);
        Ok(key)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let row = &self.fact;
        let key = Self::prefix(g, &row.object.name.tenant, row.object.incarnation)?;
        Ok(descending(key, row.time.created, row.entry_id))
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let row = &self.fact;
        if row.decision != GcDecision::Defer
            || row.state != GcState::Pending
            || row.entry_id != row.generation_id
            || row.time.updated != row.time.created
            || row.evidence != Self::evidence(self.successor)
            || self
                .successor
                .is_some_and(|id| id == [0; 16] || id == row.generation_id)
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(self.successor.is_some().into());
        if let Some(id) = self.successor {
            p.extend(id);
        }
        framed(p, &HistoryFact::Gc(row.clone()).encode()?)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let successor = match r.u8()? {
            0 => None,
            1 => Some(super::read_id(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let HistoryFact::Gc(fact) = HistoryFact::decode(&read_frame(r, super::MAX_CELL)?)? else {
            return Err(CodecError::Kind);
        };
        Ok(Self { successor, fact })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryKind {
    Refresh,
    Gc,
    Dependencies,
}

#[derive(Clone, Debug)]
pub struct HistoryQuery {
    pub kind: HistoryKind,
    pub object: Option<TableIdentity>,
    pub limit: usize,
}
impl HistoryQuery {
    pub fn validate(&self, tenant: &str) -> Result<(), CodecError> {
        if !(1..=super::selection::MAX_HISTORY_ROWS).contains(&self.limit) {
            return Err(CodecError::Bounds);
        }
        if let Some(name) = &self.object {
            if name.tenant != tenant {
                return Err(CodecError::Inconsistent);
            }
            name.append(&mut Vec::new())?;
        }
        Ok(())
    }
}
