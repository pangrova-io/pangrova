// SPDX-License-Identifier: Apache-2.0
//! A page is an immutable original reference. Its stage results and the
//! monotonically advancing run cursor have independent keys in the same group.
use crate::{
    command::framed,
    index::Hash,
    object::ImmutableObjectRef,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        publication::DdlExecutionOwner,
        session::{hash, require_hash},
    },
    state::generation_prefix,
    storage::{CodecError, Cursor},
    task::window::TaskWindowIdentity,
};
use meta_common::digest::sha256;
use std::collections::BTreeSet;

pub mod lance;
pub mod membership;
pub mod preparation;
pub mod stage_counts;
pub mod objects;
pub mod paimon;
use crate::command::InstantValue;
use objects::{Claim, Ledger, Publication};
pub const TAG: u8 = 97;
const MAX_GROUPS: usize = 256;
const DRAIN_GROUPS: usize = 128;
const FINALIZATION_PREFIX: &[u8] = b"lance-finalization/v1\0";
const PLANNING_PREFIX: &[u8] = b"lance-planning/v1\0";
const WINDOW_PREFIX: &[u8] = b"table-compaction/v1\0";
const MAX_BYTES: u64 = 16 * 1024 * 1024;
type Id = [u8; 16];

fn id(r: &mut Cursor<'_>) -> Result<Id, CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
pub fn uuid(id: &Id) -> String {
    let s = meta_common::hex::encode_lower(id);
    format!(
        "{}-{}-{}-{}-{}",
        &s[..8],
        &s[8..12],
        &s[12..16],
        &s[16..20],
        &s[20..]
    )
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageId {
    pub table: Id,
    pub run: Id,
    pub epoch: i64,
    pub ordinal: u64,
}
impl PageId {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.table == [0; 16]
            || self.run == [0; 16]
            || self.epoch <= 0
            || self.ordinal > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.table);
        p.extend(self.run);
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.ordinal.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = Self {
            table: id(r)?,
            run: id(r)?,
            epoch: r.u64()? as i64,
            ordinal: r.u64()?,
        };
        id.append(&mut Vec::new())?;
        Ok(id)
    }
    pub fn key(&self, g: u64, group: Option<u64>) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.push(if group.is_some() { 2 } else { 1 });
        self.append(&mut p)?;
        if let Some(n) = group {
            self.require_group(n)?;
            p.extend(n.to_be_bytes());
        }
        Ok(p)
    }
    fn require_group(&self, n: u64) -> Result<(), CodecError> {
        if n > i64::MAX as u64 || n < self.ordinal || n - self.ordinal >= MAX_GROUPS as u64 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn drain_key(&self, g: u64, chunk: u8) -> Result<Vec<u8>, CodecError> {
        if chunk as usize >= MAX_GROUPS.div_ceil(DRAIN_GROUPS) {
            return Err(CodecError::Bounds);
        }
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.push(4);
        self.append(&mut p)?;
        p.push(chunk);
        Ok(p)
    }
    pub fn term(&self) -> crate::execution::owner::LeadershipPurpose {
        crate::execution::owner::LeadershipPurpose::TableMaintenance {
            table_id: self.table,
            attempt_id: self.run,
        }
    }
    pub fn from_window(identity: &TaskWindowIdentity) -> Result<Option<(Self, u64)>, CodecError> {
        let Some(raw) = identity.window_id.strip_prefix(WINDOW_PREFIX)
            .or_else(|| identity.window_id.strip_prefix(PLANNING_PREFIX))
            .or_else(|| identity.window_id.strip_prefix(FINALIZATION_PREFIX))
        else {
            return Ok(None);
        };
        let mut r = Cursor::new(raw);
        let page = Self::read(&mut r)?;
        let group = r.u64()?;
        r.finish()?;
        page.require_group(group)?;
        if identity.attempt_number != 1 || uuid(&page.run) != identity.execution_id
            || Self::is_planning(identity) && (page.ordinal != 0 || group != 0)
            || Self::is_finalization(identity) && (page.ordinal != 0 || !matches!(group, 1 | 2))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Some((page, group)))
    }
    pub fn is_planning(identity: &TaskWindowIdentity) -> bool {
        identity.window_id.starts_with(PLANNING_PREFIX)
    }
    pub fn is_finalization(identity: &TaskWindowIdentity) -> bool {
        identity.window_id.starts_with(FINALIZATION_PREFIX)
    }

    /// One immutable private command per role, distinct from the planner and rewrite groups.
    pub fn finalization_window(&self, role: u8) -> Result<TaskWindowIdentity, CodecError> {
        if self.ordinal != 0 || !matches!(role, 1 | 2) {
            return Err(CodecError::Inconsistent);
        }
        self.window_for(FINALIZATION_PREFIX, u64::from(role))
    }

    pub fn planning_window(&self) -> Result<TaskWindowIdentity, CodecError> {
        if self.ordinal != 0 {
            return Err(CodecError::Inconsistent);
        }
        self.window_for(PLANNING_PREFIX, 0)
    }

    pub fn window(&self, n: u64) -> Result<TaskWindowIdentity, CodecError> {
        self.window_for(WINDOW_PREFIX, n)
    }

    fn window_for(&self, prefix: &[u8], n: u64) -> Result<TaskWindowIdentity, CodecError> {
        self.require_group(n)?;
        let mut key = prefix.to_vec();
        self.append(&mut key)?;
        key.extend(n.to_be_bytes());
        let value = TaskWindowIdentity {
            execution_id: uuid(&self.run),
            window_id: key,
            attempt_number: 1,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub id: PageId,
    pub plan: Hash,
    pub cursor: Hash,
    pub next: Option<Hash>,
    pub attempts: Vec<Id>,
    pub inventories: Vec<Hash>,
    pub original: ImmutableObjectRef,
    pub settled: Option<Hash>,
}
impl Page {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.id.append(p)?;
        require_hash(&self.plan)?;
        require_hash(&self.cursor)?;
        p.extend(self.plan);
        p.extend(self.cursor);
        if let Some(next) = self.next {
            require_hash(&next)?;
            if next == self.cursor {
                return Err(CodecError::Inconsistent);
            }
            p.push(1);
            p.extend(next);
        } else {
            p.push(0)
        }
        if self.attempts.len() > MAX_GROUPS
            || self.attempts.len() != self.inventories.len()
            || (self.attempts.is_empty() && (self.next.is_some() || self.id.ordinal != 0))
            || self.id.ordinal > i64::MAX as u64 - self.attempts.len() as u64
        {
            return Err(CodecError::Bounds);
        }
        p.extend((self.attempts.len() as u16).to_be_bytes());
        let mut seen = BTreeSet::new();
        for attempt in &self.attempts {
            if *attempt == [0; 16] || !seen.insert(*attempt) {
                return Err(CodecError::Inconsistent);
            }
            p.extend(attempt);
        }
        let mut inventories = BTreeSet::new();
        for digest in &self.inventories {
            require_hash(digest)?;
            if !inventories.insert(*digest) {
                return Err(CodecError::Inconsistent);
            }
            p.extend(digest);
        }
        self.original.append(p, MAX_BYTES)?;
        require_hash(&self.original.content_sha256)?;
        if let Some(hash) = self.settled {
            require_hash(&hash)?;
            p.push(1);
            p.extend(hash)
        } else {
            p.push(0)
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = PageId::read(r)?;
        let plan = hash(r)?;
        let cursor = hash(r)?;
        let next = optional(r)?;
        let n =
            u16::from_be_bytes(r.take(2)?.try_into().map_err(|_| CodecError::Truncated)?) as usize;
        if n > MAX_GROUPS {
            return Err(CodecError::Bounds);
        }
        let attempts = (0..n).map(|_| self::id(r)).collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            id,
            plan,
            cursor,
            next,
            attempts,
            inventories: (0..n).map(|_| hash(r)).collect::<Result<Vec<_>, _>>()?,
            original: ImmutableObjectRef::read(r, MAX_BYTES)?,
            settled: optional(r)?,
        })
    }
}
fn optional(r: &mut Cursor<'_>) -> Result<Option<Hash>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(hash(r)?)),
        _ => Err(CodecError::Kind),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Stage {
    pub id: PageId,
    pub group: u64,
    pub attempt: Id,
    pub sequence: u64,
    pub at_ms: u64,
    pub original: ImmutableObjectRef,
}
impl Stage {
    pub fn matches(&self, page: &Page) -> bool {
        self.id == page.id
            && self
                .group
                .checked_sub(page.id.ordinal)
                .and_then(|n| page.attempts.get(n as usize))
                == Some(&self.attempt)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.id.append(p)?;
        self.id.require_group(self.group)?;
        if self.attempt == [0; 16]
            || self.sequence > i64::MAX as u64
            || self.at_ms == 0
            || self.at_ms > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.group.to_be_bytes());
        p.extend(self.attempt);
        p.extend(self.sequence.to_be_bytes());
        p.extend(self.at_ms.to_be_bytes());
        self.original.append(p, MAX_BYTES)?;
        require_hash(&self.original.content_sha256)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            id: PageId::read(r)?,
            group: r.u64()?,
            attempt: id(r)?,
            sequence: r.u64()?,
            at_ms: r.u64()?,
            original: ImmutableObjectRef::read(r, MAX_BYTES)?,
        })
    }
}

/// A continuation reserves exactly one next cursor after its predecessor settled.
/// Replacing this value with its page consumes the reservation in that same batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Continuation {
    pub id: PageId,
    pub previous: u64,
    pub plan: Hash,
    pub cursor: Hash,
}

impl Continuation {
    pub fn matches(&self, page: &Page) -> bool {
        self.id == page.id && self.cursor == page.cursor && self.plan == page.plan
    }
}

impl Page {
    /// Three records (stage, root and slot) per group plus the original
    /// authority must fit one 512-record selection. Never release a partial page.
    pub fn drain_chunks(&self) -> u8 {
        if self.attempts.len() <= DRAIN_GROUPS {
            0
        } else {
            self.attempts.len().div_ceil(DRAIN_GROUPS) as u8
        }
    }
    pub fn drain_range(&self, chunk: u8) -> Option<std::ops::Range<usize>> {
        let first = chunk as usize * DRAIN_GROUPS;
        (chunk < self.drain_chunks())
            .then_some(first..(first + DRAIN_GROUPS).min(self.attempts.len()))
    }
    pub fn continuation(&self) -> Option<Continuation> {
        let cursor = self.next?;
        let mut id = self.id.clone();
        id.ordinal += self.attempts.len() as u64;
        Some(Continuation {
            id,
            previous: self.id.ordinal,
            plan: self.plan,
            cursor,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Lance(Box<lance::Record>),
    LancePublished(Box<lance::Published>),
    Prepared(Box<preparation::Prepared>),
    Counts(Box<stage_counts::Counts>),
    Prefix(preparation::Prefix),
    Paimon(Box<paimon::Record>),
    Published(Box<membership::Closure>),
    Objects(Box<Ledger>, InstantValue),
    Page {
        value: Page,
        previous: Option<u64>,
        owner: DdlExecutionOwner,
    },
    Stage(Stage),
    Expected(Continuation),
    Drains {
        page: PageId,
        chunk: u8,
        digest: Hash,
    },
    Inventory {
        page: PageId,
        digest: Hash,
    },
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Lance(v) => v.key(g),
            Self::LancePublished(v) => v.key(g),
            Self::Prepared(page) => preparation::key(g,&page.id,false),
            Self::Prefix(prefix) => preparation::key(g,&prefix.first,true),
            Self::Counts(m) => m.key(g),
            Self::Page { value, .. } => value.id.key(g, None),
            Self::Published(v) => v.key(g),
            Self::Paimon(v) => v.key(g),
            Self::Objects(row, _) => row.key(g),
            Self::Stage(stage) => stage.id.key(g, Some(stage.group)),
            Self::Expected(c) => c.id.key(g, None),
            Self::Drains { page, chunk, .. } => page.drain_key(g, *chunk),
            Self::Inventory { page, digest } => {
                require_hash(digest)?;
                let mut p = generation_prefix(g)?;
                p.extend([TAG, 1]);
                framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
                p.push(3);
                // The same input cannot be assigned to another page in this run.
                page.append(&mut Vec::new())?;
                p.extend(page.table);
                p.extend(page.run);
                p.extend(page.epoch.to_be_bytes());
                p.extend(digest);
                Ok(p)
            }
        }
    }
    pub fn bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Lance(v)=>{p.push(12);v.append(p)}
            Self::LancePublished(v)=>{p.push(13);v.append(p)}
            Self::Prepared(page) => { p.push(9); page.append(p) }
            Self::Prefix(prefix) => { p.push(10); prefix.append(p) }
            Self::Counts(m) => {p.push(11);m.append(p)}
            Self::Page {
                value,
                previous,
                owner,
            } => {
                p.push(1);
                value.append(p)?;
                if previous.is_none() != (value.id.ordinal == 0)
                    || previous.is_some_and(|n| {
                        n >= value.id.ordinal || value.id.ordinal - n > MAX_GROUPS as u64
                    })
                    || owner.execution_id != uuid(&value.id.run)
                {
                    return Err(CodecError::Inconsistent);
                }
                if let Some(n) = previous {
                    p.extend(n.to_be_bytes())
                }
                owner.append(p)
            }
            Self::Paimon(v) => {
                v.key(1)?;
                p.push(8);
                v.append(p)
            }
            Self::Published(v) => {
                p.push(7);
                v.append(p)
            }
            Self::Objects(row, time) => {
                p.push(6);
                row.append(p)?;
                time.validate_micros()?;
                time.append(p);
                Ok(())
            }
            Self::Stage(s) => {
                p.push(2);
                s.append(p)
            }
            Self::Inventory { page, digest } => {
                require_hash(digest)?;
                p.push(4);
                page.append(p)?;
                p.extend(digest);
                Ok(())
            }
            Self::Drains {
                page,
                chunk,
                digest,
            } => {
                page.drain_key(1, *chunk)?;
                require_hash(digest)?;
                p.push(5);
                page.append(p)?;
                p.push(*chunk);
                p.extend(digest);
                Ok(())
            }
            Self::Expected(c) => {
                if c.previous >= c.id.ordinal || c.id.ordinal - c.previous > MAX_GROUPS as u64 {
                    return Err(CodecError::Bounds);
                }
                p.push(3);
                c.id.append(p)?;
                p.extend(c.previous.to_be_bytes());
                require_hash(&c.plan)?;
                require_hash(&c.cursor)?;
                p.extend(c.plan);
                p.extend(c.cursor);
                Ok(())
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = match r.u8()? {
            12=>Self::Lance(Box::new(lance::Record::read(r)?)),
            13=>Self::LancePublished(Box::new(lance::Published::read(r)?)),
            9 => Self::Prepared(Box::new(preparation::Prepared::read(r)?)),
            10 => Self::Prefix(preparation::Prefix::read(r)?),
            11 => Self::Counts(Box::new(stage_counts::Counts::read(r)?)),
            1 => {
                let value = Page::read(r)?;
                let previous = if value.id.ordinal > 0 {
                    Some(r.u64()?)
                } else {
                    None
                };
                Self::Page {
                    value,
                    previous,
                    owner: DdlExecutionOwner::read(r)?,
                }
            }
            7 => Self::Published(Box::new(membership::Closure::read(r)?)),
            8 => Self::Paimon(Box::new(paimon::Record::read(r)?)),
            6 => Self::Objects(Box::new(Ledger::read(r)?), InstantValue::read(r)?),
            2 => Self::Stage(Stage::read(r)?),
            5 => Self::Drains {
                page: PageId::read(r)?,
                chunk: r.u8()?,
                digest: hash(r)?,
            },
            4 => Self::Inventory {
                page: PageId::read(r)?,
                digest: hash(r)?,
            },
            3 => Self::Expected(Continuation {
                id: PageId::read(r)?,
                previous: r.u64()?,
                plan: hash(r)?,
                cursor: hash(r)?,
            }),
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Lance(Box<lance::Record>),
    Prepare(Box<preparation::Prepared>),
    Paimon(Box<paimon::Intent>),
    Objects(Box<Ledger>, bool, Option<Claim>),
    Publish(Box<Publication>),
    ConfirmTail(PageId, Claim, u8),
    SettleTail(PageId, Claim, Hash),
    Issue(Page),
    Report(Stage),
    ReportPaimon(Stage,Box<stage_counts::Counts>),
    Settle(PageId, Hash),
    Confirm(PageId, u8),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub owner: DdlExecutionOwner,
    pub action: Action,
}
impl Intent {
    pub fn id(&self) -> &PageId {
        match &self.action {
            Action::Objects(row, _, _) => &row.id,
            Action::Publish(v) => &v.page,
            Action::Paimon(v) => &v.record.id,
            Action::ConfirmTail(id, ..) | Action::SettleTail(id, ..) => id,
            Action::Lance(v) => &v.id,
            Action::Prepare(v) => &v.id,
            Action::Issue(v) => &v.id,
            Action::Report(s) | Action::ReportPaimon(s,_) => &s.id,
            Action::Settle(id, _) | Action::Confirm(id, _) => id,
        }
    }
    pub fn transport_subject(&self) -> (crate::root::directory::RootActorRole, Hash, Option<u64>) {
        (
            crate::root::directory::RootActorRole::Coordinator,
            self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision),
        )
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-COMPACTION-PAGE-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(sha256(&p))
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.owner.execution_id != uuid(&self.id().run) {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        match &self.action {
            Action::ConfirmTail(id, claim, chunk) => {
                id.drain_key(1, *chunk)?;
                p.push(7);
                id.append(p)?;
                Claim::append(p, Some(*claim), id)?;
                p.push(*chunk);
                Ok(())
            }
            Action::SettleTail(id, claim, digest) => {
                require_hash(digest)?;
                p.push(8);
                id.append(p)?;
                Claim::append(p, Some(*claim), id)?;
                p.extend(digest);
                Ok(())
            }
            Action::Paimon(v) => {
                p.push(9);
                v.append(p)
            }
            Action::Publish(v) => {
                p.push(6);
                v.append(p)
            }
            Action::Objects(row, check, claim) => {
                if row.group.is_some() && claim.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                p.extend([5, u8::from(*check)]);
                Claim::append(p, *claim, &row.id)?;
                row.append(p)
            }
            Action::Lance(v) => {p.push(12);v.append(p)}
            Action::Prepare(v) => { p.push(10); v.append(p) }
            Action::Issue(v) => {
                if v.settled.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                v.append(p)
            }
            Action::ReportPaimon(s,m) => {if !m.binds(s){return Err(CodecError::Inconsistent);}p.push(11);s.append(p)?;m.append(p)}
            Action::Report(s) => {
                p.push(2);
                s.append(p)
            }
            Action::Confirm(id, chunk) => {
                id.drain_key(1, *chunk)?;
                p.push(4);
                id.append(p)?;
                p.push(*chunk);
                Ok(())
            }
            Action::Settle(id, d) => {
                p.push(3);
                id.append(p)?;
                require_hash(d)?;
                p.extend(d);
                Ok(())
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            owner: DdlExecutionOwner::read(r)?,
            action: match r.u8()? {
                5 => {
                    let check = match r.u8()? {
                        0 => false,
                        1 => true,
                        _ => return Err(CodecError::Kind),
                    };
                    let claim = Claim::read(r)?;
                    Action::Objects(Box::new(Ledger::read(r)?), check, claim)
                }
                7 => Action::ConfirmTail(
                    PageId::read(r)?,
                    Claim::read(r)?.ok_or(CodecError::Inconsistent)?,
                    r.u8()?,
                ),
                8 => Action::SettleTail(
                    PageId::read(r)?,
                    Claim::read(r)?.ok_or(CodecError::Inconsistent)?,
                    hash(r)?,
                ),
                12=>Action::Lance(Box::new(lance::Record::read(r)?)),
                10 => Action::Prepare(Box::new(preparation::Prepared::read(r)?)),
                9 => Action::Paimon(Box::new(paimon::Intent::read(r)?)),
                6 => Action::Publish(Box::new(Publication::read(r)?)),
                1 => Action::Issue(Page::read(r)?),
                2 => Action::Report(Stage::read(r)?),
            11 => Action::ReportPaimon(Stage::read(r)?,Box::new(stage_counts::Counts::read(r)?)),
                3 => Action::Settle(PageId::read(r)?, hash(r)?),
                4 => Action::Confirm(PageId::read(r)?, r.u8()?),
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query {
    pub id: PageId,
    pub group: Option<u64>,
    pub objects: bool,
    pub paimon_part: Option<u32>,
    pub lance_part: Option<u32>,
    pub preparation_kind:u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::ObjectProvider;

    fn page() -> Page {
        Page {
            id: PageId {
                table: [1; 16],
                run: [2; 16],
                epoch: 3,
                ordinal: 0,
            },
            plan: [4; 32],
            cursor: [5; 32],
            next: None,
            attempts: vec![[6; 16]],
            inventories: vec![[7; 32]],
            original: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [8; 32],
                object_key: "key".into(),
                version_id: "version".into(),
                size_bytes: 123,
                content_sha256: [9; 32],
            },
            settled: None,
        }
    }

    #[test]
    fn exact_page_matches_java_and_rejects_truncation() {
        let value = page();
        let owner = DdlExecutionOwner {
            execution_id: uuid(&value.id.run),
            owner_id: "coordinator".into(),
            owner_incarnation: "incarnation".into(),
            fence: 11,
            coordinator_certificate_sha256: [12; 32],
            coordinator_enrollment_revision: 13,
        };
        let row = Cell::Page {
            value,
            previous: None,
            owner,
        };
        let bytes = row.bytes().unwrap();
        assert_eq!(
            meta_common::hex::encode_lower(&sha256(&bytes)),
            "3f61f1324a3a576b510ac900290d7d0a4c1b501a24f89e52bd766f5cbff7e773"
        );
        let mut reader = Cursor::new(&bytes);
        assert_eq!(Cell::read(&mut reader).unwrap(), row);
        reader.finish().unwrap();
        assert!(Cell::read(&mut Cursor::new(&bytes[..bytes.len() - 1])).is_err());
    }

    #[test]
    fn continuation_requires_an_exact_position_and_unique_inputs() {
        let mut first = page();
        first.next = Some([10; 32]);
        let link = first.continuation().unwrap();
        let mut next = page();
        assert!(!link.matches(&next));
        next.id.ordinal = 1;
        next.cursor = [10; 32];
        assert!(link.matches(&next));
        let index = |page: &Page| {
            Cell::Inventory {
                page: page.id.clone(),
                digest: page.inventories[0],
            }
            .key(1)
            .unwrap()
        };
        assert_eq!(index(&first), index(&next));
        assert_ne!(
            first.id.key(1, None).unwrap(),
            next.id.key(1, None).unwrap()
        );
        assert_eq!(
            Cell::Expected(link).key(1).unwrap(),
            next.id.key(1, None).unwrap()
        );
        next.attempts.push([11; 16]);
        next.inventories.push([7; 32]);
        assert!(next.append(&mut Vec::new()).is_err());
        next.inventories[1] = [12; 32];
        next.attempts[1] = [6; 16];
        assert!(next.append(&mut Vec::new()).is_err());
        next.attempts[1] = [11; 16];
        next.append(&mut Vec::new()).unwrap();
    }

    #[test]
    fn maximum_page_drain_proof_has_exact_disjoint_windows() {
        let mut p = page();
        for count in [0, 1, 127, 128, 129, 255, 256] {
            p.attempts = (1..=count).map(|n: u128| n.to_be_bytes()).collect();
            let expected = if count <= 128 { 0 } else { 2 };
            assert_eq!(p.drain_chunks(), expected);
            if expected > 0 {
                let groups = (0..p.drain_chunks())
                    .flat_map(|n| p.drain_range(n).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(groups, (0..count as usize).collect::<Vec<_>>());
                assert!(
                    p.drain_range(0).unwrap().len() * 3
                        < crate::source::policy::MAX_SOURCE_SELECTED_RECORDS
                );
                assert_ne!(p.id.drain_key(1, 0).unwrap(), p.id.drain_key(1, 1).unwrap());
            }
            assert!(p.drain_range(expected).is_none());
        }
        assert!(p.id.drain_key(1, 2).is_err());
    }

    #[test]
    fn stage_cannot_move_between_pages_attempts_or_epochs() {
        let original = page();
        let mut stage = Stage {
            id: original.id.clone(),
            group: 0,
            attempt: [6; 16],
            sequence: 1,
            at_ms: 10,
            original: original.original.clone(),
        };
        assert!(stage.matches(&original));
        stage.attempt = [8; 16];
        assert!(!stage.matches(&original));
        stage.attempt = [6; 16];
        stage.group = 1;
        assert!(!stage.matches(&original));
        stage.group = 0;
        stage.id.epoch += 1;
        assert!(!stage.matches(&original));
        assert_ne!(original.id.window(0).unwrap(), stage.id.window(0).unwrap());
        assert_ne!(
            original.id.key(1, None).unwrap(),
            original.id.key(1, Some(0)).unwrap()
        );
    }
}
