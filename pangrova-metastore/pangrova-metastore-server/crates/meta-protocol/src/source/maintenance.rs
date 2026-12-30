// SPDX-License-Identifier: Apache-2.0
//! A run UUID is also the original execution point lookup. The predecessor
//! chain follows admission order on the stable table, independent of renames.
use crate::{
    command::{framed, read_frame},
    index::Hash,
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use meta_common::digest::sha256;
use std::collections::BTreeMap;
type Id = [u8; 16];
type Fields = BTreeMap<String, String>;
type Result<T> = std::result::Result<T, CodecError>;
const ZERO: Id = [0; 16];

fn prefix(g: u64, tag: u8) -> Result<Vec<u8>> {
    let mut p = generation_prefix(g)?;
    p.extend([tag, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(p)
}
fn key(g: u64, tag: u8, id: &Id) -> Result<Vec<u8>> {
    if *id == ZERO {
        return Err(CodecError::Bounds);
    }
    let mut p = prefix(g, tag)?;
    p.extend(id);
    Ok(p)
}
pub fn run_key(g: u64, id: &Id) -> Result<Vec<u8>> {
    key(g, 98, id)
}
pub fn policy_key(g: u64, id: &Id) -> Result<Vec<u8>> {
    key(g, 99, id)
}
pub fn summary_key(g: u64, id: &Id) -> Result<Vec<u8>> {
    key(g, 100, id)
}
pub fn worker_prefix(g: u64) -> Result<Vec<u8>> {
    prefix(g, 101)
}
fn id(r: &mut Cursor<'_>) -> Result<Id> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
fn text(p: &mut Vec<u8>, s: &str) -> Result<()> {
    if s.len() > 8192 || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn string(r: &mut Cursor<'_>) -> Result<String> {
    String::from_utf8(read_frame(r, 8192)?).map_err(|_| CodecError::Utf8)
}
fn fields(p: &mut Vec<u8>, v: &Fields) -> Result<()> {
    if v.len() > 128 {
        return Err(CodecError::Bounds);
    }
    p.push(v.len() as u8);
    let start = p.len();
    for (k, value) in v {
        if k.is_empty() || !k.is_ascii() {
            return Err(CodecError::Bounds);
        }
        text(p, k)?;
        text(p, value)?;
    }
    if p.len() - start > 32768 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
fn values(r: &mut Cursor<'_>) -> Result<Fields> {
    let n = r.u8()?;
    if n > 128 {
        return Err(CodecError::Bounds);
    }
    let mut m = Fields::new();
    for _ in 0..n {
        let k = string(r)?;
        if m.last_key_value().is_some_and(|(last, _)| last >= &k) {
            return Err(CodecError::NonCanonical);
        }
        m.insert(k, string(r)?);
    }
    Ok(m)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Terminal {
    pub state: u8,
    pub time: i64,
    pub after: String,
    pub details: Fields,
}
impl Terminal {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if !(1..=3).contains(&self.state) || self.time <= 0 {
            return Err(CodecError::Bounds);
        }
        p.push(self.state);
        p.extend(self.time.to_be_bytes());
        text(p, &self.after)?;
        fields(p, &self.details)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            state: r.u8()?,
            time: r.u64()? as i64,
            after: string(r)?,
            details: values(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Run {
    pub run: Id,
    pub table: Id,
    pub operation: u8,
    pub started: i64,
    pub actor: String,
    pub mode: String,
    pub before: String,
    pub details: Fields,
    pub worker: bool,
    pub tenant: String,
    pub epoch: i64,
    pub previous: Id,
    pub terminal: Option<Terminal>,
}
impl Run {
    pub fn admission(&self) -> Result<Vec<u8>> {
        if self.run == ZERO
            || self.table == ZERO
            || self.operation >= 7
            || self.mode.is_empty()
            || self.started <= 0
            || self.worker != (self.detail("compaction_execution") == "WORKER")
            || self.tenant != self.detail("maintenance_tenant")
            || self.epoch
                != match self.details.get("lease_epoch") {
                    None => 0,
                    Some(v) => v.parse::<i64>().map_err(|_| CodecError::Bounds)?,
                }
            || self.worker
                && (self.operation > 1
                    || self.epoch <= 0
                    || self.tenant.is_empty()
                    || self.fence() <= 0
                    || self.detail("compaction_owner_id").is_empty()
                    || self.detail("compaction_owner_incarnation").is_empty()
                    || self.detail("lease_holder")
                        != format!(
                            "{}:{}",
                            self.detail("compaction_owner_id"),
                            super::compaction::uuid(&self.run)
                        ))
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        p.extend(self.run);
        p.extend(self.table);
        p.push(self.operation);
        p.extend(self.started.to_be_bytes());
        for s in [&self.actor, &self.mode, &self.before] {
            text(&mut p, s)?;
        }
        fields(&mut p, &self.details)?;
        Ok(p)
    }
    pub fn detail(&self, key: &str) -> &str {
        self.details.get(key).map_or("", String::as_str)
    }
    pub fn fence(&self) -> i64 {
        self.detail("compaction_execution_fence")
            .parse()
            .unwrap_or(0)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let run = id(r)?;
        let table = id(r)?;
        let operation = r.u8()?;
        let started = r.u64()? as i64;
        let actor = string(r)?;
        let mode = string(r)?;
        let before = string(r)?;
        let details = values(r)?;
        let worker = details
            .get("compaction_execution")
            .is_some_and(|s| s == "WORKER");
        let tenant = details
            .get("maintenance_tenant")
            .cloned()
            .unwrap_or_default();
        let epoch = match details.get("lease_epoch") {
            None => 0,
            Some(v) => v.parse::<i64>().map_err(|_| CodecError::Bounds)?,
        };
        Ok(Self {
            run,
            table,
            operation,
            started,
            actor,
            mode,
            before,
            details,
            worker,
            tenant,
            epoch,
            previous: ZERO,
            terminal: None,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Policy {
    pub table: Id,
    pub enabled: u8,
    pub retain: u64,
    pub orphan: u64,
    pub retention: u64,
    pub stable: u8,
    pub actor: String,
    pub time: i64,
}
impl Policy {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.table == ZERO
            || self.enabled > 127
            || self.retain == 0
            || self.retain > i32::MAX as u64
            || self.orphan < 86_400_000_000
            || self.retention < 86_400_000_000
            || self.stable > 1
            || self.time <= 0
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.table);
        p.push(self.enabled);
        p.extend(self.retain.to_be_bytes());
        p.extend(self.orphan.to_be_bytes());
        p.extend(self.retention.to_be_bytes());
        p.push(self.stable);
        text(p, &self.actor)?;
        p.extend(self.time.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            table: id(r)?,
            enabled: r.u8()?,
            retain: r.u64()?,
            orphan: r.u64()?,
            retention: r.u64()?,
            stable: r.u8()?,
            actor: string(r)?,
            time: r.u64()? as i64,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Default)]
pub struct Summary {
    pub table: Id,
    pub last: Id,
    pub worker: Id,
    pub pending: Id,
    pub operations: [Id; 7],
    pub terminal: [i64; 7],
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Run(Box<Run>),
    Policy(Policy),
    Summary(Box<Summary>),
    /// A metadata-only retirement proof is scoped to one exact successor fence.
    Worker(Id, Option<i64>),
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        match self {
            Self::Run(v) => run_key(g, &v.run),
            Self::Policy(v) => policy_key(g, &v.table),
            Self::Summary(v) => summary_key(g, &v.table),
            Self::Worker(v, _) => key(g, 101, v),
        }
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.key(1)?;
        match self {
            Self::Run(v) => {
                p.push(1);
                p.extend(v.admission()?);
                p.extend(v.previous);
                if v.previous == v.run {
                    return Err(CodecError::Inconsistent);
                }
                if let Some(t) = &v.terminal {
                    if t.time < v.started
                        || v.details.iter().any(|(k, v)| t.details.get(k) != Some(v))
                    {
                        return Err(CodecError::Inconsistent);
                    }
                    p.push(1);
                    t.append(p)?;
                } else {
                    p.push(0);
                }
            }
            Self::Policy(v) => {
                p.push(2);
                v.append(p)?;
            }
            Self::Summary(v) => {
                p.push(3);
                p.extend(v.table);
                p.extend(v.last);
                p.extend(v.worker);
                p.extend(v.pending);
                for i in v.operations {
                    p.extend(i);
                }
                for t in v.terminal {
                    p.extend(t.to_be_bytes());
                }
            }
            Self::Worker(run, fence) => {
                p.push(if fence.is_some() { 5 } else { 4 });
                p.extend(run);
                if let Some(token) = fence {
                    if *token <= 0 { return Err(CodecError::Bounds); }
                    p.extend(token.to_be_bytes());
                }
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let cell = match r.u8()? {
            1 => {
                let mut run = Run::read(r)?;
                run.previous = id(r)?;
                run.terminal = match r.u8()? {
                    1 => Some(Terminal::read(r)?),
                    0 => None,
                    _ => return Err(CodecError::Kind),
                };
                Self::Run(Box::new(run))
            }
            2 => Self::Policy(Policy::read(r)?),
            3 => {
                let mut summary = Summary {
                    table: id(r)?,
                    last: id(r)?,
                    worker: id(r)?,
                    pending: id(r)?,
                    ..Default::default()
                };
                for v in &mut summary.operations {
                    *v = id(r)?;
                }
                for t in &mut summary.terminal {
                    *t = r.u64()? as i64;
                }
                Self::Summary(Box::new(summary))
            }
            4 => Self::Worker(id(r)?, None),
            5 => Self::Worker(id(r)?, Some(r.u64()? as i64)),
            _ => return Err(CodecError::Kind),
        };
        cell.append(&mut Vec::new())?;
        Ok(cell)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Policy(Policy),
    Admit(Box<Run>),
    /// Evaluate only a governed Lance no-work outcome; never an object deletion grant.
    ProtectedBlob { run: Id, table: super::acl::TableIdentity, catalog_incarnation:String,
                    catalog_revision:u64, authorization_revision:u64 },
    Finish {
        run: Id,
        admission: Hash,
        terminal: Terminal,
        recovery: Option<i64>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub certificate: Hash,
    pub enrollment: u64,
    pub actor: String,
    pub incarnation: String,
    pub action: Action,
}
impl Intent {
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.certificate,
            Some(self.enrollment),
        )
    }
    pub fn digest(&self) -> Result<Hash> {
        let mut p = b"PANGROVA-META-TABLE-MAINTENANCE-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(sha256(&p))
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.certificate == [0; 32]
            || self.enrollment == 0
            || self.actor.is_empty()
            || self.incarnation.is_empty()
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        text(p, &self.actor)?;
        text(p, &self.incarnation)?;
        match &self.action {
            Action::Policy(v) => {
                p.push(1);
                v.append(p)?;
            }
            Action::Admit(v) => {
                if v.previous != ZERO || v.terminal.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                p.extend(v.admission()?);
            }
            Action::ProtectedBlob { run, table, catalog_incarnation, catalog_revision, authorization_revision } => {
                if *run==ZERO || catalog_incarnation.is_empty() || catalog_incarnation.len()>1024
                    || *catalog_revision == 0 || *authorization_revision == 0 {return Err(CodecError::Bounds)}
                p.push(6); p.extend(run); table.append(p)?; text(p,catalog_incarnation)?;
                p.extend(catalog_revision.to_be_bytes()); p.extend(authorization_revision.to_be_bytes());
            }
            Action::Finish {
                run,
                admission,
                terminal,
                recovery,
            } => {
                if *run == ZERO || *admission == [0; 32] || recovery.is_some_and(|fence| fence <= 0 || terminal.state != 2) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if recovery.is_some() { 5 } else { 3 });
                p.extend(run);
                p.extend(admission);
                terminal.append(p)?;
                if let Some(fence) = recovery { p.extend(fence.to_be_bytes()); }
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let v = Self {
            certificate: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            enrollment: r.u64()?,
            actor: string(r)?,
            incarnation: string(r)?,
            action: match r.u8()? {
                1 => Action::Policy(Policy::read(r)?),
                2 => Action::Admit(Box::new(Run::read(r)?)),
                6 => Action::ProtectedBlob { run:id(r)?,table:super::acl::TableIdentity::read(r)?,
                    catalog_incarnation:string(r)?,catalog_revision:r.u64()?,authorization_revision:r.u64()? },
                tag @ (3 | 5) => Action::Finish {
                    run: id(r)?,
                    admission: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                    terminal: Terminal::read(r)?,
                    recovery: if tag == 5 { Some(r.u64()? as i64) } else { None },
                },
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

#[derive(Clone, Debug)]
pub enum Query {
    Policy(Id),
    Run(Id),
    WorkerStatus(Id),
    Summary(Id),
    Expired(Option<Id>, u32),
    IndexCommits(Option<Id>, u32),
    IndexCommitHolder(super::indexing::build::Intent),
    TextCommitHolder([u8;16],super::indexing::build::Intent),
    NativeIndexRetirement(super::indexing::drop_work::Lookup),
    NativeIndexRetirementDiscovery(super::indexing::retire::discovery::Search),
    NativeIndexSealedAudit(super::indexing::retire::discovery::Audit),
}

#[cfg(test)]
mod tests;
