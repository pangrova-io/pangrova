// SPDX-License-Identifier: Apache-2.0
//! Discovery is an ordered prefix of the immutable selection. A rejection retains
//! its HEAD metadata without turning the rejected path into a discovered source.
use super::*;
use crate::source::publication::DdlExecutionOwner;

pub const QUEUE_TAG: u8 = 86;
pub const MAX_POLL: usize = 8;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Path {
    pub name: String,
    pub expected: Option<(String, u64)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Head {
    pub version: Option<String>,
    pub etag: String,
    pub size: u64,
}
impl Head {
    pub fn matches(&self, path: &Path) -> bool {
        self.version.as_ref().is_some_and(|v| {
            path.expected
                .as_ref()
                .is_none_or(|(id, size)| v == id && self.size == *size)
        })
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.size > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        if let Some(s) = &self.version {
            if s == "null" || s.len() > 4096 {
                return Err(CodecError::Bounds);
            }
            valid_named_text(s, 4096)?;
        }
        if !self.etag.is_empty() {
            valid_named_text(&self.etag, 4096)?;
        }
        if self.etag.len() > 4096 {
            return Err(CodecError::Bounds);
        }
        framed(p, self.version.as_deref().unwrap_or_default().as_bytes())?;
        framed(p, self.etag.as_bytes())?;
        p.extend(self.size.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let version = read_string(r, 4096, true)?;
        Ok(Self {
            version: (!version.is_empty()).then_some(version),
            etag: read_string(r, 4096, true)?,
            size: r.u64()?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Observe {
        ordinal: u16,
        head: Head,
        rejected: bool,
    },
    Seal,
    AbortCancelled,
    Defer,
    Reserve(Box<Preparation>, Hash),
    Redeem(Box<Preparation>, Hash),
    Finish(Box<Preparation>, Completion),
    Record(Box<Preparation>, Hash, CopyEvidence),
    Transfer(Box<Preparation>, Hash, Upload),
    Exact(Box<Preparation>, Hash, Box<exact::Command>),
    Freeze(Box<exact::Frozen>),
    FrozenRead(FrozenChange),
    NativeClaim(NativeClaim),
    AuthorizeNative(Hash),
    Retire(exact::Id, Hash),
    Bind(Binding),
    Start,
    Publish(Accepted),
    Stop,
    Intake(u16, Hash),
    Activate,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub fence: i64,
    pub action: Action,
}
impl Change {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let draft = matches!(self.action, Action::Intake(..) | Action::Activate);
        if self.fence < 0 || draft != (self.fence == 0) {
            return Err(CodecError::Bounds);
        }
        p.extend(self.fence.to_be_bytes());
        match &self.action {
            Action::Observe {
                ordinal,
                head,
                rejected,
            } => {
                p.push(if *rejected { 2 } else { 1 });
                p.extend(ordinal.to_be_bytes());
                head.append(p)?;
            }
            Action::Seal => p.push(3),
            Action::AbortCancelled => p.push(4),
            Action::Defer => p.push(5),
            Action::Reserve(v, nonce) | Action::Redeem(v, nonce) => {
                p.push(if matches!(self.action, Action::Reserve(..)) {
                    6
                } else {
                    7
                });
                v.append(p)?;
                require_hash(nonce)?;
                p.extend(nonce)
            }
            Action::Record(v, nonce, proof) => {
                p.push(9);
                v.append(p)?;
                require_hash(nonce)?;
                p.extend(nonce);
                proof.append(p)?;
            }
            Action::Exact(v, nonce, proof) => {
                p.push(17);
                v.append(p)?;
                require_hash(nonce)?;
                p.extend(nonce);
                proof.append(p)?;
            }
            Action::Transfer(v, nonce, upload) => {
                p.push(10);
                v.append(p)?;
                require_hash(nonce)?;
                p.extend(nonce);
                upload.append(p)?;
            }
            Action::Retire(candidate, digest) => {
                exact::owner(1, *candidate)?;
                require_hash(digest)?;
                p.push(19);
                p.extend(candidate);
                p.extend(digest);
            }
            Action::Freeze(f) => {
                p.push(18);
                f.append(p)?;
            }
            Action::AuthorizeNative(hash) => {
                require_hash(hash)?;
                p.push(22);
                p.extend(hash);
            }
            Action::NativeClaim(claim) => {
                p.push(21);
                p.extend(claim.bytes()?);
            }
            Action::FrozenRead(change) => {
                p.push(20);
                change.append(p)?;
            }
            Action::Bind(b) => {
                p.push(11);
                b.append(p)?;
            }
            Action::Start => p.push(12),
            Action::Publish(a) => {
                p.push(13);
                a.append(p)?;
            }
            Action::Stop => p.push(14),
            Action::Intake(total, digest) => {
                p.push(15);
                p.extend(total.to_be_bytes());
                require_hash(digest)?;
                p.extend(digest);
            }
            Action::Activate => p.push(16),
            Action::Finish(v, done) => {
                p.push(8);
                v.append(p)?;
                done.append(p, v)?;
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let fence = r.u64()? as i64;
        let action = match r.u8()? {
            kind @ (1 | 2) => Action::Observe {
                ordinal: r.u16()?,
                head: Head::read(r)?,
                rejected: kind == 2,
            },
            3 => Action::Seal,
            4 => Action::AbortCancelled,
            5 => Action::Defer,
            kind @ (6 | 7) => {
                let task = Box::new(Preparation::read(r)?);
                let nonce = hash(r)?;
                require_hash(&nonce)?;
                if kind == 6 {
                    Action::Reserve(task, nonce)
                } else {
                    Action::Redeem(task, nonce)
                }
            }
            10 => Action::Transfer(Box::new(Preparation::read(r)?), hash(r)?, Upload::read(r)?),
            11 => Action::Bind(Binding::read(r)?),
            12 => Action::Start,
            13 => Action::Publish(Accepted::read(r)?),
            14 => Action::Stop,
            15 => Action::Intake(r.u16()?, hash(r)?),
            16 => Action::Activate,
            18 => Action::Freeze(Box::new(exact::Frozen::read(r)?)),
            20 => Action::FrozenRead(FrozenChange::read(r)?),
            21 => Action::NativeClaim(NativeClaim::read(r)?),
            22 => {
                let key = hash(r)?;
                require_hash(&key)?;
                Action::AuthorizeNative(key)
            }
            19 => Action::Retire(id(r)?, hash(r)?),
            17 => Action::Exact(
                Box::new(Preparation::read(r)?),
                hash(r)?,
                Box::new(exact::Command::read(r)?),
            ),
            9 => {
                let task = Box::new(Preparation::read(r)?);
                let nonce = hash(r)?;
                require_hash(&nonce)?;
                Action::Record(task, nonce, CopyEvidence::read(r)?)
            }
            8 => {
                let task = Box::new(Preparation::read(r)?);
                let done = Completion::read(r, &task)?;
                Action::Finish(task, done)
            }
            _ => return Err(CodecError::Kind),
        };
        Ok(Self { fence, action })
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Default)]
pub struct Progress {
    /// Little-endian ordinal bitset over the immutable selection. No trailing zero bytes.
    pub joined: Vec<u8>,
    pub copied: Vec<u8>,
    pub lifecycle: Lifecycle,
    pub frozen_read: Option<FrozenRead>,
    pub native: Option<NativeClaim>,
    /// None on older records: never confuse an unknown dispatch with a proved unissued one.
    pub dispatch_authorized: Option<bool>,
    pub intake: Option<Intake>,
    pub open: Option<Open>,
    pub discovered: Vec<Head>,
    pub rejected: Option<Head>,
    pub sealed: Option<InstantValue>,
    pub aborted: bool,
}
impl Progress {
    pub fn joined(&self, ordinal: usize) -> bool {
        self.joined
            .get(ordinal / 8)
            .is_some_and(|byte| byte & (1 << (ordinal % 8)) != 0)
    }
    pub fn mark_joined(&mut self, ordinal: usize) -> Result<(), CodecError> {
        if self.sealed.is_none() || ordinal >= self.discovered.len() || self.joined(ordinal) {
            return Err(CodecError::Inconsistent);
        }
        if self.joined.len() <= ordinal / 8 {
            self.joined.resize(ordinal / 8 + 1, 0)
        }
        self.joined[ordinal / 8] |= 1 << (ordinal % 8);
        Ok(())
    }

    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        o: &Submission,
        cancelled: bool,
    ) -> Result<(), CodecError> {
        let n = self.discovered.len();
        if self.dispatch_authorized.is_some() && (self.native.is_none() || !self.lifecycle.started)
            || self.native.as_ref().is_some_and(|claim| {
                self.frozen_read.as_ref().is_none_or(|r| {
                    r.phase != 3 || r.issue.event != claim.read_event || r.issue.rows != claim.rows
                }) || self
                    .lifecycle
                    .binding
                    .as_ref()
                    .is_none_or(|b| b.child != id_text(&claim.child) || b.rows != claim.rows)
            })
            || self.frozen_read.as_ref().is_some_and(|read| {
                !o.exact
                    || self.sealed.is_none()
                    || self.open.is_some()
                    || read.issue.job != o.import_id
                    || self
                        .lifecycle
                        .binding
                        .as_ref()
                        .is_none_or(|b| b.rows != read.issue.rows)
                    || !(0..n).all(|i| self.joined(i))
            })
            || self.lifecycle != Lifecycle::default() && self.sealed.is_none()
            || n > o.paths.len()
            || (self.open.is_some() || !self.joined.is_empty()) && self.sealed.is_none()
            || !self.copied.is_empty() && self.sealed.is_none()
            || self.copied.len() > n.div_ceil(8)
            || self.copied.last() == Some(&0)
            || (n..self.copied.len() * 8).any(|i| self.copied(i))
            || (0..n).any(|i| self.joined(i) && !self.copied(i))
            || self.joined.len() > n.div_ceil(8)
            || self.joined.last() == Some(&0)
            || (n..self.joined.len() * 8).any(|i| self.joined(i))
            || self.aborted != (self.rejected.is_some() || self.aborted && cancelled)
            || self.sealed.is_some() && (self.aborted || n != o.paths.len())
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend((n as u16).to_be_bytes());
        for (head, path) in self.discovered.iter().zip(&o.paths) {
            if !head.matches(path) {
                return Err(CodecError::Inconsistent);
            }
            head.append(p)?;
        }
        if let Some(intake) = &self.intake {
            if cancelled
                || self.rejected.is_some()
                || self.aborted
                || n != 0
                || self.sealed.is_some()
                || !intake.valid(o.paths.len())
            {
                return Err(CodecError::Inconsistent);
            }
            p.push(19);
            return intake.append(p);
        }
        match &self.rejected {
            Some(head) => {
                if cancelled || o.paths.get(n).is_none_or(|path| head.matches(path)) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                head.append(p)?;
            }
            None if self.aborted => p.push(2),
            None => {
                if let Some(at) = self.sealed {
                    at.validate()?;
                    if at < o.stage_revision {
                        return Err(CodecError::Inconsistent);
                    }
                    let phase = 3
                        + u8::from(self.open.is_some())
                        + 2 * u8::from(!self.joined.is_empty())
                        + 4 * u8::from(!self.copied.is_empty())
                        + 8 * u8::from(self.lifecycle != Lifecycle::default());
                    p.push(if let Some(issued) = self.dispatch_authorized {
                        22 + u8::from(issued)
                    } else if self.native.is_some() {
                        21
                    } else if self.frozen_read.is_some() {
                        20
                    } else {
                        phase
                    });
                    at.append(p);
                    if !self.joined.is_empty() {
                        framed(p, &self.joined)?;
                    }
                    if !self.copied.is_empty() {
                        framed(p, &self.copied)?;
                    }
                    if let Some(active) = &self.open {
                        preparation_key(1, &o.import_id, &active.task)?;
                        require_hash(&active.nonce)?;
                        framed(p, active.task.as_bytes())?;
                        p.extend(active.nonce);
                        p.push(active.redeemed.into());
                    }
                    if self.lifecycle != Lifecycle::default() {
                        self.lifecycle.append(p, self, o, cancelled)?;
                    }
                    if let Some(read) = &self.frozen_read {
                        p.extend(read.bytes()?);
                    }
                    if let Some(native) = &self.native {
                        p.extend(native.bytes()?);
                    }
                } else {
                    p.push(0);
                }
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let n = r.u16()?;
        if n > 4096 {
            return Err(CodecError::Bounds);
        }
        let mut v = Self::default();
        for _ in 0..n {
            v.discovered.push(Head::read(r)?);
        }
        match r.u8()? {
            0 => {}
            1 => {
                v.aborted = true;
                v.rejected = Some(Head::read(r)?);
            }
            2 => v.aborted = true,
            19 => v.intake = Some(Intake::read(r)?),
            stored @ (3..=18 | 20..=23) => {
                let phase = if stored >= 20 { 17 } else { stored };
                v.sealed = Some(InstantValue::read(r)?);
                if (phase - 3) & 2 != 0 {
                    v.joined = read_frame(r, 512)?;
                    if v.joined.is_empty() {
                        return Err(CodecError::NonCanonical);
                    }
                }
                if (phase - 3) & 4 != 0 {
                    v.copied = read_frame(r, 512)?;
                    if v.copied.is_empty() {
                        return Err(CodecError::NonCanonical);
                    }
                }
                if (phase - 3) & 1 != 0 {
                    v.open = Some(Open {
                        task: text(r, 128)?,
                        nonce: hash(r)?,
                        redeemed: flag(r)?,
                    });
                }
                if (phase - 3) & 8 != 0 {
                    v.lifecycle = Lifecycle::read(r)?;
                }
                if stored >= 20 {
                    v.frozen_read = Some(FrozenRead::read(r)?);
                }
                v.dispatch_authorized = (stored >= 22).then_some(stored == 23);
                if stored >= 21 {
                    v.native = Some(NativeClaim::read(r)?);
                }
            }
            _ => return Err(CodecError::Kind),
        }
        Ok(v)
    }
}

pub fn execution(id: &[u8; 16]) -> String {
    format!("stage-import:{}", id_text(id))
}
impl Intent {
    pub fn owner(&self) -> Option<DdlExecutionOwner> {
        self.change
            .as_ref()
            .filter(|v| v.fence > 0)
            .map(|c| DdlExecutionOwner {
                execution_id: execution(&self.original.import_id),
                owner_id: self.coordinator.clone(),
                owner_incarnation: self.incarnation.clone(),
                fence: c.fence,
                coordinator_certificate_sha256: self.certificate,
                coordinator_enrollment_revision: self.enrollment,
            })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pending {
    pub exact: bool,
    pub revision: u64,
    pub id: [u8; 16],
}
impl Pending {
    pub fn prefix(g: u64, exact: bool) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([QUEUE_TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.push(exact.into());
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = Self::prefix(g, self.exact)?;
        p.extend(self.revision.to_be_bytes());
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.revision == 0 || self.revision > i64::MAX as u64 || self.id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.push(self.exact.into());
        p.extend(self.revision.to_be_bytes());
        p.extend(self.id);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            exact: flag(r)?,
            revision: positive(r)?,
            id: id(r)?,
        })
    }
}
impl Job {
    /// Issuance and publication still require their own current, fenced owner.
    pub fn pollable(&self, include_frozen_writes: bool) -> bool {
        if self.original.exact {
            include_frozen_writes || self.progress.lifecycle.binding.is_none()
        } else {
            !include_frozen_writes
        }
    }

    /// A freeze transfers work to the qualified writer. Keep the index until terminal.
    pub fn pending(&self, revision: u64) -> Option<Pending> {
        (self.progress.intake.is_none()
            && !self.progress.aborted
            && !self.progress.lifecycle.terminal())
        .then_some(Pending {
            exact: self.original.exact,
            revision,
            id: self.original.import_id,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Target {
    pub table: TableIdentity,
    pub table_id: [u8; 16],
    pub physical_table_id: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
}
impl Target {
    pub fn valid(&self) -> bool {
        self.table.append(&mut Vec::new()).is_ok()
            && self.table_id != [0; 16]
            && self.catalog_revision > 0
            && self.catalog_revision <= i64::MAX as u64
            && self.catalog_incarnation.len() <= 1024
            && valid_named_text(&self.catalog_incarnation, 1024).is_ok()
            && self.physical_table_id.len() <= 4096
            && valid_named_text(&self.physical_table_id, 4096).is_ok()
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Capture {
    pub target: Target,
    pub principal: String,
    pub acl: u64,
    pub dataset_uri: String,
}
impl Capture {
    pub fn valid(&self) -> bool {
        self.target.valid()
            && self.acl > 0
            && self.acl <= i64::MAX as u64
            && self.principal.len() <= 1024
            && valid_named_text(&self.principal, 1024).is_ok()
            && self.dataset_uri.len() <= 8192
            && valid_named_text(&self.dataset_uri, 8192).is_ok()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Work {
    Retained(Box<retained::Selection>),
    Directory(Box<directory::Query>),
    Copy(Box<CopyRequest>),
    CopyRecovery(Box<CopyOwner>),
    Expired(usize),
    Base(Box<Capture>),
    Lookup {
        tenant: String,
        principal: String,
        acl: u64,
        id: [u8; 16],
    },
    List {
        exact: bool,
        include_frozen_writes: bool,
        after: u64,
        limit: usize,
    },
    Owned {
        id: [u8; 16],
        coordinator: String,
        incarnation: String,
        fence: i64,
        task: Option<String>,
        nonce: Option<Hash>,
        discovery_only: bool,
        joined_result_only: bool,
        candidate: Option<[u8; 16]>,
        exact: Option<(u16, Option<u16>)>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub ids: Vec<[u8; 16]>,
    pub next: u64,
}
