// SPDX-License-Identifier: Apache-2.0
//! A reservation grants one physical write. Only an acknowledged, verified
//! immutable version competes for a tenant-scoped content identity.
use super::*;
use prost::Message;

pub const TAG: u8 = 116;
const SINGLE: u64 = 8 * 1024 * 1024;
const MAX: u64 = 5 * 1024u64.pow(4);
pub const PART_PAGE: u16 = 32;
pub type Id = [u8; 16];
fn invalid() -> CodecError {
    CodecError::Inconsistent
}
fn check(v: bool) -> Result<(), CodecError> {
    v.then_some(()).ok_or_else(invalid)
}
fn put(p: &mut Vec<u8>, s: &str, limit: usize) -> Result<(), CodecError> {
    valid_named_text(s, limit)?;
    check(!s.trim().is_empty())?;
    framed(p, s.as_bytes())
}
fn optional(p: &mut Vec<u8>, s: &Option<String>) -> Result<(), CodecError> {
    p.push(s.is_some().into());
    if let Some(v) = s {
        put(p, v, 4096)?;
    }
    Ok(())
}
fn maybe(r: &mut Cursor<'_>) -> Result<Option<String>, CodecError> {
    flag(r)?.then(|| text(r, 4096)).transpose()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Target {
    pub id: Id,
    pub content: Hash,
    pub provider: u8,
    pub key: String,
}
impl Target {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.content)?;
        check(
            self.id != [0; 16]
                && matches!(self.provider, 1 | 2)
                && !self.key.contains(['%', '\\', '?', '#', ' '])
                && !self
                    .key
                    .split('/')
                    .any(|part| matches!(part, "" | "." | "..")),
        )?;
        p.extend(self.id);
        p.extend(self.content);
        p.push(self.provider);
        put(p, &self.key, 1024)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            id: id(r)?,
            content: hash(r)?,
            provider: r.u8()?,
            key: text(r, 1024)?,
        })
    }
    pub fn validate(&self, job: &Job, ordinal: usize) -> Result<u64, CodecError> {
        let size = job
            .progress
            .discovered
            .get(ordinal)
            .ok_or_else(invalid)?
            .size;
        let path = format!(
            "publications/{}/{}",
            encode_lower(&Sha256::digest(job.original.table.tenant.as_bytes())),
            id_text(&self.id)
        );
        check(
            job.original.exact
                && job.progress.sealed.is_some()
                && size <= MAX
                && (size > 0 || self.content == Hash::from(Sha256::digest([])))
                && self
                    .key
                    .strip_suffix(&path)
                    .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('/')),
        )?;
        Ok(size)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub target: Target,
    pub action: Step,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Step {
    Begin,
    Resume,
    Upload(String),
    Issue(u16),
    Part(u16, String),
    Freeze,
    Ack(String),
    Select(String, Hash),
    Retain(Late),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Late {
    Upload(String),
    Part(u16, String),
    Version(String),
}
impl Late {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Upload(v) => {
                p.push(1);
                put(p, v, 4096)
            }
            Self::Part(n, v) => {
                p.push(2);
                p.extend(n.to_be_bytes());
                put(p, v, 1024)
            }
            Self::Version(v) => {
                p.push(3);
                check(v != "null")?;
                put(p, v, 4096)
            }
        }
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Upload(text(r, 4096)?)),
            2 => Ok(Self::Part(r.u16()?, text(r, 1024)?)),
            3 => Ok(Self::Version(text(r, 4096)?)),
            _ => Err(invalid()),
        }
    }
}
impl Command {
    pub fn receipt_only(&self) -> bool {
        matches!(self.action, Step::Retain(_))
    }
}
impl Command {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.target.append(p)?;
        match &self.action {
            Step::Retain(v) => {
                p.push(9);
                v.append(p)?;
            }
            Step::Begin => p.push(1),
            Step::Resume => p.push(2),
            Step::Upload(u) => {
                p.push(3);
                put(p, u, 4096)?;
            }
            Step::Issue(n) => {
                p.push(4);
                p.extend(n.to_be_bytes());
            }
            Step::Part(n, etag) => {
                p.push(5);
                p.extend(n.to_be_bytes());
                put(p, etag, 1024)?;
            }
            Step::Freeze => p.push(6),
            Step::Ack(v) => {
                p.push(7);
                put(p, v, 4096)?;
            }
            Step::Select(v, sha) => {
                p.push(8);
                put(p, v, 4096)?;
                require_hash(sha)?;
                p.extend(sha);
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let target = Target::read(r)?;
        let action = match r.u8()? {
            9 => Step::Retain(Late::read(r)?),
            1 => Step::Begin,
            2 => Step::Resume,
            3 => Step::Upload(text(r, 4096)?),
            4 => Step::Issue(r.u16()?),
            5 => Step::Part(r.u16()?, text(r, 1024)?),
            6 => Step::Freeze,
            7 => Step::Ack(text(r, 4096)?),
            8 => Step::Select(text(r, 4096)?, hash(r)?),
            _ => return Err(invalid()),
        };
        Ok(Self { target, action })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Slot {
    pub job: Id,
    pub ordinal: u16,
    pub task: String,
    pub nonce: Hash,
    pub predecessors: Vec<String>,
    pub target: Target,
    pub upload: Option<String>,
    pub count: u16,
    pub pending: bool,
    pub frozen: bool,
    pub version: Option<String>,
    pub selected: bool,
    pub late: Option<Late>,
}
impl Slot {
    /// Both apply and snapshot recovery require a positively closed original
    /// task. A successful joined source already owns its terminal evidence.
    pub fn closed_predecessor(&self, id: &str, task: &Preparation) -> bool {
        task.import_id == self.job
            && task.ordinal == usize::from(self.ordinal)
            && task.task == id
            && !task.cleanup
            && task.completed.as_ref().is_some_and(|v| matches!(v.require(task), Ok(false)))
    }

    pub fn first(task: &Preparation, target: &Target, nonce: Hash) -> Result<Self, CodecError> {
        Ok(Self {
            job: task.import_id,
            ordinal: task.ordinal.try_into().map_err(|_| invalid())?,
            task: task.task.clone(),
            nonce,
            predecessors: vec![],
            target: target.clone(),
            upload: None,
            count: 0,
            pending: false,
            frozen: false,
            version: None,
            selected: false,
            late: None,
        })
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        preparation_key(1, &self.job, &self.task)?;
        check(
            self.ordinal < 4096
                && self.count <= 10000
                && (!self.selected || self.version.is_some())
                && self.version.as_deref() != Some("null"),
        )?;
        p.extend(self.job);
        p.extend(self.ordinal.to_be_bytes());
        put(p, &self.task, 128)?;
        require_hash(&self.nonce)?;
        p.extend(self.nonce);
        check(
            self.predecessors.len() <= 32
                && (self.predecessors.is_empty() || self.upload.is_some() || self.version.is_some()),
        )?;
        p.push(self.predecessors.len() as u8);
        for (i, task) in self.predecessors.iter().enumerate() {
            check(*task != self.task && !self.predecessors[..i].contains(task))?;
            preparation_key(1, &self.job, task)?;
            put(p, task, 128)?;
        }
        self.target.append(p)?;
        optional(p, &self.upload)?;
        p.extend(self.count.to_be_bytes());
        p.push(self.pending.into());
        p.push(self.frozen.into());
        optional(p, &self.version)?;
        p.push(self.selected.into());
        p.push(self.late.is_some().into());
        if let Some(v) = &self.late {
            v.append(p)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            job: id(r)?,
            ordinal: r.u16()?,
            task: text(r, 128)?,
            nonce: hash(r)?,
            predecessors: {
                let n = r.u8()?;
                check(n <= 32)?;
                (0..n).map(|_| text(r, 128)).collect::<Result<_, _>>()?
            },
            target: Target::read(r)?,
            upload: maybe(r)?,
            count: r.u16()?,
            pending: flag(r)?,
            frozen: flag(r)?,
            version: maybe(r)?,
            selected: flag(r)?,
            late: flag(r)?.then(|| Late::read(r)).transpose()?,
        })
    }
    pub fn parts(&self, job: &Job) -> Result<u16, CodecError> {
        check(self.job == job.original.import_id)?;
        let size = self.target.validate(job, usize::from(self.ordinal))?;
        let total = if size < SINGLE {
            0
        } else {
            size.div_ceil(SINGLE.max(size.div_ceil(10_000))) as u16
        };
        check(
            self.count <= total
                && (!self.pending || self.count < total)
                && (self.upload.is_some() && total > 0
                    || self.upload.is_none() && self.count == 0 && !self.pending && !self.frozen)
                && (!self.frozen || self.count == total)
                && (total == 0 || self.version.is_none() || self.frozen),
        )?;
        if let Some(v) = &self.late {
            check(
                !self.selected
                    && self.version.is_none()
                    && match v {
                        Late::Upload(_) => total > 0 && self.upload.is_none(),
                        Late::Part(n, _) => self.pending && *n == self.count + 1,
                        Late::Version(_) => total == 0 || self.frozen,
                    },
            )?;
        }
        Ok(total)
    }
    pub fn advance(
        &mut self,
        job: &Job,
        task: &Preparation,
        cmd: &Command,
    ) -> Result<(), CodecError> {
        let total = self.parts(job)?;
        check(
            self.target == cmd.target
                && task.import_id == self.job
                && task.ordinal == usize::from(self.ordinal)
                && (!self.selected || cmd.action == Step::Resume)
                && self.late.is_none()
                && (task.task == self.task || matches!(cmd.action, Step::Resume)),
        )?;
        match &cmd.action {
            Step::Retain(v) => self.late = Some(v.clone()),
            // A durable version may only be read back, even after selection.
            // An unacknowledged single PUT or frozen completion never resumes.
            Step::Resume
                if self.task != task.task
                    && !self.pending
                    && (self.version.is_some()
                        || total > 0 && self.upload.is_some() && !self.frozen) =>
            {
                check(!self.predecessors.contains(&task.task) && self.predecessors.len() < 32)?;
                self.predecessors
                    .push(std::mem::replace(&mut self.task, task.task.clone()));
            }
            Step::Upload(u) if total > 0 && self.upload.is_none() => self.upload = Some(u.clone()),
            Step::Issue(n)
                if self.upload.is_some()
                    && !self.pending
                    && *n == self.count + 1
                    && *n <= total =>
            {
                self.pending = true
            }
            Step::Part(n, _) if self.pending && *n == self.count + 1 => {
                self.pending = false;
                self.count = *n;
            }
            Step::Freeze if total > 0 && !self.frozen && self.count == total => self.frozen = true,
            Step::Ack(v)
                if (total == 0 || self.frozen) && self.version.is_none() && v != "null" =>
            {
                self.version = Some(v.clone())
            }
            Step::Select(v, digest)
                if self.version.as_ref() == Some(v) && *digest == self.target.content =>
            {
                self.selected = true
            }
            _ => return Err(invalid()),
        }
        self.parts(job)?;
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Winner {
    pub target: Target,
    pub version: String,
    pub scope: Hash,
}
impl Winner {
    /// Physical custody intentionally excludes profile names, tenant aliases and object sizes.
    /// The provider, backend scope, object key and version must match DatasetLedger.physical.
    pub fn physical(&self, backend: Hash) -> Result<Hash, CodecError> {
        check(
            matches!(self.target.provider, 1 | 2)
                && self.version.len() <= 1024
                && !self.version.contains(' ')
                && self.version != "null",
        )?;
        let mut h = Sha256::new();
        h.update(b"PANGROVA-OBJECT-CUSTODY-V17\0");
        h.update([self.target.provider]);
        h.update(backend);
        for v in [&self.target.key, &self.version] {
            h.update((v.len() as u32).to_be_bytes());
            h.update(v.as_bytes());
        }
        Ok(h.finalize().into())
    }

    pub fn from_slot(job: &Job, slot: &Slot) -> Result<Self, CodecError> {
        let size = slot.target.validate(job, usize::from(slot.ordinal))?;
        check(slot.selected && slot.job == job.original.import_id)?;
        let mut h = Sha256::new();
        h.update(b"PANGROVA-EXACT-WINNER-V17\0");
        h.update(Sha256::digest(job.original.table.tenant.as_bytes()));
        h.update(job.original.backend);
        h.update(slot.target.content);
        h.update(size.to_be_bytes());
        Ok(Self {
            target: slot.target.clone(),
            version: slot.version.clone().ok_or_else(invalid)?,
            scope: h.finalize().into(),
        })
    }
    pub fn matches(&self, expected: &Self) -> bool {
        self.scope == expected.scope
            && self.target.content == expected.target.content
            && self.target.provider == expected.target.provider
            && self
                .target
                .key
                .strip_suffix(&id_text(&self.target.id))
                .is_some_and(|prefix| {
                    expected
                        .target
                        .key
                        .strip_suffix(&id_text(&expected.target.id))
                        == Some(prefix)
                })
    }
    pub fn require_join(
        &self,
        task: &Preparation,
        done: &Completion,
        job: &Job,
    ) -> Result<(), CodecError> {
        use meta_capability::original_v2::pangrova::protocol::v2::SourcePreparationResult;
        check(done.require_source(task, job)?)?;
        let Completion::Joined(raw) = done else {
            return Err(invalid());
        };
        let source = SourcePreparationResult::decode(raw.as_slice())
            .map_err(|_| invalid())?
            .source
            .ok_or_else(invalid)?;
        let selected = source.exact_managed_publication.ok_or_else(invalid)?;
        let revision = selected.revision.ok_or_else(invalid)?;
        check(
            selected.publication_id == id_text(&self.target.id)
                && source.content_sha256 == encode_lower(&self.target.content)
                && revision.provider == i32::from(self.target.provider)
                && revision.object_key == self.target.key
                && revision.version_id == self.version,
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Audit(Box<reader::Audit>),
    Pin(Box<retained::Pin>),
    Slot(Slot),
    Frozen(Box<Frozen>),
    Owner(Id, Id, u16),
    /// Shares the one physical-version reservation key with Dataset media.
    Retirement(Id, Hash),
    Winner(Winner),
    Parts(Id, u16, Vec<String>),
}
fn prefix(g: u64, t: u8) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, t]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(p)
}
pub fn slot(g: u64, job: Id, n: u16) -> Result<Vec<u8>, CodecError> {
    check(job != [0; 16] && n < 4096)?;
    let mut p = prefix(g, 1)?;
    p.extend(job);
    p.extend(n.to_be_bytes());
    Ok(p)
}
pub fn owner(g: u64, id: Id) -> Result<Vec<u8>, CodecError> {
    check(id != [0; 16])?;
    let mut p = prefix(g, 2)?;
    p.extend(id);
    Ok(p)
}
pub fn winner(g: u64, key: Hash) -> Result<Vec<u8>, CodecError> {
    require_hash(&key)?;
    let mut p = prefix(g, 3)?;
    p.extend(key);
    Ok(p)
}
pub fn parts(g: u64, id: Id, index: u16) -> Result<Vec<u8>, CodecError> {
    check(id != [0; 16] && index <= 9999 / PART_PAGE)?;
    let mut p = prefix(g, 4)?;
    p.extend(id);
    p.extend(index.to_be_bytes());
    Ok(p)
}
pub fn audit(g: u64, event: Id) -> Result<Vec<u8>, CodecError> {
    check(event != [0; 16])?;
    let mut p = prefix(g, 8)?;
    p.extend(event);
    Ok(p)
}
pub fn pin(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, 7)?;
    put(&mut p, execution, 1024)?;
    Ok(p)
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Audit(a) => audit(g, a.window.event),
            Self::Pin(v) => pin(g, &v.selection.owner.execution_id),
            Self::Frozen(f) => f.key(g),
            Self::Retirement(_, digest) => crate::source::training::reservation_key(g, digest),
            Self::Slot(s) => slot(g, s.job, s.ordinal),
            Self::Owner(id, _, _) => owner(g, *id),
            Self::Winner(w) => winner(g, w.scope),
            Self::Parts(id, index, _) => parts(g, *id, *index),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.key(1)?;
        match self {
            Self::Slot(s) => {
                p.push(1);
                s.append(p)?;
            }
            Self::Audit(a) => {
                p.push(8);
                a.append(p)?;
            }
            Self::Pin(v) => {
                p.push(7);
                v.append(p)?;
            }
            Self::Retirement(candidate, digest) => {
                owner(1, *candidate)?;
                p.push(6);
                p.extend(candidate);
                p.extend(digest);
            }
            Self::Owner(candidate, job, n) => {
                slot(1, *job, *n)?;
                p.push(2);
                p.extend(candidate);
                p.extend(job);
                p.extend(n.to_be_bytes());
            }
            Self::Frozen(f) => {
                p.push(5);
                f.append(p)?;
            }
            Self::Winner(w) => {
                check(w.version != "null")?;
                p.push(3);
                w.target.append(p)?;
                put(p, &w.version, 4096)?;
                p.extend(w.scope);
            }
            Self::Parts(id, index, etags) => {
                check(!etags.is_empty() && etags.len() <= usize::from(PART_PAGE))?;
                p.push(4);
                p.extend(id);
                p.extend(index.to_be_bytes());
                p.push(etags.len() as u8);
                for etag in etags {
                    put(p, etag, 1024)?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            8 => Ok(Self::Audit(Box::new(reader::Audit::read(r)?))),
            7 => Ok(Self::Pin(Box::new(retained::Pin::read(r)?))),
            6 => Ok(Self::Retirement(id(r)?, hash(r)?)),
            5 => Ok(Self::Frozen(Box::new(Frozen::read(r)?))),
            1 => Ok(Self::Slot(Slot::read(r)?)),
            2 => Ok(Self::Owner(id(r)?, id(r)?, r.u16()?)),
            3 => Ok(Self::Winner(Winner {
                target: Target::read(r)?,
                version: text(r, 4096)?,
                scope: hash(r)?,
            })),
            4 => {
                let id = id(r)?;
                let index = r.u16()?;
                let count = r.u8()?;
                check(count > 0 && u16::from(count) <= PART_PAGE)?;
                let tags = (0..count)
                    .map(|_| text(r, 1024))
                    .collect::<Result<_, _>>()?;
                Ok(Self::Parts(id, index, tags))
            }
            _ => Err(invalid()),
        }
    }
}
pub fn projection(
    s: &Slot,
    selected: Option<&Winner>,
    tags: &[String],
) -> Result<Vec<u8>, CodecError> {
    let mut p = vec![1];
    s.append(&mut p)?;
    if let Some(w) = selected {
        w.target.append(&mut p)?;
        put(&mut p, &w.version, 4096)?;
    }
    check(tags.len() <= usize::from(PART_PAGE))?;
    p.push(tags.len() as u8);
    for tag in tags {
        put(&mut p, tag, 1024)?;
    }
    Ok(p)
}

/// An exact freeze seals references, not a child acceptance or a storage grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frozen {
    pub job: Id,
    pub binding: Binding,
    pub generation: Id,
    pub locators: Vec<String>,
}
impl Frozen {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        frozen(g, self.job)
    }
    pub fn bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(p)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let start = p.len();
        check(
            self.job != [0; 16]
                && self.generation != [0; 16]
                && (1..=4096).contains(&self.locators.len()),
        )?;
        p.extend(self.job);
        self.binding.append(p)?;
        p.extend(self.generation);
        p.extend((self.locators.len() as u16).to_be_bytes());
        for locator in &self.locators {
            put(p, locator, 512)?;
            check(p.len() - start <= 48 * 1024)?;
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let job = id(r)?;
        let binding = Binding::read(r)?;
        let generation = id(r)?;
        let count = r.u16()?;
        check((1..=4096).contains(&count))?;
        let locators = (0..count).map(|_| text(r, 512)).collect::<Result<_, _>>()?;
        Ok(Self {
            job,
            binding,
            generation,
            locators,
        })
    }
    pub fn require_job(&self, job: &Job) -> Result<(), CodecError> {
        check(
            job.original.exact
                && job.original.import_id == self.job
                && job.progress.lifecycle.binding.as_ref() == Some(&self.binding)
                && self.locators.len() == job.original.paths.len(),
        )
    }
}
pub fn frozen(g: u64, job: Id) -> Result<Vec<u8>, CodecError> {
    check(job != [0; 16])?;
    let mut p = prefix(g, 5)?;
    p.extend(job);
    Ok(p)
}
impl Frozen {
    pub fn require_locator(&self, job: &Job, n: usize, w: &Winner) -> Result<(), CodecError> {
        let start = format!(
            "pangrova-blob://exact/{}/{}/{}/",
            encode_lower(&Sha256::digest(job.original.table.tenant.as_bytes())),
            id_text(&w.target.id),
            id_text(&self.generation)
        );
        let suffix = format!("/{}", encode_lower(&w.target.content));
        let secret = self
            .locators
            .get(n)
            .and_then(|s| s.strip_prefix(&start))
            .and_then(|s| s.strip_suffix(&suffix))
            .ok_or_else(invalid)?;
        check(
            secret.len() == 64
                && secret
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')),
        )
    }
}
