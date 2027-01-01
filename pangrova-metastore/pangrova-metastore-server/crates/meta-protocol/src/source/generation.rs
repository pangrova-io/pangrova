// SPDX-License-Identifier: Apache-2.0
//! Generation submissions are immutable. A job, its dispatch spec, ordered
//! pages, idempotency and queue entries share one apply revision.
pub mod append;
pub mod control;
pub mod evidence;
pub mod lease;
pub mod multipart;
pub mod planning;
pub mod reader;
pub mod native_reader;
pub mod text_task;
pub mod ann_task;
pub mod dataset;
use crate::{
    command::{framed, read_frame},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::publication::DdlExecutionOwner,
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
pub use lease::Intent;
use meta_common::digest::sha256;
use std::collections::BTreeSet;
pub const TAG: u8 = 109;
type Hash = [u8; 32];
type Result<T> = std::result::Result<T, CodecError>;
const MAX_PAGES: usize = 4096;
const MAX_BLOB: usize = 448 * 1024;
pub const CHUNK: usize = 48 * 1024;
fn text(p: &mut Vec<u8>, s: &str) -> Result<()> {
    if s.trim().is_empty() || s.len() > 1024 || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn string(r: &mut Cursor<'_>) -> Result<String> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)
}
fn digest(r: &mut Cursor<'_>) -> Result<Hash> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn blob(p: &mut Vec<u8>, v: &[u8]) -> Result<()> {
    if v.is_empty() || v.len() > MAX_BLOB {
        return Err(CodecError::Bounds);
    }
    p.extend((v.len() as u32).to_be_bytes());
    p.extend(v);
    Ok(())
}
fn data(r: &mut Cursor<'_>) -> Result<Vec<u8>> {
    let n = r.u32()? as usize;
    if n == 0 || n > MAX_BLOB {
        return Err(CodecError::Bounds);
    }
    Ok(r.take(n)?.to_vec())
}
fn prefix(g: u64, kind: u8) -> Result<Vec<u8>> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.push(kind);
    Ok(p)
}
pub fn row_key(g: u64, tenant: &str, job: &str, part: u16) -> Result<Vec<u8>> {
    let mut p = prefix(g, 1)?;
    text(&mut p, tenant)?;
    text(&mut p, job)?;
    p.extend(part.to_be_bytes());
    Ok(p)
}
pub fn queue_prefix(g: u64, ready: bool) -> Result<Vec<u8>> {
    prefix(g, if ready { 5 } else { 4 })
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Access {
    pub catalog: String,
    pub schema: String,
    pub table: String,
    pub privilege: String,
}
impl Access {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        for s in [&self.catalog, &self.schema, &self.table, &self.privilege] {
            if s == "*" {
                return Err(CodecError::Inconsistent);
            }
            text(p, s)?
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            catalog: string(r)?,
            schema: string(r)?,
            table: string(r)?,
            privilege: string(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub id: String,
    pub stage: u32,
    pub partition: u32,
    pub ordinal: u32,
    pub attempts: u32,
    pub document: Vec<u8>,
}
impl Page {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        text(p, &self.id)?;
        if self.attempts == 0 {
            return Err(CodecError::Bounds);
        }
        for n in [self.stage, self.partition, self.ordinal, self.attempts] {
            if n > i32::MAX as u32 {
                return Err(CodecError::Bounds);
            }
            p.extend(n.to_be_bytes());
        }
        blob(p, &self.document)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            id: string(r)?,
            stage: r.u32()?,
            partition: r.u32()?,
            ordinal: r.u32()?,
            attempts: r.u32()?,
            document: data(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Submission {
    pub tenant: String,
    pub principal: String,
    pub job: String,
    pub artifact: String,
    pub generation: String,
    pub artifact_type: String,
    pub execution_kind: String,
    pub idempotency: String,
    pub dependency: Hash,
    pub created: u64,
    pub memory: u64,
    pub permissions: Vec<Access>,
    pub document: Vec<u8>,
    pub dispatch: Vec<u8>,
    pub pages: Vec<Page>,
}
impl Submission {
    /// Only original append-scoped BUILD and the ordinary tabular EXPORT can recover from final Native receipts.
    pub fn recoverable_publication(&self)->bool {
        self.execution_kind=="BUILD" && matches!(self.artifact_type.as_str(), "VECTOR_INDEX"|"TEXT_INDEX") && self.idempotency.starts_with("index-build:tenant-")
            || self.execution_kind=="EXPORT" || self.execution_kind=="BUILD" && self.artifact_type=="GENERATED_COLUMN_VALUES"
            && self.idempotency.starts_with(append::PREFIX)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        let start = p.len();
        let export = self.execution_kind == "EXPORT";
        if export != (self.artifact_type == "TABULAR_EXPORT")
            || export
                && (self.pages.is_empty()
                    || !["SELECT", "ALTER"]
                        .iter()
                        .all(|right| self.permissions.iter().any(|p| p.privilege == *right)))
        {
            return Err(CodecError::Inconsistent);
        }
        if self.principal == "*"
            || self.tenant == "*"
            || !matches!(self.execution_kind.as_str(), "EXPORT" | "BUILD")
            || self.dependency == [0; 32]
            || self.created == 0
            || self.memory == 0
            || self.created > i64::MAX as u64
            || self.memory > i64::MAX as u64
            || self.pages.len() > MAX_PAGES
            || !(1..=256).contains(&self.permissions.len())
        {
            return Err(CodecError::Bounds);
        }
        p.push(1);
        for s in [
            &self.tenant,
            &self.principal,
            &self.job,
            &self.artifact,
            &self.generation,
            &self.artifact_type,
            &self.execution_kind,
            &self.idempotency,
        ] {
            text(p, s)?
        }
        p.extend(self.dependency);
        p.extend(self.created.to_be_bytes());
        p.extend(self.memory.to_be_bytes());
        p.extend((self.permissions.len() as u16).to_be_bytes());
        for a in &self.permissions {
            a.append(p)?
        }
        blob(p, &self.document)?;
        blob(p, &self.dispatch)?;
        p.extend((self.pages.len() as u16).to_be_bytes());
        let mut ids = BTreeSet::new();
        let mut coordinates = BTreeSet::new();
        let mut ordinals = BTreeSet::new();
        for page in &self.pages {
            if !ids.insert(&page.id)
                || !ordinals.insert(page.ordinal)
                || !coordinates.insert((page.stage, page.partition))
            {
                return Err(CodecError::Inconsistent);
            }
            page.append(p)?
        }
        if p.len() - start > 448 * 1024 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            tenant: string(r)?,
            principal: string(r)?,
            job: string(r)?,
            artifact: string(r)?,
            generation: string(r)?,
            artifact_type: string(r)?,
            execution_kind: string(r)?,
            idempotency: string(r)?,
            dependency: digest(r)?,
            created: r.u64()?,
            memory: r.u64()?,
            permissions: {
                let n = r.u16()?;
                if n > 256 {
                    return Err(CodecError::Bounds);
                }
                (0..n).map(|_| Access::read(r)).collect::<Result<_>>()?
            },
            document: data(r)?,
            dispatch: data(r)?,
            pages: {
                let n = r.u16()?;
                if n as usize > MAX_PAGES {
                    return Err(CodecError::Bounds);
                }
                (0..n).map(|_| Page::read(r)).collect::<Result<_>>()?
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let v = Self::read(&mut Cursor::new(bytes))?;
        if v.canonical()? != bytes {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Binding {
    pub tenant: String,
    pub job: String,
    pub digest: Hash,
    pub total: u32,
}
impl Binding {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.digest == [0; 32] || self.total == 0 || self.total as usize > MAX_BLOB {
            return Err(CodecError::Bounds);
        }
        text(p, &self.tenant)?;
        text(p, &self.job)?;
        p.extend(self.digest);
        p.extend(self.total.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            tenant: string(r)?,
            job: string(r)?,
            digest: digest(r)?,
            total: r.u32()?,
        })
    }
    pub fn chunks(&self) -> u16 {
        (self.total as usize).div_ceil(CHUNK) as u16
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Record {
    Progress {
        claimed: u16,
        total: u16,
    },
    Leased(Box<lease::Lease>),
    Evidence(Box<evidence::Evidence>),
    Published(evidence::Publication),
    Control(control::State),
    Multipart(u16, multipart::Entry),
    Reported(evidence::Reported),
    AppendPin(append::Pin),
    Planning(Box<planning::Planned>),
    Reader(bool,Box<reader::Hold>),
    NativeIndexReader(bool, Box<native_reader::Hold>),
    Dataset(bool,Box<dataset::Hold>),
    Execution,
    Part(u16, Vec<u8>),
    Idempotency(String),
    Artifact(String, String),
    Queue {
        ready: bool,
        created: u64,
        memory: u64,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Cell {
    pub binding: Binding,
    pub record: Record,
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        let a = &self.binding;
        Ok(match &self.record {
            Record::Planning(v) => v.key(g)?,
            Record::NativeIndexReader(reverse,h)=>h.request.key(g,*reverse)?,
            Record::Reader(reverse,v) => v.key(g,a,*reverse)?,
            Record::Dataset(reverse,v)=>v.key(g,a,*reverse)?,
            Record::AppendPin(_) => append::Pin::key(g, &a.tenant, &a.job)?,
            Record::Reported(r) => evidence::Reported::key(g, a, r.created)?,
            Record::Progress { .. } => lease::progress_key(g, &a.tenant, &a.job)?,
            Record::Multipart(position, entry) => {
                let (ordinal, part) = entry.coordinates();
                multipart::key(g, a, *position, ordinal, part)?
            }
            Record::Control(_) => control::key(g, &a.tenant, &a.job)?,
            Record::Published(_) => evidence::publication_key(g, &a.tenant, &a.job)?,
            Record::Evidence(v) => evidence::evidence_key(g, &a.tenant, &a.job, v.position)?,
            Record::Leased(l) => lease::lease_key(g, &a.tenant, &a.job, l.position)?,
            Record::Execution => execution_key(g, execution_digest(&a.tenant, &a.job))?,
            Record::Part(n, _) => row_key(g, &a.tenant, &a.job, *n)?,
            Record::Idempotency(id) => append::slot_key(g, &a.tenant, id)?,
            Record::Artifact(artifact, generation) => {
                let mut p = prefix(g, 3)?;
                for s in [&a.tenant, artifact, generation] {
                    text(&mut p, s)?
                }
                p
            }
            Record::Queue { ready, created, .. } => Position {
                tenant: a.tenant.clone(),
                job: a.job.clone(),
                created: *created,
            }
            .key(g, *ready)?,
        })
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.binding.append(p)?;
        match &self.record {
            Record::Progress { claimed, total } => {
                if *claimed == 0 || claimed > total || usize::from(*total) > MAX_PAGES {
                    return Err(CodecError::Bounds);
                }
                p.push(7);
                p.extend(claimed.to_be_bytes());
                p.extend(total.to_be_bytes());
            }
            Record::Dataset(reverse,h)=>{p.push(if *reverse {23}else{22});h.append(p)?;}
            Record::Planning(v) => {p.push(15);v.append(p)?;}
            Record::NativeIndexReader(reverse,h)=>{p.push(match (h.request.text_reader,*reverse){(true,true)=>27,(true,false)=>26,(false,true)=>21,(false,false)=>20});h.append(p)?;}
            Record::Reader(reverse,v) => {
                let tag = match (v.grant_shape.is_some(), *reverse) { (false,false)=>16, (false,true)=>17, (true,false)=>18, (true,true)=>19 };
                p.push(tag);
                v.append(p)?;
                if let Some(shape) = v.grant_shape {p.extend(shape);}
            }
            Record::AppendPin(pin) => {
                p.push(14);
                p.extend(pin.canonical()?);
            }
            Record::Reported(r) => {
                p.push(if r.last_position.is_some() { 24 } else { 13 });
                r.append(p)?;
                if let Some(position) = r.last_position { p.extend(position.to_be_bytes()); }
            }
            Record::Multipart(n, v) => {
                p.push(12);
                p.extend(n.to_be_bytes());
                v.append(p)?;
            }
            Record::Control(v) => {
                p.push(if v.failure.is_some(){25}else{11});
                v.append(p)?;
                if let Some(f)=&v.failure {p.extend(f.position.to_be_bytes());p.extend(f.fence.to_be_bytes());p.extend(f.reported.to_be_bytes());}
            }
            Record::Published(v) => {
                p.push(10);
                v.append(p)?;
            }
            Record::Evidence(v) => {
                p.push(9);
                v.append(p)?;
            }
            Record::Leased(l) => {
                if l.fence == 0
                    || execution_selector(&l.owner.execution_id)
                        != Some(execution_digest(&self.binding.tenant, &self.binding.job))
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(8);
                l.append(p)?;
            }
            Record::Execution => p.push(6),
            Record::Part(n, bytes) => {
                let expected = (self.binding.total as usize)
                    .saturating_sub(CHUNK * (*n as usize))
                    .min(CHUNK);
                if bytes.is_empty() || bytes.len() != expected {
                    return Err(CodecError::Bounds);
                }
                p.push(1);
                p.extend(n.to_be_bytes());
                framed(p, bytes)?
            }
            Record::Idempotency(id) => {
                p.push(2);
                text(p, id)?
            }
            Record::Artifact(a, b) => {
                p.push(3);
                text(p, a)?;
                text(p, b)?
            }
            Record::Queue {
                ready,
                created,
                memory,
            } => {
                if *created == 0 || *memory == 0 {
                    return Err(CodecError::Bounds);
                }
                p.push(if *ready { 5 } else { 4 });
                p.extend(created.to_be_bytes());
                p.extend(memory.to_be_bytes());
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let binding = Binding::read(r)?;
        let record = match r.u8()? {
            7 => Record::Progress {
                claimed: r.u16()?,
                total: r.u16()?,
            },
            k @ (26|27)=>Record::NativeIndexReader(k==27,Box::new(native_reader::Hold::read_for(r,true)?)),
            k @ (20|21)=>Record::NativeIndexReader(k==21,Box::new(native_reader::Hold::read(r)?)),
            k @ (22|23)=>Record::Dataset(k==23,Box::new(dataset::Hold::read(r)?)),
            k @ (16|17|18|19) => {
                let mut hold = reader::Hold::read(r)?;
                if k >= 18 { hold.grant_shape = Some(digest(r)?); }
                Record::Reader(k == 17 || k == 19, Box::new(hold))
            },
            15 => Record::Planning(Box::new(planning::Planned::read(r)?)),
            14 => Record::AppendPin(append::Pin::read(r)?),
            k @ (13 | 24) => {
                let mut index = evidence::Reported::read(r)?;
                if k == 24 { index.last_position = Some(r.u16()?); }
                Record::Reported(index)
            }
            12 => Record::Multipart(r.u16()?, multipart::Entry::read(r)?),
            k @ (11|25) => {
                let mut state=control::State::read(r)?;
                if k==25 {state.failure=Some(control::Failure{position:r.u16()?,fence:r.u64()?,reported:r.u16()?});}
                Record::Control(state)
            },
            10 => Record::Published(evidence::Publication::read(r)?),
            9 => Record::Evidence(Box::new(evidence::Evidence::read(r)?)),
            8 => Record::Leased(Box::new(lease::Lease::read(r)?)),
            6 => Record::Execution,
            1 => Record::Part(r.u16()?, read_frame(r, CHUNK)?),
            2 => Record::Idempotency(string(r)?),
            3 => Record::Artifact(string(r)?, string(r)?),
            tag @ (4 | 5) => Record::Queue {
                ready: tag == 5,
                created: r.u64()?,
                memory: r.u64()?,
            },
            _ => return Err(CodecError::Kind),
        };
        let cell = Self { binding, record };
        cell.append(&mut Vec::new())?;
        Ok(cell)
    }
}
impl Submission {
    pub fn records(&self) -> Result<Vec<Cell>> {
        let bytes = self.canonical()?;
        let binding = Binding {
            tenant: self.tenant.clone(),
            job: self.job.clone(),
            digest: sha256(&bytes),
            total: bytes.len() as u32,
        };
        let mut rows = bytes
            .chunks(CHUNK)
            .enumerate()
            .map(|(i, v)| Cell {
                binding: binding.clone(),
                record: Record::Part(i as u16, v.to_vec()),
            })
            .collect::<Vec<_>>();
        for record in [
            Record::Execution,
            Record::Idempotency(self.idempotency.clone()),
            Record::Artifact(self.artifact.clone(), self.generation.clone()),
            Record::Queue {
                ready: self.pages.is_empty(),
                created: self.created,
                memory: self.memory,
            },
        ] {
            rows.push(Cell {
                binding: binding.clone(),
                record,
            })
        }
        Ok(rows)
    }
}

/// Standalone build admission requires an original accepted foreground statement.
/// Catalog exports can only enter through their parent publication transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Admission {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub revision: u64,
    pub submission: Submission,
}
impl Admission {
    pub fn statement_sha256(&self) -> Result<Hash> {
        let mut p = b"PANGROVA-META-GENERATION-SUBMISSION-V17\0".to_vec();
        self.submission.append(&mut p)?;
        Ok(sha256(&p))
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.revision == 0
            || self.acceptance == [0; 32]
            || self.submission.execution_kind != "BUILD"
            || self.submission.artifact_type == "TABULAR_EXPORT"
            || self.submission.idempotency.starts_with(append::PREFIX)
        {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        p.extend(self.acceptance);
        p.extend(self.revision.to_be_bytes());
        self.submission.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let v = Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: digest(r)?,
            revision: r.u64()?,
            submission: Submission::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Position {
    pub tenant: String,
    pub job: String,
    pub created: u64,
}
impl Position {
    pub fn key(&self, g: u64, ready: bool) -> Result<Vec<u8>> {
        if self.created == 0 || self.created > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let mut p = queue_prefix(g, ready)?;
        p.extend(self.created.to_be_bytes());
        text(&mut p, &self.tenant)?;
        text(&mut p, &self.job)?;
        Ok(p)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Query {
    Reader(Box<reader::Selection>),
    NativeIndexReader(Box<native_reader::Selection>),
    Dataset(Box<dataset::Selection>),
    DatasetLance(Box<dataset::LanceInput>),
    AppendTarget {
        tenant: String,
        origin: append::Origin,
    },
    Execution(Hash),
    Multipart {
        tenant: String,
        job: String,
        original: Hash,
        position: u16,
        fence: u64,
        epoch: u64,
        ordinal: u16,
        after: u16,
    },
    Completion {
        tenant: String,
        job: String,
        original: Hash,
        position: u16,
    },
    Exact {
        tenant: String,
        job: String,
    },
    Queue {
        ready: bool,
        limit: u32,
        memory: u64,
        after: Option<Position>,
    },
}
impl Query {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::NativeIndexReader(s)=>{s.canonical()?;}
            Self::Reader(s) => {s.validate()?;}
            Self::Dataset(s)=>{s.canonical()?;}
            Self::DatasetLance(s)=>{s.canonical()?;}
            Self::AppendTarget { tenant, origin } => {
                append::slot_key(1, tenant, &origin.slot()?)?;
            }

            Self::Completion {
                tenant,
                job,
                original,
                position,
            } => {
                if *original == [0; 32] || usize::from(*position) >= MAX_PAGES {
                    return Err(CodecError::Bounds);
                }
                evidence::evidence_key(1, tenant, job, *position)?;
            }
            Self::Multipart {
                tenant,
                job,
                original,
                position,
                fence,
                epoch,
                ordinal,
                after,
            } => {
                if *original == [0; 32]
                    || *fence == 0
                    || *epoch == 0
                    || usize::from(*position) >= MAX_PAGES
                    || *ordinal >= 1024
                    || *after > multipart::MAX_PARTS
                {
                    return Err(CodecError::Bounds);
                }
                row_key(1, tenant, job, 0)?;
            }
            Self::Execution(d) => {
                execution_key(1, *d)?;
            }
            Self::Exact { tenant, job } => {
                row_key(1, tenant, job, 0)?;
            }
            Self::Queue {
                ready,
                limit,
                memory,
                after,
            } => {
                if !(1..=128).contains(limit) || *memory == 0 || *memory > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                if let Some(pos) = after {
                    pos.key(1, *ready)?;
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Observation {
    pub reported: Option<(u32, u32, u64, crate::command::InstantValue)>,
    pub generated_publication:Option<Vec<u8>>,
    pub dataset_publication:Option<Vec<u8>>,
    pub native_index_reader:Option<Vec<u8>>,
    pub native_text_reader:Option<Vec<u8>>,
    pub generated_hold: Option<Vec<u8>>,
    pub original: Option<Vec<u8>>,
    pub grant: Option<([u8; 32], Vec<String>)>,
    pub next_page: Option<u32>,
    pub multipart: Option<(Vec<u8>, u64, Vec<String>)>,
    pub completion: Option<(lease::Lease, evidence::Evidence)>,
    pub publication: Option<(u64, evidence::Publication)>,
    pub cancelled: Option<crate::command::InstantValue>,
    pub failed:Option<(control::Failure,Hash,crate::command::InstantValue)>,
    pub candidates: Vec<(Position, Hash, u64)>,
    pub next: Option<Position>,
}
impl Binding {
    pub fn decode(&self, bytes: &[u8]) -> Result<Submission> {
        if self.total as usize != bytes.len() || sha256(bytes) != self.digest {
            return Err(CodecError::Inconsistent);
        }
        let submission = Submission::decode(bytes)?;
        if submission.job != self.job || submission.tenant != self.tenant {
            return Err(CodecError::Inconsistent);
        }
        Ok(submission)
    }
}

/// Identical framing to GenerationJobKey.executionId(), independent of local row encoding.
pub fn execution_digest(tenant: &str, job: &str) -> Hash {
    let mut bytes = Vec::new();
    for s in [tenant, job] {
        bytes.extend((s.len() as u32).to_be_bytes());
        bytes.extend(s.as_bytes());
    }
    sha256(&bytes)
}
pub fn execution_key(g: u64, hash: Hash) -> Result<Vec<u8>> {
    if hash == [0; 32] {
        return Err(CodecError::Inconsistent);
    }
    let mut p = prefix(g, 6)?;
    p.extend(hash);
    Ok(p)
}

pub const EXECUTION_PREFIX: &str = "artifact:";

pub fn execution_selector(execution: &str) -> Option<Hash> {
    let raw = execution.strip_prefix(EXECUTION_PREFIX)?;
    if raw.len() != 64
        || !raw
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return None;
    }
    let mut value = [0; 32];
    for (i, byte) in value.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[2 * i..2 * i + 2], 16).ok()?;
    }
    (value != [0; 32]).then_some(value)
}

#[cfg(test)]
mod tests;
