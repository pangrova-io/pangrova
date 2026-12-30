// SPDX-License-Identifier: Apache-2.0
//! One immutable Dataset definition and its ordered source claims. The logical version
//! and all physical holds have one revision and enter the snapshot together.
pub mod media;
use crate::{
    command::{framed, read_frame, InstantValue},
    index::Hash,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::session::{hash, require_hash},
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};
pub const TAG: u8 = 106;
const MAX_DOCUMENT: usize = 48 * 1024;
const MAX_INTENT: usize = 12 * 1024;
const MAX_HOLDS: usize = 16;

fn text(out: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    if s.trim().is_empty() || s.len() > 1024 || s == "*" || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(out, s.as_bytes())
}
fn string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Key {
    pub tenant: String,
    pub catalog: String,
    pub schema: String,
    pub dataset: String,
    pub version: u64,
}
impl Key {
    fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        for value in [&self.tenant, &self.catalog, &self.schema, &self.dataset] {
            text(out, value)?;
        }
        if self.version == 0 || self.version > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        out.extend(self.version.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: string(r)?,
            catalog: string(r)?,
            schema: string(r)?,
            dataset: string(r)?,
            version: r.u64()?,
        })
    }
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(generation)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        self.append(&mut p)?;
        Ok(p)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonHold {
    pub owner: String,
    pub table: [u8; 16],
    pub snapshot: u64,
    pub reference: [u8; 16],
    pub fingerprint: Hash,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Hold {
    pub source: String,
    pub identity: Hash,
    pub phase: u8,
    pub paimon: Option<PaimonHold>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Row {
    pub id: Key,
    pub principal: String,
    pub expires: InstantValue,
    pub document: Vec<u8>,
    pub holds: Vec<Hold>,
    pub intent: Vec<u8>,
    pub control: Control,
}
impl Row {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.id.key(generation)
    }
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        self.append(&mut out)?;
        Ok(out)
    }
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let start = out.len();
        out.push(1);
        self.id.append(out)?;
        text(out, &self.principal)?;
        self.expires.validate()?;
        self.expires.append(out);
        if self.document.is_empty()
            || self.document.len() > MAX_DOCUMENT
            || self.holds.len() > MAX_HOLDS
            || self.intent.len() > MAX_INTENT
            || (self.holds.is_empty() && !self.intent.is_empty())
        {
            return Err(CodecError::Bounds);
        }
        framed(out, &self.document)?;
        out.push(self.holds.len() as u8);
        let mut previous = "";
        let mut owners = std::collections::BTreeSet::new();
        for h in &self.holds {
            if previous >= h.source.as_str()
                || h.source.split('.').count() != 3
                || h.source.split('.').any(|s| s.trim().is_empty() || s == "*")
                || h.phase > 3
                || (h.phase == 0) != self.intent.is_empty()
            {
                return Err(CodecError::Inconsistent);
            }
            previous = &h.source;
            text(out, &h.source)?;
            require_hash(&h.identity)?;
            out.extend(h.identity);
            out.push(h.phase | if h.paimon.is_some() { 0x80 } else { 0 });
            if let Some(id) = &h.paimon {
                if id.table == [0; 16] || id.snapshot == 0 || id.snapshot > i64::MAX as u64
                    || id.reference == [0; 16] || !owners.insert(&id.owner)
                {
                    return Err(CodecError::Inconsistent);
                }
                require_hash(&id.fingerprint)?;
                text(out, &id.owner)?;
                out.extend(id.table);
                out.extend(id.snapshot.to_be_bytes());
                out.extend(id.reference);
                out.extend(id.fingerprint);
            }
        }
        framed(out, &self.intent)?;
        if !self.control.media.is_empty()
            && (self.holds.len() < 2
                || self
                    .control
                    .media
                    .iter()
                    .any(|(_, source)| !self.holds.iter().any(|hold| hold.source == *source)))
        {
            return Err(CodecError::Inconsistent);
        }
        self.control.append(out)?;
        if self.holds.iter().filter(|h| h.phase == 2).count() > 1
            || (self.control.stage != 0
                && self.control.stage < 5
                && (self.holds.is_empty() || self.holds.iter().any(|h| h.phase != 3)))
        {
            return Err(CodecError::Inconsistent);
        }
        if out.len() - start > 56 * 1024 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let id = Key::read(r)?;
        let principal = string(r)?;
        let expires = InstantValue::read(r)?;
        let document = read_frame(r, MAX_DOCUMENT)?;
        let n = r.u8()? as usize;
        if n > MAX_HOLDS {
            return Err(CodecError::Bounds);
        }
        let mut holds = Vec::with_capacity(n);
        for _ in 0..n {
            let source = string(r)?;
            let identity = hash(r)?;
            let tag = r.u8()?;
            let paimon = if tag & 0x80 == 0 {
                None
            } else {
                Some(PaimonHold {
                    owner: string(r)?,
                    table: r.take(16)?.try_into().map_err(|_| CodecError::Bounds)?,
                    snapshot: r.u64()?,
                    reference: r.take(16)?.try_into().map_err(|_| CodecError::Bounds)?,
                    fingerprint: hash(r)?,
                })
            };
            holds.push(Hold { source, identity, phase: tag & 0x7f, paimon });
        }
        let intent = read_frame(r, MAX_INTENT)?;
        let row = Self {
            id,
            principal,
            expires,
            document,
            holds,
            intent,
            control: Control::read(r)?,
        };
        row.canonical()?;
        Ok(row)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub certificate: Hash,
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    pub revision: u64,
    pub authorization_revision: u64,
    pub next: Row,
    pub build: Option<super::generation::Submission>,
    pub drain: Option<Vec<u8>>,
}
impl Command {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-TRAINING-DATASET-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).to_vec())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        if self.enrollment == 0
            || self.enrollment > i64::MAX as u64
            || self.revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        text(p, &self.coordinator)?;
        text(p, &self.incarnation)?;
        p.extend(self.revision.to_be_bytes());
        if (self.revision == 0) != (self.authorization_revision == 0)
            || self.authorization_revision > i64::MAX as u64
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.authorization_revision.to_be_bytes());
        self.next.append(p)?;
        if let Some(drain) = &self.drain {
            if self.build.is_some() || drain.is_empty() || drain.len() > 4096 {
                return Err(CodecError::Bounds);
            }
            p.push(2);
            return framed(p, drain);
        }
        p.push(u8::from(self.build.is_some()));
        if let Some(build) = &self.build {
            if build.job != self.next.control.job
                || build.execution_kind != "EXPORT"
                || build.tenant != self.next.id.tenant
                || build.principal != self.next.principal
            {
                return Err(CodecError::Inconsistent);
            }
            build.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let certificate = hash(r)?;
        let enrollment = r.u64()?;
        let coordinator = string(r)?;
        let incarnation = string(r)?;
        let revision = r.u64()?;
        let authorization_revision = r.u64()?;
        let next = Row::read(r)?;
        let (build, drain) = match r.u8()? {
            0 => (None, None),
            1 => (Some(super::generation::Submission::read(r)?), None),
            2 => (None, Some(read_frame(r, 4096)?)),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            certificate,
            enrollment,
            coordinator,
            incarnation,
            revision,
            authorization_revision,
            next,
            build,
            drain,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lease {
    pub id: String,
    pub principal: String,
    pub owner: String,
    pub incarnation: String,
    pub worker: String,
    pub worker_incarnation: String,
    pub fence: u64,
    pub expires: InstantValue,
    pub status: u8,
    pub identity: Hash,
    pub request: Vec<u8>,
}

impl Lease {
    /// The coordinator verifies transport and task admission first. The applied
    /// command binds the physical release to the same original lease.
    pub fn accepts_drain(&self, proof: &[u8]) -> bool {
        use meta_capability::original_v2::pangrova::protocol::v2::TaskReport;
        use prost::Message;
        let Ok(report) = TaskReport::decode(proof) else {
            return false;
        };
        let Some(a) = report.attempt.as_ref() else {
            return false;
        };
        let (Some(owner), Some(worker)) =
            (a.execution_owner.as_ref(), a.worker_execution_identity.as_ref())
        else {
            return false;
        };
        let selected = TaskReport {
            attempt: Some(a.clone()),
            execution_drain_state: report.execution_drain_state,
            ..Default::default()
        };
        !self.worker.is_empty()
            && selected.encode_to_vec() == proof
            && matches!(report.execution_drain_state, 1..=3)
            && a.query_or_job_id == self.id
            && !a.task_id.trim().is_empty()
            && a.stage_id == 0
            && a.partition_id == 0
            && a.attempt_id == 0
            && a.plan_epoch == 1
            && a.fencing_token == (1u64 << 32) + 1
            && owner.owner_id == self.owner
            && owner.owner_incarnation == self.incarnation
            && owner.fencing_token == self.fence
            && !worker.admission_domain_id.trim().is_empty()
            && worker.incarnation_id == self.worker_incarnation
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MediaStage {
    pub id: [u8; 16],
    pub updated_at: InstantValue,
    pub profile: [u8; 16],
    pub revision: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Control {
    // 0 acquiring, 1 snapshot, 2 exporting, 3 materialized, 4 failed, 5 releasing, 6 retired
    pub stage: u8,
    pub job: String,
    pub records: Vec<u8>,
    pub reads: Vec<Lease>,
    /// Paged declarations bind each immutable member to its exact source hold.
    pub media: Vec<(String, String)>,
    /// Physical revisions are shared across tenants and profiles.
    pub stages: Vec<MediaStage>,
    pub pins: Vec<Hash>,
    pub reservations: Vec<Hash>,
    pub publication: Option<media::Media>,
}
impl Control {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.stage > 6
            || self.records.len() > 48 * 1024
            || self.reads.len() > 64
            || (self.stage != 0 && self.records.is_empty())
            || (self.stage < 5 && (matches!(self.stage, 2..=4) == self.job.is_empty()))
        {
            return Err(CodecError::Inconsistent);
        }
        let custody = !self.pins.is_empty() || !self.reservations.is_empty();
        let tag = self.stage
            | if custody { 0x40 } else { 0 }
            | if self.publication.is_some() { 0x20 } else { 0 };
        if self.media.is_empty() {
            p.push(tag);
        } else {
            if self.media.len() > 4096 || self.records.is_empty() {
                return Err(CodecError::Bounds);
            }
            p.push(tag | 0x80);
            p.extend((self.media.len() as u16).to_be_bytes());
            let mut prior = "";
            for (member, source) in &self.media {
                if member.as_str() <= prior {
                    return Err(CodecError::Inconsistent);
                }
                text(p, member)?;
                text(p, source)?;
                prior = member;
            }
        }
        if self.stages.is_empty() != self.pins.is_empty() || self.stages.len() > 128 {
            return Err(CodecError::Inconsistent);
        }
        if custody {
            p.push(self.stages.len() as u8);
            let mut last = [0; 16];
            for item in &self.stages {
                if item.id <= last || item.profile == [0; 16] || item.revision == 0 {
                    return Err(CodecError::Inconsistent);
                }
                item.updated_at.validate()?;
                last = item.id;
                p.extend(item.id);
                item.updated_at.append(p);
                p.extend(item.profile);
                p.extend(item.revision.to_be_bytes());
            }
            if self.records.is_empty()
                || self.stage == 6 && !self.pins.is_empty()
                || !self.reservations.is_empty() && (self.stage < 5 || self.job.is_empty())
                || self
                    .pins
                    .iter()
                    .any(|id| self.reservations.binary_search(id).is_ok())
            {
                return Err(CodecError::Inconsistent);
            }
            for hashes in [&self.pins, &self.reservations] {
                if hashes.len() > 1024 || hashes.windows(2).any(|w| w[0] >= w[1]) {
                    return Err(CodecError::Bounds);
                }
                p.extend((hashes.len() as u16).to_be_bytes());
                for id in hashes {
                    require_hash(id)?;
                    p.extend(id);
                }
            }
        }
        if let Some(media) = &self.publication {
            if !matches!(self.stage, 1 | 5 | 6) || self.stage == 1 && self.stages.is_empty() {
                return Err(CodecError::Inconsistent);
            }
            media.append(p)?;
        }
        if self.job.is_empty() {
            p.extend([0, 0])
        } else {
            text(p, &self.job)?
        }
        framed(p, &self.records)?;
        p.push(self.reads.len() as u8);
        let mut last = "";
        for value in &self.reads {
            if last >= value.id.as_str()
                || value.fence == 0
                || value.fence > i64::MAX as u64
                || value.status > 3
                || !matches!(self.stage, 1 | 3 | 5 | 6)
                || self.stage == 6 && value.status != 3
            {
                return Err(CodecError::Inconsistent);
            }
            last = &value.id;
            for s in [
                &value.id,
                &value.principal,
                &value.owner,
                &value.incarnation,
            ] {
                text(p, s)?
            }
            if value.worker.is_empty() {
                if !value.worker_incarnation.is_empty() || self.stage == 3 {
                    return Err(CodecError::Inconsistent);
                }
                p.extend([0, 0, 0, 0]);
            } else {
                if self.stage == 1 {
                    return Err(CodecError::Inconsistent);
                }
                text(p, &value.worker)?;
                text(p, &value.worker_incarnation)?;
            }
            p.extend(value.fence.to_be_bytes());
            value.expires.validate()?;
            value.expires.append(p);
            p.push(value.status);
            require_hash(&value.identity)?;
            p.extend(value.identity);
            if value.request.is_empty()
                || value.request.len() > 12 * 1024
                || Sha256::digest(&value.request)[..] != value.identity
            {
                return Err(CodecError::Inconsistent);
            }
            framed(p, &value.request)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let stage = tag & 0x1f;
        let mut media = Vec::new();
        if tag & 0x80 != 0 {
            let count = r.u16()?;
            if !(1..=4096).contains(&count) {
                return Err(CodecError::Bounds);
            }
            for _ in 0..count {
                media.push((string(r)?, string(r)?));
            }
        }
        let mut stages = Vec::new();
        let mut pins = Vec::new();
        let mut reservations = Vec::new();
        if tag & 0x40 != 0 {
            let count = r.u8()?;
            if count > 128 {
                return Err(CodecError::Bounds);
            }
            for _ in 0..count {
                stages.push(MediaStage {
                    id: r.take(16)?.try_into().map_err(|_| CodecError::Bounds)?,
                    updated_at: InstantValue::read(r)?,
                    profile: r.take(16)?.try_into().map_err(|_| CodecError::Bounds)?,
                    revision: r.u64()?,
                });
            }
            for items in [&mut pins, &mut reservations] {
                let count = r.u16()?;
                if count > 1024 {
                    return Err(CodecError::Bounds);
                }
                for _ in 0..count {
                    items.push(hash(r)?);
                }
            }
            if pins.is_empty() && reservations.is_empty() {
                return Err(CodecError::Inconsistent);
            }
        }
        let publication = (tag & 0x20 != 0).then(|| media::Media::read(r)).transpose()?;
        let job = string(r)?;
        let records = read_frame(r, 48 * 1024)?;
        let count = r.u8()?;
        if count > 64 {
            return Err(CodecError::Bounds);
        }
        let mut reads = Vec::new();
        for _ in 0..count {
            reads.push(Lease {
                id: string(r)?,
                principal: string(r)?,
                owner: string(r)?,
                incarnation: string(r)?,
                worker: string(r)?,
                worker_incarnation: string(r)?,
                fence: r.u64()?,
                expires: InstantValue::read(r)?,
                status: r.u8()?,
                identity: hash(r)?,
                request: read_frame(r, 12 * 1024)?,
            });
        }
        Ok(Self {
            stage,
            job,
            records,
            media,
            stages,
            pins,
            reservations,
            publication,
            reads,
        })
    }
}

pub struct Observation {
    pub revision: u64,
    pub row: Row,
    pub read_authorized: bool,
    pub execution_retired: bool,
    pub authorization_revision: u64,
    pub lineage_available: bool,
    pub physical_read_authorized: bool,
    pub cancelled_receipt_count: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Selection {
    Exact(Key),
    PhysicalSnapshot(Key),
    Job(String, String),
    Read(String),
    PaimonOwner(String),
    Next(Option<Key>),
}
pub fn prefix(generation: u64, tag: u8) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(generation)?;
    p.extend([TAG, tag]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(p)
}
impl Selection {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Exact(k) | Self::PhysicalSnapshot(k) | Self::Next(Some(k)) => k.key(generation),
            Self::Next(None) => prefix(generation, 1),
            Self::Job(t, j) => {
                let mut p = prefix(generation, 2)?;
                text(&mut p, t)?;
                text(&mut p, j)?;
                Ok(p)
            }
            Self::PaimonOwner(owner) => {
                let mut p = prefix(generation, 6)?;
                text(&mut p, owner)?;
                Ok(p)
            }
            Self::Read(id) => {
                let mut p = prefix(generation, 3)?;
                text(&mut p, id)?;
                Ok(p)
            }
        }
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        self.key(1).map(|_| ())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Version(Row),
    Job(Key, String),
    Read(Key, String),
    PaimonOwner(Key, String),
    Pin(Key, Hash),
    Reservation(Key, Hash),
}

pub fn pin_prefix(generation: u64, id: &Hash) -> Result<Vec<u8>, CodecError> {
    object_key(generation, 4, id)
}

pub fn reservation_key(generation: u64, id: &Hash) -> Result<Vec<u8>, CodecError> {
    object_key(generation, 5, id)
}

fn object_key(generation: u64, tag: u8, id: &Hash) -> Result<Vec<u8>, CodecError> {
    require_hash(id)?;
    let mut p = prefix(generation, tag)?;
    p.extend(id);
    Ok(p)
}
impl Row {
    pub fn revision_indexes(&self) -> Vec<Cell> {
        let mut indexes = Vec::new();
        indexes.extend(self.holds.iter().filter_map(|h| {
            let version = h.paimon.as_ref()?;
            Some(Cell::PaimonOwner(self.id.clone(), version.owner.clone()))
        }));
        if !self.control.job.is_empty() {
            indexes.push(Cell::Job(self.id.clone(), self.control.job.clone()))
        }
        indexes.extend(
            self.control
                .reads
                .iter()
                .map(|l| Cell::Read(self.id.clone(), l.id.clone())),
        );
        indexes.extend(
            self.control
                .pins
                .iter()
                .map(|id| Cell::Pin(self.id.clone(), *id)),
        );
        indexes
    }

    pub fn indexes(&self) -> Vec<Cell> {
        let mut indexes = self.revision_indexes();
        indexes.extend(
            self.control
                .reservations
                .iter()
                .map(|id| Cell::Reservation(self.id.clone(), *id)),
        );
        indexes
    }
}
impl Cell {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Version(row) => row.key(generation),
            Self::Job(k, j) => Selection::Job(k.tenant.clone(), j.clone()).key(generation),
            Self::PaimonOwner(_, id) => Selection::PaimonOwner(id.clone()).key(generation),
            Self::Read(_, id) => Selection::Read(id.clone()).key(generation),
            Self::Pin(key, id) => {
                let mut p = pin_prefix(generation, id)?;
                key.append(&mut p)?;
                Ok(p)
            }
            Self::Reservation(_, id) => reservation_key(generation, id),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Version(row) => {
                p.push(1);
                row.append(p)
            }
            Self::Pin(k, id) | Self::Reservation(k, id) => {
                p.push(if matches!(self, Self::Pin(..)) { 4 } else { 5 });
                k.append(p)?;
                require_hash(id)?;
                p.extend(id);
                Ok(())
            }
            Self::PaimonOwner(k, id) => {
                p.push(6);
                k.append(p)?;
                text(p, id)
            }
            Self::Job(k, id) | Self::Read(k, id) => {
                p.push(if matches!(self, Self::Job(..)) { 2 } else { 3 });
                k.append(p)?;
                text(p, id)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Version(Row::read(r)?)),
            2 => Ok(Self::Job(Key::read(r)?, string(r)?)),
            3 => Ok(Self::Read(Key::read(r)?, string(r)?)),
            4 => Ok(Self::Pin(Key::read(r)?, hash(r)?)),
            5 => Ok(Self::Reservation(Key::read(r)?, hash(r)?)),
            6 => Ok(Self::PaimonOwner(Key::read(r)?, string(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}
