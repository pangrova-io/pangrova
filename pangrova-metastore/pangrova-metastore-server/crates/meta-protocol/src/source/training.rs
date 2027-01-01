// SPDX-License-Identifier: Apache-2.0
//! One immutable Dataset definition and its ordered source claims. The logical version
//! and all physical holds have one revision and enter the snapshot together.
pub mod media;
pub mod ordinary;
pub mod history;
pub mod lance;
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
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        for value in [&self.tenant, &self.catalog, &self.schema, &self.dataset] {
            text(out, value)?;
        }
        if self.version == 0 || self.version > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        out.extend(self.version.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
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
pub struct IcebergHold {
    pub owner:String, pub table:[u8;16], pub snapshot:u64, pub incarnation:String,
    pub catalog_revision:u64, pub declaration:Hash, pub catalog:Hash, pub read:Hash, pub targets:Vec<String>,
}
/// Original ordinary Lance SDK selector from the business Dataset definition. Not a read grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LanceHold {
    /// Only an atomic pin of a validated ordinary S3 head sets this bit.
    pub co_located: bool,
    pub owner: String,
    pub physical_id: String,
    pub snapshot: u64,
    pub membership: Hash,
    pub manifest: Hash,
    pub schema: Hash,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Hold {
    pub source: String,
    pub identity: Hash,
    pub phase: u8,
    pub paimon: Option<PaimonHold>,
    pub iceberg: Option<IcebergHold>,
    pub lance: Option<LanceHold>,
    pub ordinary: Option<Box<ordinary::OriginalRequest>>,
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
            if [h.paimon.is_some(), h.iceberg.is_some(), h.lance.is_some(), h.ordinary.is_some()].into_iter().filter(|v| *v).count() > 1 {return Err(CodecError::Inconsistent);}
            out.push(h.phase | if h.paimon.is_some() { 0x80 } else if let Some(id)=&h.iceberg {if id.targets.is_empty(){0x40}else{0x60}} else if let Some(l) = &h.lance {if l.co_located {0xc0} else {0x20}} else if h.ordinary.is_some() {0xa0} else { 0 });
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
            if let Some(id) = &h.iceberg {
                if id.table == [0;16] || id.snapshot == 0 || id.snapshot > i64::MAX as u64
                    || id.catalog_revision == 0 || id.catalog_revision > i64::MAX as u64 || !owners.insert(&id.owner) {
                    return Err(CodecError::Inconsistent);
                }
                text(out,&id.owner)?;out.extend(id.table);out.extend(id.snapshot.to_be_bytes());
                text(out,&id.incarnation)?;out.extend(id.catalog_revision.to_be_bytes());
                for d in [id.declaration,id.catalog,id.read] {require_hash(&d)?;out.extend(d);}
                if !id.targets.is_empty(){
                    if id.targets.len()>256 || id.targets.windows(2).any(|w|w[0]>=w[1]) {return Err(CodecError::Bounds)}
                    out.extend((id.targets.len() as u16).to_be_bytes());for name in &id.targets {text(out,name)?;}
                }
            }
            if let Some(id) = &h.ordinary {
                if !owners.insert(&id.owner) { return Err(CodecError::Inconsistent); }
                id.append(out)?;
            }
            if let Some(id) = &h.lance {
                if id.co_located && (h.phase != 3 || history::is_history(self)) {
                    return Err(CodecError::Inconsistent);
                }
                if id.snapshot == 0 || id.snapshot > i64::MAX as u64 || !owners.insert(&id.owner) {
                    return Err(CodecError::Inconsistent);
                }
                text(out, &id.owner)?;
                text(out, &id.physical_id)?;
                out.extend(id.snapshot.to_be_bytes());
                for digest in [id.membership, id.manifest, id.schema] { require_hash(&digest)?; out.extend(digest); }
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
            if !matches!(tag & 0xe0, 0 | 0x20 | 0x40 | 0x60 | 0x80 | 0xa0 | 0xc0) {return Err(CodecError::Inconsistent);}
            let paimon = if tag & 0xe0 != 0x80 {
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
            let iceberg=if !matches!(tag & 0xe0, 0x40 | 0x60) {None} else {Some(IcebergHold{
                owner:string(r)?,table:r.take(16)?.try_into().map_err(|_|CodecError::Bounds)?,
                snapshot:r.u64()?,incarnation:string(r)?,catalog_revision:r.u64()?,
                declaration:hash(r)?,catalog:hash(r)?,read:hash(r)?,
                targets:if tag & 0x20==0 {Vec::new()}else{let n=r.u16()?;if n==0||n>256{return Err(CodecError::Bounds)}
                  (0..n).map(|_|string(r)).collect::<Result<Vec<_>,_>>()?}})};
            let lance = if matches!(tag & 0xe0, 0x20 | 0xc0) {
                Some(LanceHold { co_located: tag & 0xe0 == 0xc0, owner: string(r)?, physical_id: string(r)?, snapshot: r.u64()?,
                    membership: hash(r)?, manifest: hash(r)?, schema: hash(r)? })
            } else { None };
            let ordinary = if tag & 0xe0 == 0xa0 {Some(Box::new(ordinary::OriginalRequest::read(r)?))} else {None};
            holds.push(Hold { source, identity, phase: tag & 0x1f, paimon, iceberg, lance, ordinary });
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
    pub export_release_claimed: bool,
}
impl Control {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.stage > 6 || self.export_release_claimed && (self.stage<5 || self.job.is_empty())
            || self.records.len() > 48 * 1024
            || self.reads.len() > 64
            || (self.stage != 0 && self.records.is_empty())
            || (self.stage < 5 && (matches!(self.stage, 2..=4) == self.job.is_empty()))
        {
            return Err(CodecError::Inconsistent);
        }
        let custody = !self.pins.is_empty() || !self.reservations.is_empty();
        let tag = self.stage
            | if self.export_release_claimed {0x10} else {0}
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
        let stage = tag & 0x0f;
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
            export_release_claimed:tag & 0x10 != 0,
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
    pub failed_receipt_count: Option<u32>,
    pub published_export_drained: bool,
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

/// Frozen by the server from the actual committed append during Dataset CREATE.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergOriginal {
    pub dataset:Key,pub source:String,pub hold:Hash,pub work:crate::managed::iceberg::GeneratedWork,
    pub metadata:Hash,pub grant_shape:Hash,pub authorization_revision:u64,
}
impl IcebergOriginal {
    pub fn key_for(g:u64,dataset:&Key,source:&str)->Result<Vec<u8>,CodecError>{
        let mut key=prefix(g,7)?;dataset.append(&mut key)?;text(&mut key,source)?;Ok(key)
    }
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        if self.dataset.tenant!=self.work.tenant || self.authorization_revision==0
            || self.authorization_revision>i64::MAX as u64{return Err(CodecError::Inconsistent)}
        self.dataset.append(p)?;text(p,&self.source)?;require_hash(&self.hold)?;p.extend(self.hold);
        self.work.append(p)?;require_hash(&self.metadata)?;require_hash(&self.grant_shape)?;
        p.extend(self.metadata);p.extend(self.grant_shape);p.extend(self.authorization_revision.to_be_bytes());Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        Ok(Self{dataset:Key::read(r)?,source:string(r)?,hold:hash(r)?,work:crate::managed::iceberg::GeneratedWork::read(r)?,
            metadata:hash(r)?,grant_shape:hash(r)?,authorization_revision:r.u64()?})
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Version(Row),
    IcebergOriginal(Box<IcebergOriginal>),
    OrdinaryIceberg(Box<ordinary::Receipt>),
    OrdinaryIcebergHold(Box<ordinary::Receipt>),
    Job(Key, String),
    Read(Key, String),
    PaimonOwner(Key, String),
    LanceOwner(Key, Hash, Hash),
    Pin(Key, Hash),
    Reservation(Key, Hash),
}

/// A namespace change must not detach a live Dataset from its physical publication.
/// Multiple versions and multiple Datasets can protect one table concurrently.
fn lance_source(tenant: &str, source: &str, physical_id: &str) -> Hash {
    let mut digest = Sha256::new();
    digest.update(b"pangrova-training-lance-source-v1\0");
    for field in [tenant, source, physical_id] {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field.as_bytes());
    }
    digest.finalize().into()
}

pub fn lance_owner_prefix(generation: u64, tenant: &str, source: &str, physical_id: &str)
    -> Result<Vec<u8>, CodecError>
{
    object_key(generation, 10, &lance_source(tenant, source, physical_id))
}

fn lance_owner(key: &Key, hold: &Hold) -> Option<Cell> {
    let original = hold.lance.as_ref().filter(|h| h.co_located)?;
    let source = lance_source(&key.tenant, &hold.source, &original.physical_id);
    let mut member = Sha256::new();
    member.update(b"pangrova-training-lance-member-v1\0");
    member.update(source);
    member.update(hold.identity);
    member.update(original.snapshot.to_be_bytes());
    member.update(original.membership);
    member.update(original.manifest);
    member.update(original.schema);
    member.update(original.owner.as_bytes());
    Some(Cell::LanceOwner(key.clone(), source, member.finalize().into()))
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
    /// Reopening a source must not materialize unrelated lease, artifact and job indexes.
    pub fn lance_owners(&self) -> impl Iterator<Item = Cell> + '_ {
        // Closing admission (stage 5) is not a release. Only final retirement drops the index.
        self.holds.iter().filter(move |_| self.control.stage != 6)
            .filter_map(move |hold| lance_owner(&self.id, hold))
    }

    pub fn revision_indexes(&self) -> Vec<Cell> {
        let mut indexes: Vec<_> = self.lance_owners().collect();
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
            Self::OrdinaryIceberg(v) => v.key(generation, false),
            Self::OrdinaryIcebergHold(v) => v.key(generation, true),
            Self::IcebergOriginal(v)=>IcebergOriginal::key_for(generation,&v.dataset,&v.source),
            Self::Job(k, j) => Selection::Job(k.tenant.clone(), j.clone()).key(generation),
            Self::LanceOwner(key, source, member) => {
                let mut p = object_key(generation, 10, source)?;
                key.append(&mut p)?;
                require_hash(member)?;
                p.extend(member);
                Ok(p)
            }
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
            Self::IcebergOriginal(v)=>{p.push(7);v.append(p)},
            Self::OrdinaryIceberg(v) | Self::OrdinaryIcebergHold(v) => {
                p.push(if matches!(self, Self::OrdinaryIceberg(..)) { 8 } else { 9 });
                v.append(p)
            }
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
            Self::LanceOwner(k, source, member) => {
                p.push(10);
                k.append(p)?;
                require_hash(source)?;
                require_hash(member)?;
                p.extend(source);
                p.extend(member);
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
            7 => Ok(Self::IcebergOriginal(Box::new(IcebergOriginal::read(r)?))),
            8 => Ok(Self::OrdinaryIceberg(Box::new(ordinary::Receipt::read(r)?))),
            9 => Ok(Self::OrdinaryIcebergHold(Box::new(ordinary::Receipt::read(r)?))),
            10 => Ok(Self::LanceOwner(Key::read(r)?, hash(r)?, hash(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}

#[cfg(test)]
mod iceberg_hold_tests {
    use super::*;

    #[test]
    fn ordinary_lance_hold_is_exactly_the_java_bytes_and_not_an_iceberg_or_paimon() {
        let mut row=Row {id:Key{tenant:"team".into(),catalog:"lab".into(),schema:"measurements".into(),dataset:"samples".into(),version:1},
            principal:"owner".into(),expires:InstantValue{epoch_second:100,nano:0},document:vec![1],
            holds:vec![Hold{source:"raw.lab.files".into(),identity:[2;32],phase:3,paimon:None,iceberg:None,ordinary:None,
                lance:Some(LanceHold{co_located:false,owner:"dataset-source-owner".into(),physical_id:"physical-123".into(),snapshot:7,
                    membership:[5;32],manifest:[6;32],schema:[8;32]})}],intent:b"original".to_vec(),control:Control::default()};
        let bytes=row.canonical().unwrap();
        assert_eq!(meta_common::hex::encode_lower(&meta_common::digest::sha256(&bytes)),
            "d136f55c0145df7dbe4c645aff67d5dc2f5f31dff5ed9c0bb4a7d6d36fd0951b");
        let mut r=Cursor::new(&bytes); assert_eq!(Row::read(&mut r).unwrap(),row); r.finish().unwrap();
        let mut local = row.clone();
        local.holds[0].lance.as_mut().unwrap().co_located = true;
        let pinned = local.canonical().unwrap();
        assert_eq!(pinned.len(), bytes.len());
        let differences: Vec<_> = pinned.iter().copied().zip(bytes.iter().copied())
            .filter(|(new, old)| new != old).collect();
        assert_eq!(differences, vec![(0xc3, 0x23)]);
        let mut r = Cursor::new(&pinned);
        assert_eq!(Row::read(&mut r).unwrap(), local);
        r.finish().unwrap();
        let owner = local.revision_indexes().pop().unwrap();
        let mut encoded = Vec::new();
        owner.append(&mut encoded).unwrap();
        let mut r = Cursor::new(&encoded);
        assert_eq!(Cell::read(&mut r).unwrap(), owner);
        r.finish().unwrap();
        local.holds[0].phase = 2;
        assert!(local.canonical().is_err());
        row.holds[0].paimon=Some(PaimonHold{owner:"other".into(),table:[1;16],snapshot:1,reference:[1;16],fingerprint:[2;32]});
        assert!(row.canonical().is_err());
    }

    #[test]
    fn dataset_generated_source_matches_java_and_can_never_alias_a_paimon_source() {
        let original=IcebergHold{owner:"dataset-source-owner".into(),table:[3;16],snapshot:902,
            incarnation:"catalog-instance".into(),catalog_revision:7,declaration:[5;32],catalog:[6;32],read:[8;32],targets:vec![]};
        let mut row=Row {id:Key{tenant:"team".into(),catalog:"lab".into(),schema:"measurements".into(),dataset:"samples".into(),version:1},
            principal:"owner".into(),expires:InstantValue{epoch_second:100,nano:0},document:vec![1],
            holds:vec![Hold{source:"raw.lab.files".into(),identity:[2;32],phase:0,paimon:None,iceberg:Some(original),lance:None,ordinary:None}],intent:vec![],control:Control::default()};
        let bytes=row.canonical().unwrap();
        assert_eq!(meta_common::digest::sha256(&bytes).iter().map(|v|format!("{v:02x}")).collect::<String>(),
            "c35bb00219a8fea057105b6300b73aa16b20495b0fa87d006b0a98b95e1bba68");
        let mut r=Cursor::new(&bytes);
        assert_eq!(Row::read(&mut r).unwrap(),row);
        r.finish().unwrap();
        row.holds[0].phase=3;row.intent=b"original".to_vec();
        let ice=row.holds[0].iceberg.as_mut().unwrap();ice.targets=vec!["embedding".into(),"score".into()];
        let hex=|bytes:&[u8]|meta_common::digest::sha256(bytes).iter().map(|v|format!("{v:02x}")).collect::<String>();
        let new=row.canonical().unwrap();assert_eq!(hex(&new),"185125e0480cdd2e636fe38fdc68c1c2a341f25dd6584ccec3547fde06e68463");
        let mut decoded=Cursor::new(&new);assert_eq!(Row::read(&mut decoded).unwrap(),row);decoded.finish().unwrap();
        use crate::source::generation::dataset::Selection;
        let mut r=Selection{certificate:[8;32],enrollment:3,coordinator:"co".into(),incarnation:"first".into(),dataset:row.id.clone(),
            principal:"owner".into(),revision:78,source:"raw.lab.files".into(),target:"embedding".into(),intent:meta_common::digest::sha256(b"original"),identity:[2;32],rank:None};
        assert_eq!(hex(&r.canonical().unwrap()),"ac6475b287c61db83b0974a12cae395dde8aba9e61508c1226670a6d7768b7f8");
        r.rank=Some(77);let wire=r.canonical().unwrap();assert_eq!(hex(&wire),"84cb9e9eade649335f5b6e145d724660863971910534ba378ebb37f15862907d");assert_eq!(Selection::decode(&wire).unwrap(),r);
        let mut extra=wire;extra.push(0);assert!(Selection::decode(&extra).is_err());r.rank=Some(4096);assert!(r.canonical().is_err());
        row.holds[0].paimon=Some(PaimonHold{owner:"other".into(),table:[1;16],snapshot:1,reference:[1;16],fingerprint:[2;32]});
        assert!(row.canonical().is_err());
    }
}
