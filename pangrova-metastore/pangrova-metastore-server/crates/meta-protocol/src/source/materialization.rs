// SPDX-License-Identifier: Apache-2.0
//! Tenant directory of published generations. Publication bodies remain immutable
//! provider objects. The tenant clock survives deletion of the last head.
use crate::{
    command::{InstantValue, framed, read_frame, text},
    managed::iceberg::{MAX_IDENTIFIER_BYTES, ManagedTableTarget, require_name as identifier},
    object::ImmutableObjectRef,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        acl::{FEATURE_SOURCE_PUBLICATION, TableIdentity},
        session::{id, require_hash},
    },
    state::generation_prefix,
    storage::{self, CodecError, Cursor, Kind},
};

mod interval;
pub use interval::*;
mod interval_preparation;
pub use interval_preparation::*;
mod interval_task;
pub use interval_task::*;
mod mode_change;
pub use mode_change::*;
mod dependency_reader;
pub use dependency_reader::*;
mod dependency;
pub use dependency::*;
mod retained;
pub use retained::*;
mod empty_task;
pub use empty_task::*;
mod full_task_window;
pub use full_task_window::*;
mod bootstrap;
pub use bootstrap::*;
mod schedule;
pub use schedule::*;
mod schedule_page;
pub use schedule_page::*;
mod reader;
pub use reader::*;
mod claim;
pub use claim::*;
mod seed;
pub use seed::*;
mod refresh;
pub use refresh::*;
mod declaration;
pub use declaration::*;
pub mod history;
pub mod gc;
use history::index::{ATTEMPT, DEFERRAL};
pub use history::index::{Attempt, Deferral, HistoryKind, HistoryQuery};
const REFRESH: u8 = 7;
const CAPTURE: u8 = 8;
const SEED: u8 = 9;
const BOOTSTRAP_SEED_PAYLOAD: u8 = 20;
const INTERVAL_SEED_PAYLOAD:u8=25;
const MODE_CHANGE_SEED_PAYLOAD:u8=31;
const SEED_ROOT: u8 = 10;
const SEED_UUID: u8 = 11;
// Persistent payload versions carrying the actual accepted timestamp.
// REFRESH/CAPTURE remain the established physical key tags. Old payloads
// fail explicitly instead of silently becoming missing records.
const ACCEPTED_REFRESH_PAYLOAD: u8 = 12;
const ACCEPTED_CAPTURE_PAYLOAD: u8 = 13;
const DECLARED: u8 = 4;
const PENDING: u8 = 5;
const RETIRED: u8 = 6;
const CLOCK: u8 = 1;
const HEAD: u8 = 2;
const GENERATION: u8 = 3;
const MAX_CELL: usize = 64 * 1024;
const MAX_BODY: u64 = 1024 * 1024;
const MAX_SOURCES: usize = 512;
pub const MAX_HEADS: usize = 1024;

fn string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, MAX_IDENTIFIER_BYTES)?).map_err(|_| CodecError::Utf8)
}

fn prefix(generation: u64, kind: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(generation)?;
    key.extend([68, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut key, &[kind])?;
    Ok(key)
}

fn scoped(generation: u64, kind: u8, tenant: &str) -> Result<Vec<u8>, CodecError> {
    identifier(tenant)?;
    let mut key = prefix(generation, kind)?;
    framed(&mut key, tenant.as_bytes())?;
    Ok(key)
}

pub fn clock_key(generation: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
    scoped(generation, CLOCK, tenant)
}

/// No history exists before the tenant's first publication. A present record
/// must be that tenant's clock, including after the last live head is dropped.
pub fn clock_revision(tenant: &str, raw: Option<&[u8]>) -> Result<u64, CodecError> {
    let Some(raw) = raw else { return Ok(0) };
    let (revision, row) = MaterializationCell::decode(raw)?;
    if !matches!(row, MaterializationCell::Clock(id) if id == tenant) {
        return Err(CodecError::Inconsistent);
    }
    Ok(revision)
}

pub fn heads_prefix(generation: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
    scoped(generation, HEAD, tenant)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationId {
    pub name: TableIdentity,
    pub catalog_incarnation: String,
    pub generation_id: [u8; 16],
}

/// Group names by their owning catalog incarnation. A recreated catalog
/// cannot inherit a published name or obstruct retirement of a prior owner.
pub fn namespace_prefix(
    generation: u64,
    tenant: &str,
    catalog: &str,
    incarnation: &str,
    namespace: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = heads_prefix(generation, tenant)?;
    for value in [catalog, incarnation, namespace] {
        identifier(value)?;
        key.extend(value.as_bytes());
        key.push(0);
    }
    Ok(key)
}

pub fn head_key(
    generation: u64,
    incarnation: &str,
    name: &TableIdentity,
) -> Result<Vec<u8>, CodecError> {
    let mut key = namespace_prefix(
        generation,
        &name.tenant,
        &name.catalog,
        incarnation,
        &name.schema,
    )?;
    identifier(&name.table)?;
    key.extend(name.table.as_bytes());
    key.push(0);
    Ok(key)
}

impl PublicationId {
    pub fn head_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        head_key(generation, &self.catalog_incarnation, &self.name)
    }
    pub fn generation_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        if self.generation_id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        let mut key = prefix(generation, GENERATION)?;
        key.extend(self.generation_id);
        Ok(key)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.head_key(1)?;
        self.generation_key(1)?;
        self.name.append(p)?;
        identifier(&self.catalog_incarnation)?;
        framed(p, self.catalog_incarnation.as_bytes())?;
        p.extend(self.generation_id);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: TableIdentity::read(r)?,
            catalog_incarnation: string(r)?,
            generation_id: id(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializationHead {
    pub id: PublicationId,
    pub definition_revision: u64,
    pub suspended: bool,
    pub published_at: InstantValue,
    pub publication: ImmutableObjectRef,
    pub sources: Vec<ManagedTableTarget>,
}

impl MaterializationHead {
    pub fn publication_reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        require_hash(&self.publication.scope_sha256)?;
        require_hash(&self.publication.content_sha256)?;
        self.publication.append(&mut out, MAX_BODY)?;
        Ok(out)
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.id.append(p)?;
        if self.definition_revision == 0
            || self.definition_revision > i64::MAX as u64
            || self.sources.is_empty()
            || self.sources.len() > MAX_SOURCES
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.definition_revision.to_be_bytes());
        p.push(self.suspended.into());
        self.published_at.validate_micros()?;
        self.published_at.append(p);
        p.extend(self.publication_reference()?);
        p.extend((self.sources.len() as u16).to_be_bytes());
        let mut previous = None;
        let mut unique = std::collections::BTreeSet::new();
        for source in &self.sources {
            let key = (&source.catalog, &source.schema, &source.table);
            if source.tenant != self.id.name.tenant
                || previous.is_some_and(|prior| prior >= key)
                || !unique.insert(source.table_uuid)
            {
                return Err(CodecError::Inconsistent);
            }
            source.append(p)?;
            if p.len() > MAX_CELL {
                return Err(CodecError::Bounds);
            }
            previous = Some(key);
        }
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = PublicationId::read(r)?;
        let definition_revision = r.u64()?;
        let suspended = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(CodecError::NonCanonical),
        };
        let published_at = InstantValue::read(r)?;
        let publication = ImmutableObjectRef::read(r, MAX_BODY)?;
        let n = usize::from(r.u16()?);
        if n == 0 || n > MAX_SOURCES {
            return Err(CodecError::Bounds);
        }
        let sources = (0..n)
            .map(|_| ManagedTableTarget::read(r))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            id,
            definition_revision,
            suspended,
            published_at,
            publication,
            sources,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MaterializationCell {
    Clock(String),
    Bootstrap(Box<BootstrapClaim>),
    RetainedSource(Box<RetainedSourceUse>),
    RetainedHold(Box<RetainedSourceHold>),
    IntervalPreparation(Box<IntervalPreparation>),
    ModeChange(Box<ModeChangeRow>),
    Dependency(Box<DependencyLink>),
    Schedule(Box<ScheduleRecord>),
    Reader(Box<ReaderRow>),
    ReaderHold(Box<ReaderHold>),
    Attempt(Box<Attempt>),
    Deferral(Box<Deferral>),
    Collection(Box<gc::Record>),
    Head(Box<MaterializationHead>),
    Seed(Box<SeedSlot>),
    SeedClaim(SeedClaim),
    Refresh {
        original: Box<Refresh>,
        accepted_at: InstantValue,
        history_origin:Option<history::AttemptOrigin>,
        retained_target_sha256:Option<crate::index::Hash>,
        retained_interval_sha256:Option<crate::index::Hash>,
    },
    Capture(Box<Capture>),
    Declared(Box<Declaration>),
    Pending(Box<Pending>),
    Retired(Box<Declaration>),
    Generation(PublicationId),
}

impl MaterializationCell {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Bootstrap(v) => v.key(generation),
            Self::RetainedSource(v) => v.key(generation),
            Self::RetainedHold(v) => v.key(generation),
            Self::IntervalPreparation(v)=>v.key(generation),
            Self::ModeChange(v)=>v.key(generation),
            Self::Dependency(v)=>v.key(generation),
            Self::Schedule(v) => v.key(generation),
            Self::Reader(v) => v.key(generation),
            Self::ReaderHold(v) => v.key(generation),
            Self::Attempt(v) => v.key(generation),
            Self::Deferral(v) => v.key(generation),
            Self::Collection(v) => v.key(generation),
            Self::Clock(tenant) => clock_key(generation, tenant),
            Self::Head(head) => head.id.head_key(generation),
            Self::SeedClaim(claim) => claim.key(generation),
            Self::Seed(row) => seed_key(generation, &row.seed.request.owner.execution_id),
            Self::Refresh { original, .. } => {
                refresh_key(generation, &original.request.owner.execution_id)
            }
            Self::Capture(row) => row.key(generation),
            Self::Declared(row) => row.identity.key(generation),
            Self::Pending(row) => pending_key(generation, &row.request.owner.execution_id),
            Self::Retired(row) => row.retired_key(generation),
            Self::Generation(id) => id.generation_key(generation),
        }
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 || revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        match self {
            Self::Collection(v) => {p.push(gc::COLLECTION);v.append(&mut p,revision)?;}
            Self::RetainedSource(v) => { p.push(retained::RETAINED_SOURCE); v.append(&mut p,revision)?; }
            Self::RetainedHold(v) => { p.push(retained::RETAINED_HOLD); v.append(&mut p,revision)?; }
            Self::IntervalPreparation(v)=>{p.push(interval_preparation::INTERVAL_PREPARATION);v.append(&mut p,revision)?;}
            Self::ModeChange(v)=>{p.push(mode_change::MODE_CHANGE);v.append(&mut p,revision)?;}
            Self::Dependency(v)=>v.append(&mut p,revision)?,
            Self::Bootstrap(v) => {
                if v.definition_revision != revision { return Err(CodecError::Inconsistent); }
                p.push(bootstrap::BOOTSTRAP);
                v.append(&mut p)?;
            }
            Self::Schedule(v) => {
                if v.definition_revision > revision {
                    return Err(CodecError::Inconsistent);
                }
                p.push(schedule::SCHEDULE);
                v.append(&mut p)?;
            }
            Self::Reader(v) => {
                if revision <= v.intent.publication_revision {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if v.intent.dependency.is_some(){dependency_reader::DEPENDENCY_READER}else{reader::READER});
                v.append(&mut p)?;
            }
            Self::ReaderHold(v) => {
                if v.pin_revision != revision {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if v.intent.dependency.is_some(){dependency_reader::DEPENDENCY_READER_HOLD}else{reader::READER_HOLD});
                v.append(&mut p)?;
            }
            Self::Deferral(v) => {
                p.push(DEFERRAL);
                v.append(&mut p)?;
            }
            Self::Attempt(v) => {
                p.push(ATTEMPT);
                v.append(&mut p)?;
            }
            Self::Clock(tenant) => {
                identifier(tenant)?;
                p.push(CLOCK);
                framed(&mut p, tenant.as_bytes())?;
            }
            Self::Head(head) => {
                p.push(HEAD);
                head.append(&mut p)?;
            }
            Self::SeedClaim(claim) => claim.append(&mut p)?,
            Self::Seed(row) => {
                p.push(if row.seed.mode_change.is_some(){MODE_CHANGE_SEED_PAYLOAD}else if row.seed.dependency.is_some(){dependency_reader::DEPENDENCY_SEED_PAYLOAD}else if row.seed.interval.is_some(){INTERVAL_SEED_PAYLOAD}else if row.seed.bootstrap_create_sha256.is_some() { BOOTSTRAP_SEED_PAYLOAD } else { SEED });
                row.append(&mut p, revision)?;
            }
            Self::Refresh {
                original,
                accepted_at,
                history_origin,
                retained_target_sha256,retained_interval_sha256,
            } => {
                if let Some(origin)=history_origin {origin.require_refresh(original,revision)?;}
                p.push(ACCEPTED_REFRESH_PAYLOAD);
                original.append(&mut p)?;
                accepted_at.validate()?;
                accepted_at.append(&mut p);
                history::AttemptOrigin::append_optional(*history_origin,&mut p)?;
                retained::append_commitment(*retained_target_sha256,*history_origin,&mut p)?;
                if retained_interval_sha256.is_some()&&retained_target_sha256.is_none(){return Err(CodecError::Inconsistent);}
                interval::append_roster(*retained_interval_sha256,original.interval.as_ref(),&mut p)?;
            }
            Self::Capture(row) => {
                p.push(ACCEPTED_CAPTURE_PAYLOAD);
                row.append(&mut p)?;
            }
            Self::Declared(row) => {
                p.push(DECLARED);
                row.append(&mut p)?;
            }
            Self::Pending(row) => {
                p.push(PENDING);
                row.append(&mut p)?;
            }
            Self::Retired(row) => {
                p.push(RETIRED);
                row.append(&mut p)?;
            }
            Self::Generation(id) => {
                p.push(GENERATION);
                id.append(&mut p)?;
            }
        }
        storage::encode(
            Kind::SourceMaterialization,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_CELL,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, _, payload) = storage::decode(
            Kind::SourceMaterialization,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_CELL,
        )?;
        let mut r = Cursor::new(payload);
        let value = match r.u8()? {
            tag @ (DependencyLink::DIRECT|DependencyLink::REVERSE)=>Self::Dependency(Box::new(DependencyLink::read(tag,&mut r)?)),
            gc::COLLECTION => Self::Collection(Box::new(gc::Record::read(&mut r)?)),
            retained::RETAINED_SOURCE => Self::RetainedSource(Box::new(RetainedSourceUse::read(&mut r)?)),
            retained::RETAINED_HOLD => Self::RetainedHold(Box::new(RetainedSourceHold::read(&mut r)?)),
            interval_preparation::INTERVAL_PREPARATION=>Self::IntervalPreparation(Box::new(IntervalPreparation::read(&mut r)?)),
            mode_change::MODE_CHANGE=>Self::ModeChange(Box::new(ModeChangeRow::read(&mut r,revision)?)),
            bootstrap::BOOTSTRAP => Self::Bootstrap(Box::new(BootstrapClaim::read(&mut r)?)),
            schedule::SCHEDULE => Self::Schedule(Box::new(ScheduleRecord::read(&mut r)?)),
            reader::READER => Self::Reader(Box::new(ReaderRow::read(&mut r,false)?)),
            reader::READER_HOLD => Self::ReaderHold(Box::new(ReaderHold::read(&mut r,false)?)),
            dependency_reader::DEPENDENCY_READER=>Self::Reader(Box::new(ReaderRow::read(&mut r,true)?)),
            dependency_reader::DEPENDENCY_READER_HOLD=>Self::ReaderHold(Box::new(ReaderHold::read(&mut r,true)?)),
            DEFERRAL => Self::Deferral(Box::new(Deferral::read(&mut r)?)),
            ATTEMPT => Self::Attempt(Box::new(Attempt::read(&mut r)?)),
            CLOCK => Self::Clock(string(&mut r)?),
            HEAD => Self::Head(Box::new(MaterializationHead::read(&mut r)?)),
            tag @ (SEED_ROOT | SEED_UUID) => Self::SeedClaim(SeedClaim::read(tag, &mut r)?),
            SEED => Self::Seed(Box::new(SeedSlot::read(&mut r, false,false,false,false)?)),
            dependency_reader::DEPENDENCY_SEED_PAYLOAD=>Self::Seed(Box::new(SeedSlot::read(&mut r,false,false,true,false)?)),
            INTERVAL_SEED_PAYLOAD=>Self::Seed(Box::new(SeedSlot::read(&mut r,false,true,false,false)?)),
            MODE_CHANGE_SEED_PAYLOAD=>Self::Seed(Box::new(SeedSlot::read(&mut r,false,false,false,true)?)),
            BOOTSTRAP_SEED_PAYLOAD => Self::Seed(Box::new(SeedSlot::read(&mut r, true,false,false,false)?)),
            REFRESH | CAPTURE => return Err(CodecError::Schema),
            ACCEPTED_REFRESH_PAYLOAD => Self::Refresh {
                original: Box::new(Refresh::read(&mut r)?),
                accepted_at: InstantValue::read(&mut r)?,
                history_origin:history::AttemptOrigin::read_optional(&mut r)?,
                retained_target_sha256:retained::read_commitment(&mut r)?,
                retained_interval_sha256:interval::read_roster(&mut r)?,
            },
            ACCEPTED_CAPTURE_PAYLOAD => Self::Capture(Box::new(Capture::read(&mut r)?)),
            DECLARED => Self::Declared(Box::new(Declaration::read(&mut r)?)),
            PENDING => Self::Pending(Box::new(Pending::read(&mut r)?)),
            RETIRED => Self::Retired(Box::new(Declaration::read(&mut r)?)),
            GENERATION => Self::Generation(PublicationId::read(&mut r)?),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if value.encode(revision)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, value))
    }
}

#[derive(Clone, Debug)]
pub struct PublicationQuery {
    pub physical:Option<PhysicalQuery>,
    pub retained:Option<PhysicalQuery>,
    pub reader: Option<ReaderIntent>,
    pub interval:Option<IntervalPreparationIntent>,
    pub history: Option<HistoryQuery>,
    pub tenant: String,
    pub principal: String,
    pub authorization_revision: u64,
    pub minimum_publication_revision: u64,
}

impl PublicationQuery {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.physical.is_some() && self.retained.is_some(){return Err(CodecError::Inconsistent);}
        if let Some(interval)=&self.interval{
            interval.append(&mut Vec::new())?;
            if self.physical.is_some()||self.retained.is_some()||self.history.is_some()||self.reader.is_some()
                ||interval.request.identity.subject.tenant!=self.tenant||interval.request.identity.subject.principal!=self.principal
                ||interval.request.revision!=self.authorization_revision||interval.publication_revision!=self.minimum_publication_revision{
                return Err(CodecError::Inconsistent)
            }
        }
        if let Some(physical)=self.physical.as_ref().or(self.retained.as_ref()) {
            physical.name.append(&mut Vec::new())?;
            if physical.name.tenant!=self.tenant || physical.generation==[0;16] || self.reader.is_some()
                || self.history.is_some() || crate::managed::iceberg::VisibleNames::reserved_table(&physical.name.table)
                || physical.name.schema==CANDIDATE_SCHEMA {return Err(CodecError::Inconsistent);}
        }
        if let Some(reader) = &self.reader {
            reader.append(&mut Vec::new())?;
            if self.history.is_some()
                || reader.subject.tenant != self.tenant
                || reader.subject.principal != self.principal
                || reader.authorization_revision != self.authorization_revision
                || reader.publication_revision != self.minimum_publication_revision
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(history) = &self.history {
            history.validate(&self.tenant)?;
        }
        identifier(&self.tenant)?;
        text(&self.principal)?;
        if self.principal.contains('\0')
            || self.principal.encode_utf16().count() > 512
            || self.authorization_revision == 0
            || self.authorization_revision > i64::MAX as u64
            || self.minimum_publication_revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}

#[derive(Clone,Debug)]
pub struct PhysicalQuery {
    pub name:TableIdentity,
    pub generation:[u8;16],
}
#[derive(Clone,Debug)]
pub struct PhysicalObservation {
    pub base_generation: Option<[u8; 16]>,
    pub generation:ReaderGeneration,
    pub canonical_membership:Vec<u8>,
    pub membership_sha256:[u8;32],
    pub physical_root:String,
    pub metadata_uri:String,
    pub attempt:history::RefreshHistory,
    pub schedule:Box<ScheduleRecord>,
}

/// A read projection only. The source records remain the immutable capture and its declaration.
#[derive(Clone, Debug)]
pub struct RetainedObservation {
    pub base_generation: Option<[u8; 16]>,
    pub generation:[u8;16],
    pub incarnation:[u8;16],
    pub attempt:history::RefreshHistory,
    pub sources:Vec<RetainedSourceUse>,
}

#[derive(Clone, Debug)]
pub struct PublishedDeclaration {
    pub definition: Declaration,
    pub commit: Option<PublishedCommit>,
    pub schedule: Box<ScheduleRecord>,
}

#[derive(Clone, Debug)]
pub struct PublishedCommit {
    pub table_uuid: [u8; 16],
    pub fingerprint: [u8; 32],
    pub metadata_location_sha256: [u8; 32],
    pub source_heads: Vec<u64>,
    pub refresh_kind:history::RefreshKind,
    pub definition_cut_revision:u64,
}

#[derive(Clone,Debug)]
pub struct IntervalPreparationObservation{
    pub preparation:IntervalPreparation,
    pub sources:Vec<RetainedSourceUse>,
}

#[derive(Clone, Debug)]
pub struct PublicationRead {
    pub interval:Option<IntervalPreparationObservation>,
    pub physical:Option<PhysicalObservation>,
    pub retained:Option<RetainedObservation>,
    pub reader: Option<(u64, ReaderRow)>,
    pub reader_location: Option<(String, String)>,
    pub refreshes: Vec<history::RefreshHistory>,
    pub dependencies:Vec<history::DependencyHistory>,
    pub gc: Vec<history::GcHistory>,
    pub valid_through: InstantValue,
    pub revision: u64,
    pub declarations: Vec<PublishedDeclaration>,
    pub rows: Vec<MaterializationHead>,
}
