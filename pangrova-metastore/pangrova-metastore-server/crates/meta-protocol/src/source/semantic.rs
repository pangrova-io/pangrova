//! Bounded Semantic View facts in the security-source group. The issuer validates the canonical
//! document and its dependencies. Apply must select the original verified transfer, authorize
//! the actor and all dependencies, and write both uniqueness keys in one charged state batch.
mod keys;
mod transfer;
mod write;
pub use transfer::*;
pub use write::*;
mod read;
pub use keys::*;
pub use read::*;
#[cfg(test)]
mod tests;

use crate::{
    command::{framed, read_frame, text, InstantValue},
    index::Hash,
    object::{
        transfer::{OriginalTransferCuts, OriginalTransferPhase},
        ImmutableObjectRef,
    },
    source::{
        acl::{TableIdentity, FEATURE_SOURCE_PUBLICATION},
        session::{hash, require_hash, SqlOwner},
    },
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};

const TRANSFER: u8 = 4;
const VERSION: u8 = 1;
const DIGEST: u8 = 2;
const PUBLICATION: u8 = 3;
const MAX_CELL: usize = 64 * 1024;
const MAX_DEFINITION_BYTES: u64 = 1024 * 1024;
const MAX_IDENTIFIER: usize = 255;
const MAX_MESSAGE: usize = 2048;
// Each dependency has at least four nonempty framed strings.
const MAX_SOURCES: usize = MAX_CELL / (4 * 3);

fn identifier(value: &str) -> Result<(), CodecError> {
    text(value)?;
    if value == "*" || value.contains('\0') || value.encode_utf16().count() > MAX_IDENTIFIER {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn positive(n: u64) -> Result<(), CodecError> {
    if n == 0 || n > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn string(r: &mut Cursor<'_>, units: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 3 * units)?).map_err(|_| CodecError::Utf8)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticViewId {
    pub tenant: String,
    pub catalog: String,
    pub schema: String,
    pub view: String,
}

impl SemanticViewId {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for field in [&self.tenant, &self.catalog, &self.schema, &self.view] {
            identifier(field)?;
            framed(p, field.as_bytes())?;
        }
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: string(r, MAX_IDENTIFIER)?,
            catalog: string(r, MAX_IDENTIFIER)?,
            schema: string(r, MAX_IDENTIFIER)?,
            view: string(r, MAX_IDENTIFIER)?,
        })
    }

    fn actor(&self, owner: &SqlOwner, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.tenant != owner.tenant {
            return Err(CodecError::Inconsistent);
        }
        owner.append(p)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SemanticValidation {
    Validated,
    Invalid(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticVersion {
    pub id: SemanticViewId,
    pub version: u64,
    pub owner: SqlOwner,
    pub created_at: InstantValue,
    pub definition: ImmutableObjectRef,
    pub definition_sha256: Hash,
    pub sources: Vec<TableIdentity>,
    pub validation: SemanticValidation,
    pub reserved_at: PersistedLogId,
    pub transfer: OriginalTransferCuts,
}

fn source_key(table: &TableIdentity) -> (&str, &str, &str) {
    (&table.catalog, &table.schema, &table.table)
}

fn append_sources(
    p: &mut Vec<u8>,
    id: &SemanticViewId,
    sources: &[TableIdentity],
) -> Result<(), CodecError> {
    if sources.is_empty() || sources.len() > MAX_SOURCES {
        return Err(CodecError::Bounds);
    }
    p.extend((sources.len() as u16).to_be_bytes());
    let mut previous = None;
    for source in sources {
        let key = source_key(source);
        if source.tenant != id.tenant || previous.is_some_and(|prior| prior >= key) {
            return Err(CodecError::Inconsistent);
        }
        for name in [key.0, key.1, key.2] {
            identifier(name)?;
        }
        source.append(p)?;
        if p.len() > MAX_CELL {
            return Err(CodecError::Bounds);
        }
        previous = Some(key);
    }
    Ok(())
}
fn read_sources(r: &mut Cursor<'_>) -> Result<Vec<TableIdentity>, CodecError> {
    let count = usize::from(r.u16()?);
    if count == 0 || count > MAX_SOURCES {
        return Err(CodecError::Bounds);
    }
    let mut sources = Vec::new();
    for _ in 0..count {
        sources.push(TableIdentity::read(r)?);
    }
    Ok(sources)
}
impl SemanticVersion {
    /// Exact immutable definition reference, encoded with the same bounds as the stored version.
    pub fn definition_reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        self.definition.append(&mut out, MAX_DEFINITION_BYTES)?;
        Ok(out)
    }

    pub fn digest_index(&self) -> SemanticDigestIndex {
        SemanticDigestIndex {
            id: self.id.clone(),
            definition_sha256: self.definition_sha256,
            version: self.version,
        }
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.id.append(p)?;
        positive(self.version)?;
        p.extend(self.version.to_be_bytes());
        self.id.actor(&self.owner, p)?;
        self.created_at.validate_micros()?;
        self.created_at.append(p);
        require_hash(&self.definition.scope_sha256)?;
        require_hash(&self.definition_sha256)?;
        if self.definition.content_sha256 != self.definition_sha256 {
            return Err(CodecError::Inconsistent);
        }
        self.definition.append(p, MAX_DEFINITION_BYTES)?;
        p.extend(self.definition_sha256);
        append_sources(p, &self.id, &self.sources)?;
        match &self.validation {
            SemanticValidation::Validated => p.push(1),
            SemanticValidation::Invalid(message) => {
                if message.trim().is_empty()
                    || message.contains('\0')
                    || message.encode_utf16().count() > MAX_MESSAGE
                {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                framed(p, message.as_bytes())?;
            }
        }
        let verified = self
            .transfer
            .verified_cut()
            .ok_or(CodecError::Inconsistent)?;
        self.transfer
            .require_reservation(self.reserved_at, verified)?;
        self.reserved_at.append_payload(p);
        self.transfer.append(OriginalTransferPhase::Verified, p)?;
        if p.len() > MAX_CELL {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = SemanticViewId::read(r)?;
        let version = r.u64()?;
        let owner = SqlOwner::read(r)?;
        let created_at = InstantValue::read(r)?;
        let definition = ImmutableObjectRef::read(r, MAX_DEFINITION_BYTES)?;
        let definition_sha256 = hash(r)?;
        let sources = read_sources(r)?;
        let validation = match r.u8()? {
            1 => SemanticValidation::Validated,
            2 => SemanticValidation::Invalid(string(r, MAX_MESSAGE)?),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            id,
            version,
            owner,
            created_at,
            definition,
            definition_sha256,
            sources,
            validation,
            reserved_at: PersistedLogId::read_payload(r)?,
            transfer: OriginalTransferCuts::read(OriginalTransferPhase::Verified, r)?,
        })
    }

    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut vec![VERSION])
    }

    pub fn require_at(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        self.validate()?;
        self.transfer
            .require_reservation(self.reserved_at, applied)?;
        self.require_revision(applied.index)
    }

    fn require_revision(&self, revision: u64) -> Result<(), CodecError> {
        if self
            .transfer
            .verified_cut()
            .is_none_or(|cut| cut.index >= revision)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticDigestIndex {
    pub id: SemanticViewId,
    pub definition_sha256: Hash,
    pub version: u64,
}

impl SemanticDigestIndex {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.id.append(p)?;
        require_hash(&self.definition_sha256)?;
        positive(self.version)?;
        p.extend(self.definition_sha256);
        p.extend(self.version.to_be_bytes());
        Ok(())
    }

    pub fn require_version(&self, selected: &SemanticVersion) -> Result<(), CodecError> {
        if *self != selected.digest_index() {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticPublication {
    pub id: SemanticViewId,
    pub active_version: u64,
    pub epoch: u64,
    pub publisher: SqlOwner,
    pub published_at: InstantValue,
}

impl SemanticPublication {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.id.append(p)?;
        positive(self.active_version)?;
        positive(self.epoch)?;
        p.extend(self.active_version.to_be_bytes());
        p.extend(self.epoch.to_be_bytes());
        self.id.actor(&self.publisher, p)?;
        self.published_at.validate_micros()?;
        self.published_at.append(p);
        Ok(())
    }

    /// Recovery must join the pointer to the exact same view's immutable validated version.
    pub fn require_version(&self, selected: &SemanticVersion) -> Result<(), CodecError> {
        if self.id != selected.id
            || self.active_version != selected.version
            || selected.validation != SemanticValidation::Validated
            || self.published_at < selected.created_at
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SemanticCell {
    Transfer(Box<SemanticTransfer>),
    Version(Box<SemanticVersion>),
    Digest(SemanticDigestIndex),
    Publication(SemanticPublication),
}

impl SemanticCell {
    pub fn required_features(&self) -> u64 {
        FEATURE_SOURCE_PUBLICATION
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Transfer(t) => semantic_transfer_key(generation, &t.request.owner.execution_id),
            Self::Version(v) => semantic_version_key(generation, &v.id, v.version),
            Self::Digest(v) => semantic_digest_key(generation, &v.id, &v.definition_sha256),
            Self::Publication(v) => semantic_publication_key(generation, &v.id),
        }
    }

    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        match self {
            Self::Transfer(t) => {
                p.push(TRANSFER);
                t.append(&mut p, revision)?;
            }
            Self::Version(v) => {
                v.require_revision(revision)?;
                p.push(VERSION);
                v.append(&mut p)?;
            }
            Self::Digest(v) => {
                p.push(DIGEST);
                v.append(&mut p)?;
            }
            Self::Publication(v) => {
                // Creation precedes the first publication. Each later epoch needs its own commit.
                if v.epoch >= revision {
                    return Err(CodecError::Inconsistent);
                }
                p.push(PUBLICATION);
                v.append(&mut p)?;
            }
        }
        storage::encode(
            Kind::SourceSemantic,
            revision,
            self.required_features(),
            &p,
            MAX_CELL,
        )
    }

    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, payload) = storage::decode(
            Kind::SourceSemantic,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_CELL,
        )?;
        let mut r = Cursor::new(payload);
        let value = match r.u8()? {
            TRANSFER => Self::Transfer(Box::new(SemanticTransfer::read(&mut r)?)),
            VERSION => Self::Version(Box::new(SemanticVersion::read(&mut r)?)),
            DIGEST => Self::Digest(SemanticDigestIndex {
                id: SemanticViewId::read(&mut r)?,
                definition_sha256: hash(&mut r)?,
                version: r.u64()?,
            }),
            PUBLICATION => Self::Publication(SemanticPublication {
                id: SemanticViewId::read(&mut r)?,
                active_version: r.u64()?,
                epoch: r.u64()?,
                publisher: SqlOwner::read(&mut r)?,
                published_at: InstantValue::read(&mut r)?,
            }),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if features != value.required_features() {
            return Err(CodecError::Feature);
        }
        if value.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, value))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CreateDecision {
    Insert(SemanticDigestIndex),
    /// Preserve the original immutable version, including owner, object and creation time.
    Existing,
    Conflict,
}

/// Select both requested keys from the same apply view. A broken index is not a missing version.
pub fn plan_create(
    candidate: &SemanticVersion,
    selected: Option<&SemanticVersion>,
    by_digest: Option<&SemanticDigestIndex>,
    if_not_exists: bool,
) -> Result<CreateDecision, CodecError> {
    candidate.validate()?;
    if let Some(index) = by_digest {
        index.append(&mut Vec::new())?;
        if index.id != candidate.id || index.definition_sha256 != candidate.definition_sha256 {
            return Err(CodecError::Inconsistent);
        }
    }
    if let Some(version) = selected {
        version.validate()?;
        if version.id != candidate.id || version.version != candidate.version {
            return Err(CodecError::Inconsistent);
        }
        if version.definition_sha256 == candidate.definition_sha256 {
            by_digest
                .ok_or(CodecError::Inconsistent)?
                .require_version(version)?;
            if version.sources != candidate.sources {
                return Err(CodecError::Inconsistent);
            }
            if if_not_exists {
                return Ok(CreateDecision::Existing);
            }
        }
    }
    if by_digest.is_some_and(|index| {
        index.version == candidate.version
            && selected.is_none_or(|v| v.definition_sha256 != candidate.definition_sha256)
    }) {
        return Err(CodecError::Inconsistent);
    }
    if selected.is_some() || by_digest.is_some() {
        return Ok(CreateDecision::Conflict);
    }
    Ok(CreateDecision::Insert(candidate.digest_index()))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PublishDecision {
    Publish(SemanticPublication),
    Missing,
    Invalid,
    StaleEpoch,
}

/// Absence of an expected epoch is a first-publication precondition, never a blind write.
pub fn plan_publish(
    id: &SemanticViewId,
    version: u64,
    selected: Option<&SemanticVersion>,
    current: Option<&SemanticPublication>,
    expected_epoch: Option<u64>,
    publisher: SqlOwner,
    published_at: InstantValue,
) -> Result<PublishDecision, CodecError> {
    id.append(&mut Vec::new())?;
    positive(version)?;
    if let Some(expected) = expected_epoch {
        positive(expected)?;
    }
    id.actor(&publisher, &mut Vec::new())?;
    published_at.validate_micros()?;
    if let Some(prior) = current {
        prior.append(&mut Vec::new())?;
        if prior.id != *id || prior.published_at > published_at {
            return Err(CodecError::Inconsistent);
        }
        if prior.active_version == version {
            prior.require_version(selected.ok_or(CodecError::Inconsistent)?)?;
        }
    }
    let Some(target) = selected else {
        return Ok(PublishDecision::Missing);
    };
    target.validate()?;
    if target.id != *id || target.version != version || published_at < target.created_at {
        return Err(CodecError::Inconsistent);
    }
    if target.validation != SemanticValidation::Validated {
        return Ok(PublishDecision::Invalid);
    }
    if current.map(|head| head.epoch) != expected_epoch {
        return Ok(PublishDecision::StaleEpoch);
    }
    let epoch = expected_epoch
        .unwrap_or(0)
        .checked_add(1)
        .ok_or(CodecError::Bounds)?;
    positive(epoch)?;
    Ok(PublishDecision::Publish(SemanticPublication {
        id: id.clone(),
        active_version: version,
        epoch,
        publisher,
        published_at,
    }))
}
