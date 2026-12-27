//! One original SQL session owner and frozen query admission under the
//! co-located security-source scope. Exact same original tenant/principal,
//! selected immutable revision and properties; later SET or close does not
//! alter a positively frozen query. No stateless fallback or raw credentials.
use crate::{
    command::{framed, opaque, read_frame, text, InstantValue, MetaScopeRoute},
    index::Hash,
    root::directory::{
        RootActorEnrollment, RootActorRole, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source::acl::FEATURE_SOURCE_PUBLICATION,
    source::subject::OriginalSqlAdmissionEvidence,
    storage::{self, CodecError, Cursor, Kind},
};
use meta_common::digest::sha256 as digest;
use meta_common::hex::encode_lower;

const MAX_RECORD: usize = 8192;
const MAX_REVISION: u64 = 4096;
const MAX_LIFETIME_MS: u64 = 86_400_000;
fn str_field(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.contains('\0') || s.encode_utf16().count() > 512 {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn read_string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let v = String::from_utf8(read_frame(r, 2048)?).map_err(|_| CodecError::Utf8)?;
    str_field(&mut Vec::new(), &v)?;
    Ok(v)
}
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn id(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    let v = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
    if v == [0; 16] {
        return Err(CodecError::Bounds);
    }
    Ok(v)
}

fn require_hash(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn uuid_text(id: [u8; 16]) -> String {
    let h = encode_lower(&id);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlOwner {
    pub tenant: String,
    pub principal: String,
}
impl SqlOwner {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        str_field(p, &self.tenant)?;
        str_field(p, &self.principal)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: read_string(r)?,
            principal: read_string(r)?,
        })
    }
}
/// Same four durable original SqlSessionProperties keys; only structural
/// Rust bounds here. Trusted original authenticated Java issuer MUST invoke
/// exact original ZoneId/Locale.Builder/SqlSessionProperties validation before
/// a command can be admitted. No arbitrary map or alternate parser.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlProperty {
    Catalog(String),
    Schema(String),
    Timezone(String),
    Locale(String),
}
impl SqlProperty {
    pub fn rank(&self) -> u8 {
        match self {
            Self::Catalog(_) => 1,
            Self::Schema(_) => 2,
            Self::Timezone(_) => 3,
            Self::Locale(_) => 4,
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.rank());
        let value = match self {
            Self::Catalog(v) | Self::Schema(v) | Self::Timezone(v) | Self::Locale(v) => v,
        };
        if value.encode_utf16().count() > 256 || value.chars().any(char::is_control) {
            return Err(CodecError::Bounds);
        }
        str_field(p, value)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let v = read_string(r)?;
        let p = match tag {
            1 => Self::Catalog(v),
            2 => Self::Schema(v),
            3 => Self::Timezone(v),
            4 => Self::Locale(v),
            _ => return Err(CodecError::Kind),
        };
        p.append(&mut Vec::new())?;
        Ok(p)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlProperties(pub Vec<SqlProperty>);
impl SqlProperties {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.0.len() > 4 || self.0.windows(2).any(|w| w[0].rank() >= w[1].rank()) {
            return Err(CodecError::NonCanonical);
        }
        p.push(self.0.len() as u8);
        for property in &self.0 {
            property.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let n = r.u8()? as usize;
        if n > 4 {
            return Err(CodecError::Bounds);
        }
        let mut entries = Vec::with_capacity(n);
        for _ in 0..n {
            entries.push(SqlProperty::read(r)?);
        }
        let v = Self(entries);
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub(crate) fn by_rank(&self, rank: u8) -> Result<&SqlProperty, CodecError> {
        self.0
            .iter()
            .find(|property| property.rank() == rank)
            .ok_or(CodecError::Inconsistent)
    }
    fn replace(&self, property: SqlProperty) -> Result<Self, CodecError> {
        let mut values = self.0.clone();
        match values.binary_search_by_key(&property.rank(), SqlProperty::rank) {
            Ok(i) => values[i] = property,
            Err(i) => values.insert(i, property),
        }
        let v = Self(values);
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"original-sql-session-properties-v17\0".to_vec();
        self.append(&mut p)?;
        Ok(digest(&p))
    }
}
/// Exact original user-visible selected SQL conditions. Generic denied,
/// unavailable, unknown/corrupt and capacity unrelated to sessions stay
/// separate; never infer one of these from an opaque transport failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlSessionRejection {
    RevisionConflict = 1,
    MutationConflict = 2,
    RevisionLimit = 3,
    OpenConflict = 4,
    ActiveQuota = 5,
    ReceiptExpired = 6,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SelectedSqlSessionRead {
    Observed(SqlSessionReadObservation),
    Rejected(SqlSessionRejection),
    Unavailable,
    ArchiveRequired(Vec<u8>),
}
/// Maximum canonical historical SQL session receipt read identity. It carries
/// only the bounded owner/key/session/property fields of the original read.
pub const MAX_SQL_SESSION_RECEIPT_READ_BYTES: usize = 16 * 1024;
const RECEIPT_READ_DOMAIN: &[u8] = b"PANGROVA-META-SQL-SESSION-RECEIPT-READ-V17\0";
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlSessionReceiptRead {
    Assignment(SqlSessionReadIntent),
    Open(SqlSessionOpenReadIntent),
}
impl SqlSessionReceiptRead {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = RECEIPT_READ_DOMAIN.to_vec();
        match self {
            Self::Assignment(i) => {
                if i.validate().is_err()
                    || !matches!(i.purpose, SqlSessionReadPurpose::AssignmentReceipt { .. })
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                i.owner.append(&mut p)?;
                p.extend(i.session_id);
                let SqlSessionReadPurpose::AssignmentReceipt { operation_id } = &i.purpose else {
                    return Err(CodecError::Inconsistent);
                };
                opaque(operation_id)?;
                framed(&mut p, operation_id)?;
            }
            Self::Open(i) => {
                i.validate()?;
                p.push(2);
                i.owner.append(&mut p)?;
                p.extend(i.key_sha256);
                p.extend(i.lifetime_ms.to_be_bytes());
                i.properties.append(&mut p)?;
            }
        }
        if p.len() > MAX_SQL_SESSION_RECEIPT_READ_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_SQL_SESSION_RECEIPT_READ_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(
            raw.strip_prefix(RECEIPT_READ_DOMAIN)
                .ok_or(CodecError::NonCanonical)?,
        );
        let v = match r.u8()? {
            1 => {
                let owner = SqlOwner::read(&mut r)?;
                let session_id = id(&mut r)?;
                let operation_id = read_frame(&mut r, 128)?;
                Self::Assignment(SqlSessionReadIntent {
                    owner,
                    session_id,
                    purpose: SqlSessionReadPurpose::AssignmentReceipt { operation_id },
                })
            }
            2 => {
                let owner = SqlOwner::read(&mut r)?;
                let key_sha256 = hash(&mut r)?;
                let lifetime_ms = r.u64()?;
                let properties = SqlProperties::read(&mut r)?;
                Self::Open(SqlSessionOpenReadIntent {
                    owner,
                    key_sha256,
                    lifetime_ms,
                    properties,
                })
            }
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Assignment(i) => {
                let SqlSessionReadPurpose::AssignmentReceipt { operation_id } = &i.purpose else {
                    return Err(CodecError::Inconsistent);
                };
                assignment_receipt_operation_id(&i.owner, i.session_id, operation_id)
            }
            Self::Open(i) => open_receipt_operation_id(&i.owner, i.key_sha256),
        }
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        Ok(digest(&self.encode()?))
    }
}
/// Original keyed OPEN identity is independent of the server-random candidate
/// UUID and is the same physical shared receipt key used by mutation.
pub fn open_receipt_operation_id(owner: &SqlOwner, key: Hash) -> Result<Vec<u8>, CodecError> {
    require_hash(&key)?;
    let mut p = b"PANGROVA-META-SQL-SESSION-OP-V17\0".to_vec();
    owner.append(&mut p)?;
    p.push(1);
    p.extend(key);
    Ok(digest(&p).to_vec())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlSessionOpenReadIntent {
    pub owner: SqlOwner,
    pub key_sha256: Hash,
    pub lifetime_ms: u64,
    pub properties: SqlProperties,
}
impl SqlSessionOpenReadIntent {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.owner.append(&mut Vec::new())?;
        require_hash(&self.key_sha256)?;
        if self.lifetime_ms < 1000 || self.lifetime_ms > MAX_LIFETIME_MS {
            return Err(CodecError::Bounds);
        }
        self.properties.append(&mut Vec::new())
    }
}
/// The same original assignment identity used by mutation and exact recovery lookup.
pub fn assignment_receipt_operation_id(
    owner: &SqlOwner,
    session: [u8; 16],
    operation: &[u8],
) -> Result<Vec<u8>, CodecError> {
    if session == [0; 16] {
        return Err(CodecError::Bounds);
    }
    opaque(operation)?;
    let mut p = b"PANGROVA-META-SQL-SESSION-OP-V17\0".to_vec();
    owner.append(&mut p)?;
    p.push(2);
    p.extend(session);
    framed(&mut p, operation)?;
    Ok(digest(&p).to_vec())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlSessionReadPurpose {
    ActiveHead,
    ClosedHead,
    AssignmentReceipt { operation_id: Vec<u8> },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlSessionReadIntent {
    pub owner: SqlOwner,
    pub session_id: [u8; 16],
    pub purpose: SqlSessionReadPurpose,
}
impl SqlSessionReadIntent {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.session_id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        self.owner.append(&mut Vec::new())?;
        if let SqlSessionReadPurpose::AssignmentReceipt { operation_id } = &self.purpose {
            opaque(operation_id)?;
        }
        Ok(())
    }
}
/// Positive selected row only. No local absence, historical revision scan, or new permission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlSessionReadObservation {
    pub owner: SqlOwner,
    pub session_id: [u8; 16],
    pub revision: u64,
    pub properties: SqlProperties,
    pub assigned_property: Option<SqlProperty>,
    pub expires_at: InstantValue,
    pub row_revision: u64,
    pub valid_through: InstantValue,
}
impl SqlSessionReadObservation {
    pub fn from_active(
        intent: &SqlSessionReadIntent,
        head: &SqlSessionHead,
        revision: &SqlSessionRevision,
        head_revision: u64,
        row_revision: u64,
        now: InstantValue,
    ) -> Result<Self, CodecError> {
        intent.validate()?;
        if intent.purpose != SqlSessionReadPurpose::ActiveHead
            || head_revision != row_revision
            || revision.session_id != head.session_id
            || revision.revision != head.current_revision
        {
            return Err(CodecError::Inconsistent);
        }
        head.require_active(&intent.owner, intent.session_id, revision.revision, now)?;
        Self::selected(intent, head, revision, row_revision, None)
    }
    /// A close changes only the head. The last revision row must predate it.
    pub fn from_closed(
        intent: &SqlSessionReadIntent,
        head: &SqlSessionHead,
        revision: &SqlSessionRevision,
        head_revision: u64,
        row_revision: u64,
        now: InstantValue,
    ) -> Result<Self, CodecError> {
        intent.validate()?;
        now.validate()?;
        if intent.purpose != SqlSessionReadPurpose::ClosedHead
            || head.closed_at.is_none_or(|closed| closed > now)
            || now >= head.replay_until()?
            || row_revision == 0
            || head_revision <= row_revision
            || revision.revision != head.current_revision
        {
            return Err(CodecError::Inconsistent);
        }
        Self::selected(intent, head, revision, head_revision, None)
    }

    pub fn from_assignment(
        intent: &SqlSessionReadIntent,
        head: &SqlSessionHead,
        revision: &SqlSessionRevision,
        row_revision: u64,
        receipt: &crate::source::publication::SourceAuthorityReceipt,
        now: InstantValue,
    ) -> Result<SelectedSqlSessionRead, CodecError> {
        intent.validate()?;
        now.validate()?;
        let SqlSessionReadPurpose::AssignmentReceipt { operation_id } = &intent.purpose else {
            return Err(CodecError::Kind);
        };
        let (operation, property) =
            revision.require_assignment_receipt(head, row_revision, receipt)?;
        if now < head.opened_at || operation != operation_id.as_slice() {
            return Err(CodecError::Inconsistent);
        }
        let original =
            Self::selected(intent, head, revision, row_revision, Some(property.clone()))?;
        if now >= original.valid_through {
            return Ok(SelectedSqlSessionRead::Rejected(
                SqlSessionRejection::ReceiptExpired,
            ));
        }
        Ok(SelectedSqlSessionRead::Observed(original))
    }
    pub fn from_open(
        intent: &SqlSessionOpenReadIntent,
        index: &SqlOpenIndex,
        head: &SqlSessionHead,
        revision: &SqlSessionRevision,
        row_revision: u64,
        receipt: &crate::source::publication::SourceAuthorityReceipt,
        now: InstantValue,
    ) -> Result<SelectedSqlSessionRead, CodecError> {
        use crate::source::publication::SourceOutcome;
        intent.validate()?;
        now.validate()?;
        head.append(&mut Vec::new())?;
        revision.append(&mut Vec::new())?;
        if index.owner != intent.owner
            || index.key_sha256 != intent.key_sha256
            || index.session_id != head.session_id
            || head.owner != intent.owner
            || head.open_key_sha256 != intent.key_sha256
            || revision.session_id != head.session_id
            || revision.revision != 0
            || revision.assigned_operation.is_some()
            || row_revision == 0
            || row_revision != receipt.applied_revision
            || receipt.operation_id != open_receipt_operation_id(&intent.owner, intent.key_sha256)?
            || now < head.opened_at
        {
            return Err(CodecError::Inconsistent);
        }
        let SourceOutcome::SqlSession {
            session_id,
            revision: 0,
            expires_at,
            properties,
            assigned_property_rank: None,
            closed: false,
        } = &receipt.outcome
        else {
            return Err(CodecError::Kind);
        };
        if *session_id != head.session_id
            || *expires_at != head.expires_at
            || properties != &revision.properties
        {
            return Err(CodecError::Inconsistent);
        }
        let horizon = head.replay_until()?;
        if now >= horizon {
            return Ok(SelectedSqlSessionRead::Rejected(
                SqlSessionRejection::ReceiptExpired,
            ));
        }
        if intent.lifetime_ms != head.lifetime_ms || intent.properties != revision.properties {
            return Ok(SelectedSqlSessionRead::Rejected(
                SqlSessionRejection::OpenConflict,
            ));
        }
        Ok(SelectedSqlSessionRead::Observed(Self {
            owner: intent.owner.clone(),
            session_id: head.session_id,
            revision: 0,
            properties: revision.properties.clone(),
            assigned_property: None,
            expires_at: head.expires_at,
            row_revision,
            valid_through: horizon,
        }))
    }
    fn selected(
        intent: &SqlSessionReadIntent,
        head: &SqlSessionHead,
        revision: &SqlSessionRevision,
        row_revision: u64,
        assigned_property: Option<SqlProperty>,
    ) -> Result<Self, CodecError> {
        head.append(&mut Vec::new())?;
        revision.append(&mut Vec::new())?;
        if row_revision == 0
            || head.owner != intent.owner
            || head.session_id != intent.session_id
            || revision.session_id != head.session_id
            || revision.revision > head.current_revision
        {
            return Err(CodecError::Inconsistent);
        }
        let valid_through = match intent.purpose {
            SqlSessionReadPurpose::ActiveHead => head.expires_at,
            SqlSessionReadPurpose::ClosedHead | SqlSessionReadPurpose::AssignmentReceipt { .. } => {
                head.replay_until()?
            }
        };
        Ok(Self {
            owner: intent.owner.clone(),
            session_id: intent.session_id,
            revision: revision.revision,
            properties: revision.properties.clone(),
            assigned_property,
            expires_at: head.expires_at,
            row_revision,
            valid_through,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlSessionHead {
    pub owner: SqlOwner,
    pub session_id: [u8; 16],
    pub current_revision: u64,
    pub opened_at: InstantValue,
    pub expires_at: InstantValue,
    pub closed_at: Option<InstantValue>,
    pub open_key_sha256: Hash,
    pub lifetime_ms: u64,
}
/// A receipt retains the expiry fixed at OPEN, even after SET, close or archival.
pub fn sql_session_replay_until(expires_at: InstantValue) -> Result<InstantValue, CodecError> {
    expires_at.checked_add_millis(168 * 60 * 60 * 1000)
}

impl SqlSessionHead {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.open_key_sha256)?;
        if self.session_id == [0; 16]
            || self.current_revision > MAX_REVISION
            || self.lifetime_ms < 1000
            || self.lifetime_ms > MAX_LIFETIME_MS
            || self.opened_at.checked_add_millis(self.lifetime_ms)? != self.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.session_id);
        p.extend(self.current_revision.to_be_bytes());
        self.opened_at.append(p);
        self.expires_at.append(p);
        match self.closed_at {
            None => p.push(0),
            Some(at) => {
                at.validate()?;
                if at < self.opened_at {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                at.append(p);
            }
        }
        p.extend(self.open_key_sha256);
        p.extend(self.lifetime_ms.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            owner: SqlOwner::read(r)?,
            session_id: id(r)?,
            current_revision: r.u64()?,
            opened_at: InstantValue::read(r)?,
            expires_at: InstantValue::read(r)?,
            closed_at: match r.u8()? {
                0 => None,
                1 => Some(InstantValue::read(r)?),
                _ => return Err(CodecError::NonCanonical),
            },
            open_key_sha256: hash(r)?,
            lifetime_ms: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn replay_until(&self) -> Result<InstantValue, CodecError> {
        sql_session_replay_until(self.expires_at)
    }
    pub fn require_active(
        &self,
        owner: &SqlOwner,
        session: [u8; 16],
        revision: u64,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        now.validate()?;
        if &self.owner != owner
            || self.session_id != session
            || self.current_revision != revision
            || self.closed_at.is_some()
            || now < self.opened_at
            || now >= self.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlSessionRevision {
    pub session_id: [u8; 16],
    pub revision: u64,
    pub properties: SqlProperties,
    assigned_operation: Option<SqlAssignment>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
struct SqlAssignment {
    operation_id: Vec<u8>,
    // SET can leave every value unchanged. Its key cannot be inferred from the resulting map.
    property_rank: u8,
}
impl SqlSessionRevision {
    pub fn assignment(&self) -> Result<(&[u8], &SqlProperty), CodecError> {
        let assignment = self
            .assigned_operation
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let property = self.properties.by_rank(assignment.property_rank)?;
        Ok((&assignment.operation_id, property))
    }
    /// Check immutable identity before applying any caller's read window.
    /// Snapshot validation has no issuer, active session or current DDL owner.
    pub fn require_assignment_receipt(
        &self,
        head: &SqlSessionHead,
        row_revision: u64,
        receipt: &crate::source::publication::SourceAuthorityReceipt,
    ) -> Result<(&[u8], &SqlProperty), CodecError> {
        let crate::source::publication::SourceOutcome::SqlSession {
            session_id,
            revision,
            expires_at,
            properties,
            assigned_property_rank: Some(rank),
            closed: false,
        } = &receipt.outcome
        else {
            return Err(CodecError::Kind);
        };
        let (operation, property) = self.assignment()?;
        if row_revision == 0
            || row_revision != receipt.applied_revision
            || self.session_id != head.session_id
            || self.session_id != *session_id
            || self.revision == 0
            || self.revision != *revision
            || self.revision > head.current_revision
            || *expires_at != head.expires_at
            || properties != &self.properties
            || *rank != property.rank()
            || receipt.operation_id
                != assignment_receipt_operation_id(&head.owner, self.session_id, operation)?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok((operation, property))
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.session_id == [0; 16]
            || self.revision > MAX_REVISION
            || (self.revision == 0) != self.assigned_operation.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.session_id);
        p.extend(self.revision.to_be_bytes());
        self.properties.append(p)?;
        match &self.assigned_operation {
            None => p.push(0),
            Some(_) => {
                let (op, property) = self.assignment()?;
                opaque(op)?;
                p.push(1);
                framed(p, op)?;
                p.push(property.rank());
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            session_id: id(r)?,
            revision: r.u64()?,
            properties: SqlProperties::read(r)?,
            assigned_operation: match r.u8()? {
                0 => None,
                1 => Some(SqlAssignment {
                    operation_id: read_frame(r, 128)?,
                    property_rank: r.u8()?,
                }),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlSessionCell {
    Head(SqlSessionHead),
    Revision(SqlSessionRevision),
    OpenIndex(SqlOpenIndex),
    TenantRoster(SqlTenantRoster),
}
impl SqlSessionCell {
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        match self {
            Self::Head(v) => {
                p.push(1);
                v.append(&mut p)?;
            }
            Self::Revision(v) => {
                p.push(2);
                v.append(&mut p)?;
            }
            Self::OpenIndex(v) => {
                p.push(3);
                v.append(&mut p)?;
            }
            Self::TenantRoster(v) => {
                p.push(4);
                v.append(&mut p)?;
            }
        }
        storage::encode(
            Kind::SourceSqlSession,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_RECORD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::SourceSqlSession,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_RECORD,
        )?;
        if f != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = match r.u8()? {
            1 => Self::Head(SqlSessionHead::read(&mut r)?),
            2 => Self::Revision(SqlSessionRevision::read(&mut r)?),
            3 => Self::OpenIndex(SqlOpenIndex::read(&mut r)?),
            4 => Self::TenantRoster(SqlTenantRoster::read(&mut r)?),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Head(h) => sql_head_key(generation, h.session_id),
            Self::Revision(r) => sql_revision_key(generation, r.session_id, r.revision),
            Self::OpenIndex(x) => sql_open_index_key(generation, &x.owner, &x.key_sha256),
            Self::TenantRoster(x) => sql_tenant_roster_commitment_key(generation, x.tenant_sha256),
        }
    }
}
fn key(generation: u64, tag: u8, fields: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    let mut p = crate::state::generation_prefix(generation)?;
    p.extend([tag, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    for f in fields {
        framed(&mut p, f)?;
    }
    Ok(p)
}
pub fn sql_head_key(g: u64, id: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    if id == [0; 16] {
        return Err(CodecError::Bounds);
    }
    key(g, 36, &[&[1], &id])
}
pub fn sql_revision_key(g: u64, id: [u8; 16], revision: u64) -> Result<Vec<u8>, CodecError> {
    if id == [0; 16] || revision > MAX_REVISION {
        return Err(CodecError::Bounds);
    }
    key(g, 36, &[&[2], &id, &revision.to_be_bytes()])
}
pub fn sql_query_admission_key(g: u64, query: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(query)?;
    key(g, 37, &[query])
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlOpenIndex {
    pub owner: SqlOwner,
    pub key_sha256: Hash,
    pub session_id: [u8; 16],
}
impl SqlOpenIndex {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.key_sha256)?;
        if self.session_id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.key_sha256);
        p.extend(self.session_id);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            owner: SqlOwner::read(r)?,
            key_sha256: hash(r)?,
            session_id: id(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
pub fn sql_open_index_key(g: u64, owner: &SqlOwner, digest: &Hash) -> Result<Vec<u8>, CodecError> {
    let mut p = Vec::new();
    owner.append(&mut p)?;
    require_hash(digest)?;
    key(g, 36, &[&[3], &p, digest])
}
/// Domain-separated commitments compact the existing quota index only;
/// the selected immutable ACL and session head retain the exact raw identity.
pub fn sql_roster_tenant_commitment(tenant: &str) -> Result<Hash, CodecError> {
    text(tenant)?;
    if tenant.contains('\0') || tenant.len() > 1024 {
        return Err(CodecError::Bounds);
    }
    let mut body = b"PANGROVA-META-SQL-ROSTER-TENANT-V17\0".to_vec();
    framed(&mut body, tenant.as_bytes())?;
    Ok(digest(&body))
}
pub fn sql_roster_principal_commitment(principal: &str) -> Result<Hash, CodecError> {
    let mut body = b"PANGROVA-META-SQL-ROSTER-PRINCIPAL-V17\0".to_vec();
    str_field(&mut body, principal)?;
    Ok(digest(&body))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlActiveMember {
    pub principal_sha256: Hash,
    pub session_id: [u8; 16],
    pub expires_at: InstantValue,
}
impl SqlActiveMember {
    pub fn from_head(head: &SqlSessionHead) -> Result<Self, CodecError> {
        head.append(&mut Vec::new())?;
        if head.closed_at.is_some() {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            principal_sha256: sql_roster_principal_commitment(&head.owner.principal)?,
            session_id: head.session_id,
            expires_at: head.expires_at,
        })
    }
    pub fn require_head(&self, head: &SqlSessionHead) -> Result<(), CodecError> {
        if self != &Self::from_head(head)? {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// Exact original bounded tenant active-session index (128 tenant/8 owner).
/// Expired entries may be removed from this admission index, NEVER from the
/// underlying immutable session/replay history. A commitment is not an identity grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlTenantRoster {
    pub tenant_sha256: Hash,
    pub active: Vec<SqlActiveMember>,
}
impl SqlTenantRoster {
    pub fn empty(tenant: &str) -> Result<Self, CodecError> {
        Ok(Self {
            tenant_sha256: sql_roster_tenant_commitment(tenant)?,
            active: vec![],
        })
    }
    pub fn require_tenant(&self, tenant: &str) -> Result<(), CodecError> {
        if self.tenant_sha256 != sql_roster_tenant_commitment(tenant)? {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.tenant_sha256)?;
        if self.active.len() > 128
            || self
                .active
                .windows(2)
                .any(|w| w[0].session_id >= w[1].session_id)
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.tenant_sha256);
        p.extend((self.active.len() as u16).to_be_bytes());
        for m in &self.active {
            require_hash(&m.principal_sha256)?;
            p.extend(m.principal_sha256);
            if m.session_id == [0; 16] {
                return Err(CodecError::Bounds);
            }
            p.extend(m.session_id);
            m.expires_at.validate()?;
            m.expires_at.append(p);
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tenant_sha256 = hash(r)?;
        let n = r.u16()? as usize;
        if n > 128 {
            return Err(CodecError::Bounds);
        }
        let mut active = Vec::with_capacity(n);
        for _ in 0..n {
            active.push(SqlActiveMember {
                principal_sha256: hash(r)?,
                session_id: id(r)?,
                expires_at: InstantValue::read(r)?,
            });
        }
        let v = Self {
            tenant_sha256,
            active,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn admit(&self, head: &SqlSessionHead, now: InstantValue) -> Result<Self, CodecError> {
        self.append(&mut Vec::new())?;
        self.require_tenant(&head.owner.tenant)?;
        head.append(&mut Vec::new())?;
        now.validate()?;
        if head.opened_at != now || head.closed_at.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let member = SqlActiveMember::from_head(head)?;
        let mut next = self.clone();
        next.active.retain(|m| m.expires_at > now);
        if next.active.len() >= 128
            || next
                .active
                .iter()
                .filter(|m| m.principal_sha256 == member.principal_sha256)
                .count()
                >= 8
        {
            return Err(CodecError::Bounds);
        }
        let idx = next
            .active
            .binary_search_by_key(&head.session_id, |m| m.session_id)
            .err()
            .ok_or(CodecError::Inconsistent)?;
        next.active.insert(idx, member);
        next.append(&mut Vec::new())?;
        Ok(next)
    }
    pub fn close(&self, head: &SqlSessionHead, now: InstantValue) -> Result<Self, CodecError> {
        self.append(&mut Vec::new())?;
        self.require_tenant(&head.owner.tenant)?;
        let mut next = self.clone();
        if let Ok(i) = next
            .active
            .binary_search_by_key(&head.session_id, |m| m.session_id)
        {
            next.active[i].require_head(head)?;
            next.active.remove(i);
        } else if head.closed_at.is_none() && head.expires_at > now {
            return Err(CodecError::Inconsistent);
        }
        next.active.retain(|m| m.expires_at > now);
        Ok(next)
    }
}
fn sql_tenant_roster_commitment_key(g: u64, commitment: Hash) -> Result<Vec<u8>, CodecError> {
    require_hash(&commitment)?;
    key(g, 36, &[&[4], &commitment])
}
pub fn sql_tenant_roster_key(g: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
    sql_tenant_roster_commitment_key(g, sql_roster_tenant_commitment(tenant)?)
}
/// Existing SqlOwner bounds allow at most 512 UTF-16 units per raw name,
/// no more than three UTF-8 bytes each. Include the closed-at field so
/// even a selected closed head can be checked and rejected within the cap.
pub fn max_sql_session_head_bytes() -> Result<usize, CodecError> {
    storage::max_encoded_envelope_bytes(1 + 2 * (2 + 512 * 3) + 16 + 8 + 12 + 12 + 1 + 12 + 32 + 8)
}
pub fn max_sql_session_cell_bytes() -> Result<usize, CodecError> {
    storage::max_encoded_envelope_bytes(MAX_RECORD)
}

/// Original freeze immutable query acceptance identity. The exact selected
/// current session revision is checked once; later SET/close does not mutate
/// this positively admitted query, and a new query cannot reuse this record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalQueryAdmission {
    pub owner: SqlOwner,
    pub query_operation_id: Vec<u8>,
    pub session_id: [u8; 16],
    pub session_revision: u64,
    pub admitted_at: InstantValue,
    pub expires_at: InstantValue,
    pub raw_request_fingerprint: Hash,
    pub scoped_request_fingerprint: Hash,
    pub effective_properties_sha256: Hash,
}
impl OriginalQueryAdmission {
    pub fn scoped_fingerprint(
        owner: &SqlOwner,
        session: [u8; 16],
        revision: u64,
        raw: Hash,
    ) -> Hash {
        digest(
            format!(
                "pangrova-sql-session-v1\0{}\0{}\0{}\0{}",
                owner.tenant,
                uuid_text(session),
                revision,
                encode_lower(&raw)
            )
            .as_bytes(),
        )
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        opaque(&self.query_operation_id)?;
        self.admitted_at.validate()?;
        self.expires_at.validate()?;
        for h in [
            &self.raw_request_fingerprint,
            &self.scoped_request_fingerprint,
            &self.effective_properties_sha256,
        ] {
            require_hash(h)?;
        }
        if self.session_id == [0; 16]
            || self.session_revision > MAX_REVISION
            || self.admitted_at >= self.expires_at
            || self.scoped_request_fingerprint
                != Self::scoped_fingerprint(
                    &self.owner,
                    self.session_id,
                    self.session_revision,
                    self.raw_request_fingerprint,
                )
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.query_operation_id)?;
        p.extend(self.session_id);
        p.extend(self.session_revision.to_be_bytes());
        self.admitted_at.append(p);
        self.expires_at.append(p);
        p.extend(self.raw_request_fingerprint);
        p.extend(self.scoped_request_fingerprint);
        p.extend(self.effective_properties_sha256);
        Ok(())
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"original-query-sql-admission-v17\0".to_vec();
        self.append(&mut p)?;
        Ok(digest(&p))
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        self.append(&mut p)?;
        storage::encode(
            Kind::SourceSqlQueryAdmission,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_RECORD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::SourceSqlQueryAdmission,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_RECORD,
        )?;
        if f != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self {
            owner: SqlOwner::read(&mut r)?,
            query_operation_id: read_frame(&mut r, 128)?,
            session_id: id(&mut r)?,
            session_revision: r.u64()?,
            admitted_at: InstantValue::read(&mut r)?,
            expires_at: InstantValue::read(&mut r)?,
            raw_request_fingerprint: hash(&mut r)?,
            scoped_request_fingerprint: hash(&mut r)?,
            effective_properties_sha256: hash(&mut r)?,
        };
        r.finish()?;
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn require_intent(&self, intent: &FreezeQueryIntent) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.owner != intent.actor.owner
            || self.query_operation_id != intent.query_operation_id
            || self.session_id != intent.session_id
            || self.session_revision != intent.expected_revision
            || self.raw_request_fingerprint != intent.raw_request_fingerprint
            || self.effective_properties_sha256 != intent.effective_properties.commitment()?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_live_intent(
        &self,
        intent: &FreezeQueryIntent,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        self.require_intent(intent)?;
        now.validate()?;
        if now < self.admitted_at || now >= self.expires_at {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn evidence(&self) -> Result<OriginalSqlAdmissionEvidence<'_>, CodecError> {
        Ok(OriginalSqlAdmissionEvidence {
            query_operation_id: &self.query_operation_id,
            tenant: &self.owner.tenant,
            principal: &self.owner.principal,
            session_id: self.session_id,
            session_revision: self.session_revision,
            admitted_at: self.admitted_at,
            expires_at: self.expires_at,
            original_query_admission_sha256: self.commitment()?,
        })
    }
}

/// Original dedicated authenticated issuer, never an ordinary Coordinator.
/// Root enrollment is selected with the same current scope/authority and the
/// original actual Java AuthenticationManager authenticates the foreground user.
pub struct CurrentSessionIssuer<'a> {
    pub root: &'a MetaScopeRoute,
    pub route: &'a MetaScopeRoute,
    pub enrollment: &'a RootActorEnrollment,
    pub enrollment_revision: u64,
    pub certificate_sha256: Hash,
    pub authenticated_owner: &'a SqlOwner,
    pub effective_at: InstantValue,
}
impl CurrentSessionIssuer<'_> {
    pub fn require(
        &self,
        route: &MetaScopeRoute,
        owner: &SqlOwner,
        certificate: &Hash,
        enrollment_revision: u64,
    ) -> Result<(), CodecError> {
        self.root.validate()?;
        self.route.validate()?;
        self.effective_at.validate()?;
        self.enrollment.encode(self.enrollment_revision)?;
        if route != self.route
            || route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.root.scope_id != ROOT_DIRECTORY_SCOPE
            || self.root.cluster_incarnation != route.cluster_incarnation
            || self.root.group_id != route.group_id
            || !self.enrollment.active
            || self.enrollment.role != RootActorRole::AuthenticationIssuer
            || self.enrollment.cluster_incarnation != route.cluster_incarnation
            || self.enrollment.root_authority_epoch != self.root.authority_epoch
            || self.enrollment.allowed_scopes.as_slice()
                != [SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]
            || self.enrollment.certificate_sha256 != *certificate
            || self.certificate_sha256 != *certificate
            || self.enrollment_revision != enrollment_revision
            || self.authenticated_owner != owner
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

pub fn plan_open(
    owner: &SqlOwner,
    id: [u8; 16],
    key_digest: Hash,
    properties: SqlProperties,
    lifetime_ms: u64,
    now: InstantValue,
) -> Result<(SqlSessionHead, SqlSessionRevision), CodecError> {
    let expires_at = now.checked_add_millis(lifetime_ms)?;
    let head = SqlSessionHead {
        owner: owner.clone(),
        session_id: id,
        current_revision: 0,
        opened_at: now,
        expires_at,
        closed_at: None,
        open_key_sha256: key_digest,
        lifetime_ms,
    };
    let revision = SqlSessionRevision {
        session_id: id,
        revision: 0,
        properties,
        assigned_operation: None,
    };
    head.append(&mut Vec::new())?;
    revision.append(&mut Vec::new())?;
    Ok((head, revision))
}
pub fn plan_set(
    head: &SqlSessionHead,
    current: &SqlSessionRevision,
    owner: &SqlOwner,
    session: [u8; 16],
    revision: u64,
    operation: &[u8],
    property: SqlProperty,
    now: InstantValue,
) -> Result<(SqlSessionHead, SqlSessionRevision), CodecError> {
    head.require_active(owner, session, revision, now)?;
    current.append(&mut Vec::new())?;
    if current.session_id != session || current.revision != revision || revision >= MAX_REVISION {
        return Err(CodecError::Inconsistent);
    }
    let mut h = head.clone();
    h.current_revision += 1;
    let property_rank = property.rank();
    let next = SqlSessionRevision {
        session_id: session,
        revision: h.current_revision,
        properties: current.properties.replace(property)?,
        assigned_operation: Some(SqlAssignment {
            operation_id: operation.to_vec(),
            property_rank,
        }),
    };
    next.append(&mut Vec::new())?;
    Ok((h, next))
}
pub fn plan_close(
    head: &SqlSessionHead,
    owner: &SqlOwner,
    session: [u8; 16],
    now: InstantValue,
) -> Result<SqlSessionHead, CodecError> {
    head.append(&mut Vec::new())?;
    now.validate()?;
    if &head.owner != owner || head.session_id != session || now < head.opened_at {
        return Err(CodecError::Inconsistent);
    }
    let mut h = head.clone();
    if h.closed_at.is_none() {
        h.closed_at = Some(now);
    }
    Ok(h)
}
pub fn plan_freeze(
    head: &SqlSessionHead,
    revision: &SqlSessionRevision,
    owner: &SqlOwner,
    session: [u8; 16],
    expected: u64,
    query: &[u8],
    raw_fingerprint: Hash,
    effective_properties: SqlProperties,
    now: InstantValue,
) -> Result<OriginalQueryAdmission, CodecError> {
    head.require_active(owner, session, expected, now)?;
    revision.append(&mut Vec::new())?;
    if revision.session_id != session || revision.revision != expected {
        return Err(CodecError::Inconsistent);
    }
    // Effective query properties may explicitly override the four durable
    // defaults. The trusted original issuer validates original query receipt
    // fingerprint and exact properties; require all current defaults remain
    // present in the effective projection, not equal if explicitly overridden.
    effective_properties.append(&mut Vec::new())?;
    if revision.properties.0.iter().any(|p| {
        effective_properties
            .0
            .binary_search_by_key(&p.rank(), SqlProperty::rank)
            .is_err()
    }) {
        return Err(CodecError::Inconsistent);
    }
    let v = OriginalQueryAdmission {
        owner: owner.clone(),
        query_operation_id: query.to_vec(),
        session_id: session,
        session_revision: expected,
        admitted_at: now,
        expires_at: head.expires_at,
        raw_request_fingerprint: raw_fingerprint,
        scoped_request_fingerprint: OriginalQueryAdmission::scoped_fingerprint(
            owner,
            session,
            expected,
            raw_fingerprint,
        ),
        effective_properties_sha256: effective_properties.commitment()?,
    };
    v.append(&mut Vec::new())?;
    Ok(v)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionActor {
    pub owner: SqlOwner,
    pub issuer_certificate_sha256: Hash,
    pub enrollment_revision: u64,
}
impl SessionActor {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.issuer_certificate_sha256)?;
        if self.enrollment_revision == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.issuer_certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            owner: SqlOwner::read(r)?,
            issuer_certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlSessionMutation {
    Open {
        session_id: [u8; 16],
        open_key_sha256: Hash,
        properties: SqlProperties,
        lifetime_ms: u64,
    },
    Set {
        session_id: [u8; 16],
        expected_revision: u64,
        assignment_operation_id: Vec<u8>,
        execution_owner: crate::source::publication::DdlExecutionOwner,
        property: SqlProperty,
    },
    Close {
        session_id: [u8; 16],
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlSessionIntent {
    pub actor: SessionActor,
    pub mutation: SqlSessionMutation,
}
impl SqlSessionIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.actor.append(p)?;
        match &self.mutation {
            SqlSessionMutation::Open {
                session_id,
                open_key_sha256,
                properties,
                lifetime_ms,
            } => {
                if *session_id == [0; 16] || *lifetime_ms < 1000 || *lifetime_ms > MAX_LIFETIME_MS {
                    return Err(CodecError::Bounds);
                }
                require_hash(open_key_sha256)?;
                p.push(1);
                p.extend(session_id);
                p.extend(open_key_sha256);
                properties.append(p)?;
                p.extend(lifetime_ms.to_be_bytes());
            }
            SqlSessionMutation::Set {
                session_id,
                expected_revision,
                assignment_operation_id,
                execution_owner,
                property,
            } => {
                if *session_id == [0; 16] || *expected_revision >= MAX_REVISION {
                    return Err(CodecError::Bounds);
                }
                execution_owner.require_query(assignment_operation_id)?;
                p.push(2);
                p.extend(session_id);
                p.extend(expected_revision.to_be_bytes());
                opaque(assignment_operation_id)?;
                framed(p, assignment_operation_id)?;
                execution_owner.append(p)?;
                property.append(p)?;
            }
            SqlSessionMutation::Close { session_id } => {
                if *session_id == [0; 16] {
                    return Err(CodecError::Bounds);
                }
                p.push(3);
                p.extend(session_id);
            }
        }
        Ok(())
    }
    /// Original keyed open retry may carry a different server-issued random
    /// candidate UUID; the original key+request determines stable intent.
    pub(crate) fn append_stable(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match &self.mutation {
            SqlSessionMutation::Open {
                open_key_sha256,
                properties,
                lifetime_ms,
                ..
            } => {
                self.append(&mut Vec::new())?;
                self.actor.owner.append(p)?;
                p.push(1);
                p.extend(open_key_sha256);
                properties.append(p)?;
                p.extend(lifetime_ms.to_be_bytes());
                Ok(())
            }
            SqlSessionMutation::Set {
                session_id,
                expected_revision,
                assignment_operation_id,
                execution_owner,
                property,
            } => {
                execution_owner.require_query(assignment_operation_id)?;
                self.actor.owner.append(p)?;
                p.push(2);
                p.extend(session_id);
                p.extend(expected_revision.to_be_bytes());
                framed(p, assignment_operation_id)?;
                execution_owner.append(p)?;
                property.append(p)
            }
            SqlSessionMutation::Close { session_id } => {
                self.actor.owner.append(p)?;
                p.push(3);
                p.extend(session_id);
                Ok(())
            }
        }
    }
    pub fn shared_operation_id(&self) -> Result<Vec<u8>, CodecError> {
        match &self.mutation {
            SqlSessionMutation::Open {
                open_key_sha256, ..
            } => open_receipt_operation_id(&self.actor.owner, *open_key_sha256),
            SqlSessionMutation::Set {
                session_id,
                assignment_operation_id,
                ..
            } => assignment_receipt_operation_id(
                &self.actor.owner,
                *session_id,
                assignment_operation_id,
            ),
            SqlSessionMutation::Close { session_id } => {
                let mut p = b"PANGROVA-META-SQL-SESSION-OP-V17\0".to_vec();
                self.actor.owner.append(&mut p)?;
                p.push(3);
                p.extend(session_id);
                Ok(digest(&p).to_vec())
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let actor = SessionActor::read(r)?;
        let mutation = match r.u8()? {
            1 => SqlSessionMutation::Open {
                session_id: id(r)?,
                open_key_sha256: hash(r)?,
                properties: SqlProperties::read(r)?,
                lifetime_ms: r.u64()?,
            },
            2 => SqlSessionMutation::Set {
                session_id: id(r)?,
                expected_revision: r.u64()?,
                assignment_operation_id: read_frame(r, 128)?,
                execution_owner: crate::source::publication::DdlExecutionOwner::read(r)?,
                property: SqlProperty::read(r)?,
            },
            3 => SqlSessionMutation::Close { session_id: id(r)? },
            _ => return Err(CodecError::Kind),
        };
        let v = Self { actor, mutation };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreezeQueryIntent {
    pub actor: SessionActor,
    pub query_operation_id: Vec<u8>,
    pub session_id: [u8; 16],
    pub expected_revision: u64,
    pub raw_request_fingerprint: Hash,
    pub effective_properties: SqlProperties,
}
impl FreezeQueryIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.actor.append(p)?;
        opaque(&self.query_operation_id)?;
        require_hash(&self.raw_request_fingerprint)?;
        if self.session_id == [0; 16] || self.expected_revision > MAX_REVISION {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.query_operation_id)?;
        p.extend(self.session_id);
        p.extend(self.expected_revision.to_be_bytes());
        p.extend(self.raw_request_fingerprint);
        self.effective_properties.append(p)
    }
    pub fn shared_operation_id(&self) -> Result<Vec<u8>, CodecError> {
        opaque(&self.query_operation_id)?;
        let mut p = b"PANGROVA-META-SQL-QUERY-FREEZE-V17\0".to_vec();
        framed(&mut p, &self.query_operation_id)?;
        Ok(digest(&p).to_vec())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            actor: SessionActor::read(r)?,
            query_operation_id: read_frame(r, 128)?,
            session_id: id(r)?,
            expected_revision: r.u64()?,
            raw_request_fingerprint: hash(r)?,
            effective_properties: SqlProperties::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

#[cfg(test)]
mod selected_session_read_tests {
    use super::*;
    use crate::source::publication::{SourceAuthorityReceipt, SourceOutcome};
    fn when(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn owner() -> SqlOwner {
        SqlOwner {
            tenant: "tenant".into(),
            principal: "reader".into(),
        }
    }
    fn head() -> SqlSessionHead {
        SqlSessionHead {
            owner: owner(),
            session_id: [1; 16],
            current_revision: 1,
            opened_at: when(10),
            expires_at: when(110),
            closed_at: None,
            open_key_sha256: [2; 32],
            lifetime_ms: 100_000,
        }
    }
    fn revision() -> SqlSessionRevision {
        SqlSessionRevision {
            session_id: [1; 16],
            revision: 1,
            properties: SqlProperties(vec![SqlProperty::Catalog("lake".into())]),
            assigned_operation: Some(SqlAssignment {
                operation_id: b"query".to_vec(),
                property_rank: 1,
            }),
        }
    }
    fn active() -> SqlSessionReadIntent {
        SqlSessionReadIntent {
            owner: owner(),
            session_id: [1; 16],
            purpose: SqlSessionReadPurpose::ActiveHead,
        }
    }
    #[test]
    fn closed_head_requires_committed_close_exact_owner_revision_and_live_replay_window() {
        let request = SqlSessionReadIntent {
            purpose: SqlSessionReadPurpose::ClosedHead,
            ..active()
        };
        let mut h = head();
        let row = revision();
        let read = SqlSessionReadObservation::from_closed;
        assert!(read(&request, &h, &row, 8, 7, when(25)).is_err());
        h.closed_at = Some(when(25));
        let closed = read(&request, &h, &row, 8, 7, when(25)).unwrap();
        assert_eq!(closed.row_revision, 8);
        assert_eq!(closed.valid_through, h.replay_until().unwrap());
        assert!(read(&request, &h, &row, 8, 7, when(111)).is_ok());
        assert!(read(&request, &h, &row, 8, 7, when(24)).is_err());
        assert!(read(&request, &h, &row, 8, 7, h.replay_until().unwrap()).is_err());
        assert!(read(&request, &h, &row, 7, 7, when(25)).is_err());
        assert!(read(&active(), &h, &row, 8, 7, when(25)).is_err());
        let mut foreign = request.clone();
        foreign.owner.principal = "other".into();
        assert!(read(&foreign, &h, &row, 8, 7, when(25)).is_err());
        let mut stale = h.clone();
        stale.current_revision += 1;
        assert!(read(&request, &stale, &row, 8, 7, when(25)).is_err());
    }

    fn assignment() -> SqlSessionReadIntent {
        SqlSessionReadIntent {
            purpose: SqlSessionReadPurpose::AssignmentReceipt {
                operation_id: b"query".to_vec(),
            },
            ..active()
        }
    }
    fn receipt() -> SourceAuthorityReceipt {
        SourceAuthorityReceipt {
            operation_id: assignment_receipt_operation_id(&owner(), [1; 16], b"query").unwrap(),
            intent_sha256: [5; 32],
            applied_revision: 20,
            absolute_deadline: when(60),
            outcome: SourceOutcome::SqlSession {
                session_id: [1; 16],
                revision: 1,
                expires_at: when(110),
                properties: revision().properties,
                assigned_property_rank: Some(1),
                closed: false,
            },
        }
    }
    #[test]
    fn compact_roster_supports_complete_original_tenant_and_principal_quota() {
        let tenant = "😀".repeat(255);
        let mut roster = SqlTenantRoster::empty(&tenant).unwrap();
        let mut heads = Vec::new();
        for group in 0..16u8 {
            let principal = format!("p{group:02}{}", "😀".repeat(252));
            for j in 1..=8u8 {
                let n = group * 8 + j;
                let mut h = head();
                h.owner = SqlOwner {
                    tenant: tenant.clone(),
                    principal: principal.clone(),
                };
                h.session_id = [n; 16];
                h.open_key_sha256 = [n; 32];
                roster = roster.admit(&h, when(10)).unwrap();
                heads.push(h);
            }
            if group == 0 {
                let mut ninth = heads[0].clone();
                ninth.session_id = [129; 16];
                ninth.open_key_sha256 = [129; 32];
                assert!(roster.admit(&ninth, when(10)).is_err());
            }
        }
        assert_eq!(roster.active.len(), 128);
        let cell = SqlSessionCell::TenantRoster(roster.clone());
        let raw = cell.encode(6).unwrap();
        let (_, _, payload) = storage::decode(
            Kind::SourceSqlSession,
            &raw,
            FEATURE_SOURCE_PUBLICATION,
            MAX_RECORD,
        )
        .unwrap();
        assert_eq!(payload.len(), 7715);
        assert!(raw.len() < 8192);
        assert_eq!(SqlSessionCell::decode(&raw).unwrap().1, cell);
        assert_eq!(
            cell.key(7).unwrap(),
            sql_tenant_roster_key(7, &tenant).unwrap()
        );
        let mut extra = heads[0].clone();
        extra.session_id = [129; 16];
        extra.open_key_sha256 = [129; 32];
        extra.owner.principal = "additional".into();
        assert!(roster.admit(&extra, when(10)).is_err());
        for (m, h) in roster.active.iter().zip(&heads) {
            m.require_head(h).unwrap();
        }
        let mut wrong = heads[0].clone();
        wrong.owner.principal = "other".into();
        assert!(roster.active[0].require_head(&wrong).is_err());
        let mut wrong = heads[0].clone();
        wrong.owner.tenant = "other".into();
        assert!(roster.close(&wrong, when(11)).is_err());
        let mut duplicate = roster.clone();
        duplicate.active[1] = duplicate.active[0].clone();
        assert!(SqlSessionCell::TenantRoster(duplicate).encode(7).is_err());
        let mut corrupt = roster.clone();
        corrupt.active[0].principal_sha256 = corrupt.active[8].principal_sha256;
        assert!(corrupt.active[0].require_head(&heads[0]).is_err());
        let after = roster.close(&heads[0], when(11)).unwrap();
        assert_eq!(after.active.len(), 127);
    }
    #[test]
    fn exact_active_head_requires_current_open_revision_and_owner() {
        let h = head();
        let r = revision();
        let i = active();
        let got = SqlSessionReadObservation::from_active(&i, &h, &r, 20, 20, when(50)).unwrap();
        assert_eq!(got.properties, r.properties);
        assert_eq!(got.revision, 1);
        assert_eq!(got.valid_through, h.expires_at);
        assert!(SqlSessionReadObservation::from_active(&i, &h, &r, 21, 20, when(50)).is_err());
        let mut wrong = i.clone();
        wrong.owner.principal = "other".into();
        assert!(SqlSessionReadObservation::from_active(&wrong, &h, &r, 20, 20, when(50)).is_err());
        assert!(SqlSessionReadObservation::from_active(&i, &h, &r, 20, 20, when(110)).is_err());
        let mut closed = h.clone();
        closed.closed_at = Some(when(51));
        assert!(SqlSessionReadObservation::from_active(&i, &closed, &r, 20, 20, when(52)).is_err());
    }
    #[test]
    fn unchanged_set_retains_the_exact_assignment_in_the_revision() {
        let mut h = head();
        h.current_revision = 0;
        let catalog = SqlProperty::Catalog("lake".into());
        let schema = SqlProperty::Schema("sales".into());
        let open = SqlSessionRevision {
            session_id: h.session_id,
            revision: 0,
            properties: SqlProperties(vec![catalog.clone(), schema.clone()]),
            assigned_operation: None,
        };
        for property in [catalog, schema] {
            let (head, next) = plan_set(
                &h,
                &open,
                &owner(),
                h.session_id,
                0,
                b"query",
                property.clone(),
                when(50),
            )
            .unwrap();
            assert_eq!(next.properties, open.properties);
            let encoded = SqlSessionCell::Revision(next).encode(20).unwrap();
            let (20, SqlSessionCell::Revision(mut restored)) =
                SqlSessionCell::decode(&encoded).unwrap()
            else {
                panic!()
            };
            let mut original = receipt();
            let SourceOutcome::SqlSession {
                properties,
                assigned_property_rank,
                ..
            } = &mut original.outcome
            else {
                panic!()
            };
            *properties = open.properties.clone();
            *assigned_property_rank = Some(property.rank());
            let original =
                SourceAuthorityReceipt::decode(&original.encode(4096).unwrap(), 4096).unwrap();
            let SelectedSqlSessionRead::Observed(read) =
                SqlSessionReadObservation::from_assignment(
                    &assignment(),
                    &head,
                    &restored,
                    20,
                    &original,
                    when(120),
                )
                .unwrap()
            else {
                panic!()
            };
            assert_eq!(read.assigned_property, Some(property.clone()));

            // A different existing key also forms a canonical revision. Only the
            // independent original receipt can rule it out on a read-only replay.
            let mut substituted = restored.clone();
            let other = open.properties.0.iter().find(|p| **p != property).unwrap();
            substituted
                .assigned_operation
                .as_mut()
                .unwrap()
                .property_rank = other.rank();
            let bytes = SqlSessionCell::Revision(substituted).encode(20).unwrap();
            let (20, SqlSessionCell::Revision(other_key)) = SqlSessionCell::decode(&bytes).unwrap()
            else {
                panic!()
            };
            assert_eq!(other_key.assignment().unwrap().1, other);
            assert!(SqlSessionReadObservation::from_assignment(
                &assignment(),
                &head,
                &other_key,
                20,
                &original,
                when(120),
            )
            .is_err());

            let mut payload = Vec::new();
            restored.append(&mut payload).unwrap();
            payload.pop();
            assert!(SqlSessionRevision::read(&mut Cursor::new(&payload)).is_err());
            restored.assigned_operation.as_mut().unwrap().property_rank = 3;
            assert!(SqlSessionCell::Revision(restored).encode(20).is_err());
        }
    }

    #[test]
    fn receipt_key_is_mandatory_only_for_set_and_must_select_an_existing_property() {
        for (revision, closed, rank) in [
            (1, false, None),
            (1, false, Some(0)),
            (1, false, Some(2)),
            (0, false, Some(1)),
            (1, true, Some(1)),
        ] {
            let mut invalid = receipt();
            let SourceOutcome::SqlSession {
                revision: logical,
                closed: is_closed,
                assigned_property_rank,
                ..
            } = &mut invalid.outcome
            else {
                panic!()
            };
            *logical = revision;
            *is_closed = closed;
            *assigned_property_rank = rank;
            assert!(invalid.encode(4096).is_err());
        }
    }

    #[test]
    fn original_assignment_survives_later_revision_close_and_expiry_only_with_exact_receipt() {
        let mut h = head();
        h.current_revision = 2;
        h.closed_at = Some(when(60));
        let r = revision();
        let i = assignment();
        let receipt = receipt();
        let wire = receipt.encode(4096).unwrap();
        let selected = SourceAuthorityReceipt::decode(&wire, 4096).unwrap();
        let SelectedSqlSessionRead::Observed(got) =
            SqlSessionReadObservation::from_assignment(&i, &h, &r, 20, &selected, when(120))
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(got.revision, 1);
        assert_eq!(got.properties, r.properties);
        assert_eq!(
            got.assigned_property,
            Some(SqlProperty::Catalog("lake".into()))
        );
        assert_eq!(got.expires_at, when(110));
        assert_eq!(got.valid_through, h.replay_until().unwrap());
        assert!(
            SqlSessionReadObservation::from_assignment(&i, &h, &r, 21, &selected, when(120))
                .is_err()
        );
        let mut wrong = i.clone();
        wrong.purpose = SqlSessionReadPurpose::AssignmentReceipt {
            operation_id: b"other-query".to_vec(),
        };
        assert!(SqlSessionReadObservation::from_assignment(
            &wrong,
            &h,
            &r,
            20,
            &selected,
            when(120)
        )
        .is_err());
        let mut wrong = r.clone();
        wrong.properties = SqlProperties(vec![SqlProperty::Catalog("other".into())]);
        assert!(SqlSessionReadObservation::from_assignment(
            &i,
            &h,
            &wrong,
            20,
            &selected,
            when(120)
        )
        .is_err());
        assert_eq!(
            SqlSessionReadObservation::from_assignment(
                &i,
                &h,
                &r,
                20,
                &selected,
                h.replay_until().unwrap()
            )
            .unwrap(),
            SelectedSqlSessionRead::Rejected(SqlSessionRejection::ReceiptExpired)
        );
    }
    #[test]
    fn keyed_open_receipt_original_properties_and_lifetime_exact_without_transport_deadline() {
        let mut h = head();
        h.current_revision = 2;
        h.closed_at = Some(when(60));
        let r = SqlSessionRevision {
            session_id: h.session_id,
            revision: 0,
            properties: SqlProperties(vec![SqlProperty::Catalog("lake".into())]),
            assigned_operation: None,
        };
        let index = SqlOpenIndex {
            owner: h.owner.clone(),
            key_sha256: h.open_key_sha256,
            session_id: h.session_id,
        };
        let request = SqlSessionOpenReadIntent {
            owner: h.owner.clone(),
            key_sha256: h.open_key_sha256,
            lifetime_ms: h.lifetime_ms,
            properties: r.properties.clone(),
        };
        let receipt = SourceAuthorityReceipt {
            operation_id: open_receipt_operation_id(&h.owner, h.open_key_sha256).unwrap(),
            intent_sha256: [9; 32],
            applied_revision: 3,
            absolute_deadline: when(30),
            outcome: SourceOutcome::SqlSession {
                session_id: h.session_id,
                revision: 0,
                expires_at: h.expires_at,
                properties: r.properties.clone(),
                assigned_property_rank: None,
                closed: false,
            },
        };
        let SelectedSqlSessionRead::Observed(original) =
            SqlSessionReadObservation::from_open(&request, &index, &h, &r, 3, &receipt, when(120))
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(original.revision, 0);
        assert_eq!(original.session_id, h.session_id);
        assert_eq!(original.valid_through, h.replay_until().unwrap());
        let mut changed = request.clone();
        changed.lifetime_ms += 1;
        assert_eq!(
            SqlSessionReadObservation::from_open(&changed, &index, &h, &r, 3, &receipt, when(120))
                .unwrap(),
            SelectedSqlSessionRead::Rejected(SqlSessionRejection::OpenConflict)
        );
        assert_eq!(
            SqlSessionReadObservation::from_open(
                &changed,
                &index,
                &h,
                &r,
                3,
                &receipt,
                h.replay_until().unwrap()
            )
            .unwrap(),
            SelectedSqlSessionRead::Rejected(SqlSessionRejection::ReceiptExpired)
        );
        let mut foreign = request.clone();
        foreign.owner.principal = "other".into();
        assert!(SqlSessionReadObservation::from_open(
            &foreign,
            &index,
            &h,
            &r,
            3,
            &receipt,
            when(120)
        )
        .is_err());
        let mut changed = receipt.clone();
        changed.operation_id = b"other".to_vec();
        assert!(SqlSessionReadObservation::from_open(
            &request,
            &index,
            &h,
            &r,
            3,
            &changed,
            when(120)
        )
        .is_err());
    }
}
