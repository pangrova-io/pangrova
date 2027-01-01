// SPDX-License-Identifier: Apache-2.0
//! The immutable Stage request is never a provider observation or an execution grant.
use super::*;
mod copies;
mod copy;
pub mod directory;
pub mod exact;
pub mod reader;
pub mod retained;
pub use copy::*;
mod intake;
pub use intake::*;
mod discovery;
mod native_claim;
pub use native_claim::{native_projection, native_row_digest, NativeClaim};
mod frozen_read;
pub use copies::*;
pub use frozen_read::{FrozenChange, FrozenIssue, FrozenRead};
mod preparation;
mod publication;
use crate::index::Hash;
use crate::source::{
    acl::TableIdentity,
    session::{hash, id, require_hash},
};
pub use discovery::*;
pub use preparation::*;
pub use publication::*;

pub const TAG: u8 = 83;
pub const MAX_SUBMISSION: usize = 48 * 1024;
const DOMAIN: &[u8] = b"PANGROVA-STAGE-IMPORT-V17\0";

pub fn key(generation: u64, import_id: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    if *import_id == [0; 16] {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(generation)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(import_id);
    Ok(p)
}

fn text(r: &mut Cursor<'_>, limit: usize) -> Result<String, CodecError> {
    let v = read_string(r, limit, false)?;
    valid_named_text(&v, limit)?;
    Ok(v)
}
fn positive(r: &mut Cursor<'_>) -> Result<u64, CodecError> {
    let n = r.u64()?;
    if n == 0 || n > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(n)
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
fn selection(r: &mut Cursor<'_>) -> Result<Vec<Path>, CodecError> {
    let exact = flag(r)?;
    let count = r.u16()?;
    if !(1..=4096).contains(&count) {
        return Err(CodecError::Bounds);
    }
    let mut paths = Vec::<Path>::new();
    for _ in 0..count {
        let path = text(r, 4096)?;
        // StageSourceSelection uses Java String order, including supplementary characters.
        if path.starts_with(' ')
            || path.ends_with(' ')
            || path.contains(['%', '\\', '?', '#'])
            || path.split('/').any(|s| matches!(s, "" | "." | ".."))
            || paths
                .last()
                .is_some_and(|last| !last.name.encode_utf16().cmp(path.encode_utf16()).is_lt())
        {
            return Err(CodecError::NonCanonical);
        }
        let expected = if exact {
            let version = text(r, 4096)?;
            let size = r.u64()?;
            if version == "null" || size > i64::MAX as u64 {
                return Err(CodecError::Bounds);
            }
            Some((version, size))
        } else {
            None
        };
        paths.push(Path {
            name: path,
            expected,
        });
    }
    Ok(paths)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Submission {
    pub import_id: [u8; 16],
    pub principal: String,
    pub table: TableIdentity,
    pub stage: [u8; 16],
    pub stage_revision: InstantValue,
    pub profile: String,
    pub profile_incarnation: [u8; 16],
    pub profile_revision: u64,
    pub table_id: [u8; 16],
    pub physical_table_id: String,
    pub managed_column: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub base_version: u64,
    pub exact: bool,
    pub backend: Hash,
    pub paths: Vec<Path>,
    /// Includes exact managed column, physical identity, backend, publication mode and ordered selection.
    canonical: Vec<u8>,
    header: usize,
}
impl Submission {
    pub fn bytes(&self) -> &[u8] {
        &self.canonical
    }
    pub fn decode(canonical: Vec<u8>) -> Result<Self, CodecError> {
        if canonical.len() > MAX_SUBMISSION {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(&canonical);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let import_id = id(&mut r)?;
        let principal = text(&mut r, 1024)?;
        let table = TableIdentity::read(&mut r)?;
        let stage = id(&mut r)?;
        let stage_revision = InstantValue::read(&mut r)?;
        let profile = read_name(&mut r)?;
        let profile_incarnation = id(&mut r)?;
        let profile_revision = positive(&mut r)?;
        let table_id = id(&mut r)?;
        let catalog_incarnation = text(&mut r, 1024)?;
        let catalog_revision = positive(&mut r)?;
        let base_version = r.u64()?;
        if base_version > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let physical_table_id = text(&mut r, 4096)?;
        let managed_column = text(&mut r, 1024)?;
        let backend = hash(&mut r)?;
        require_hash(&backend)?;
        let exact = flag(&mut r)?;
        let header = canonical.len() - r.rest.len() + 1;
        let paths = selection(&mut r)?;
        r.finish()?;
        Ok(Self {
            import_id,
            principal,
            table,
            stage,
            stage_revision,
            profile,
            profile_incarnation,
            profile_revision,
            table_id,
            physical_table_id,
            managed_column,
            catalog_incarnation,
            catalog_revision,
            base_version,
            exact,
            backend,
            paths,
            canonical,
            header,
        })
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if Self::decode(self.canonical.clone())? != *self {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.canonical)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub certificate: Hash,
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    /// Zero creates a new request. Cancellation compares the observed row revision.
    pub expected: u64,
    pub change: Option<Change>,
    pub original: Submission,
}
impl Intent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        if self.enrollment == 0
            || self.enrollment > i64::MAX as u64
            || self.expected > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        for value in [&self.coordinator, &self.incarnation] {
            valid_named_text(value, MAX_COORDINATOR_TEXT)?;
            framed(p, value.as_bytes())?;
        }
        let encoded = if self.change.is_some() {
            if self.expected == 0
                && !matches!(
                    self.change.as_ref().map(|c| &c.action),
                    Some(Action::Intake(..))
                )
            {
                return Err(CodecError::Bounds);
            }
            self.expected | (1 << 63)
        } else {
            self.expected
        };
        p.extend(encoded.to_be_bytes());
        self.original.append(p)?;
        if let Some(change) = &self.change {
            change.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let certificate = hash(r)?;
        let enrollment = positive(r)?;
        let coordinator = text(r, 4096)?;
        let incarnation = text(r, 4096)?;
        let encoded = r.u64()?;
        Ok(Self {
            certificate,
            enrollment,
            coordinator,
            incarnation,
            expected: encoded & i64::MAX as u64,
            original: Submission::decode(read_frame(r, MAX_SUBMISSION)?)?,
            change: if encoded >> 63 == 1 {
                Some(Change::read(r)?)
            } else {
                None
            },
        })
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = DOMAIN.to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Job {
    pub original: Submission,
    pub stable_scope: Hash,
    pub cancelled: bool,
    pub progress: Progress,
}
impl Job {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.original.append(p)?;
        require_hash(&self.stable_scope)?;
        p.extend(self.stable_scope);
        p.push(self.cancelled.into());
        self.progress.append(p, &self.original, self.cancelled)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            original: Submission::decode(read_frame(r, MAX_SUBMISSION)?)?,
            stable_scope: hash(r)?,
            cancelled: flag(r)?,
            progress: Progress::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query {
    pub tenant: String,
    pub principal: String,
    pub import_id: [u8; 16],
}
impl Query {
    pub fn validate(&self) -> Result<(), CodecError> {
        key(1, &self.import_id)?;
        for v in [&self.tenant, &self.principal] {
            if v.len() > 1024 {
                return Err(CodecError::Bounds);
            }
            valid_named_text(v, 1024)?;
        }
        Ok(())
    }
}
pub type Observation = Option<(u64, Box<Job>)>;
