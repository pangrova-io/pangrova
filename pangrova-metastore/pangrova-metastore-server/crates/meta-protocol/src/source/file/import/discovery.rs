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
    Reserve(Box<Preparation>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub fence: i64,
    pub action: Action,
}
impl Change {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.fence <= 0 {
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
            Action::Reserve(v) => {
                p.push(6);
                v.append(p)?;
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let fence = positive(r)? as i64;
        let action = match r.u8()? {
            kind @ (1 | 2) => Action::Observe {
                ordinal: r.u16()?,
                head: Head::read(r)?,
                rejected: kind == 2,
            },
            3 => Action::Seal,
            4 => Action::AbortCancelled,
            5 => Action::Defer,
            6 => Action::Reserve(Box::new(Preparation::read(r)?)),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self { fence, action })
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Default)]
pub struct Progress {
    pub discovered: Vec<Head>,
    pub rejected: Option<Head>,
    pub sealed: Option<InstantValue>,
    pub aborted: bool,
}
impl Progress {
    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        o: &Submission,
        cancelled: bool,
    ) -> Result<(), CodecError> {
        let n = self.discovered.len();
        if n > o.paths.len()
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
                    p.push(3);
                    at.append(p);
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
            3 => v.sealed = Some(InstantValue::read(r)?),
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
        self.change.as_ref().map(|c| DdlExecutionOwner {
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
    pub fn pending(&self, revision: u64) -> Option<Pending> {
        (!self.progress.aborted).then_some(Pending {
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
    Base(Box<Capture>),
    List {
        exact: bool,
        after: u64,
        limit: usize,
    },
    Owned {
        id: [u8; 16],
        coordinator: String,
        incarnation: String,
        fence: i64,
        task: Option<String>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub ids: Vec<[u8; 16]>,
    pub next: u64,
}
