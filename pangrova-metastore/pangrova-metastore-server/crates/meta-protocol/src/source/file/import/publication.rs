// SPDX-License-Identifier: Apache-2.0
//! A bound child is not a publication. Only accepted Lance evidence can close its hold.
use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Binding {
    pub child: String,
    pub base: u64,
    pub rows: Hash,
    pub sql: Hash,
}
impl Binding {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !crate::command::canonical_uuid(&self.child) || self.base >= i64::MAX as u64 {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.rows)?;
        require_hash(&self.sql)?;
        framed(p, self.child.as_bytes())?;
        p.extend(self.base.to_be_bytes());
        p.extend(self.rows);
        p.extend(self.sql);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            child: text(r, 36)?,
            base: r.u64()?,
            rows: hash(r)?,
            sql: hash(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Accepted {
    pub fingerprint: Hash,
    pub snapshot: Hash,
}
impl Accepted {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.fingerprint)?;
        require_hash(&self.snapshot)?;
        p.extend(self.fingerprint);
        p.extend(self.snapshot);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            fingerprint: hash(r)?,
            snapshot: hash(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Upload {
    pub ordinal: u16,
    pub content: Hash,
    pub id: String,
    // 0 pending, 1 original completion, 2 existing object, 3 aborted upload.
    pub status: u8,
    pub version: Option<String>,
}
impl Upload {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.content)?;
        valid_named_text(&self.id, 4096)?;
        if self.status > 3 || self.version.is_some() && self.status != 1 || self.id.len() > 4096 {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.ordinal.to_be_bytes());
        p.extend(self.content);
        framed(p, self.id.as_bytes())?;
        p.push(self.status);
        if let Some(v) = &self.version {
            valid_named_text(v, 4096)?;
            if v == "null" || v.len() > 4096 {
                return Err(CodecError::Inconsistent);
            }
        }
        framed(p, self.version.as_deref().unwrap_or_default().as_bytes())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let ordinal = r.u16()?;
        let content = hash(r)?;
        let id = text(r, 4096)?;
        let status = r.u8()?;
        let version = read_string(r, 4096, true)?;
        Ok(Self {
            ordinal,
            content,
            id,
            status,
            version: (!version.is_empty()).then_some(version),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Default)]
pub struct Lifecycle {
    pub upload: Option<Upload>,
    pub binding: Option<Binding>,
    pub started: bool,
    pub published: Option<Accepted>,
    pub stopped: bool,
}
impl Lifecycle {
    pub fn pending(&self) -> Option<&Upload> {
        self.upload.as_ref().filter(|v| v.status == 0)
    }
    pub fn terminal(&self) -> bool {
        self.stopped || self.published.is_some()
    }
    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        job: &Progress,
        o: &Submission,
        cancelled: bool,
    ) -> Result<(), CodecError> {
        if self == &Self::default()
            || o.exact
                && (self.upload.is_some()
                    || (self.started || self.published.is_some()) && job.native.is_none())
            || job.sealed.is_none()
            || self.terminal() && (job.open.is_some() || self.pending().is_some())
            || self
                .upload
                .as_ref()
                .is_some_and(|u| !job.copied(usize::from(u.ordinal)))
            || self
                .pending()
                .is_some_and(|u| job.joined(usize::from(u.ordinal)))
            || self.started && self.binding.is_none()
            || self.published.is_some() && (!self.started || self.stopped)
            || self.stopped && !cancelled && !self.started
            || self.binding.as_ref().is_some_and(|b| {
                b.base < o.base_version
                    || job.open.is_some()
                    || self.pending().is_some()
                    || (0..o.paths.len()).any(|i| !job.joined(i))
            })
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(self.upload.is_some().into());
        if let Some(u) = &self.upload {
            u.append(p)?;
        }
        p.push(self.binding.is_some().into());
        if let Some(b) = &self.binding {
            b.append(p)?;
        }
        p.push(self.started.into());
        p.push(self.published.is_some().into());
        if let Some(a) = &self.published {
            a.append(p)?;
        }
        p.push(self.stopped.into());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            upload: flag(r)?.then(|| Upload::read(r)).transpose()?,
            binding: flag(r)?.then(|| Binding::read(r)).transpose()?,
            started: flag(r)?,
            published: flag(r)?.then(|| Accepted::read(r)).transpose()?,
            stopped: flag(r)?,
        };
        if value == Self::default() {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Child {
    Missing,
    Pending,
    Accepted(Accepted),
    Aborted,
}

/// The reverse edge is installed exactly once, with the same CAS as starting the child.
/// A replacement parent can observe the accepted result but cannot reuse the retired fence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChildOwner {
    pub import_id: [u8; 16],
    pub child: String,
    pub parent: crate::source::publication::DdlExecutionOwner,
    pub request: Hash,
}

pub fn child_key(g: u64, child: &str) -> Result<Vec<u8>, CodecError> {
    if !crate::command::canonical_uuid(child) {
        return Err(CodecError::Inconsistent);
    }
    let mut p = generation_prefix(g)?;
    p.extend([PREPARATION_TAG, 4]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut p, child.as_bytes())?;
    Ok(p)
}

impl ChildOwner {
    /// StageImportRows.idempotencyKeyDigest in the Java child acceptance boundary.
    pub fn idempotency_key(&self) -> Hash {
        Sha256::digest(format!("stage-import-child:{}", id_text(&self.import_id)).as_bytes()).into()
    }

    pub fn selected(
        job: &Job,
        parent: crate::source::publication::DdlExecutionOwner,
    ) -> Result<Self, CodecError> {
        let life = &job.progress.lifecycle;
        let b = life.binding.as_ref().ok_or(CodecError::Inconsistent)?;
        let sealed = job.progress.sealed.ok_or(CodecError::Inconsistent)?;
        let import_id = job.original.import_id;
        if !life.started || parent.execution_id != execution(&import_id) {
            return Err(CodecError::Inconsistent);
        }
        let mode = if job.original.exact {
            job.progress
                .native
                .as_ref()
                .ok_or(CodecError::Inconsistent)?
                .require_original(job)?;
            "EXACT_VERSIONED"
        } else {
            "GOVERNED_CONTENT"
        };
        let (manifest, _) = preparation::manifest(job, sealed, mode, 0)?;
        let original = format!(
            "stage-import-child-v1:{manifest}:{}:{}",
            encode_lower(&b.sql),
            encode_lower(&b.rows)
        );
        Ok(Self {
            import_id,
            child: b.child.clone(),
            parent,
            request: Sha256::digest(original.as_bytes()).into(),
        })
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        child_key(g, &self.child)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.import_id == [0; 16]
            || self.parent.execution_id != execution(&self.import_id)
            || !crate::command::canonical_uuid(&self.child)
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.request)?;
        p.extend(self.import_id);
        framed(p, self.child.as_bytes())?;
        self.parent.append(p)?;
        p.extend(self.request);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            import_id: id(r)?,
            child: text(r, 36)?,
            parent: crate::source::publication::DdlExecutionOwner::read(r)?,
            request: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

/// Only UUID execution IDs can be Stage children. Other query IDs share no index space.
pub fn possible_child(g: u64, child: &str) -> Result<Option<Vec<u8>>, CodecError> {
    crate::command::canonical_uuid(child)
        .then(|| child_key(g, child))
        .transpose()
}
