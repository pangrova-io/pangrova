// SPDX-License-Identifier: Apache-2.0
//! An authenticated statement names one stream incarnation and one predecessor epoch.
//! The statement binds the reserved target. Only an ACK can introduce an actual object version.
pub mod checkpoint;
pub mod commit;
pub mod history;
pub mod progress;
mod row;
use crate::{
    command::{framed, read_frame, text, InstantValue},
    index::Hash,
    object::{transfer::OriginalTransferCuts, ImmutableObjectRef},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        acl::TableIdentity,
        publication::DdlExecutionOwner,
        session::{hash, require_hash, SqlOwner},
    },
    state::generation_prefix,
    storage::{CodecError, Cursor, PersistedLogId},
};
pub use row::*;
use sha2::{Digest, Sha256};
pub struct SelectedDefinition {
    pub committed: Option<history::Page>,
    pub head: Head,
    pub progress: Option<Box<progress::Progress>>,
    pub enrollment: Option<Box<checkpoint::Enrollment>>,
}
pub const TAG: u8 = 76;
pub const PURPOSE: u16 = 128;
const MAX_BYTES: u64 = 1024 * 1024;
const MAX_NAME: usize = 255;
pub const MAX_ROWS: usize = 64;
type Id = [u8; 16];

fn name(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.trim().is_empty() || s == "*" || s.len() > MAX_NAME || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn read_name(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, MAX_NAME)?).map_err(|_| CodecError::Utf8)
}
fn positive(n: u64) -> Result<(), CodecError> {
    if n == 0 || n > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
fn id(r: &mut Cursor<'_>) -> Result<Id, CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub subject: SqlOwner,
    pub table: TableIdentity,
    pub name: String,
    pub checkpoint: Id,
}
impl Identity {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.table.tenant != self.subject.tenant || self.checkpoint == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        self.subject.append(p)?;
        self.table.append(p)?;
        name(p, &self.name)?;
        p.extend(self.checkpoint);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            subject: SqlOwner::read(r)?,
            table: TableIdentity::read(r)?,
            name: read_name(r)?,
            checkpoint: id(r)?,
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub revision: u64,
    pub identity: Identity,
    pub epoch: u64,
}
impl Request {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance)?;
        p.extend(self.acceptance);
        positive(self.revision)?;
        p.extend(self.revision.to_be_bytes());
        self.identity.append(p)?;
        // A fresh SQL operation cannot reuse a retired stream's checkpoint.
        if self.epoch == 0
            && self.identity.checkpoint != Sha256::digest(self.owner.execution_id.as_bytes())[..16]
        {
            return Err(CodecError::Inconsistent);
        }
        if self.epoch > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.epoch.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: hash(r)?,
            revision: r.u64()?,
            identity: Identity::read(r)?,
            epoch: r.u64()?,
        })
    }
}
pub use super::definition::{Action, Draft, Outcome};
pub type Intent = super::definition::Intent<Request>;
pub type Pending = super::definition::Pending<Request>;
impl super::definition::Parameters for Request {
    const PURPOSE: u16 = PURPOSE;
    const PATH: &'static str = "streams";
    const OP: &'static [u8] = b"PANGROVA-META-STREAM-OP-V17\0";
    const DDL: &'static [u8] = b"PANGROVA-META-STREAM-DDL-V17\0";
    fn owner(&self) -> &DdlExecutionOwner {
        &self.owner
    }
    fn actor(&self) -> &SqlOwner {
        &self.identity.subject
    }
    fn incarnation(&self) -> Id {
        self.identity.checkpoint
    }
    fn epoch(&self) -> u64 {
        self.epoch
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        Request::append(self, p)
    }
}
impl super::definition::Decode for Request {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Request::read(r)
    }
}
#[derive(Clone, Debug)]
pub struct StreamQuery {
    pub event_execution_id: Option<String>,
    pub committed: Option<history::Selection>,
    pub subject: SqlOwner,
    pub revision: u64,
    pub name: Option<String>,
}
impl StreamQuery {
    pub fn valid(&self) -> bool {
        self.subject.append(&mut Vec::new()).is_ok()
            && positive(self.revision).is_ok()
            && self.event_execution_id.as_ref().is_none_or(|id| {
                self.name.is_none()
                    && self.committed.is_none()
                    && matches!(crate::state::execution_owner_scope(id), Ok(scope)
                        if scope == crate::root::directory::EXECUTION_OWNER_SCOPE)
            })
            && self
                .committed
                .as_ref()
                .is_none_or(|s| self.name.is_some() && s.valid())
            && self
                .name
                .as_ref()
                .is_none_or(|n| name(&mut Vec::new(), n).is_ok())
    }
}

#[test]
fn exact_enrollment_cannot_be_combined_with_another_selection() {
    let mut query = StreamQuery {
        name: None,
        committed: None,
        revision: 5,
        subject: SqlOwner {
            tenant: "tenant".into(),
            principal: "owner".into(),
        },
        event_execution_id: Some("exec-1".into()),
    };
    assert!(query.valid());
    query.name = Some("another".into());
    assert!(!query.valid());
    query.name = None;
    query.event_execution_id = Some(crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into());
    assert!(!query.valid());
}
