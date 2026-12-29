//! Window identity and its distinct execution-owner and scope fences.
use super::codec::bound_text;
use crate::codec::{CodecError, Cursor};
use crate::command::{framed, opaque, read_frame, MetaScopeRoute};
use crate::execution::owner::LeadershipPurpose;
use crate::root::directory::EXECUTION_OWNER_SCOPE;
use crate::state::{execution_owner_scope, AnchorState};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowIdentity {
    pub execution_id: String,
    pub window_id: Vec<u8>,
    pub attempt_number: u32,
}
impl TaskWindowIdentity {
    /// A compaction group uses its original run as both execution and lease holder.
    /// Page and group are part of the key; a successor never issues another group.
    pub fn compaction_term(&self) -> Result<Option<(LeadershipPurpose, i64)>, CodecError> {
        let Some(raw) = self.window_id.strip_prefix(b"table-compaction/v1\0") else {
            return Ok(None);
        };
        let mut c = Cursor::new(raw);
        let table_id = c.take(16)?.try_into().map_err(|_| CodecError::Bounds)?;
        let attempt_id: [u8; 16] = c.take(16)?.try_into().map_err(|_| CodecError::Bounds)?;
        let epoch = i64::try_from(c.u64()?).map_err(|_| CodecError::Bounds)?;
        let page = i64::try_from(c.u64()?).map_err(|_| CodecError::Bounds)?;
        let group = i64::try_from(c.u64()?).map_err(|_| CodecError::Bounds)?;
        c.finish()?;
        if table_id == [0; 16]
            || attempt_id == [0; 16]
            || epoch == 0
            || group < page
            || self.attempt_number != 1
            || !crate::command::canonical_uuid(&self.execution_id)
            || meta_common::hex::encode_lower(&attempt_id) != self.execution_id.replace('-', "")
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Some((
            LeadershipPurpose::TableMaintenance {
                table_id,
                attempt_id,
            },
            epoch,
        )))
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        self.compaction_term()?;
        if execution_owner_scope(&self.execution_id)? != EXECUTION_OWNER_SCOPE {
            return Err(CodecError::Inconsistent);
        }
        opaque(&self.window_id)?;
        if self.attempt_number == 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, self.execution_id.as_bytes())?;
        framed(p, &self.window_id)?;
        p.extend(self.attempt_number.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            execution_id: String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?,
            window_id: read_frame(r, crate::command::MAX_ID_BYTES)?,
            attempt_number: r.u32()?,
        };
        value.validate()?;
        Ok(value)
    }
}

/// Exact current ExecutionAnchor fencing identity. The anchor version is not
/// part of the fence because lease renewal preserves the same token domain.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowOwnerFence {
    pub execution_id: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fencing_token: i64,
}
impl TaskWindowOwnerFence {
    pub fn validate(&self) -> Result<(), CodecError> {
        if execution_owner_scope(&self.execution_id)? != EXECUTION_OWNER_SCOPE {
            return Err(CodecError::Inconsistent);
        }
        bound_text(&self.owner_id, 128)?;
        bound_text(&self.owner_incarnation, 64)?;
        if self.fencing_token <= 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn from_anchor(anchor: &AnchorState) -> Result<Self, CodecError> {
        let value = Self {
            execution_id: anchor.anchor.execution_id.clone(),
            owner_id: anchor.anchor.owner_id.clone(),
            owner_incarnation: anchor.anchor.owner_incarnation.clone(),
            fencing_token: anchor.anchor.fencing_token,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn require_anchor(&self, anchor: &AnchorState) -> Result<(), CodecError> {
        self.validate()?;
        if anchor.anchor.execution_id != self.execution_id
            || anchor.anchor.owner_id != self.owner_id
            || anchor.anchor.owner_incarnation != self.owner_incarnation
            || anchor.anchor.fencing_token != self.fencing_token
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, self.execution_id.as_bytes())?;
        framed(p, self.owner_id.as_bytes())?;
        framed(p, self.owner_incarnation.as_bytes())?;
        p.extend(self.fencing_token.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            execution_id: String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?,
            owner_id: String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?,
            owner_incarnation: String::from_utf8(read_frame(r, 256)?)
                .map_err(|_| CodecError::Utf8)?,
            fencing_token: r.u64()? as i64,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowScopeFence {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub scope_id: Vec<u8>,
    pub owner_epoch: u64,
    pub authority_epoch: u64,
}
impl TaskWindowScopeFence {
    pub fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.cluster_incarnation)?;
        opaque(&self.group_id)?;
        opaque(&self.scope_id)?;
        if self.scope_id != EXECUTION_OWNER_SCOPE
            || self.owner_epoch == 0
            || self.authority_epoch == 0
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn from_route(route: &MetaScopeRoute) -> Result<Self, CodecError> {
        route.validate()?;
        if route.scope_id != EXECUTION_OWNER_SCOPE {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            scope_id: route.scope_id.clone(),
            owner_epoch: route.owner_epoch,
            authority_epoch: route.authority_epoch,
        })
    }
    pub fn require_route(&self, route: &MetaScopeRoute) -> Result<(), CodecError> {
        self.validate()?;
        route.validate()?;
        if route.cluster_incarnation != self.cluster_incarnation
            || route.group_id != self.group_id
            || route.scope_id != self.scope_id
            || route.owner_epoch != self.owner_epoch
            || route.authority_epoch != self.authority_epoch
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.cluster_incarnation)?;
        framed(p, &self.group_id)?;
        framed(p, &self.scope_id)?;
        p.extend(self.owner_epoch.to_be_bytes());
        p.extend(self.authority_epoch.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            cluster_incarnation: read_frame(r, crate::command::MAX_ID_BYTES)?,
            group_id: read_frame(r, crate::command::MAX_ID_BYTES)?,
            scope_id: read_frame(r, crate::command::MAX_ID_BYTES)?,
            owner_epoch: r.u64()?,
            authority_epoch: r.u64()?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_group_requires_the_original_run_and_term() {
        let mut key = b"table-compaction/v1\0".to_vec();
        key.extend([1; 16]);
        key.extend([2; 16]);
        for number in [7i64, 3, 4] {
            key.extend(number.to_be_bytes());
        }
        let id = TaskWindowIdentity {
            execution_id: "02020202-0202-0202-0202-020202020202".into(),
            window_id: key,
            attempt_number: 1,
        };
        let expected = LeadershipPurpose::TableMaintenance {
            table_id: [1; 16],
            attempt_id: [2; 16],
        };
        assert_eq!(id.compaction_term().unwrap(), Some((expected, 7)));
        id.validate().unwrap();
        let mut changed = id.clone();
        changed.execution_id = "03030303-0303-0303-0303-030303030303".into();
        assert!(changed.validate().is_err());
        let mut changed = id.clone();
        changed.window_id.push(0);
        assert!(changed.validate().is_err());
        let mut changed = id.clone();
        changed.attempt_number = 2;
        assert!(changed.validate().is_err());
        let mut changed = id.clone();
        let start = changed.window_id.len() - 24;
        changed.window_id[start..start + 8].fill(0);
        assert!(changed.validate().is_err());
        let mut changed = id.clone();
        changed.window_id[start + 16..].fill(0);
        assert!(changed.validate().is_err());
        let mut changed = id;
        changed.window_id[start + 8] = 0x80;
        assert!(changed.validate().is_err());
    }
}
