//! Durable tenant charges. Ownership can change while a query retains its slot.
use super::owner::{self, EXECUTION_OWNER_FEATURE};
use crate::{
    command::{framed, read_frame},
    root::directory::EXECUTION_OWNER_SCOPE,
    state::{self, AnchorState},
    storage::{decode, encode, CodecError, Cursor, Kind},
};

pub(super) const SLOT_TAG: u8 = 54;
const MAX_PAYLOAD: usize = 2 + 128 + 2 + 512;

pub(crate) fn validate_id(id: &str) -> Result<(), CodecError> {
    if id.is_empty() || id.len() > 128 || id.trim() != id || id.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

pub(crate) fn read_id(c: &mut Cursor<'_>) -> Result<String, CodecError> {
    let result = String::from_utf8(read_frame(c, 128)?).map_err(|_| CodecError::Utf8)?;
    validate_id(&result)?;
    Ok(result)
}

pub fn slot_range(g: u64, tenant: &str) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    validate_id(tenant)?;
    let lower = owner::key(g, SLOT_TAG, EXECUTION_OWNER_SCOPE, &[tenant.as_bytes()])?;
    let upper = state::prefix_upper_bound(&lower)?;
    Ok((lower, upper))
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct QuerySlot {
    pub tenant_id: String,
    pub execution_id: String,
}

impl QuerySlot {
    pub fn for_anchor(anchor: &AnchorState) -> Option<Self> {
        if anchor.retired || anchor.quality_parent.is_some() {
            return None;
        }
        Some(Self {
            tenant_id: anchor.query_tenant.clone()?,
            execution_id: anchor.anchor.execution_id.clone(),
        })
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        owner::key(
            generation,
            SLOT_TAG,
            EXECUTION_OWNER_SCOPE,
            &[self.tenant_id.as_bytes(), self.execution_id.as_bytes()],
        )
    }

    fn validate(&self) -> Result<(), CodecError> {
        validate_id(&self.tenant_id)?;
        owner::id(&self.execution_id)
    }

    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut payload = Vec::new();
        framed(&mut payload, self.tenant_id.as_bytes())?;
        framed(&mut payload, self.execution_id.as_bytes())?;
        encode(
            Kind::ExecutionQuerySlot,
            revision,
            EXECUTION_OWNER_FEATURE,
            &payload,
            MAX_PAYLOAD,
        )
    }

    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, bytes) = decode(
            Kind::ExecutionQuerySlot,
            raw,
            EXECUTION_OWNER_FEATURE,
            MAX_PAYLOAD,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(bytes);
        let slot = Self {
            tenant_id: read_id(&mut c)?,
            execution_id: owner::read_id(&mut c)?,
        };
        c.finish()?;
        if slot.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, slot))
    }
}

// A single active child shares its parent's charge. The link is independent
// of the child's current fencing token so recovery cannot free the charge.
pub(super) const CHILD_TAG: u8 = 66;
const MAX_CHILD_PAYLOAD: usize = MAX_PAYLOAD + 2 + 512 + 8;

pub fn quality_child_key(generation: u64, parent: &str) -> Result<Vec<u8>, CodecError> {
    owner::id(parent)?;
    owner::key(
        generation,
        CHILD_TAG,
        EXECUTION_OWNER_SCOPE,
        &[parent.as_bytes()],
    )
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct QualityChild {
    pub parent_execution_id: String,
    pub parent_fencing_token: i64,
    pub execution_id: String,
    pub tenant_id: String,
}

impl QualityChild {
    pub fn for_anchor(anchor: &AnchorState) -> Option<Self> {
        if anchor.retired {
            return None;
        }
        let (id, token) = anchor.quality_parent.as_ref()?;
        Some(Self {
            parent_execution_id: id.clone(),
            parent_fencing_token: *token,
            execution_id: anchor.anchor.execution_id.clone(),
            tenant_id: anchor.query_tenant.clone()?,
        })
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        quality_child_key(generation, &self.parent_execution_id)
    }

    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        owner::id(&self.parent_execution_id)?;
        owner::id(&self.execution_id)?;
        validate_id(&self.tenant_id)?;
        if self.parent_fencing_token <= 0 || self.parent_execution_id == self.execution_id {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        framed(&mut p, self.parent_execution_id.as_bytes())?;
        p.extend(self.parent_fencing_token.to_be_bytes());
        framed(&mut p, self.execution_id.as_bytes())?;
        framed(&mut p, self.tenant_id.as_bytes())?;
        encode(
            Kind::ExecutionQualityChild,
            revision,
            EXECUTION_OWNER_FEATURE,
            &p,
            MAX_CHILD_PAYLOAD,
        )
    }

    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, p) = decode(
            Kind::ExecutionQualityChild,
            raw,
            EXECUTION_OWNER_FEATURE,
            MAX_CHILD_PAYLOAD,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let child = Self {
            parent_execution_id: owner::read_id(&mut c)?,
            parent_fencing_token: c.u64()? as i64,
            execution_id: owner::read_id(&mut c)?,
            tenant_id: read_id(&mut c)?,
        };
        c.finish()?;
        if child.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, child))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_ranges_distinguish_prefixes_and_bind_tenant_to_execution() {
        let slot = QuerySlot {
            tenant_id: "租户".into(),
            execution_id: "query".into(),
        };
        let raw = slot.encode(3).unwrap();
        assert_eq!(QuerySlot::decode(&raw).unwrap(), (3, slot.clone()));
        let key = slot.key(2).unwrap();
        let (lo, hi) = slot_range(2, "租户").unwrap();
        assert!(lo < key && key < hi);
        let other = QuerySlot {
            tenant_id: "租户a".into(),
            ..slot
        };
        assert!(!(lo..hi).contains(&other.key(2).unwrap()));
        assert!(owner::validate_relative_record(true, &key[9..], &raw).is_ok());
        assert!(owner::validate_relative_record(true, &other.key(2).unwrap()[9..], &raw).is_err());
        assert!(owner::validate_relative_record(false, &key[9..], &raw).is_err());
        for tenant in ["", " x", "x ", "a\nb", &"a".repeat(129)] {
            assert!(slot_range(2, tenant).is_err());
        }
    }
}
