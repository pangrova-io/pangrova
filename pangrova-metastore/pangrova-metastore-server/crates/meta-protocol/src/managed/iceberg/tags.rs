//! Column bindings follow the table UUID and Iceberg field ID, never a reused name.
use super::catalog::{append_name, read_name, require_name, revision};
use crate::storage::{CodecError, Cursor};
use std::collections::BTreeMap;

const MAX_TAGS: usize = 64;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ColumnTags {
    pub revision: u64,
    pub bindings: BTreeMap<(u32, String), String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColumnTagChange {
    pub authorization_revision: u64,
    pub expected_tag_revision: u64,
    pub field_id: u32,
    pub column: String,
    pub key: String,
    pub value: Option<String>,
}

fn validate(field_id: u32, key: &str, value: Option<&str>) -> Result<(), CodecError> {
    if !(1..=i32::MAX as u32).contains(&field_id) {
        return Err(CodecError::Bounds);
    }
    require_name(key)?;
    if let Some(v) = value {
        require_name(v)?;
        if key == "pii_type" && !matches!(v, "PII_EMAIL" | "PII_PHONE" | "PII_SSN" | "PII_NAME") {
            return Err(CodecError::Inconsistent);
        }
    }
    Ok(())
}

impl ColumnTagChange {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        validate(self.field_id, &self.key, self.value.as_deref())?;
        if self.expected_tag_revision >= i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        out.extend(revision(self.authorization_revision)?.to_be_bytes());
        out.extend(self.expected_tag_revision.to_be_bytes());
        out.extend(self.field_id.to_be_bytes());
        append_name(out, &self.column)?;
        append_name(out, &self.key)?;
        out.push(u8::from(self.value.is_some()));
        if let Some(v) = &self.value {
            append_name(out, v)?;
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            authorization_revision: r.u64()?,
            expected_tag_revision: r.u64()?,
            field_id: r.u32()?,
            column: read_name(r)?,
            key: read_name(r)?,
            value: match r.u8()? {
                0 => None,
                1 => Some(read_name(r)?),
                _ => return Err(CodecError::NonCanonical),
            },
        })
    }
}

impl ColumnTags {
    /// Raw split grants and quality child reads require an unfiltered policy.
    pub fn requires_mask(&self) -> bool {
        self.bindings.keys().any(|(_, key)| key == "pii_type")
    }

    pub fn changed(&self, change: &ColumnTagChange) -> Option<Self> {
        if change.expected_tag_revision != self.revision {
            return None;
        }
        change.append(&mut Vec::new()).ok()?;
        let mut next = self.clone();
        let key = (change.field_id, change.key.clone());
        match &change.value {
            Some(value) => next.bindings.insert(key, value.clone()),
            None => next.bindings.remove(&key),
        };
        next.revision += 1;
        (next.bindings.len() <= MAX_TAGS).then_some(next)
    }

    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.revision > i64::MAX as u64
            || self.bindings.len() > MAX_TAGS
            || self.bindings.len() as u64 > self.revision
        {
            return Err(CodecError::Bounds);
        }
        out.extend(self.revision.to_be_bytes());
        out.push(self.bindings.len() as u8);
        for ((id, key), value) in &self.bindings {
            validate(*id, key, Some(value))?;
            out.extend(id.to_be_bytes());
            append_name(out, key)?;
            append_name(out, value)?;
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let revision = r.u64()?;
        let size = usize::from(r.u8()?);
        if size > MAX_TAGS || size as u64 > revision || revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let mut bindings = BTreeMap::new();
        for _ in 0..size {
            let key = (r.u32()?, read_name(r)?);
            let value = read_name(r)?;
            validate(key.0, &key.1, Some(&value))?;
            if bindings
                .last_key_value()
                .is_some_and(|(old, _)| old >= &key)
            {
                return Err(CodecError::NonCanonical);
            }
            bindings.insert(key, value);
        }
        Ok(Self { revision, bindings })
    }
}
