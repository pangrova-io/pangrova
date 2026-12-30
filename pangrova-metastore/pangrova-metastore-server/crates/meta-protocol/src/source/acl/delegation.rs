// SPDX-License-Identifier: Apache-2.0
//! Tenant-local grants and option changes on the immutable imported role roster.
use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Override {
    Suppress,
    RemoveOption,
    AddOption,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Delegations {
    pub tenant: String,
    pub role: String,
    pub issued: Vec<OriginalGrant>,
    /// Exact grants made after registration. The digest includes every original page.
    pub external_reads: BTreeMap<u64, ([u8; 16], [u8; 32])>,
    /// Original target of a concrete Stage/Volume privilege, independent of its current spelling.
    pub spaces: BTreeMap<u64, [u8; 16]>,
    pub profiles: BTreeMap<u64, [u8; 16]>,
    pub overrides: BTreeMap<u64, Override>,
}

impl OriginalGrant {
    pub fn bound_space(&self) -> Option<(crate::source::file::FileSpaceType, &str, &str, &str)> {
        use crate::source::file::FileSpaceType::{Stage, Volume};
        let kind = match self.object_type.as_str() {
            "STAGE" => Stage,
            "VOLUME" => Volume,
            _ => return None,
        };
        let c = self.catalog.as_deref()?;
        let s = self.schema.as_deref()?;
        let n = self.table.as_deref()?;
        (![c, s, n].contains(&"*")).then_some((kind, c, s, n))
    }

    /// Namespace management and wildcard support survive profile replacement.
    pub fn bound_profile(&self) -> Option<&str> {
        if self.object_type != "STORAGE_PROFILE" || self.privilege == "MANAGE_STORAGE_PROFILE" {
            return None;
        }
        self.catalog.as_deref().filter(|v| *v != "*")
    }
}

impl Delegations {
    pub fn new(tenant: &str, role: &str) -> Self {
        Self {
            tenant: tenant.into(),
            role: role.into(),
            issued: Vec::new(),
            spaces: BTreeMap::new(),
            profiles: BTreeMap::new(),
            external_reads: BTreeMap::new(),
            overrides: BTreeMap::new(),
        }
    }
    pub fn effective(&self, mut original: RoleGrants) -> Result<RoleGrants, CodecError> {
        if original.role != self.role {
            return Err(CodecError::Inconsistent);
        }
        original.grants.retain_mut(|g| {
            match self.overrides.get(&g.id) {
                Some(Override::Suppress) => return false,
                Some(Override::RemoveOption) => g.with_grant_option = false,
                Some(Override::AddOption) => g.with_grant_option = true,
                None => (),
            }
            true
        });
        original.grants.extend_from_slice(&self.issued);
        original.grants.sort_unstable_by_key(|g| g.id);
        original.append(&mut Vec::new())?;
        Ok(original)
    }

    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        string(p, &self.tenant)?;
        string(p, &self.role)?;
        if self.issued.len() > MAX_ROLE_ROSTER
            || self.overrides.len() > MAX_ROLE_ROSTER
            || self.issued.windows(2).any(|v| v[0].id >= v[1].id)
        {
            return Err(CodecError::Bounds);
        }
        p.extend((self.issued.len() as u16).to_be_bytes());
        let mut profiles = 0;
        let mut spaces = 0;
        for g in &self.issued {
            if g.parent_grant_id.is_none()
                || g.privilege == "OWNER"
                || g.granted_by.is_none()
                || self.overrides.contains_key(&g.id)
            {
                return Err(CodecError::Inconsistent);
            }
            g.append(p)?;
            if g.bound_space().is_some() {
                let id = self
                    .spaces
                    .get(&g.id)
                    .filter(|id| **id != [0; 16])
                    .ok_or(CodecError::Inconsistent)?;
                p.extend(id);
                spaces += 1;
            }
            if g.bound_profile().is_some() {
                let id = self
                    .profiles
                    .get(&g.id)
                    .filter(|id| **id != [0; 16])
                    .ok_or(CodecError::Inconsistent)?;
                p.extend(id);
                profiles += 1;
            }
        }
        if profiles != self.profiles.len() || spaces != self.spaces.len() {
            return Err(CodecError::Inconsistent);
        }
        p.extend((self.overrides.len() as u16).to_be_bytes());
        for (id, value) in &self.overrides {
            if !(1..=i64::MAX as u64).contains(id) {
                return Err(CodecError::Bounds);
            }
            p.extend(id.to_be_bytes());
            p.push(match value {
                Override::Suppress => 1,
                Override::RemoveOption => 2,
                Override::AddOption => 3,
            });
        }
        if !self.external_reads.is_empty() {
            if self.external_reads.len() > self.issued.len() {
                return Err(CodecError::Bounds);
            }
            p.push(11);
            p.extend((self.external_reads.len() as u16).to_be_bytes());
            for (id, (registration, digest)) in &self.external_reads {
                let i = self
                    .issued
                    .binary_search_by_key(id, |g| g.id)
                    .map_err(|_| CodecError::Inconsistent)?;
                let grant = &self.issued[i];
                if *registration == [0; 16]
                    || *digest == [0; 32]
                    || grant.object_type != "TABLE"
                    || grant.column.is_some()
                    || !matches!(grant.privilege.as_str(), "SELECT" | "ALL")
                {
                    return Err(CodecError::Inconsistent);
                }
                p.extend(id.to_be_bytes());
                p.extend(registration);
                p.extend(digest);
            }
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut row = Self::new(&read_string(r)?, &read_string(r)?);
        let n = r.u16()? as usize;
        if n > MAX_ROLE_ROSTER {
            return Err(CodecError::Bounds);
        }
        for _ in 0..n {
            let grant = OriginalGrant::read(r)?;
            if grant.bound_space().is_some() {
                row.spaces.insert(
                    grant.id,
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                );
            }
            if grant.bound_profile().is_some() {
                row.profiles.insert(
                    grant.id,
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                );
            }
            row.issued.push(grant);
        }
        let n = r.u16()? as usize;
        if n > MAX_ROLE_ROSTER {
            return Err(CodecError::Bounds);
        }
        for _ in 0..n {
            let id = r.u64()?;
            let value = match r.u8()? {
                1 => Override::Suppress,
                2 => Override::RemoveOption,
                3 => Override::AddOption,
                _ => return Err(CodecError::Kind),
            };
            if row
                .overrides
                .last_key_value()
                .is_some_and(|(k, _)| *k >= id)
            {
                return Err(CodecError::NonCanonical);
            }
            row.overrides.insert(id, value);
        }
        if !r.rest.is_empty() {
            if r.u8()? != 11 {
                return Err(CodecError::Kind);
            }
            let count = r.u16()? as usize;
            if count == 0 || count > row.issued.len() {
                return Err(CodecError::Bounds);
            }
            for _ in 0..count {
                let id = r.u64()?;
                let registration = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
                let digest = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
                if row
                    .external_reads
                    .insert(id, (registration, digest))
                    .is_some()
                {
                    return Err(CodecError::NonCanonical);
                }
            }
        }
        Ok(row)
    }
}
