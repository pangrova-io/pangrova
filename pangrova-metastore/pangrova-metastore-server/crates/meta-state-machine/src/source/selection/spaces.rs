// SPDX-License-Identifier: Apache-2.0
//! Resolve the name at the same cut as authorization. GRANT/REVOKE matches
//! this view and the persisted grant retains its original spelling.
use super::*;
use meta_protocol::source::{
    acl::{Delegations, OriginalGrant},
    file::{
        identity::{birth_key, first_key, Identity},
        FileSpaceNameIndex, FileSpaceType,
    },
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(in crate::source) struct GrantBindings {
    inactive: BTreeSet<u64>,
    names: BTreeMap<u64, String>,
}
impl GrantBindings {
    pub(in crate::source) fn apply(&self, role: &mut RoleGrants) {
        role.grants.retain_mut(|grant| {
            if self.inactive.contains(&grant.id) {
                return false;
            }
            if let Some(name) = self.names.get(&grant.id) {
                grant.table = Some(name.clone());
            }
            true
        });
    }
}

impl Selected<'_, '_> {
    pub(in crate::source) fn grant_bindings(
        &mut self,
        role: &RoleGrants,
        local: Option<&Delegations>,
    ) -> io::Result<GrantBindings> {
        let mut result = GrantBindings {
            inactive: self.inactive_bound_grants(role, local)?,
            ..Default::default()
        };
        for grant in &role.grants {
            if self.exhausted {
                break;
            }
            if grant.bound_space().is_some() {
                if let Some(name) = self.granted_space(grant, local)? {
                    result.names.insert(grant.id, name);
                } else {
                    result.inactive.insert(grant.id);
                }
            }
        }
        Ok(result)
    }

    fn granted_space(
        &mut self,
        grant: &OriginalGrant,
        local: Option<&Delegations>,
    ) -> io::Result<Option<String>> {
        let (kind, c, s, n) = grant.bound_space().ok_or_else(|| err("not a file grant"))?;
        let g = self.generation;
        let first = self.source(first_key(g, kind, c, s, n).map_err(err)?)?;
        let Some(SourceCell::FileIdentity(first)) = first else {
            // A signed roster can name a future first CREATE. An occupied
            // name without its first-owner index may never grant access.
            if self.exhausted
                || local.is_some_and(|d| d.spaces.contains_key(&grant.id))
                || file::registry::by_name(g, kind, c, s, n, |k| self.source(k))?.is_some()
            {
                return Ok(None);
            }
            return Ok(Some(n.into()));
        };
        let Identity::First(first) = *first else {
            return Err(err("invalid file origin"));
        };
        let bound = local.and_then(|d| d.spaces.get(&grant.id)).copied();
        let id = bound.unwrap_or(first.file_space_id);
        if id != first.file_space_id {
            let record = Identity::Subsequent(FileSpaceNameIndex {
                file_space_id: id,
                ..first
            });
            if !matches!(self.source(record.key(g).map_err(err)?)?,Some(SourceCell::FileIdentity(v)) if *v==record)
            {
                return Ok(None);
            }
        }
        let Some(SourceCell::FileIdentity(v)) = self.source(birth_key(g, &id).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Identity::Birth(birth, false) = *v else {
            return Ok(None);
        };
        // Moving into an unused name is not its first CREATE.
        if birth.space_type != kind
            || birth.catalog != c
            || birth.schema != s
            || bound.is_none() && birth.name != n
        {
            return Ok(None);
        }
        let Some(space) = file::registry::by_id(g, &id, |k| self.source(k))? else {
            return Ok(None);
        };
        Ok(
            (space.space_type == kind && space.catalog == c && space.schema == s)
                .then_some(space.name),
        )
    }

    pub(in crate::source) fn current_grant_space(
        &mut self,
        kind: FileSpaceType,
        c: &str,
        s: &str,
        n: &str,
    ) -> io::Result<Option<[u8; 16]>> {
        let g = self.generation;
        let Some(space) = file::registry::by_name(g, kind, c, s, n, |k| self.source(k))? else {
            return Ok(None);
        };
        let Some(SourceCell::FileIdentity(v)) =
            self.source(birth_key(g, &space.id).map_err(err)?)?
        else {
            return Ok(None);
        };
        Ok(matches!(*v,Identity::Birth(ref i,false) if i.space_type==kind && i.catalog==c && i.schema==s).then_some(space.id))
    }
}
