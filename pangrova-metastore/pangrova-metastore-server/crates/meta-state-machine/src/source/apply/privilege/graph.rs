// SPDX-License-Identifier: Apache-2.0
//! Load only recipient roles, their exact support rows and affected descendants.
//! A foreign tenant's child does not confer permission to edit its role.
use super::*;

struct Role {
    base: RoleGrants,
    before: Option<Delegations>,
    row: Delegations,
    bindings: crate::source::selection::GrantBindings,
}
impl Role {
    fn visible(&self) -> Result<RoleGrants, PlanError> {
        let mut visible = self
            .row
            .effective(self.base.clone())
            .map_err(|_| capacity())?;
        self.bindings.apply(&mut visible);
        Ok(visible)
    }
    fn change_option(&mut self, id: u64, option: Option<bool>) {
        if let Some(i) = self.row.issued.iter().position(|g| g.id == id) {
            match option {
                Some(v) => self.row.issued[i].with_grant_option = v,
                None => {
                    self.row.issued.remove(i);
                    self.row.profiles.remove(&id);
                    self.row.spaces.remove(&id);
                    self.row.external_reads.remove(&id);
                }
            }
        } else {
            self.row.overrides.insert(
                id,
                match option {
                    None => Override::Suppress,
                    Some(true) => Override::AddOption,
                    Some(false) => Override::RemoveOption,
                },
            );
        }
    }
}

pub(super) struct Graph<'a, 'v, 'd> {
    selected: &'a mut Selected<'v, 'd>,
    tenant: &'a str,
    applied: u64,
    roles: BTreeMap<String, Role>,
    children: BTreeMap<u64, GrantChildren>,
    added: BTreeMap<u64, String>,
    removed: BTreeSet<u64>,
}
impl<'a, 'v, 'd> Graph<'a, 'v, 'd> {
    pub(super) fn new(selected: &'a mut Selected<'v, 'd>, tenant: &'a str, applied: u64) -> Self {
        Self {
            selected,
            tenant,
            applied,
            roles: BTreeMap::new(),
            children: BTreeMap::new(),
            added: BTreeMap::new(),
            removed: BTreeSet::new(),
        }
    }
    fn role(&mut self, name: &str) -> Result<&mut Role, PlanError> {
        if !self.roles.contains_key(name) {
            let Some(AclCell::RoleGrants(base)) =
                self.selected.acl(AclIdentity::RoleGrants(name.into()))?
            else {
                return Err(PlanError::Denied);
            };
            let before = match self
                .selected
                .acl(AclIdentity::Delegations(self.tenant.into(), name.into()))?
            {
                Some(AclCell::Delegations(d)) => Some(d),
                None if !self.selected.exhausted => None,
                _ => return Err(capacity()),
            };
            let row = before
                .clone()
                .unwrap_or_else(|| Delegations::new(self.tenant, name));
            let effective = row.effective(base.clone()).map_err(|_| capacity())?;
            let bindings = self.selected.grant_bindings(&effective, Some(&row))?;
            if self.selected.exhausted {
                return Err(capacity());
            }
            self.roles.insert(
                name.into(),
                Role {
                    base,
                    before,
                    row,
                    bindings,
                },
            );
        }
        self.roles.get_mut(name).ok_or(PlanError::Denied)
    }
    fn children(&mut self, id: u64) -> Result<&mut Vec<u64>, PlanError> {
        if let std::collections::btree_map::Entry::Vacant(e) = self.children.entry(id) {
            let Some(AclCell::GrantChildren(v)) =
                self.selected.acl(AclIdentity::GrantChildren(id))?
            else {
                return Err(PlanError::Denied);
            };
            e.insert(v);
        }
        Ok(&mut self
            .children
            .get_mut(&id)
            .ok_or(PlanError::Denied)?
            .children)
    }

    pub(super) fn grant(
        &mut self,
        change: &PrivilegeChange,
        principal: &str,
        parents: &[u64],
        option: bool,
        now: InstantValue,
        external: Option<([u8; 16], [u8; 32])>,
    ) -> Result<u32, PlanError> {
        use meta_protocol::source::file::FileSpaceType::{Stage, Volume};
        let space = match change.object_type.as_str() {
            "STAGE" => Some(Stage),
            "VOLUME" => Some(Volume),
            _ => None,
        };
        let space = if let Some(kind) = space {
            let selected = self.selected.current_grant_space(
                kind,
                &change.catalog,
                change.schema.as_deref().ok_or(PlanError::Denied)?,
                change.object.as_deref().ok_or(PlanError::Denied)?,
            )?;
            if self.selected.exhausted {
                return Err(capacity());
            }
            Some(selected.ok_or(PlanError::Denied)?)
        } else {
            None
        };
        let profile = if change.object_type == "STORAGE_PROFILE"
            && change
                .privileges
                .iter()
                .any(|p| p != "MANAGE_STORAGE_PROFILE")
        {
            let state = file::registry::current_profile(
                self.selected.generation,
                &change.catalog,
                |key| self.selected.source(key),
            )?;
            if self.selected.exhausted {
                return Err(capacity());
            }
            Some(state.ok_or(PlanError::Denied)?.incarnation_id)
        } else {
            None
        };
        let mut count = 0;
        for (privilege, parent) in change.privileges.iter().zip(parents) {
            let binding = external.filter(|_| matches!(privilege.as_str(), "SELECT" | "ALL"));
            for name in &change.roles {
                let role = self.role(name)?;
                if let Some(g) = role.visible()?.grants.iter().find(|g| {
                    change.exact(g)
                        && role.row.external_reads.get(&g.id).copied() == binding
                        && g.privilege == *privilege
                        && g.granted_by.as_deref() == Some(principal)
                        && g.parent_grant_id == Some(*parent)
                }) {
                    if option && !g.with_grant_option {
                        role.change_option(g.id, Some(true));
                        count += 1;
                    }
                    continue;
                }
                // A statement issues at most 256 IDs. The high range separates
                // imports, but even a colliding import must be explicitly rejected.
                let id = self
                    .applied
                    .checked_mul(256)
                    .and_then(|n| n.checked_add(1 << 61))
                    .and_then(|n| n.checked_add(self.added.len() as u64))
                    .filter(|n| *n <= i64::MAX as u64 && *n > *parent)
                    .ok_or_else(capacity)?;
                if self.selected.acl(AclIdentity::GrantLocation(id))?.is_some()
                    || self.selected.acl(AclIdentity::GrantChildren(id))?.is_some()
                {
                    return Err(conflict());
                }
                let siblings = self.children(*parent)?;
                let Err(at) = siblings.binary_search(&id) else {
                    return Err(conflict());
                };
                siblings.insert(at, id);
                self.children.insert(
                    id,
                    GrantChildren {
                        parent: id,
                        children: vec![],
                    },
                );
                self.added.insert(id, name.clone());
                let recipient = &mut self.role(name)?.row;
                if let Some(target) = space {
                    recipient.spaces.insert(id, target);
                }
                if let Some(incarnation) = profile.filter(|_| privilege != "MANAGE_STORAGE_PROFILE")
                {
                    recipient.profiles.insert(id, incarnation);
                }
                if let Some(identity) = binding {
                    recipient.external_reads.insert(id, identity);
                }
                recipient.issued.push(OriginalGrant {
                    id,
                    privilege: privilege.clone(),
                    object_type: change.object_type.clone(),
                    catalog: Some(change.catalog.clone()),
                    schema: change.schema.clone(),
                    table: change.object.clone(),
                    column: None,
                    with_grant_option: option,
                    cascade_revoke: false,
                    granted_by: Some(principal.into()),
                    granted_at: now,
                    parent_grant_id: Some(*parent),
                });
                count += 1;
            }
        }
        Ok(count)
    }

    pub(super) fn revoke(
        &mut self,
        change: &PrivilegeChange,
        principal: &str,
        owner: bool,
        options: bool,
        cascade: bool,
    ) -> Result<u32, PlanError> {
        let mut targets = BTreeMap::new();
        let all = change.privileges.iter().any(|p| p == "ALL");
        for name in &change.roles {
            // Inactive grants cannot support new grants, but their original
            // owner must still be able to withdraw the whole dependency tree.
            let role = self.role(name)?;
            // An exact FILE operation names the current ID. A replacement
            // must never revoke a renamed predecessor. The descendant walk
            // below still follows the complete grant ID graph.
            let targets_for_role = if matches!(change.object_type.as_str(), "STAGE" | "VOLUME") {
                role.visible()?
            } else {
                role.row.effective(role.base.clone()).map_err(|_| capacity())?
            };
            for g in targets_for_role.grants {
                if change.exact(&g)
                    && g.privilege != "OWNER"
                    && (owner || g.granted_by.as_deref() == Some(principal))
                    && (all || change.privileges.contains(&g.privilege))
                    && (!options || g.with_grant_option)
                {
                    targets.insert(g.id, (name.clone(), g));
                }
            }
        }
        let mut pending = targets.keys().copied().collect::<Vec<_>>();
        let mut descendants = BTreeSet::new();
        while let Some(parent) = pending.pop() {
            for id in self.children(parent)?.clone() {
                if descendants.contains(&id) {
                    continue;
                }
                let child = match self.selected.acl(AclIdentity::GrantLocation(id))? {
                    Some(AclCell::GrantLocation { tenant, role, .. }) => {
                        if tenant != self.tenant {
                            continue;
                        }
                        let source = self.role(&role)?;
                        let grant = source
                            .row
                            .effective(source.base.clone())
                            .map_err(|_| capacity())?
                            .grants
                            .into_iter()
                            .find(|g| g.id == id && g.parent_grant_id == Some(parent))
                            .ok_or(PlanError::Denied)?;
                        (role, grant)
                    }
                    // Imported lineage has no per-tenant locator. Only an exact
                    // authenticated recipient row proves its original binding.
                    None => targets.get(&id).cloned().ok_or_else(conflict)?,
                    _ => return Err(PlanError::Denied),
                };
                if !cascade && (options || !targets.contains_key(&id)) {
                    return Err(conflict());
                }
                if targets.insert(id, child).is_none() {
                    pending.push(id);
                }
                descendants.insert(id);
            }
        }
        let count = u32::try_from(targets.len()).map_err(|_| capacity())?;
        for (id, (name, grant)) in targets.into_iter().rev() {
            let drop = !options || descendants.contains(&id);
            let role = self.role(&name)?;
            let local = role.row.issued.iter().any(|g| g.id == id);
            role.change_option(id, (!drop).then_some(false));
            if drop && local {
                let children = self.children(grant.parent_grant_id.ok_or(PlanError::Denied)?)?;
                let i = children.binary_search(&id).map_err(|_| PlanError::Denied)?;
                children.remove(i);
                self.removed.insert(id);
                if self.selected.acl(AclIdentity::GrantLocation(id))?
                    != Some(AclCell::GrantLocation {
                        id,
                        tenant: self.tenant.into(),
                        role: name,
                    })
                {
                    return Err(PlanError::Denied);
                }
            }
        }
        Ok(count)
    }

    pub(super) fn publish(self, changes: &mut Vec<Change>) -> Result<(), PlanError> {
        let g = self.selected.generation;
        for (role, data) in self.roles {
            if data.before.as_ref() == Some(&data.row) {
                continue;
            }
            data.visible()?;
            if data.row.issued.is_empty() && data.row.overrides.is_empty() {
                if data.before.is_some() {
                    changes.push(Change::Delete(
                        AclIdentity::Delegations(self.tenant.into(), role)
                            .key(g)
                            .map_err(err)?,
                    ));
                }
            } else {
                changes.push(put(g, self.applied, AclCell::Delegations(data.row))?);
            }
        }
        for (id, row) in self.children {
            if self.removed.contains(&id) {
                for key in [
                    AclIdentity::GrantLocation(id),
                    AclIdentity::GrantChildren(id),
                ] {
                    changes.push(Change::Delete(key.key(g).map_err(err)?));
                }
            } else {
                changes.push(put(g, self.applied, AclCell::GrantChildren(row))?);
            }
        }
        for (id, role) in self.added {
            changes.push(put(
                g,
                self.applied,
                AclCell::GrantLocation {
                    id,
                    tenant: self.tenant.into(),
                    role,
                },
            )?);
        }
        Ok(())
    }
}
