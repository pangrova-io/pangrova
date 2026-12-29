// SPDX-License-Identifier: Apache-2.0
//! Read the signed complete policy from the same cut as the current ACL and
//! accepted table head. An absent policy is never a claim of unrestricted access.
use crate::source::{iceberg, OwnedAcl, Selected};
use meta_protocol::{
    managed::iceberg::ManagedIcebergTable,
    source::acl::{AclCell, AclIdentity, IcebergReadPolicy},
};
use std::io;

impl Selected<'_, '_> {
    /// The caller selects the live name, UUID and root indexes on this same cut.
    /// The metadata reader must verify the exact provider version, bytes and
    /// snapshot against the signed roster before opening the data path.
    pub(in crate::source) fn table_read_policy(
        &mut self,
        table: &ManagedIcebergTable,
        owned: &OwnedAcl,
        principal: &str,
        authorization_revision: u64,
    ) -> io::Result<Option<IcebergReadPolicy>> {
        let refs = owned.refs();
        let Ok(acl) = owned.view(&refs).scope_privileges(principal, &table.tenant) else {
            return Ok(None);
        };
        if !iceberg::covers_tables(&acl, &table.catalog, Some(&table.namespace), "SELECT")
            || self.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(authorization_revision))
        {
            return Ok(None);
        }
        let id = AclIdentity::IcebergRead(table.tenant.clone(), table.table_uuid, principal.into());
        let Some(AclCell::IcebergRead(policy)) = self.acl(id)? else {
            return Ok(None);
        };
        // A signed roster derives its allowed keys from the final metadata directory.
        // A nested table under the same prefix must never borrow its parent's identity.
        let root = table.location.trim_end_matches('/');
        let scoped = if policy.members.is_empty() {
            policy
                .metadata_location
                .strip_prefix(root)
                .is_some_and(|v| v.starts_with("/metadata/"))
        } else {
            policy
                .metadata_location
                .rsplit_once("/metadata/")
                .is_some_and(|(r, _)| r == root)
        };
        if self.exhausted
            || !scoped
            || policy.authorization_revision != authorization_revision
            || policy.direct_roles != owned.direct_roles.roles
            || policy.table != table.table_identity()
            || policy.catalog_incarnation != table.catalog_incarnation
            || policy.head_revision != table.head_revision
            || policy.metadata_location != table.metadata_location
            || table.column_tags.bindings.keys().any(|(id, _)| {
                policy
                    .columns
                    .binary_search_by_key(id, |column| column.field_id)
                    .is_err()
            })
        {
            return Ok(None);
        }
        Ok(Some(*policy))
    }
}

#[cfg(test)]
mod tests;
