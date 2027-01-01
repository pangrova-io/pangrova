// SPDX-License-Identifier: Apache-2.0
//! Read the signed complete policy from the same cut as the current ACL and
//! accepted table head. An absent policy is never a claim of unrestricted access.
mod ordinary_write;
mod ordinary_positive;
use crate::source::{iceberg, OwnedAcl, Selected};
use meta_protocol::{
    managed::iceberg::ManagedIcebergTable,
    source::acl::{AclCell, AclIdentity, IcebergReadPolicy},
};
use std::io;

impl Selected<'_, '_> {
    /// A separately signed, one-UUID write grant conveys no row access. Check
    /// tenant, role, model, declaration and revocation on the same pinned cut.
    pub(in crate::source) fn generated_write_policy(
        &mut self,
        table: &ManagedIcebergTable,
        owned: &OwnedAcl,
        principal: &str,
        revision: u64,
    ) -> io::Result<Option<(IcebergReadPolicy, [u8; 32])>> {
        use crate::source::err;
        use meta_protocol::source::publication::{self, SourceCell};
        use sha2::{Digest, Sha256};
        let Some(head) = &table.generated else {
            return Ok(None);
        };
        let refs = owned.refs();
        let view = owned.view(&refs);
        let Ok(acl) = view.scope_privileges(principal, &table.tenant) else {
            return Ok(None);
        };
        if !["SELECT", "ALTER", "INSERT"]
            .iter()
            .all(|p| iceberg::covers_tables(&acl, &table.catalog, Some(&table.namespace), p))
            || self.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(revision))
            || table.column_tags.requires_mask()
            || self
                .acl(AclIdentity::IcebergRead(
                    table.tenant.clone(),
                    table.table_uuid,
                    principal.into(),
                ))?
                .is_some()
            || self
                .source(
                    publication::source_head_identity_key(
                        self.generation,
                        &table.table_identity(),
                        &table.catalog_incarnation,
                    )
                    .map_err(err)?,
                )?
                .is_some()
        {
            return Ok(None);
        }
        let Some(cell @ AclCell::GeneratedWrite(_)) = self.acl(AclIdentity::GeneratedWrite(
            table.table_identity(),
            table.catalog_incarnation.clone(),
        ))?
        else {
            return Ok(None);
        };
        let proof = Sha256::digest(cell.encode(1).map_err(err)?).into();
        let AclCell::GeneratedWrite(grant) = cell else {
            unreachable!()
        };
        if grant.claimed != Some(table.table_uuid)
            || grant.declaration != head.declaration
            || grant.catalog_revision != table.catalog_revision
            || grant.authorization_revision != revision
            || grant.direct_roles != owned.direct_roles.roles
            || grant.principal != principal
            || grant.row_filter.is_some()
            || grant
                .columns
                .iter()
                .any(|c| !c.readable || c.mask.is_some())
            || table.column_tags.bindings.keys().any(|(id, _)| {
                grant
                    .columns
                    .binary_search_by_key(id, |c| c.field_id)
                    .is_err()
            })
        {
            return Ok(None);
        }
        for model in &head.models {
            if !view.covers_model(&model.name, false) {
                return Ok(None);
            }
            let key =
                meta_protocol::source::embedding::key(self.generation, &table.tenant, &model.name)
                    .map_err(err)?;
            let Some(SourceCell::Embedding(current)) = self.source(key)? else {
                return Ok(None);
            };
            if !model.matches(&current).map_err(err)? {
                return Ok(None);
            }
        }
        if self.exhausted {
            return Ok(None);
        }
        Ok(Some((
            IcebergReadPolicy {
                table: grant.table,
                catalog_incarnation: grant.catalog_incarnation,
                table_uuid: table.table_uuid,
                principal: grant.principal,
                authorization_revision: revision,
                direct_roles: grant.direct_roles,
                head_revision: table.head_revision,
                metadata_location: table.metadata_location.clone(),
                snapshot_id: head.snapshot.map_or(0, |(id, _)| id),
                metadata: head.metadata.clone(),
                members: Vec::new(),
                row_filter: grant.row_filter,
                columns: grant.columns,
            },
            proof,
        )))
    }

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
        Ok(self
            .table_policy_and_publication(table, owned, principal, authorization_revision)?
            .map(|(policy, _)| policy))
    }

    fn table_policy_and_publication(
        &mut self,
        table: &ManagedIcebergTable,
        owned: &OwnedAcl,
        principal: &str,
        authorization_revision: u64,
    ) -> io::Result<Option<(IcebergReadPolicy, Option<ordinary_positive::Publication>)>> {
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
        // An exact grant always wins. A stale, filtered or restricted exact
        // decision must never fall through to a less restrictive declaration.
        let (policy, publication) = match self.acl(id)? {
            Some(AclCell::IcebergRead(value)) => (value, None),
            None if !self.exhausted => {
                let Some((policy, proof)) = self.ordinary_read_projection(
                    table, owned, principal, authorization_revision,
                )? else {
                    return Ok(None);
                };
                (Box::new(policy), Some(proof))
            }
            _ => return Ok(None),
        };
        // An SDK REPLACE may move only the exact original principal's physical
        // projection. Re-read its signed grant on every selection, never cache
        // authorization or substitute an unrelated newer catalog head.
        let policy = if policy.head_revision != table.head_revision {
            if policy.head_revision > table.head_revision || table.column_tags.requires_mask() {
                return Ok(None);
            }
            match crate::source::iceberg::index_reference::projection(self,table,&policy)?{
                Some(Some(value))=>value, Some(None)=>return Ok(None),
                None=>{let Some(value)=self.compaction_projection(table,&policy)? else{return Ok(None)};value}
            }
        } else {
            policy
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
        Ok(Some((*policy, publication)))
    }
}

#[cfg(test)]
mod tests;
