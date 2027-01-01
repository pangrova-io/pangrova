// SPDX-License-Identifier: Apache-2.0
//! Recheck the original empty version, current roles and complete operator
//! field roster on one selected cut. Neither write evidence nor the absence of
//! a read policy authorizes data access.
use super::{OwnedAcl, Selected};
use crate::source::{err, iceberg};
use meta_protocol::{
    managed::iceberg::ManagedIcebergTable,
    source::{
        acl::{AclCell, AclIdentity, IcebergReadPolicy},
        publication,
    },
};
use sha2::{Digest, Sha256};
use std::io;

impl Selected<'_, '_> {
    pub(in crate::source) fn ordinary_empty_read(
        &mut self, table:&ManagedIcebergTable, owned:&OwnedAcl, principal:&str, revision:u64,
    ) -> io::Result<Option<(IcebergReadPolicy,[u8;32])>> {
        let Some(head)=&table.ordinary else { return Ok(None); };
        if table.generated.is_some() || table.head_revision!=1 || table.previous_metadata_location.is_some()
            || table.column_tags.requires_mask() || table.format_version!=2 {
            return Ok(None);
        }
        let refs=owned.refs();
        let view=owned.view(&refs);
        let Ok(acl)=view.scope_privileges(principal,&table.tenant) else {return Ok(None)};
        if !iceberg::covers_tables(&acl,&table.catalog,Some(&table.namespace),"SELECT")
            || self.acl(AclIdentity::AuthorizationRevision)?!=Some(AclCell::AuthorizationRevision(revision))
            || self.acl(AclIdentity::IcebergRead(table.tenant.clone(),table.table_uuid,principal.into()))?.is_some()
            || self.acl(AclIdentity::GeneratedWrite(table.table_identity(),table.catalog_incarnation.clone()))?.is_some() {
            return Ok(None);
        }
        let Some(cell @ AclCell::OrdinaryFirstWrite(_))=self.acl(AclIdentity::OrdinaryFirstWrite(
            table.table_identity(),table.catalog_incarnation.clone()))? else { return Ok(None); };
        let mut bytes=b"PANGROVA-META-ORDINARY-ICEBERG-EMPTY-SELECT-V17\0".to_vec();
        bytes.extend(cell.encode(1).map_err(err)?);
        let proof=Sha256::digest(bytes).into();
        let AclCell::OrdinaryFirstWrite(p)=cell else {unreachable!()};
        // The signed exact creation schema must belong to this actor and its
        // unchanged role/authorization cut. A different policy is not absence.
        if p.principal!=principal || p.authorization_revision!=revision || p.direct_roles!=owned.direct_roles.roles
            || p.claimed!=Some(table.table_uuid) || p.catalog_revision!=table.catalog_revision
            || p.table!=table.table_identity() || p.catalog_incarnation!=table.catalog_incarnation
            || !p.covers(&head.fields) || table.column_tags.bindings.keys().any(|(id,_)|!head.fields.contains_key(id))
            || self.source(publication::source_head_identity_key(self.generation,
                    &table.table_identity(),&table.catalog_incarnation).map_err(err)?)?.is_some()
            || self.exhausted {
            return Ok(None);
        }
        Ok(Some((IcebergReadPolicy {
            table:p.table, catalog_incarnation:p.catalog_incarnation, table_uuid:table.table_uuid,
            principal:p.principal, authorization_revision:revision, direct_roles:p.direct_roles,
            head_revision:1, metadata_location:table.metadata_location.clone(), snapshot_id:0,
            metadata:head.metadata.clone(), members:Vec::new(), row_filter:None, columns:p.columns,
        },proof)))
    }

    pub(in crate::source) fn ordinary_first_write(
        &mut self,
        table: &ManagedIcebergTable,
        owned: &OwnedAcl,
        principal: &str,
        revision: u64,
    ) -> io::Result<Option<(IcebergReadPolicy, [u8; 32])>> {
        let Some(head) = &table.ordinary else {
            return Ok(None);
        };
        if table.generated.is_some()
            || table.head_revision != 1
            || table.previous_metadata_location.is_some()
            || table.column_tags.requires_mask()
            || table.format_version != 2
        {
            return Ok(None);
        }
        let refs = owned.refs();
        let view = owned.view(&refs);
        let Ok(acl) = view.scope_privileges(principal, &table.tenant) else {
            return Ok(None);
        };
        if !["SELECT", "INSERT", "ALTER"]
            .iter()
            .all(|p| iceberg::covers_tables(&acl, &table.catalog, Some(&table.namespace), p))
            || self.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(revision))
            || self
                .acl(AclIdentity::IcebergRead(
                    table.tenant.clone(),
                    table.table_uuid,
                    principal.into(),
                ))?
                .is_some()
            || self
                .acl(AclIdentity::GeneratedWrite(
                    table.table_identity(),
                    table.catalog_incarnation.clone(),
                ))?
                .is_some()
        {
            return Ok(None);
        }
        let id = AclIdentity::OrdinaryFirstWrite(
            table.table_identity(),
            table.catalog_incarnation.clone(),
        );
        let Some(cell @ AclCell::OrdinaryFirstWrite(_)) = self.acl(id)? else {
            return Ok(None);
        };
        let mut bytes = b"PANGROVA-META-ORDINARY-ICEBERG-ACL-V17\0".to_vec();
        bytes.extend(cell.encode(1).map_err(err)?);
        let proof = Sha256::digest(bytes).into();
        let AclCell::OrdinaryFirstWrite(p) = cell else {
            unreachable!()
        };
        if p.principal != principal
            || p.authorization_revision != revision
            || p.direct_roles != owned.direct_roles.roles
            || p.claimed != Some(table.table_uuid)
            || p.catalog_revision != table.catalog_revision
            || p.table != table.table_identity()
            || p.catalog_incarnation != table.catalog_incarnation
            || !p.covers(&head.fields)
            || table
                .column_tags
                .bindings
                .keys()
                .any(|(id, _)| !head.fields.contains_key(id))
        {
            return Ok(None);
        }
        // If native format authority has already moved, an earlier empty catalog row cannot manufacture a first write.
        if self
            .source(
                publication::source_head_identity_key(
                    self.generation,
                    &table.table_identity(),
                    &table.catalog_incarnation,
                )
                .map_err(err)?,
            )?
            .is_some()
            || self.exhausted
        {
            return Ok(None);
        }
        Ok(Some((
            IcebergReadPolicy {
                table: p.table,
                catalog_incarnation: p.catalog_incarnation,
                table_uuid: table.table_uuid,
                principal: p.principal,
                authorization_revision: revision,
                direct_roles: p.direct_roles,
                head_revision: table.head_revision,
                metadata_location: table.metadata_location.clone(),
                snapshot_id: 0,
                metadata: head.metadata.clone(),
                members: Vec::new(),
                row_filter: None,
                columns: p.columns,
            },
            proof,
        )))
    }
}
