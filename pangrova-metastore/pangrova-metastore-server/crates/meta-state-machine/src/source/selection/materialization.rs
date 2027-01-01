// SPDX-License-Identifier: Apache-2.0
//! Name checks for other relation owners. Never substitute an ACL-filtered
//! directory listing for the authoritative existence of a relation.
use crate::source::{err, Selected};
use meta_protocol::source::{
    acl::TableIdentity,
    materialization::{clock_key, head_key, namespace_prefix, MaterializationCell},
};
use std::io;

impl Selected<'_, '_> {
    /// The empty range carries no preimage of its own. Select the tenant
    /// directory clock to fence an intervening first publication as well.
    pub(in crate::source) fn publication_namespace_empty(
        &mut self,
        tenant: &str,
        catalog: &str,
        incarnation: &str,
        namespace: &str,
    ) -> io::Result<bool> {
        let clock = clock_key(self.generation, tenant).map_err(err)?;
        self.table_cell::<MaterializationCell>(clock)?;
        if self.exhausted {
            return Ok(false);
        }
        let prefix = namespace_prefix(self.generation, tenant, catalog, incarnation, namespace)
            .map_err(err)?;
        let mut empty = true;
        let complete = self.table_range::<MaterializationCell>(&prefix, 1, |_, page| {
            empty = page.rows.is_empty();
            Ok(())
        })?;
        Ok(complete && empty)
    }

    pub(in crate::source) fn publication_name_available(
        &mut self,
        incarnation: &str,
        name: &TableIdentity,
    ) -> io::Result<bool> {
        let key = head_key(self.generation, incarnation, name).map_err(err)?;
        let absent = self.table_cell::<MaterializationCell>(key)?.is_none();
        Ok(absent && !self.exhausted)
    }
}
