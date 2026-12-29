// SPDX-License-Identifier: Apache-2.0
//! Reject missing, renamed, reused or torn generation links before activating a snapshot.
use super::{err, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::source::materialization::{clock_key, MaterializationCell as Cell};
use std::io;

impl SourceSnapshotContext<'_, '_> {
    fn publication_row(&mut self, key: Vec<u8>) -> io::Result<(u64, Cell)> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("orphaned materialization"))?;
        let SourceRelativeValue::Materialization(value) = row.value else {
            return Err(err("materialization relation changed kind"));
        };
        Ok((row.revision, value))
    }

    pub(super) fn check_materialization(&mut self, revision: u64, cell: &Cell) -> io::Result<()> {
        match cell {
            Cell::Clock(tenant) => {
                self.acl(super::AclIdentity::Tenant(tenant.clone()))?;
            }
            Cell::Pending(pending) => {
                if pending.reserved.index > revision
                    || pending
                        .cuts
                        .verified_cut()
                        .is_some_and(|cut| cut.index > revision)
                {
                    return Err(err("invalid declaration transfer cut"));
                }
            }
            Cell::Retired(row) | Cell::Declared(row) => {
                let id = &row.identity;
                let (at, clock) = self
                    .publication_row(clock_key(self.generation, &id.name.tenant).map_err(err)?)?;
                if at < revision
                    || !matches!(clock, Cell::Clock(_))
                    || row.updated > self.clock
                    || row
                        .cuts
                        .verified_cut()
                        .is_none_or(|cut| cut.index >= revision)
                {
                    return Err(err("invalid declaration revision or custody cut"));
                }
                if matches!(cell, Cell::Declared(_)) {
                    self.require_free_name(&id.name, &id.catalog_incarnation)?;
                    if self
                        .optional_record(row.retired_key(self.generation).map_err(err)?)?
                        .is_some()
                    {
                        return Err(err("active declaration also retired"));
                    }
                }
            }
            Cell::Head(head) => {
                let (at, clock) = self.publication_row(
                    clock_key(self.generation, &head.id.name.tenant).map_err(err)?,
                )?;
                if at < revision
                    || !matches!(clock, Cell::Clock(_))
                    || head.published_at > self.clock
                {
                    return Err(err("materialization ahead of directory or snapshot"));
                }
                self.require_free_name(&head.id.name, &head.id.catalog_incarnation)?;
                let index =
                    self.publication_row(head.id.generation_key(self.generation).map_err(err)?)?;
                if index != (revision, Cell::Generation(head.id.clone())) {
                    return Err(err("materialization index differs from head"));
                }
            }
            Cell::Generation(id) => {
                let (at, head) =
                    self.publication_row(id.head_key(self.generation).map_err(err)?)?;
                if at != revision || !matches!(head, Cell::Head(h) if &h.id == id) {
                    return Err(err("materialization index lacks matching head"));
                }
            }
        }
        Ok(())
    }

    fn require_free_name(
        &mut self,
        name: &meta_protocol::source::acl::TableIdentity,
        incarnation: &str,
    ) -> io::Result<()> {
        let namespace = meta_protocol::managed::iceberg::namespace_key(
            self.generation,
            &name.tenant,
            &name.catalog,
            incarnation,
            &name.schema,
        )
        .map_err(err)?;
        if !matches!(
            self.source(namespace)?,
            super::SourceCell::ManagedIcebergNamespace(_)
        ) {
            return Err(err("materialization lacks its original namespace"));
        }
        let table = meta_protocol::managed::iceberg::table_key(
            self.generation,
            &name.tenant,
            &name.catalog,
            incarnation,
            &name.schema,
            &name.table,
        )
        .map_err(err)?;
        if self.optional_record(table)?.is_some() {
            return Err(err("physical table shadows materialization"));
        }

        Ok(())
    }
}
