// SPDX-License-Identifier: Apache-2.0
//! Reject missing, renamed, reused or torn generation links before activating a snapshot.
use super::{err, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::source::materialization::{
    capture_key, clock_key, refresh_key, Declaration, MaterializationCell as Cell,
};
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

    fn check_active(&mut self, row: &Declaration, revision: u64) -> io::Result<()> {
        if let Some(active) = &row.active {
            let key = capture_key(self.generation, &active.id).map_err(err)?;
            let (at, Cell::Capture(capture)) = self.publication_row(key)? else {
                return Err(err("missing generation capture"));
            };
            if at > revision || !capture.matches(row, at) {
                return Err(err("torn materialization capture"));
            }
        }
        Ok(())
    }

    pub(super) fn check_materialization(&mut self, revision: u64, cell: &Cell) -> io::Result<()> {
        match cell {
            Cell::Clock(tenant) => {
                self.acl(super::AclIdentity::Tenant(tenant.clone()))?;
            }
            Cell::Refresh(refresh) => {
                let target = refresh.prepared_key(self.generation).map_err(err)?;
                if !matches!(self.source(target)?,super::SourceCell::ManagedIcebergTable(row) if row==refresh.prepared)
                {
                    return Err(err("unconfirmed native metadata changed"));
                }
                let key = capture_key(self.generation, &refresh.generation()).map_err(err)?;
                if self.optional_record(key)?.is_some() {
                    return Err(err("published refresh still pending"));
                }
            }
            Cell::Capture(capture) => {
                let key = refresh_key(self.generation, &capture.refresh.request.owner.execution_id)
                    .map_err(err)?;
                if capture.applied.index != revision
                    || capture.published_at > self.clock
                    || self.optional_record(key)?.is_some()
                {
                    return Err(err("invalid generation cut"));
                }
                let physical = capture.table_key(self.generation).map_err(err)?;
                if !matches!(self.source(physical)?,super::SourceCell::ManagedIcebergTable(row) if capture.matches_table(&row))
                {
                    return Err(err("materialization has no committed native target"));
                }
                self.check_active(&capture.declaration, revision)?;
                let archived = capture
                    .declaration
                    .retired_key(self.generation)
                    .map_err(err)?;
                let key = if self.optional_record(archived.clone())?.is_some() {
                    archived
                } else {
                    capture
                        .declaration
                        .identity
                        .key(self.generation)
                        .map_err(err)?
                };
                let (at, Cell::Declared(current) | Cell::Retired(current)) =
                    self.publication_row(key)?
                else {
                    return Err(err("orphan generation capture"));
                };
                if at < revision
                    || current.identity != capture.declaration.identity
                    || current.original != capture.declaration.original
                    || current
                        .active
                        .as_ref()
                        .is_none_or(|active| active.revision < revision)
                    || current.epoch < capture.refresh.request.epoch
                {
                    return Err(err("materialization generation lost its declaration"));
                }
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
                self.check_active(row, revision)?;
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
