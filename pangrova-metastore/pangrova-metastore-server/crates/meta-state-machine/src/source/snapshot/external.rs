// SPDX-License-Identifier: Apache-2.0
//! Each immutable page proves both adjacent links in a bounded number of
//! reads. The terminal link belongs to the exact active or retired header.
use super::*;
use meta_protocol::source::external::{record_key, Cell, Id};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_external_grant(
        &mut self,
        tenant: &str,
        grant: &meta_protocol::source::acl::OriginalGrant,
        id: &Id,
        digest: &[u8; 32],
    ) -> io::Result<()> {
        let (_, Cell::Header(h)) = self.external_row(id, None)? else {
            return Err(err("missing external grant original"));
        };
        let table = &h.original.target.table;
        if h.original.digest().map_err(err)? != *digest
            || h.original.id != *id
            || table.tenant != tenant
            || grant.catalog.as_ref() != Some(&table.catalog)
            || grant.schema.as_ref() != Some(&table.schema)
            || grant.table.as_ref() != Some(&table.table)
            || !h.active() && h.retired_by.is_none()
        {
            return Err(err("external grant original mismatch"));
        }
        Ok(())
    }
    fn external_at(&mut self, key: Vec<u8>) -> io::Result<(u64, Cell)> {
        let record = self
            .optional_record(key)?
            .ok_or_else(|| err("missing external registration row"))?;
        match record.value {
            SourceRelativeValue::Source(SourceCell::External(cell)) => Ok((record.revision, *cell)),
            _ => Err(err("wrong external registration row")),
        }
    }
    fn external_row(&mut self, id: &Id, page: Option<u16>) -> io::Result<(u64, Cell)> {
        self.external_at(record_key(self.generation, id, page).map_err(err)?)
    }
    pub(super) fn external(&mut self, cell: &Cell, revision: u64) -> io::Result<()> {
        let invalid = || err("external registration closure mismatch");
        match cell {
            Cell::Header(h) => {
                let o = &h.original;
                let t = &o.target;
                let catalog_key = catalog::catalog_revision_key(
                    self.generation,
                    &t.table.catalog,
                    &t.incarnation,
                    t.revision,
                )
                .map_err(err)?;
                let SourceRelativeValue::Catalog(CatalogCell::Revision(c)) =
                    self.related(catalog_key)?
                else {
                    return Err(invalid());
                };
                self.require_catalog_configuration(Some(&c))?;
                c.require_lance_source(
                    &t.table,
                    &t.incarnation,
                    t.revision,
                    &o.snapshot.dataset_uri,
                )
                .map_err(err)?;
                let (last, Cell::Page(page)) = self.external_row(&o.id, Some(h.pages - 1))? else {
                    return Err(invalid());
                };
                if page.next != h.next
                    || h.retired_by.is_some() && last >= revision
                    || h.retired_by.is_none() && last != revision
                {
                    return Err(invalid());
                }
                if h.active()
                    && self.external_at(t.binding(self.generation).map_err(err)?)?
                        != (revision, Cell::Binding(t.clone(), o.id))
                {
                    return Err(invalid());
                }
            }
            Cell::Binding(t, id) => {
                let (cut, Cell::Header(h)) = self.external_row(id, None)? else {
                    return Err(invalid());
                };
                if !h.active() || &h.original.target != t || cut != revision {
                    return Err(invalid());
                }
            }
            Cell::Page(p) => {
                let (cut, Cell::Header(h)) = self.external_row(&p.id, None)? else {
                    return Err(invalid());
                };
                if cut < revision || h.pages <= p.ordinal {
                    return Err(invalid());
                }
                let prev = if p.ordinal == 0 {
                    h.original.first
                } else {
                    let (previous, Cell::Page(v)) =
                        self.external_row(&p.id, Some(p.ordinal - 1))?
                    else {
                        return Err(invalid());
                    };
                    if previous >= revision {
                        return Err(invalid());
                    }
                    v.next
                };
                p.require(&h.original, prev).map_err(err)?;
            }
        }
        Ok(())
    }
}
