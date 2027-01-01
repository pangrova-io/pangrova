// SPDX-License-Identifier: Apache-2.0
//! DROP unbinds an empty name. Historical task evidence remains tied to the
//! original declaration and physical root even when that name has been reused.
use super::*;
use meta_protocol::source::lance::{declaration_key, namespace::Name, retention::Coverage, Slot};

impl SourceSnapshotContext<'_, '_> {
    fn lance_slot(&mut self, table: [u8; 16]) -> io::Result<(u64, Box<Slot>)> {
        let key = declaration_key(self.generation, table).map_err(err)?;
        let record = self
            .optional_record(key)?
            .ok_or_else(|| err("missing original Lance declaration"))?;
        let SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot)) = record.value else {
            return Err(err("invalid original Lance declaration"));
        };
        Ok((record.revision, slot))
    }

    pub(super) fn check_lance_declaration(&mut self, slot: &Slot, revision: u64) -> io::Result<()> {
        let d = match slot {
            Slot::Physical(s) => {
                let (at, original) = self.lance_slot(s.table_uuid().map_err(err)?)?;
                if at != revision
                    || !matches!(original.as_ref(),
                    Slot::Document(d) | Slot::RetiredEmpty { original: d, .. } if d.source == *s)
                {
                    return Err(err("orphan Lance physical root"));
                }
                return Ok(());
            }
            Slot::Document(d) => {
                let s = &d.source;
                let head =
                    self.source(source::source_head_key(self.generation, s).map_err(err)?)?;
                let matches = match head {
                    SourceCell::Head(h) => h.source == *s && h.schema_sha256 == d.schema_sha256,
                    SourceCell::EventHead(h) => {
                        h.source == *s && h.schema == d.schema_sha256 && d.event_table()
                    }
                    _ => false,
                };
                let ns = Name::for_source(s);
                if !matches
                    || !matches!(self.source(ns.key(self.generation).map_err(err)?)?,
                    SourceCell::LanceNamespace(row) if row.live && row.name == ns && row.generation <= revision)
                {
                    return Err(err(
                        "Lance declaration lost its original schema or live namespace",
                    ));
                }
                d
            }
            Slot::RetiredEmpty { original, created } => {
                let s = &original.source;
                if *created >= revision || s.generation != 1 || original.event_table() {
                    return Err(err("invalid empty Lance retirement"));
                }
                self.catalog_revision(s)?;
                let name = source::source_head_key(self.generation, s).map_err(err)?;
                if let Some(row) = self.optional_record(name)? {
                    let SourceRelativeValue::Source(cell) = row.value else {
                        return Err(err("foreign replacement for retired Lance name"));
                    };
                    if row.revision <= revision
                        || cell.lance_identity().is_some_and(|new| {
                            new.table_id == s.table_id || new.dataset_uri == s.dataset_uri
                        })
                    {
                        return Err(err("retired Lance identity was rebound"));
                    }
                }
                original
            }
        };
        let root = Slot::Physical(d.source.clone());
        if self.source(root.key(self.generation).map_err(err)?)?
            != SourceCell::LanceDeclaration(Box::new(root))
        {
            return Err(err("Lance declaration lost its physical root"));
        }
        let key =
            Coverage::key_for(self.generation, d.source.table_uuid().map_err(err)?).map_err(err)?;
        if !matches!(self.source(key)?, SourceCell::BlobRetentionCoverage(c) if c.declaration == d.declaration_sha256)
        {
            return Err(err("Lance declaration lost its Blob coverage"));
        }
        Ok(())
    }

    pub(super) fn check_lance_coverage(&mut self, c: &Coverage, revision: u64) -> io::Result<()> {
        let (at, slot) = self.lance_slot(c.table)?;
        let v = match slot.as_ref() {
            Slot::RetiredEmpty { original, created } => {
                if at != revision
                    || *created >= at
                    || *c != Coverage::at_creation(original, *created).map_err(err)?
                {
                    return Err(err(
                        "retired Lance coverage is not the original empty inventory",
                    ));
                }
                return Ok(());
            }
            Slot::Document(d) => d,
            Slot::Physical(_) => return Err(err("foreign original Blob coverage declaration")),
        };
        let matches_source =
            match self.source(source::source_head_key(self.generation, &v.source).map_err(err)?)? {
                SourceCell::Head(h) => {
                    h.source == v.source
                        && (h.accepted.is_none() || c.accepted == h.version)
                        && (h.version != 0 || c.accepted == 0)
                        && (!v.event_table() || h == v.initial() && c.allocated == 0)
                }
                SourceCell::EventHead(h) => {
                    h.source == v.source
                        && h.schema == v.schema_sha256
                        && v.event_table()
                        && c.allocated == 0
                        && c.accepted == 0
                }
                _ => false,
            };
        if at != c.declared_revision
            || v.declaration_sha256 != c.declaration
            || v.source.table_uuid() != Ok(c.table)
            || !matches_source
        {
            return Err(err(
                "Blob coverage differs from the original declaration or accepted head",
            ));
        }
        Ok(())
    }

    /// Snapshot evidence only. No live lookup may grant access through a retired slot.
    pub(super) fn lance_history_head(
        &mut self,
        source: &SourceIdentity,
        at: u64,
    ) -> io::Result<source::SourceHead> {
        let name = source::source_head_key(self.generation, source).map_err(err)?;
        if let Some(SourceRelativeValue::Source(SourceCell::Head(head))) =
            self.optional_related(name)?
        {
            if same_source(&head.source, source) {
                return Ok(head);
            }
        }
        let (dropped, slot) = self.lance_slot(source.table_uuid().map_err(err)?)?;
        let Slot::RetiredEmpty { original, created } = slot.as_ref() else {
            return Err(err("original task lacks a matching Lance source"));
        };
        // Terminal evidence can arrive after DROP. The immutable execution must
        // still refer to the exact old identity and only its initial version.
        if original.source != *source
            || at < *created
            || *created >= dropped
            || original.event_table()
        {
            return Err(err("original task differs from retired Lance identity"));
        }
        Ok(original.initial())
    }
}
