// SPDX-License-Identifier: Apache-2.0
//! No accepted base is not proof of an empty source. Reopen its actual DDL, physical claim and namespace.
use super::*;
use meta_protocol::source::lance::{self, Slot, namespace::Name, retention::Coverage};
impl Selected<'_, '_> {
    pub(in crate::source) fn original_lance_genesis(
        &mut self,
        head: &published::SourceHead,
    ) -> io::Result<Option<meta_protocol::index::Hash>> {
        let g = self.generation;
        let source = &head.source;
        if head.version != 0
            || head.rows != 0
            || head.head_revision != 1
            || head.ordinary.is_some()
            || head.accepted.is_some()
        {
            return Ok(None);
        }
        let id = source.table_uuid().map_err(err)?;
        let Some((declared, SourceCell::LanceDeclaration(slot))) =
            self.table_cell::<SourceCell>(lance::declaration_key(g, id).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Slot::Document(d) = *slot else {
            return Ok(None);
        };
        let name = Name::for_source(source);
        let physical = Slot::Physical(source.clone());
        let Some((created, SourceCell::LanceDeclaration(p))) =
            self.table_cell::<SourceCell>(physical.key(g).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some(SourceCell::BlobRetentionCoverage(coverage)) =
            self.source(Coverage::key_for(g, id).map_err(err)?)?
        else {
            return Ok(None);
        };
        if self.exhausted
            || d.initial() != *head
            || p.as_ref() != &physical
            || declared != created
            || coverage.table != id
            || coverage.declared_revision != declared
            || coverage.declaration != d.declaration_sha256
            || coverage.accepted != 0
        {
            return Ok(None);
        }
        let live = matches!(self.source(name.key(g).map_err(err)?)?, Some(SourceCell::LanceNamespace(row)) if row.live && row.name == name);
        Ok((live && !self.exhausted).then_some(d.declaration_sha256))
    }
}
