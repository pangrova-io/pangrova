// SPDX-License-Identifier: Apache-2.0
use super::{err, SourceRelativeValue, SourceSnapshotContext, SourceSnapshotProof};
use meta_protocol::source::lineage::LineageCell as Cell;
use std::io;
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_lineage(&mut self, at: u64, cell: &Cell) -> io::Result<()> {
        let key = match cell {
            Cell::Primary(row) => match row.ready() {
                Some(index) => index.key(self.generation),
                None => return Ok(()),
            },
            Cell::Ready(stream, ..) => stream.key(self.generation),
            Cell::Count(..) => return Ok(()),
        }
        .map_err(err)?;
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing delivery relation"))?;
        if row.revision == at {
            if let SourceRelativeValue::Lineage(other) = &row.value {
                match (cell, other) {
                    (Cell::Primary(r), index) | (index, Cell::Primary(r))
                        if r.ready().as_ref() == Some(index) =>
                    {
                        return Ok(())
                    }
                    _ => (),
                }
            }
        }
        Err(err("lineage ready index differs from primary"))
    }
}
impl SourceSnapshotProof {
    pub(super) fn observe_lineage(&mut self, cell: &Cell) -> io::Result<()> {
        match cell {
            Cell::Primary(r) => {
                let (count, _) = self.lineage.entry(r.stream.namespace.clone()).or_default();
                *count = count
                    .checked_add(r.pending())
                    .ok_or_else(|| err("pending lineage overflow"))?;
            }
            Cell::Count(ns, n) => {
                if self
                    .lineage
                    .entry(ns.clone())
                    .or_default()
                    .1
                    .replace(*n)
                    .is_some()
                {
                    return Err(err("duplicate lineage deployment count"));
                }
            }
            Cell::Ready(..) => (),
        }
        Ok(())
    }
}
