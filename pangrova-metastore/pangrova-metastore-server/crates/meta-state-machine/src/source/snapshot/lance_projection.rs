// SPDX-License-Identifier: Apache-2.0
//! Resolve a non-SQL version by its immutable table and execution key. The
//! maintenance projection, reverse index and head are written in one apply.
use super::*;
use meta_protocol::source::{compaction, ordinary};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn native_projection(
        &mut self,
        table: [u8; 16],
        execution: &str,
        revision: u64,
    ) -> io::Result<(ordinary::Version, source::SourceHead)> {
        let key =
            compaction::lance::published_key(self.generation, table, execution).map_err(err)?;
        let Some(record) = self.optional_record(key)? else {
            return self.btree_projection(table, execution, revision);
        };
        let SourceRelativeValue::Source(SourceCell::CompactionPage(page)) = record.value else {
            return Err(err("invalid Lance maintenance projection"));
        };
        let compaction::Cell::LancePublished(p) = *page else {
            return Err(err("wrong Lance maintenance projection kind"));
        };
        let h = p.head;
        if revision != record.revision
            || table != p.id.table
            || h.source.table_uuid().map_err(err)? != table
            || compaction::uuid(&p.id.run) != execution
            || !(2..=256).contains(&h.version)
            || h.head_revision != h.version + 1
            || h.rows == 0
            || h.accepted.is_some()
            || h.ordinary.as_ref().is_none_or(|r| r.execution != execution)
        {
            return Err(err("misbound Lance maintenance projection"));
        }
        let idx = ordinary::Version {
            table,
            version: h.version,
            execution: execution.to_owned(),
        };
        Ok((idx, h))
    }
}
