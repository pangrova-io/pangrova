// SPDX-License-Identifier: Apache-2.0
//! A live definition and its two name projections have exactly one revision.
use super::*;
use crate::source::table::{LogicalRow, TableCell};
use meta_protocol::{
    source::quality::*,
    storage::{CodecError, PersistedLogId},
};

impl TableCell for QualityCell {
    fn key_at(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.key(generation)
    }
    fn value_at(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.encode(revision)
    }
    fn decode_at(raw: &[u8], _: PersistedLogId) -> io::Result<(u64, Self)> {
        Self::decode(raw).map_err(err)
    }
}

impl LogicalRow for QualityRule {
    type Cell = QualityCell;
    fn records(&self) -> Vec<Self::Cell> {
        let mut rows = vec![QualityCell::Rule(Box::new(self.clone()))];
        rows.extend(self.indexes());
        rows
    }
}

impl Selected<'_, '_> {
    pub(in crate::source) fn quality_revision(&mut self, t: &QualityTarget) -> io::Result<u64> {
        let key = quality_table_key(self.generation, &t.tenant, t.table_uuid).map_err(err)?;
        match self.table_cell(key)? {
            Some((revision, QualityCell::Table(_))) => Ok(revision),
            None => Ok(0),
            _ => Err(err("expected rule set revision")),
        }
    }

    pub(in crate::source) fn quality_rule(
        &mut self,
        id: u64,
    ) -> io::Result<Option<Box<QualityRule>>> {
        let Some((revision, QualityCell::Rule(rule))) =
            self.table_cell(quality_rule_key(self.generation, id).map_err(err)?)?
        else {
            return Ok(None);
        };
        for index in rule.indexes() {
            let key = index.key(self.generation).map_err(err)?;
            if self.table_cell(key)? != Some((revision, index)) {
                if self.exhausted {
                    return Ok(None);
                }
                return Err(err("quality definition differs from name index"));
            }
        }
        if self
            .get(quality_retired_key(self.generation, id).map_err(err)?)?
            .is_some()
        {
            return Err(err("retired quality rule still active"));
        }
        Ok((!self.exhausted).then_some(rule))
    }
}
