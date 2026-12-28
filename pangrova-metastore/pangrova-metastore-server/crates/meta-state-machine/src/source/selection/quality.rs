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
    fn decode_at(raw: &[u8], applied: PersistedLogId) -> io::Result<(u64, Self)> {
        let (revision, cell) = Self::decode(raw).map_err(err)?;
        if let QualityCell::Result(event) = &cell {
            event.require_at(applied).map_err(err)?;
        }
        Ok((revision, cell))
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
    /// An empty roster can still have a revision after the last rule is dropped.
    /// Charge at most one active name to the same view as the head change.
    pub(in crate::source) fn has_no_quality_rules(
        &mut self,
        tenant: &str,
        uuid: [u8; 16],
    ) -> io::Result<bool> {
        let prefix = quality_table_prefix(self.generation, tenant, uuid).map_err(err)?;
        let mut empty = false;
        let complete = self.table_range_after::<QualityCell>(&prefix, None, 1, |_, page| {
            empty = page.rows.is_empty();
            Ok(())
        })?;
        Ok(complete && empty && !self.exhausted)
    }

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

impl LogicalRow for QualityEvent {
    type Cell = QualityCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![QualityCell::Result(Box::new(self.clone())), self.index()]
    }
}

impl Selected<'_, '_> {
    pub(in crate::source) fn quality_event(
        &mut self,
        request: &QualityResultRequest,
    ) -> io::Result<Option<Box<QualityEvent>>> {
        self.quality_event_at(&request.event_sha256().map_err(err)?)
    }

    pub(in crate::source) fn quality_event_at(
        &mut self,
        event_key: &[u8; 32],
    ) -> io::Result<Option<Box<QualityEvent>>> {
        let key = quality_result_key(self.generation, event_key).map_err(err)?;
        let Some((revision, QualityCell::Result(event))) = self.table_cell(key)? else {
            return Ok(None);
        };
        let index = event.index();
        if self.table_cell(index.key(self.generation).map_err(err)?)? != Some((revision, index)) {
            if self.exhausted {
                return Ok(None);
            }
            return Err(err("quality event lost its execution index"));
        }
        Ok(Some(event))
    }
}
