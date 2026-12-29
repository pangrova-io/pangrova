// SPDX-License-Identifier: Apache-2.0
//! One ready index per stream. Counts include leased and blocked facts.
// Reading the first index never authorizes an HTTP send.
use super::{err, table::LogicalRow, ReadView, Selected};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    source::{lineage::*, transport::SourceTransportActor},
    storage::{PersistedLogId, PersistedStoredMembership},
};
use std::io;
impl LogicalRow for DeliveryRow {
    type Cell = LineageCell;
    fn records(&self) -> Vec<Self::Cell> {
        let mut cells = vec![LineageCell::Primary(Box::new(self.clone()))];
        cells.extend(self.ready());
        cells
    }
}
impl Selected<'_, '_> {
    pub(super) fn lineage_count(&mut self, ns: &str) -> io::Result<u64> {
        let key = count_key(self.generation, ns).map_err(err)?;
        match self.table_cell(key)? {
            Some((_, LineageCell::Count(_, n))) => Ok(n),
            None => Ok(0),
            _ => Err(err("expected lineage count")),
        }
    }
    pub(super) fn lineage_stream(&mut self, id: &Stream) -> io::Result<Option<(u64, DeliveryRow)>> {
        match self.table_cell(id.key(self.generation).map_err(err)?)? {
            Some((v, LineageCell::Primary(row))) => Ok(Some((v, *row))),
            None => Ok(None),
            _ => Err(err("expected lineage primary")),
        }
    }
}
#[derive(Clone, Debug)]
pub struct DeliveryQuery {
    pub source_route: MetaScopeRoute,
    pub namespace: String,
}
#[derive(Clone, Debug)]
pub struct DeliveryCandidate {
    pub query_id: String,
    pub terminal: bool,
    pub digest: [u8; 32],
    pub payload: Vec<u8>,
    pub revision: u64,
}
#[derive(Clone, Debug)]
pub struct DeliveryRead {
    pub pending: u64,
    pub candidate: Option<DeliveryCandidate>,
    pub valid_through: InstantValue,
}
pub fn read_lineage_delivery(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    intent: &DeliveryQuery,
    actor: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<DeliveryRead>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) =
        super::read::selected_reader_deadline(&mut selected, &intent.source_route, actor, now)?
    else {
        return Ok(None);
    };
    let pending = selected.lineage_count(&intent.namespace)?;
    let candidate = earliest(&mut selected, &intent.namespace, now)?;
    if selected.exhausted {
        return Ok(None);
    }
    if candidate.is_some() && pending == 0 {
        return Err(err("unaccounted lineage delivery"));
    }
    Ok(Some(DeliveryRead {
        pending,
        candidate,
        valid_through,
    }))
}
fn earliest(
    selected: &mut Selected<'_, '_>,
    ns: &str,
    now: InstantValue,
) -> io::Result<Option<DeliveryCandidate>> {
    let prefix = ready_prefix(selected.generation, ns).map_err(err)?;
    let mut head = None;
    // Only the first ordered key is needed. Later keys have a greater
    // (expiry, original revision) tuple.
    selected.table_range::<LineageCell>(&prefix, 1, |_, page| {
        head = page.rows.into_iter().next();
        Ok(())
    })?;
    let Some((revision, entry)) = head else {
        return Ok(None);
    };
    let LineageCell::Ready(stream, expires, _) = &entry else {
        return Err(err("invalid lineage index"));
    };
    if *expires > now {
        return Ok(None);
    }
    let Some((at, row)) = selected.lineage_stream(stream)? else {
        return Err(err("missing delivery primary"));
    };
    if revision != at || row.ready().as_ref() != Some(&entry) {
        return Err(err("stale lineage index"));
    }
    let (terminal, fact) = row.first().ok_or_else(|| err("retired lineage index"))?;
    let payload = fact
        .pending
        .clone()
        .ok_or_else(|| err("missing lineage fact"))?;
    Ok(Some(DeliveryCandidate {
        query_id: stream.query_id.clone(),
        terminal,
        digest: fact.digest,
        payload,
        revision,
    }))
}
