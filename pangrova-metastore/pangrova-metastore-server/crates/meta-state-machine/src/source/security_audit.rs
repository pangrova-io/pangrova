// SPDX-License-Identifier: Apache-2.0
//! The first page's applied index is a high water mark. Later inserts
//! cannot enter a sweep even if their event timestamps are backdated.
use super::{err, table::LogicalRow, ReadView, Selected};
use meta_protocol::{
    source::{publication::SourceCell, security_audit::*},
    storage::{PersistedLogId, PersistedStoredMembership},
};
use std::io;

impl LogicalRow for Event {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![
            SourceCell::SecurityAudit(Box::new(AuditCell::Event(self.clone()))),
            SourceCell::SecurityAudit(Box::new(AuditCell::Order(self.header.clone()))),
        ]
    }
}

#[derive(Debug)]
pub struct AuditPage {
    pub at_revision: u64,
    pub events: Vec<(u64, Event)>,
    pub next: Vec<u8>,
}

pub fn read_security_audit(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &AuditQuery,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<AuditPage>> {
    if !query.valid() || query.at_revision > applied.index {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let prefix = ordered_prefix(generation).map_err(err)?;
    let after = if !query.after.is_empty() {
        Some([prefix.clone(), query.after.clone()].concat())
    } else {
        query
            .through
            .map(order_time)
            .transpose()
            .map_err(err)?
            .map(|time| [prefix.clone(), time].concat())
    };
    let end = query
        .from
        .map(order_time)
        .transpose()
        .map_err(err)?
        .map(|time| [prefix.clone(), time, vec![255]].concat());
    if after
        .as_ref()
        .zip(end.as_ref())
        .is_some_and(|(a, b)| a >= b)
    {
        return Ok(None);
    }
    let at_revision = if query.at_revision == 0 {
        applied.index
    } else {
        query.at_revision
    };
    let mut result = AuditPage {
        at_revision,
        events: Vec::new(),
        next: Vec::new(),
    };
    // Bound index work independently of the requested result count. Fetch
    // bodies only for matching headers in this very same selected view.
    let mut consumed = true;
    let complete = selected.table_interval::<SourceCell>(
        &prefix,
        after.as_deref(),
        end.as_deref(),
        32,
        |s, page| {
            for (revision, row) in page.rows {
                if !consumed {
                    break;
                }
                let SourceCell::SecurityAudit(cell) = row else {
                    return Err(err("unexpected security index row"));
                };
                let AuditCell::Order(header) = *cell else {
                    return Err(err("expected security audit order"));
                };
                let matches = revision <= at_revision && query.matches(&header);
                if matches && result.events.len() >= query.limit {
                    consumed = false;
                    break;
                }
                result.next = header.cursor().map_err(err)?;
                if !matches {
                    continue;
                }
                let key = primary_key(generation, &header.id).map_err(err)?;
                let Some((at, SourceCell::SecurityAudit(primary))) = s.table_cell(key)? else {
                    if s.exhausted {
                        break;
                    }
                    return Err(err("missing security audit event"));
                };
                let AuditCell::Event(event) = *primary else {
                    return Err(err("expected security audit primary"));
                };
                if revision != at || event.header != header {
                    return Err(err("security audit index differs from event"));
                }
                result.events.push((at, event));
            }
            Ok(())
        },
    )?;
    if selected.exhausted {
        return Ok(None);
    }
    if complete && consumed {
        result.next.clear();
    }
    Ok(Some(result))
}
