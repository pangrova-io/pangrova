// SPDX-License-Identifier: Apache-2.0
//! A v3 head and its terminal receipt must refer to the original v2 declaration,
//! the same checkpoint receipt and exactly one committed fragment.
use super::*;
use meta_protocol::source::{
    event::{
        dispatch, merge,
        publication::{Row, creation_key},
        slot,
    },
    stream::{
        self, Cell,
        history::{Publication, Terminal},
    },
};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_event_merge(&mut self, m: &merge::Record, revision: u64) -> io::Result<()> {
        let g = self.generation;
        let command = &m.command;
        let q = command.selection();
        let s = &q.source;
        let SourceCell::EventPublication(Row::Creation(start)) =
            self.source(creation_key(g, s).map_err(err)?)?
        else {
            return Err(err("missing event creation"));
        };
        let base = start
            .head()
            .map_err(err)?
            .ok_or_else(|| err("event merge precedes initialization"))?;
        let SourceCell::StreamCheckpoint(checkpoint) =
            self.source(stream::checkpoint::key(g, &q.checkpoint).map_err(err)?)?
        else {
            return Err(err("missing original event checkpoint"));
        };
        let SourceCell::Stream(receipt) =
            self.source(stream::receipt_key(g, &q.checkpoint, q.ordinal).map_err(err)?)?
        else {
            return Err(err("missing committed event receipt"));
        };
        let Cell::Receipt(row) = *receipt else {
            return Err(err("foreign event commit ordinal"));
        };
        let Publication::Event {
            source_version: 2,
            committed_rows,
            committed_stages: 1,
            committed_bytes,
            source_digest,
        } = row.publication
        else {
            return Err(err("expected one original v2 event stage"));
        };
        let SourceCell::EventDispatch(plan) =
            self.source(dispatch::key(g, &row.position.query_id).map_err(err)?)?
        else {
            return Err(err("missing event dispatch"));
        };
        let seal = plan.seal_hash();
        let SourceCell::EventSlot(slot) =
            self.source(slot::key(g, &seal, &m.template).map_err(err)?)?
        else {
            return Err(err("missing event fragment"));
        };
        plan.owns(&slot.issue).map_err(err)?;
        let (_, fragment) = slot.issue.originals().map_err(err)?;
        let slot::Phase::Published(original, result) = slot.phase else {
            return Err(err("unpublished event fragment"));
        };
        let terminal = Terminal {
            template: m.template,
            stage: result.permit.stage,
            request: result.permit.issuer.request,
            version: result.version,
            epoch: result.epoch,
            inserted: result.inserted,
            rows: fragment.rows as u64,
            shard: fragment.shard_id.as_slice().try_into().map_err(err)?,
        };
        let hash =
            crate::source::apply::event_posting::terminal_digest(seal, q.fingerprint, [&terminal]);
        if hash != source_digest
            || result.permit.commit != q.fingerprint
            || command.stage() != terminal.stage
            || row.fingerprint != q.fingerprint
            || row.previous_event.is_some()
            || row.applied >= revision
            || row.table_uuid != s.table_uuid().map_err(err)?
            || !plan.enrolled(&checkpoint)
            || checkpoint.identity.subject.principal != q.principal
            || checkpoint.identity.table != s.table
            || plan.version != 2
            || plan.stream != q.stream
            || plan.provider != q.source_provider
            || plan.incarnation != q.source_incarnation
            || plan.table_id != s.table_id
            || plan.membership != q.membership
            || plan.manifest != q.manifest
            || plan.store != base.store_incarnation
            || plan.revision != s.deployment_revision
            || committed_rows == 0
            || terminal.rows != committed_rows
            || original.size_bytes as u64 != committed_bytes
            || base.source != *s
            || base.schema != q.schema
            || base.membership != q.membership
            || base.manifest.content_sha256 != q.manifest
        {
            return Err(err("event merge differs from original checkpoint"));
        }
        let expected = if command.adopted() {
            command.head(&base, committed_rows).map_err(err)?
        } else {
            base
        };
        let key = source::source_head_key(g, s).map_err(err)?;
        if self.source(key)? != SourceCell::EventHead(Box::new(expected)) {
            return Err(err("event head and merge receipt disagree"));
        }
        Ok(())
    }
}
