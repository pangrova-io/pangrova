// SPDX-License-Identifier: Apache-2.0
use super::{SourceCell, SourceRelativeValue, SourceSnapshotContext, err};
use std::io;
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_lance_blob_reader(
        &mut self,
        at: u64,
        cell: &meta_protocol::source::lance::reader::Cell,
    ) -> io::Result<()> {
        use meta_protocol::{
            journal::{
                acceptance::{QueryJournalRecord, query_acceptance_key},
                provider::MAX_JOURNAL_EVENT_BYTES,
            },
            source::lance::{self, reader::Cell},
            state::{AnchorState, authoritative_anchor_key},
        };
        let (pin, peer) = match cell {
            Cell::Owner(pin) => (pin, Cell::Version(pin.clone())),
            Cell::Version(pin) => (pin, Cell::Owner(pin.clone())),
        };
        let g = self.generation;
        let reverse = SourceCell::LanceBlobReader(Box::new(peer));
        let linked = self
            .optional_record(reverse.key(g).map_err(err)?)?
            .ok_or_else(|| err("missing Lance Blob reader peer"))?;
        if linked.revision != at
            || !matches!(linked.value, SourceRelativeValue::Source(other) if other == reverse)
        {
            return Err(err("Lance Blob reader forward/reverse revision mismatch"));
        }
        let i = &pin.intent;
        let key = lance::retention::Origin::key_for(g, i.uuid, i.version).map_err(err)?;
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing held original Blob version"))?;
        let SourceRelativeValue::Source(SourceCell::BlobRetentionOrigin(origin)) = row.value else {
            return Err(err("wrong held Blob origin type"));
        };
        if row.revision != pin.accepted_at
            || origin.accepted_revision != row.revision
            || row.revision >= at
            || origin.version != i.version
            || origin.table != i.uuid
            || origin.fingerprint != pin.fingerprint
            || origin.root != pin.root
        {
            return Err(err("wrong held Blob version"));
        }
        let SourceCell::Reservation(reservation) = self.source(
            meta_protocol::source::publication::original_reservation_key(g, &pin.fingerprint)
                .map_err(err)?,
        )?
        else {
            return Err(err("missing accepted original Blob reservation"));
        };
        if reservation.source.table != i.table
            || reservation.source.table_uuid().map_err(err)? != i.uuid
            || reservation.source.deployment_incarnation != i.incarnation
            || reservation.source.deployment_revision != i.catalog_revision
            || reservation.fingerprint != pin.fingerprint
            || reservation
                .candidate
                .commitment(&reservation.source)
                .map_err(err)?
                != pin.root
            || reservation.candidate.manifest.content_sha256 != pin.manifest
            || reservation.candidate.blob_field_id != i.field
            || reservation.candidate.schema_sha256 != pin.schema
        {
            return Err(err("wrong held Blob native receipt"));
        }
        let SourceCell::LanceDeclaration(doc) =
            self.source(lance::declaration_key(g, i.uuid).map_err(err)?)?
        else {
            return Err(err("missing held declaration"));
        };
        let lance::Slot::Document(decl) = *doc else {
            return Err(err("invalid held declaration"));
        };
        if decl.source != reservation.source
            || decl.declaration_sha256 != pin.declaration
            || decl.schema_sha256 != pin.schema
        {
            return Err(err("changed held declaration"));
        }
        let owner = &i.owner;
        let (ar, live) = AnchorState::decode(
            &self.raw(&authoritative_anchor_key(g, &owner.execution_id).map_err(err)?)?,
        )
        .map_err(err)?;
        if ar > self.applied
            || live.retired
            || live.query_tenant.as_deref() != Some(i.actor.tenant.as_str())
            || live.anchor.execution_id != owner.execution_id
            || live.anchor.owner_id != owner.owner_id
            || live.anchor.owner_incarnation != owner.owner_incarnation
            || live.anchor.fencing_token != owner.fence
        {
            return Err(err(
                "Lance Blob reader belongs to a replaced or retired execution",
            ));
        }
        let (_, journal) = QueryJournalRecord::decode(
            &self.raw(&query_acceptance_key(g, &owner.execution_id).map_err(err)?)?,
            MAX_JOURNAL_EVENT_BYTES,
        )
        .map_err(err)?;
        journal.require_at(self.applied_log).map_err(err)?;
        let a = journal
            .accepted()
            .ok_or_else(|| err("Lance Blob reader requires originally accepted SQL"))?;
        if a.original_owner != *owner
            || a.subject != i.actor
            || a.accepted.acceptance_sha256 != i.acceptance
        {
            return Err(err(
                "Lance Blob reader belongs to another accepted statement",
            ));
        }
        Ok(())
    }
}
