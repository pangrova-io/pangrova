// SPDX-License-Identifier: Apache-2.0
//! Elected foreground writer's original SDK metadata reservations. These are
//! not Worker data-file receipts; no pending slot changes a catalog pointer.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::{
        IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose, IcebergSnapshot,
        OrdinaryAppendOwner, OrdinaryAppendSlot, OrdinaryAppendTransfer,
    },
    object::transfer::{OriginalAction, OriginalTransferCuts},
    source::{input::FrameTransferPhase, publication::SourceCell},
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    owner: &OrdinaryAppendOwner,
    target: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    owner.validate().map_err(err)?;
    let q = &owner.write;
    let s = &q.scope;
    let t = &s.target;
    // No background, CDC or Stage child. Verify the actual signed foreground statement,
    // not merely the public table privileges or a certificate from the same process.
    let Some(subject) = selected.subject(q.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if subject.tenant != t.tenant
        || subject.principal != s.principal
        || subject.statement_sha256 != q.statement_sha256().map_err(err)?
    {
        return Ok(None);
    }
    let Some(lease) = crate::source::statement::authorize(
        selected,
        &q.owner,
        q.acceptance_sha256,
        subject,
        s.authorization_revision,
        target,
        now,
        provider,
    )?
    .and_then(|a| a.expires_at) else {
        return Ok(None);
    };
    if lease <= now || !crate::source::journal::write::has_redo(selected, q)? {
        return Ok(None);
    }
    let request = IcebergInputRequest {
        tenant: t.tenant.clone(),
        principal: s.principal.clone(),
        authorization_revision: s.authorization_revision,
        catalog: t.catalog.clone(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        catalog_revision: s.catalog_revision,
        schema: t.schema.clone(),
        table: t.table.clone(),
        table_uuid: Some(t.table_uuid),
        snapshot: Some(IcebergSnapshot {
            head_revision: 1,
            snapshot_id: 0,
            head_sha256: owner.parent,
        }),
        purpose: IcebergReadPurpose::Write,
    };
    let Some(input) =
        crate::source::read::select_iceberg_input(selected, &request, now, lease, true)?
    else {
        return Ok(None);
    };
    if input.provenance != IcebergInputProvenance::OrdinaryFirstWrite(owner.policy)
        || !owner.matches(&input.table, owner.policy)
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(SourceAuthorization {
        expires_at: Some(lease.min(input.valid_through)),
    }))
}

// An in-flight provider can deposit its original ACK after the foreground lease
// expires. This path discloses no row, grants no new START/VERIFY and never publishes.
pub(in crate::source) fn authorize_transfer(
    selected: &mut Selected<'_, '_>,
    i: &OrdinaryAppendTransfer,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let OriginalAction::Ack(proof) = &i.action else {
        return authorize(selected, &i.slot.owner, route, now, provider);
    };
    let g = selected.generation;
    let Some((rev, SourceCell::OrdinaryIcebergAppendSlot(s))) =
        selected.table_cell::<SourceCell>(i.slot.key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    if s.slot != i.slot
        || s.last().index != rev
        || selected.table_cell::<SourceCell>(i.slot.claim_key(g).map_err(err)?)?
            != Some((
                s.reserved.index,
                SourceCell::OrdinaryIcebergAppendClaim(Box::new(i.slot.clone())),
            ))
    {
        return Ok(None);
    }
    let ok = match &s.phase {
        FrameTransferPhase::Started { start_sha256 } => *start_sha256 == proof.start_sha256,
        FrameTransferPhase::Acknowledged {
            start_sha256,
            revision,
        }
        | FrameTransferPhase::Verified {
            start_sha256,
            revision,
        } => *start_sha256 == proof.start_sha256 && revision == &proof.revision,
        _ => false,
    };
    Ok((ok && !selected.exhausted).then_some(SourceAuthorization { expires_at: None }))
}

impl Transition<'_> {
    pub(super) fn ordinary_iceberg_append(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &OrdinaryAppendTransfer,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize_transfer(selected, intent, &cmd.route, cmd.observed_at, self.provider)?
            .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let g = selected.generation;
        let cut = self.applied;
        let slot = &intent.slot;
        let key = slot.key(g).map_err(err)?;
        let claim = slot.claim_key(g).map_err(err)?;
        let existing = selected.table_cell::<SourceCell>(key)?;
        let custody = selected.table_cell::<SourceCell>(claim)?;
        let mut changes = Vec::new();
        let value = match &intent.action {
            OriginalAction::Reserve => {
                if existing.is_some() || custody.is_some() {
                    return Err(conflict());
                }
                let c = SourceCell::OrdinaryIcebergAppendClaim(Box::new(slot.clone()));
                changes.push(Change::Put(
                    c.key(g).map_err(err)?,
                    c.encode(cut.index).map_err(err)?,
                ));
                Box::new(OrdinaryAppendSlot {
                    slot: slot.clone(),
                    reserved: cut,
                    phase: FrameTransferPhase::Reserved,
                    cuts: OriginalTransferCuts::reserved(),
                })
            }
            OriginalAction::Start | OriginalAction::Ack(_) | OriginalAction::Verify(_) => {
                let Some((rev, SourceCell::OrdinaryIcebergAppendSlot(mut current))) = existing
                else {
                    return Err(conflict());
                };
                if current.slot != *slot
                    || rev != current.last().index
                    || custody
                        != Some((
                            current.reserved.index,
                            SourceCell::OrdinaryIcebergAppendClaim(Box::new(slot.clone())),
                        ))
                {
                    return Err(conflict());
                }
                current
                    .advance(&intent.action, cmd.intent_sha256, cut)
                    .map_err(|_| conflict())?;
                current
            }
            OriginalAction::Commit(_) => return Err(conflict()),
        };
        let c = SourceCell::OrdinaryIcebergAppendSlot(value);
        changes.push(Change::Put(
            c.key(g).map_err(err)?,
            c.encode(cut.index).map_err(err)?,
        ));
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: matches!(intent.action, OriginalAction::Start),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: cut.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::OrdinaryIcebergAppend(intent.operation_id().map_err(err)?),
            },
        })
    }
}

pub fn read_ordinary_iceberg_append(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    page: &meta_protocol::managed::iceberg::OrdinaryAppendPage,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<meta_protocol::managed::iceberg::OrdinaryAppendObservation>> {
    let q = &page.owner.write.owner;
    if page.encode().is_err()
        || transport.certificate_sha256 != q.coordinator_certificate_sha256
        || transport.enrollment_revision != q.coordinator_enrollment_revision
    {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, g, applied, membership, limits);
    let Some(ready) =
        crate::source::read::selected_reader_deadline(&mut selected, target, transport, now)?
    else {
        return Ok(None);
    };
    let Some(until) =
        authorize(&mut selected, &page.owner, target, now, provider)?.and_then(|a| a.expires_at)
    else {
        return Ok(None);
    };
    let prefix = page.owner.slot_prefix(g).map_err(err)?;
    let after = page.after.map(|id| {
        let mut k = prefix.clone();
        k.extend(id);
        k
    });
    let mut rows = Vec::with_capacity(page.maximum as usize);
    let complete = selected.table_range_after::<SourceCell>(
        &prefix,
        after.as_deref(),
        page.maximum as usize,
        |s, chunk| {
            for (revision, cell) in chunk.rows {
                let SourceCell::OrdinaryIcebergAppendSlot(v) = cell else {
                    return Err(err("foreign ordinary metadata slot page"));
                };
                if v.slot.owner != page.owner
                    || v.last().index != revision
                    || s.table_cell::<SourceCell>(v.slot.claim_key(g).map_err(err)?)?
                        != Some((
                            v.reserved.index,
                            SourceCell::OrdinaryIcebergAppendClaim(Box::new(v.slot.clone())),
                        ))
                {
                    return Err(err("ordinary metadata slot is outside original claim"));
                }
                rows.push(v);
            }
            Ok(())
        },
    )?;
    if selected.exhausted || (!complete && rows.len() != usize::from(page.maximum)) {
        return Ok(None);
    }
    let exact = page.response(&rows).map_err(err)?;
    Ok(Some(
        meta_protocol::managed::iceberg::OrdinaryAppendObservation {
            exact,
            valid_through: ready.min(until),
        },
    ))
}
