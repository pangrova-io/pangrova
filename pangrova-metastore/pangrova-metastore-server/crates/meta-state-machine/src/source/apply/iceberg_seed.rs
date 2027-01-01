// SPDX-License-Identifier: Apache-2.0
//! The real foreground CREATE claims its SQL name, UUID, native root and
//! original transfer before provider I/O. A replay can never re-enter START.
use super::*;
use meta_protocol::command::InstantValue;
use meta_protocol::{
    managed::iceberg::{
        ManagedIcebergCatalogIntent, ManagedIcebergTable, OrdinaryCreateSeed, OrdinarySeedClaim,
        OrdinarySeedIntent, OrdinarySeedSlot,
    },
    object::{
        transfer::{OriginalAction, OriginalTransferCuts},
        ObjectProvider,
    },
    source::{catalog::RoutePolicy, input::FrameTransferPhase as Phase, publication::SourceCell},
};

pub(in crate::source) fn unclaimed(
    selected: &mut Selected<'_, '_>,
    table: &ManagedIcebergTable,
) -> io::Result<bool> {
    for claim in OrdinarySeedClaim::for_table(table, "lookup") {
        if selected
            .get(claim.key(selected.generation).map_err(err)?)?
            .is_some()
        {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

fn original(
    selected: &mut Selected<'_, '_>,
    seed: &OrdinaryCreateSeed,
) -> io::Result<Option<Box<OrdinarySeedSlot>>> {
    let g = selected.generation;
    let Some((rev, SourceCell::IcebergCreateSeedSlot(slot))) =
        selected.table_cell::<SourceCell>(seed.slots(g).map_err(err)?.execution)?
    else {
        return Ok(None);
    };
    if slot.seed != *seed {
        return Ok(None);
    }
    let last = slot
        .cuts
        .verified_cut()
        .or(slot.cuts.ack_cut())
        .or(slot.cuts.start_cut())
        .unwrap_or(slot.reserved);
    if rev != last.index
        || slot
            .cuts
            .require_reservation(slot.reserved, selected.applied)
            .is_err()
    {
        return Err(err("invalid ordinary Iceberg seed transfer chronology"));
    }
    for claim in seed.claims().map_err(err)? {
        if selected.table_cell::<SourceCell>(claim.key(g).map_err(err)?)?
            != Some((
                slot.reserved.index,
                SourceCell::IcebergCreateSeedClaim(Box::new(claim)),
            ))
        {
            return Ok(None);
        }
    }
    Ok((!selected.exhausted).then_some(slot))
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    i: &OrdinarySeedIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    if let OriginalAction::Ack(p) = &i.action {
        let Some(slot) = original(selected, &i.seed)? else {
            return Ok(None);
        };
        let matches = match &slot.phase {
            Phase::Started { start_sha256 } => *start_sha256 == p.start_sha256,
            Phase::Acknowledged {
                start_sha256,
                revision,
            }
            | Phase::Verified {
                start_sha256,
                revision,
            } => *start_sha256 == p.start_sha256 && *revision == p.revision,
            Phase::Reserved => false,
        };
        return Ok(
            (matches && !selected.exhausted).then_some(SourceAuthorization { expires_at: None })
        );
    }
    let Some(descriptor) = iceberg::catalog_descriptor(selected, &i.seed.prepared)? else {
        return Ok(None);
    };
    let Some(storage) = descriptor.storage else {
        return Ok(None);
    };
    if (match i.seed.target.provider {
        ObjectProvider::S3 => storage.s3,
        ObjectProvider::Oss => storage.oss,
    }) != RoutePolicy::RequireStandardBinding
    {
        return Ok(None);
    }
    let expire = iceberg::authorize_statement(
        selected,
        &i.seed.prepared,
        Some(i.seed.statement_sha256().map_err(err)?),
        route,
        now,
        provider,
    )?;
    Ok(expire.map(|t| SourceAuthorization {
        expires_at: Some(t),
    }))
}

fn put(cell: SourceCell, g: u64, idx: u64) -> io::Result<Change> {
    Ok(Change::Put(
        cell.key(g).map_err(err)?,
        cell.encode(idx).map_err(err)?,
    ))
}

pub(in crate::source) fn consume(
    selected: &mut Selected<'_, '_>,
    create: &ManagedIcebergCatalogIntent,
) -> io::Result<Option<Vec<Change>>> {
    let seed = OrdinaryCreateSeed::from_create(create).map_err(err)?;
    let Some(slot) = original(selected, &seed)? else {
        return Ok(None);
    };
    if slot.verified(create).map_err(err)?.is_none() {
        return Ok(None);
    }
    let keys = seed.slots(selected.generation).map_err(err)?;
    Ok(Some(
        [keys.execution, keys.name, keys.uuid, keys.root]
            .into_iter()
            .map(Change::Delete)
            .collect(),
    ))
}

impl Transition<'_> {
    pub(super) fn iceberg_create_seed(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &OrdinarySeedIntent,
    ) -> Result<Mutation, PlanError> {
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replayed) = self.admit_ddl(selected)? {
            return Ok(replayed);
        }
        let g = selected.generation;
        let revision = self.applied.index;
        let seed = &intent.seed;
        if !matches!(intent.action, OriginalAction::Ack(_))
            && !iceberg::seed_destination(selected, seed, revision)?
        {
            return Err(conflict());
        }
        let mut changes = Vec::new();
        let slot = match &intent.action {
            OriginalAction::Reserve => {
                if selected
                    .get(seed.slots(g).map_err(err)?.execution)?
                    .is_some()
                    || !unclaimed(selected, &seed.candidate().map_err(err)?)?
                {
                    return Err(conflict());
                }
                for c in seed.claims().map_err(err)? {
                    changes.push(put(
                        SourceCell::IcebergCreateSeedClaim(Box::new(c)),
                        g,
                        revision,
                    )?);
                }
                Box::new(OrdinarySeedSlot {
                    seed: seed.clone(),
                    reserved: self.applied,
                    phase: Phase::Reserved,
                    cuts: OriginalTransferCuts::reserved(),
                })
            }
            OriginalAction::Start | OriginalAction::Ack(_) | OriginalAction::Verify(_) => {
                let mut slot = original(selected, seed)?.ok_or_else(conflict)?;
                slot.advance(&intent.action, cmd.intent_sha256, self.applied)
                    .map_err(|_| conflict())?;
                slot
            }
            OriginalAction::Commit(_) => return Err(conflict()),
        };
        changes.push(put(SourceCell::IcebergCreateSeedSlot(slot), g, revision)?);
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: matches!(intent.action, OriginalAction::Start),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::IcebergCreateSeed(intent.operation_id().map_err(err)?),
            },
        })
    }
}
