// SPDX-License-Identifier: Apache-2.0
//! Original refresh source retention. Holds are created in the same Raft
//! transaction as Freeze, and cannot be deleted by lease expiry or a later head.
use super::*;
use meta_protocol::{
    command::{AnchorReceipt, InstantValue},
    journal::acceptance::{QueryJournalRecord, query_acceptance_key},
    managed::iceberg::{
        IcebergInput, IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose, table_key,
    },
    source::{
        materialization::{
            MaterializationCell as Cell, OriginalSourceProof, Refresh, RetainedRole,
            RetainedSourceHold, RetainedSourceUse, ScheduleTerminal, retained_source_prefix,
        },
        query::{OriginalQueryAdmission, admission_key},
    },
    storage::PersistedLogId,
};

/// The actual execution admits a single source today. Source versions are
/// selected by the original catalog and ACL, never inferred from head numbers.
fn input(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    now: InstantValue,
    through: InstantValue,
    route: &MetaScopeRoute,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<IcebergInput>> {
    let request = &refresh.request;
    let [source] = request.identity.sources.as_slice() else {
        return Ok(None);
    };
    let Some(source)=source.ordinary() else{return Ok(None)};
    let [expected] = refresh.source_heads.as_slice() else {
        return Ok(None);
    };
    let key = table_key(
        selected.generation,
        &source.tenant,
        &source.catalog,
        &source.catalog_incarnation,
        &source.schema,
        &source.table,
    )
    .map_err(err)?;
    let Some(SourceCell::ManagedIcebergTable(table)) = selected.source(key)? else {
        return Ok(None);
    };
    if table.table_uuid != source.table_uuid || table.head_revision != *expected || through <= now {
        return Ok(None);
    }
    let mut read = IcebergInputRequest {
        tenant: source.tenant.clone(),
        principal: request.identity.subject.principal.clone(),
        authorization_revision: request.revision,
        catalog: source.catalog.clone(),
        catalog_incarnation: source.catalog_incarnation.clone(),
        catalog_revision: table.catalog_revision,
        schema: source.schema.clone(),
        table: source.table.clone(),
        table_uuid: Some(source.table_uuid),
        snapshot: None,
        purpose: IcebergReadPurpose::Select,
    };
    // A real ordinary first SDK declaration has no native snapshot. It must
    // select its own issued no-snapshot proof, not fall through to signed data.
    let found = if table.ordinary.is_some() && table.head_revision == 1 {
        read.purpose = IcebergReadPurpose::EmptyDeclaration {
            owner: request.owner.clone(),
            acceptance_sha256: request.acceptance,
        };
        crate::source::read::select_empty_for_frozen_refresh(selected, &read, now, through)?
    } else {
        let Some(first) =
            crate::source::read::select_iceberg_input(selected, &read, now, through, false)?
        else {
            return Ok(None);
        };
        if first.snapshot.snapshot_id == 0 {
            return Ok(None);
        }
        read.snapshot = Some(first.snapshot.clone());
        crate::source::read::select_iceberg_input(selected, &read, now, through, false)?
    };
    let Some(input) = found else { return Ok(None) };
    if selected.exhausted
        || input.table != *table
        || input.snapshot.head_revision != *expected
        || input.policy.row_filter.is_some()
        || input.table.column_tags.requires_mask()
        || input.policy.columns.is_empty()
        || input
            .policy
            .columns
            .iter()
            .any(|c| !c.readable || c.mask.is_some())
    {
        return Ok(None);
    }
    match &input.provenance {
        IcebergInputProvenance::NativeMembershipEvidence { namespace, .. } => {
            let Some(current) =
                super::native_origin::current_installed(selected, route, now, provider)?
            else {
                return Ok(None);
            };
            if current
                .body
                .namespace(current.original.clone())
                .map_err(err)?
                != **namespace
            {
                return Ok(None);
            }
        }
        IcebergInputProvenance::SignedMetadata if input.policy.roster_sha256().is_ok() => {}
        IcebergInputProvenance::EmptyDeclaration(_) if input.snapshot.snapshot_id == 0 => {}
        _ => return Ok(None),
    }
    Ok(Some(input))
}

fn selected_key(g: u64, execution: &str, role: RetainedRole) -> io::Result<Vec<u8>> {
    let mut key = retained_source_prefix(g, execution).map_err(err)?;
    key.push(role as u8);
    Ok(key)
}

pub(super) fn freeze_target(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    definition_revision: u64,
    applied: PersistedLogId,
    now: InstantValue,
    through: InstantValue,
    route: &MetaScopeRoute,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<([u8; 32], Vec<Change>), PlanError> {
    let actual =
        input(selected, refresh, now, through, route, provider)?.ok_or(PlanError::Denied)?;
    let proof = match &actual.provenance {
        IcebergInputProvenance::NativeMembershipEvidence {
            digest, canonical, ..
        } => OriginalSourceProof::Native {
            membership_sha256: *digest,
            canonical: canonical.clone(),
        },
        IcebergInputProvenance::SignedMetadata => OriginalSourceProof::Signed {
            roster_sha256: actual.policy.roster_sha256().map_err(err)?,
            members: actual.policy.members.clone(),
        },
        IcebergInputProvenance::EmptyDeclaration(digest) => OriginalSourceProof::Empty {
            declaration_sha256: *digest,
        },
        _ => return Err(PlanError::Denied),
    };
    let req = &refresh.request;
    let [source] = req.identity.sources.as_slice() else {
        return Err(PlanError::Denied);
    };
    let Some(source)=source.ordinary() else{return Err(PlanError::Denied)};
    let row = RetainedSourceUse {
        owner: req.owner.clone(),
        acceptance: req.acceptance,
        subject: req.identity.subject.clone(),
        incarnation: req.identity.incarnation,
        definition_revision,
        role: RetainedRole::Target,
        source: source.clone(),
        catalog_revision: actual.table.catalog_revision,
        root: actual.table.location,
        metadata_uri: actual.table.metadata_location,
        metadata: actual.policy.metadata,
        head_revision: actual.snapshot.head_revision,
        snapshot: (actual.snapshot.snapshot_id != 0).then_some(actual.snapshot.snapshot_id),
        head_sha256: actual.snapshot.head_sha256,
        proof,
        held_at: applied,
        released: None,
    };
    let g = selected.generation;
    let hold = row.hold().map_err(err)?;
    if selected
        .table_cell::<Cell>(row.key(g).map_err(err)?)?
        .is_some()
        || selected
            .table_cell::<Cell>(hold.key(g).map_err(err)?)?
            .is_some()
        || selected.exhausted
    {
        return Err(super::refresh::conflict());
    }
    let digest = row.original_digest().map_err(err)?;
    Ok((
        digest,
        vec![
            super::refresh::put(Cell::RetainedSource(Box::new(row)), g, applied.index)?,
            super::refresh::put(Cell::RetainedHold(Box::new(hold)), g, applied.index)?,
        ],
    ))
}

/// Confirm that the original immutable target is still held before permitting
/// any Worker or native publication. A later equivalent-looking source is not a match.
pub(super) fn target_held(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    frozen: u64,
    now: InstantValue,
    through: InstantValue,
    route: &MetaScopeRoute,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    let g = selected.generation;
    let request = &refresh.request;
    let Some((
        cut,
        Cell::Refresh {
            original,
            retained_target_sha256: Some(digest),
            ..
        },
    )) = selected.table_cell::<Cell>(
        meta_protocol::source::materialization::refresh_key(g, &request.owner.execution_id)
            .map_err(err)?,
    )?
    else {
        return Ok(false);
    };
    if cut != frozen || original.as_ref() != refresh {
        return Ok(false);
    }
    let Some((at, Cell::RetainedSource(row))) = selected.table_cell(selected_key(
        g,
        &request.owner.execution_id,
        RetainedRole::Target,
    )?)?
    else {
        return Ok(false);
    };
    if at != frozen
        || row.original_digest().map_err(err)? != digest
        || row.held_at.index != frozen
        || row.released.is_some()
        || row.owner != request.owner
        || row.acceptance != request.acceptance
        || row.subject != request.identity.subject
        || row.incarnation != request.identity.incarnation
        || request.identity.sources.as_slice() != [row.source.clone().into()]
        || refresh.source_heads.as_slice() != [row.head_revision]
    {
        return Ok(false);
    }
    let hold = row.hold().map_err(err)?;
    if selected.table_cell::<Cell>(hold.key(g).map_err(err)?)?
        != Some((frozen, Cell::RetainedHold(Box::new(hold))))
    {
        return Ok(false);
    }
    let Some(actual) = input(selected, refresh, now, through, route, provider)? else {
        return Ok(false);
    };
    if actual.table.catalog_revision != row.catalog_revision
        || actual.table.location != row.root
        || actual.table.metadata_location != row.metadata_uri
        || actual.policy.metadata != row.metadata
        || actual.snapshot.head_sha256 != row.head_sha256
        || actual.snapshot.snapshot_id != row.snapshot.unwrap_or(0)
    {
        return Ok(false);
    }
    Ok(!selected.exhausted
        && match (&row.proof, &actual.provenance) {
            (
                OriginalSourceProof::Native {
                    membership_sha256,
                    canonical,
                },
                IcebergInputProvenance::NativeMembershipEvidence {
                    digest,
                    canonical: original,
                    ..
                },
            ) => membership_sha256 == digest && canonical == original,
            (
                OriginalSourceProof::Signed {
                    roster_sha256,
                    members,
                },
                IcebergInputProvenance::SignedMetadata,
            ) => {
                actual
                    .policy
                    .roster_sha256()
                    .is_ok_and(|v| v == *roster_sha256)
                    && members == &actual.policy.members
            }
            (
                OriginalSourceProof::Empty { declaration_sha256 },
                IcebergInputProvenance::EmptyDeclaration(original),
            ) => declaration_sha256 == original,
            _ => false,
        })
}

pub(crate) struct RetainedRetirement {
    compare: Vec<(Vec<u8>, Vec<u8>)>,
    released: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)>,
}
impl RetainedRetirement {
    pub(crate) fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (key, raw) in self.compare {
            batch
                .compare_shared(Family::State, &key, Some(&raw))
                .map_err(err)?;
        }
        for (key, value, hold) in self.released {
            batch.put(Family::State, &key, &value).map_err(err)?;
            batch.delete(Family::State, &hold).map_err(err)?;
        }
        Ok(())
    }
}

/// Same original drained query retirement as the owner/Reader/Schedule. An
/// expired or unsuccessful lease alone never deletes the immutable source hold.
pub(crate) fn plan_retained_retirement(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    original: &AnchorReceipt,
    now: InstantValue,
    revision: u64,
    max_event_bytes: u64,
) -> io::Result<Option<RetainedRetirement>> {
    let mut pending = Vec::new();
    for role in [
        RetainedRole::Target,
        RetainedRole::Before,
        RetainedRole::BasePhysical,
    ] {
        let key = selected_key(g, &original.execution_id, role)?;
        let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
            continue;
        };
        let (at, Cell::RetainedSource(row)) = Cell::decode(&raw).map_err(err)? else {
            return Err(err("retained source changed row kind"));
        };
        prior(at, applied.index)?;
        if row.key(g).map_err(err)? != key
            || row.owner.execution_id != original.execution_id
            || row.owner.owner_id != original.owner_id
            || row.owner.owner_incarnation != original.owner_incarnation
            || row.owner.fence != original.fencing_token
        {
            return Err(err("retained source changed original owner"));
        }
        let hold = row.hold().map_err(err)?;
        let hold_key = hold.key(g).map_err(err)?;
        let hold_raw = view.read(Family::State, &hold_key).map_err(err)?;
        if row.released.is_some() {
            if hold_raw.is_some() {
                return Err(err("released source retained an active reverse hold"));
            }
            continue;
        }
        let hold_raw = hold_raw.ok_or_else(|| err("retained source lacks active reverse hold"))?;
        if Cell::decode(&hold_raw).map_err(err)? != (at, Cell::RetainedHold(Box::new(hold))) {
            return Err(err("retained source hold changed"));
        }
        pending.push((key, raw, row, hold_key, hold_raw));
    }
    if pending.is_empty() {
        return Ok(None);
    }
    let admission_key = admission_key(g, original.execution_id.as_bytes()).map_err(err)?;
    let Some(admission_raw) = view.read(Family::State, &admission_key).map_err(err)? else {
        return Err(err("retained source lacks original admission"));
    };
    let (admitted, admission) = OriginalQueryAdmission::decode(&admission_raw).map_err(err)?;
    prior(admitted, applied.index)?;
    let journal_key = query_acceptance_key(g, &original.execution_id).map_err(err)?;
    let Some(journal_raw) = view.read(Family::State, &journal_key).map_err(err)? else {
        return Ok(None);
    };
    let (journal_at, journal) =
        QueryJournalRecord::decode(&journal_raw, max_event_bytes).map_err(err)?;
    prior(journal_at, applied.index)?;
    journal.require_at(applied).map_err(err)?;
    journal
        .require_original_admission(&admission)
        .map_err(err)?;
    let QueryJournalRecord::Accepted {
        value,
        terminal_proof: Some(proof),
        ..
    } = journal
    else {
        return Ok(None);
    };
    let Some(terminal) = value.terminal else {
        return Ok(None);
    };
    let terminal = ScheduleTerminal {
        execution_id: original.execution_id.clone(),
        terminal_event: terminal.event_id,
        terminal_revision: proof.committed_at.index,
        settled_at: now,
    };
    let mut result = RetainedRetirement {
        compare: vec![(admission_key, admission_raw), (journal_key, journal_raw)],
        released: Vec::new(),
    };
    for (key, raw, mut row, hold_key, hold_raw) in pending {
        if row.owner != value.original_owner
            || row.subject != value.subject
            || row.subject != admission.owner
            || row.acceptance != value.accepted.acceptance_sha256
        {
            return Err(err(
                "retained source differs from original accepted journal",
            ));
        }
        row.released = Some(terminal.clone());
        let value = Cell::RetainedSource(row).encode(revision).map_err(err)?;
        result.compare.push((key.clone(), raw));
        result.compare.push((hold_key.clone(), hold_raw));
        result.released.push((key, value, hold_key));
    }
    Ok(Some(result))
}

/// All lifecycle/physical deletion callers must consult the original table
/// UUID, independent of mutable names. Exhaustion is not absence of a hold.
pub(in crate::source) fn has_source_holds(
    selected: &mut Selected<'_, '_>,
    table: [u8; 16],
) -> io::Result<bool> {
    let prefix = RetainedSourceHold::prefix(selected.generation, table).map_err(err)?;
    let mut found = false;
    let complete = selected.table_range::<Cell>(&prefix, 1, |selected, page| {
        for (at, cell) in page.rows {
            let Cell::RetainedHold(hold) = cell else {
                return Err(err("retained source reverse index changed"));
            };
            if hold.table_uuid != table || hold.held_revision != at {
                return Err(err("retained source hold changed table"));
            }
            let Some((revision, Cell::RetainedSource(row))) = selected.table_cell::<Cell>(
                selected_key(selected.generation, &hold.execution, hold.role)?,
            )?
            else {
                return Err(err("retained source hold lacks original row"));
            };
            if revision != at || row.released.is_some() || row.hold().map_err(err)? != *hold {
                return Err(err("retained source hold original row changed"));
            }
            found = true;
        }
        Ok(())
    })?;
    Ok(found || !complete || selected.exhausted)
}
