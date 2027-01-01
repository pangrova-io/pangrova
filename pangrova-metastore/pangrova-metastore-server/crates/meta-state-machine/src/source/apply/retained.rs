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
    let [expected]=refresh.source_heads.as_slice() else{return Ok(None)};
    input_request(selected,&refresh.request,*expected,now,through,route,provider)
}

pub(super) fn input_request(
    selected:&mut Selected<'_, '_>,
    request:&meta_protocol::source::materialization::Request,expected:u64,
    now:InstantValue,through:InstantValue,route:&MetaScopeRoute,
    provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<IcebergInput>>{

    let [source] = request.identity.sources.as_slice() else {
        return Ok(None);
    };
    let Some(source) = source.ordinary() else {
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
    if table.table_uuid != source.table_uuid || table.head_revision != expected || through <= now {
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
        || input.snapshot.head_revision != expected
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
                super::native_origin::current_for_table(selected, route, now, provider,&input.table)?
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

/// A settled original is still evidence. It never grants new read authority.
pub(in crate::source) fn original_custody(
    selected: &mut Selected<'_, '_>, at: u64, source: &RetainedSourceUse,
    published_at: InstantValue, now: InstantValue,
) -> io::Result<bool> {
    let hold = source.hold().map_err(err)?;
    let reverse = selected.table_cell::<Cell>(hold.key(selected.generation).map_err(err)?)?;
    if let Some(released) = &source.released {
        return Ok(reverse.is_none() && at > released.terminal_revision && released.settled_at <= now
            && released.execution_id == source.owner.execution_id && released.settled_at >= published_at);
    }
    Ok(at == source.held_at.index && reverse == Some((at, Cell::RetainedHold(Box::new(hold)))))
}

/// Select the original frozen roles on one cut for both historical reads
/// and retirement. A released row remains evidence only. For an interval,
/// release of all three holds and their reverse keys is one atomic operation.
pub(in crate::source) fn published_sources(
    selected: &mut Selected<'_, '_>,
    capture: &meta_protocol::source::materialization::Capture,
    now: InstantValue,
) -> io::Result<Option<Vec<RetainedSourceUse>>> {
    use meta_protocol::source::materialization::retained_interval_roster;

    let (Some(seal), Some(origin)) = (capture.retained_target_sha256, capture.history_origin)
    else {
        return Ok(None);
    };
    let req = &capture.refresh.request;
    let interval = capture.refresh.interval.is_some();
    let mut sources = Vec::with_capacity(if interval { 3 } else { 1 });
    let mut revision = None;
    for role in [RetainedRole::Target, RetainedRole::Before, RetainedRole::BasePhysical] {
        let key = selected_key(selected.generation, &req.owner.execution_id, role)?;
        let entry = selected.table_cell::<Cell>(key)?;
        if role != RetainedRole::Target && !interval {
            if entry.is_some() {
                return Ok(None);
            }
            continue;
        }
        let Some((at, Cell::RetainedSource(source))) = entry else {
            return Ok(None);
        };
        if revision.replace(at).is_some_and(|previous| previous != at)
            || source.role != role
            || source.owner != req.owner
            || source.acceptance != req.acceptance
            || source.subject != req.identity.subject
            || source.incarnation != req.identity.incarnation
            || source.definition_revision != origin.definition_revision
            || source.held_at.index >= capture.applied.index
            || !source.held_at.at_or_before(capture.applied)
            || !original_custody(selected, at, &source, capture.published_at, now)?
        {
            return Ok(None);
        }
        if role == RetainedRole::Target
            && (source.original_digest().map_err(err)? != seal || !source.matches_refresh(&capture.refresh))
        {
            return Ok(None);
        }
        sources.push(*source);
    }
    if selected.exhausted {
        return Ok(None);
    }
    match (sources.as_slice(), capture.retained_interval_sha256) {
        ([_], None) if !interval => {}
        ([target, before, base], Some(expected))
            if interval
                && target.released == before.released
                && target.released == base.released
                && retained_interval_roster(target, before, base).ok() == Some(expected) => {}
        _ => return Ok(None),
    }
    Ok(Some(sources))
}

pub(super) fn selected_key(g: u64, execution: &str, role: RetainedRole) -> io::Result<Vec<u8>> {
    let mut key = retained_source_prefix(g, execution).map_err(err)?;
    key.push(role as u8);
    Ok(key)
}

fn dependency_target(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    definition_revision: u64,
    applied: PersistedLogId,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<RetainedSourceUse>> {
    use meta_protocol::{
        managed::iceberg::ManagedTableTarget,
        source::materialization::{RetainedLogicalSource, capture_key},
    };
    let Some((_, reader, generation)) =
        super::dependency_seed::selected(selected, &refresh.seed(), now)?
    else {
        return Ok(None);
    };
    let Some((at, Cell::Capture(capture))) = selected.table_cell::<Cell>(
        capture_key(selected.generation, &generation.generation).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if at != generation.generation_revision {
        return Ok(None);
    }
    let Some(SourceCell::ManagedIcebergTable(table)) =
        selected.source(capture.table_key(selected.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    let key = published::source_head_identity_key(
        selected.generation,
        &table.table_identity(),
        &table.catalog_incarnation,
    )
    .map_err(err)?;
    let Some(SourceCell::IcebergHead(head)) = selected.source(key)? else {
        return Ok(None);
    };
    let IcebergInputProvenance::NativeMembershipEvidence {
        digest,
        canonical,
        namespace,
    } = IcebergInputProvenance::selected_native(&head, true).map_err(err)?
    else {
        return Ok(None);
    };
    let Some(policy) = super::native_origin::current_for_identity(selected, route, now, provider,&head.identity)?
    else {
        return Ok(None);
    };
    if policy
        .body
        .namespace(policy.original.clone())
        .map_err(err)?
        != *namespace
    {
        return Ok(None);
    }
    let req = &refresh.request;
    let [source] = req.identity.sources.as_slice() else {
        return Ok(None);
    };
    let Some(source) = source.logical() else {
        return Ok(None);
    };
    if reader.intent.logical != source.name || generation.incarnation != source.incarnation {
        return Ok(None);
    }
    Ok(Some(RetainedSourceUse {
        owner: req.owner.clone(),
        acceptance: req.acceptance,
        subject: req.identity.subject.clone(),
        incarnation: req.identity.incarnation,
        definition_revision,
        role: RetainedRole::Target,
        source: ManagedTableTarget {
            tenant: table.tenant.clone(),
            catalog: table.catalog.clone(),
            catalog_incarnation: table.catalog_incarnation.clone(),
            schema: table.namespace.clone(),
            table: table.table.clone(),
            table_uuid: table.table_uuid,
        },
        logical: Some(RetainedLogicalSource {
            original: source.clone(),
            generation: generation.generation,
            generation_revision: generation.generation_revision,
        }),
        catalog_revision: table.catalog_revision,
        root: table.location.clone(),
        metadata_uri: table.metadata_location.clone(),
        metadata: generation.metadata,
        head_revision: generation.native_head_revision,
        snapshot: Some(generation.native_snapshot),
        head_sha256: generation.native_head_sha256,
        proof: OriginalSourceProof::Native {
            membership_sha256: digest,
            canonical,
        },
        held_at: applied,
        released: None,
    }))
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
) -> Result<(RetainedSourceUse, Vec<Change>), PlanError> {
    if refresh.dependency.is_some() {
        let row = dependency_target(
            selected,
            refresh,
            definition_revision,
            applied,
            route,
            now,
            provider,
        )?
        .ok_or(PlanError::Denied)?;
        let changes = hold_changes(selected, &row, applied.index)?;
        return Ok((row, changes));
    }
    if refresh.interval.is_some(){
        let (preparation,target,_,_)=super::interval_preparation::current(&refresh.seed(),selected,route,now,provider,false)?
            .ok_or(PlanError::Denied)?;
        if preparation.original.definition_revision!=definition_revision{return Err(PlanError::Denied)}
        return Ok((target,Vec::new()))
    }
    let [expected]=refresh.source_heads.as_slice() else{return Err(PlanError::Denied)};
    let row=ordinary_target(selected,&refresh.request,*expected,definition_revision,applied,now,through,route,provider)?;
    let changes = hold_changes(selected, &row, applied.index)?;
    Ok((row, changes))
}

pub(super) fn ordinary_target(
    selected:&mut Selected<'_, '_>,req:&meta_protocol::source::materialization::Request,expected:u64,
    definition_revision:u64,applied:PersistedLogId,now:InstantValue,through:InstantValue,
    route:&MetaScopeRoute,provider:&rustls::crypto::CryptoProvider,
)->Result<RetainedSourceUse,PlanError>{
    let actual=input_request(selected,req,expected,now,through,route,provider)?.ok_or(PlanError::Denied)?;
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
    let [source] = req.identity.sources.as_slice() else {
        return Err(PlanError::Denied);
    };
    let Some(source) = source.ordinary() else {
        return Err(PlanError::Denied);
    };
    let row = RetainedSourceUse {
        owner: req.owner.clone(),
        acceptance: req.acceptance,
        subject: req.identity.subject.clone(),
        incarnation: req.identity.incarnation,
        definition_revision,
        role: RetainedRole::Target,
        source: source.clone(),
        logical: None,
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
    Ok(row)
}

pub(super) fn hold_changes(
    selected: &mut Selected<'_, '_>,
    row: &RetainedSourceUse,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let g = selected.generation;
    if let Some(id) = meta_protocol::source::materialization::gc::held_generation(row).map_err(err)? {
        if super::materialization_gc::record(selected, id, 1)?.is_some() {
            return Err(super::refresh::conflict());
        }
    }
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
    Ok(vec![
        super::refresh::put(Cell::RetainedSource(Box::new(row.clone())), g, revision)?,
        super::refresh::put(Cell::RetainedHold(Box::new(hold)), g, revision)?,
    ])
}

/// Freeze a genuine before/base only from the current published original
/// generation, never from a caller-supplied copy or the latest source head.
pub(super) fn freeze_interval(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    definition: &meta_protocol::source::materialization::Declaration,
    target: &RetainedSourceUse,
    applied:PersistedLogId,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<(Option<[u8; 32]>, Vec<Change>), PlanError> {
    let Some(interval)=&refresh.interval else{return Ok((None,Vec::new()))};
    let (mut prepared,original,_,_)=super::interval_preparation::current(&refresh.seed(),selected,route,now,provider,false)?
        .ok_or(PlanError::Denied)?;
    if original!=*target||definition.active.as_ref().map(|v|v.id)!=Some(interval.base_generation){return Err(PlanError::Denied)}
    // The primary freeze consumes the actual original pre-freeze hold cut,
    // not a second retained source row.
    prepared.consumed_at=Some(applied);
    let seal=prepared.roster_sha256;
    Ok((Some(seal),vec![super::refresh::put(Cell::IntervalPreparation(Box::new(prepared)),selected.generation,applied.index)?]))
}

pub(super) fn interval_roles(
    selected:&mut Selected<'_, '_>,definition:&meta_protocol::source::materialization::Declaration,
    definition_sha256:[u8;32],base_generation:[u8;16],before_retained_use_sha256:[u8;32],
    before_snapshot:u64,target_snapshot:u64,target:&RetainedSourceUse,route:&MetaScopeRoute,
    now:InstantValue,provider:&rustls::crypto::CryptoProvider,
)->Result<(RetainedSourceUse,RetainedSourceUse),PlanError>{
    use meta_protocol::{managed::iceberg::ManagedTableTarget,source::materialization::capture_key};
    if target.snapshot != Some(target_snapshot)
        || !matches!(&target.proof, OriginalSourceProof::Native { .. })
    {
        return Err(PlanError::Denied);
    }
    let g = selected.generation;
    let Some(active) = &definition.active else {
        return Err(super::refresh::conflict());
    };
    if active.id != base_generation {
        return Err(super::refresh::conflict());
    }
    let Some((at, Cell::Capture(base))) =
        selected.table_cell::<Cell>(capture_key(g, &active.id).map_err(err)?)?
    else {
        return Err(super::refresh::conflict());
    };
    if at >= target.held_at.index
        || !base.matches(definition, at)
        || base.refresh.definition_sha256 != definition_sha256
        || base
            .history_origin
            .is_none_or(|v| v.definition_revision != target.definition_revision)
    {
        return Err(super::refresh::conflict());
    }
    let Some((_, Cell::RetainedSource(prior))) = selected.table_cell::<Cell>(selected_key(
        g,
        &base.refresh.request.owner.execution_id,
        RetainedRole::Target,
    )?)?
    else {
        return Err(PlanError::Denied);
    };
    if prior.original_digest().map_err(err)? != before_retained_use_sha256
        || base.retained_target_sha256 != Some(before_retained_use_sha256)
        || prior.owner != base.refresh.request.owner
        || prior.acceptance != base.refresh.request.acceptance
        || prior.subject != target.subject
        || prior.source != target.source
        || prior.snapshot != Some(before_snapshot)
        || prior.catalog_revision != target.catalog_revision
        || prior.root != target.root
        || prior.metadata.scope_sha256 != target.metadata.scope_sha256
        || prior.head_revision >= target.head_revision
        || !matches!(&prior.proof, OriginalSourceProof::Native { .. })
    {
        return Err(PlanError::Denied);
    }
    let mut before = (*prior).clone();
    before.owner = target.owner.clone();
    before.acceptance = target.acceptance;
    before.subject = target.subject.clone();
    before.incarnation = target.incarnation;
    before.definition_revision = target.definition_revision;
    before.role = RetainedRole::Before;
    before.held_at = target.held_at;
    before.released = None;
    let Some(generation) = super::materialization_reader::native_capture(selected, &base)? else {
        return Err(PlanError::Denied);
    };
    let Some(SourceCell::ManagedIcebergTable(table)) =
        selected.source(base.table_key(g).map_err(err)?)?
    else {
        return Err(PlanError::Denied);
    };
    let key =
        published::source_head_identity_key(g, &table.table_identity(), &table.catalog_incarnation)
            .map_err(err)?;
    let Some(SourceCell::IcebergHead(head)) = selected.source(key)? else {
        return Err(PlanError::Denied);
    };
    let IcebergInputProvenance::NativeMembershipEvidence {
        digest,
        canonical,
        namespace,
    } = IcebergInputProvenance::selected_native(&head, true).map_err(err)?
    else {
        return Err(PlanError::Denied);
    };
    let Some(policy) = super::native_origin::current_for_identity(selected, route, now, provider,&head.identity)?
    else {
        return Err(PlanError::Denied);
    };
    if policy
        .body
        .namespace(policy.original.clone())
        .map_err(err)?
        != *namespace
    {
        return Err(PlanError::Denied);
    }
    let physical = RetainedSourceUse {
        owner: target.owner.clone(),
        acceptance: target.acceptance,
        subject: target.subject.clone(),
        incarnation: target.incarnation,
        definition_revision: target.definition_revision,
        role: RetainedRole::BasePhysical,
        source: ManagedTableTarget {
            tenant: table.tenant.clone(),
            catalog: table.catalog.clone(),
            catalog_incarnation: table.catalog_incarnation.clone(),
            schema: table.namespace.clone(),
            table: table.table.clone(),
            table_uuid: table.table_uuid,
        },
        logical: None,
        catalog_revision: table.catalog_revision,
        root: table.location.clone(),
        metadata_uri: table.metadata_location.clone(),
        metadata: generation.metadata,
        head_revision: generation.native_head_revision,
        snapshot: Some(generation.native_snapshot),
        head_sha256: generation.native_head_sha256,
        proof: OriginalSourceProof::Native {
            membership_sha256: digest,
            canonical,
        },
        held_at: target.held_at,
        released: None,
    };
    Ok((before,physical))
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
            retained_interval_sha256,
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
    if refresh.interval.is_some(){
        let Some((prepared,target,_,_))=super::interval_preparation::current(&refresh.seed(),selected,route,now,provider,true)?
            else{return Ok(false)};
        return Ok(prepared.consumed_at.is_some_and(|at|at.index==frozen)
            && target.original_digest().map_err(err)?==digest
            && retained_interval_sha256==Some(prepared.roster_sha256))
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
        || !row.matches_refresh(refresh)
    {
        return Ok(false);
    }
    let hold = row.hold().map_err(err)?;
    if selected.table_cell::<Cell>(hold.key(g).map_err(err)?)?
        != Some((frozen, Cell::RetainedHold(Box::new(hold))))
    {
        return Ok(false);
    }
    if refresh.dependency.is_some() {
        return Ok(dependency_target(
            selected,
            refresh,
            row.definition_revision,
            row.held_at,
            route,
            now,
            provider,
        )?
        .is_some_and(|actual| actual == *row));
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

pub(super) struct PendingHold {
    key: Vec<u8>,
    raw: Vec<u8>,
    row: Box<RetainedSourceUse>,
    hold_key: Vec<u8>,
    hold_raw: Vec<u8>,
}

/// Only live holds block a nonterminal handoff. The release receipt stays
/// readable after its reverse hold has been removed.
pub(super) fn active_holds(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    original: &AnchorReceipt,
) -> io::Result<Vec<PendingHold>> {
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
        pending.push(PendingHold { key, raw, row, hold_key, hold_raw });
    }
    Ok(pending)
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
    let pending = active_holds(view, g, applied, original)?;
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
    for PendingHold { key, raw, mut row, hold_key, hold_raw } in pending {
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
