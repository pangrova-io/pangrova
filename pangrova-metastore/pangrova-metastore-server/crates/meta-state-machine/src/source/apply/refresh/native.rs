// SPDX-License-Identifier: Apache-2.0
//! Private refresh publication consumes the very same independently prepared
//! format journal and SDK membership as an ordinary native Iceberg APPEND.
//! No metadata pointer alone can publish a usable materialization generation.
use super::*;
use meta_protocol::{
    managed::{
        format::{
            IcebergHead, MAX_NATIVE_METADATA_BYTES, ManagedFormat, ManagedFormatHead,
            ManagedFormatJournal, ManagedFormatJournalPhase, NativeNameIndex,
            NativePreparedCandidate,
        },
        iceberg::{ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent, ManagedIcebergTable},
        names::NativeNameDomain,
    },
    source::publication::{original_journal_key, source_head_identity_key},
};

struct Prepared {
    journal: ManagedFormatJournal,
    next: ManagedFormatHead,
}

fn select(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    permit: &IcebergWritePermit,
    base: &ManagedIcebergTable,
    next_location: &str,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Prepared>> {
    let Some(expected) = permit.native_preparation_sha256 else {
        return Ok(None);
    };
    let r = &refresh.request;
    if permit.stream.is_some()
        || permit.generated.is_some()
        || r.owner != permit.owner
        || r.acceptance != permit.acceptance_sha256
        || r.revision != permit.authorization_revision
        || base != refresh.prepared.as_ref()
        || base.head_revision != 1
    {
        return Ok(None);
    }
    let g = selected.generation;
    let Some((journal_revision, SourceCell::ManagedFormatJournal(journal))) = selected
        .table_cell::<SourceCell>(
            original_journal_key(g, &permit.owner.execution_id).map_err(err)?,
        )?
    else {
        return Ok(None);
    };
    let journal = *journal;
    let write = &journal.write;
    let ManagedFormatJournalPhase::Prepared(preparation) = &journal.phase else {
        return Ok(None);
    };
    let Some(policy) =
        crate::source::apply::native_origin::current_for_identity(selected, route, now, provider,&write.identity)?
    else {
        return Ok(None);
    };
    if !crate::source::apply::iceberg_append::verified_archive(selected,&journal,&policy)? {
        return Ok(None);
    }
    let Some(SourceCell::PrivateNativeAdmission(original))=selected.source(
        published::materialization_native_admission_key(g,&permit.owner.execution_id).map_err(err)?)?
        else{return Ok(None)};
    if original.request.original.reservation.as_slice()!=refresh.operation_id().map_err(err)?.as_slice()
        || super::native_admit::authorize_existing(selected,&original,&journal,route,now,provider)?.is_none(){
        return Ok(None);
    }
    let Some((_, SourceCell::NativeNameCustody(custody))) = selected
        .table_cell::<SourceCell>(published::native_global_name_custody_key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &base.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if preparation.prepared_at.index != journal_revision
        || !preparation.prepared_at.at_or_before(selected.applied)
        || !custody.changed_at.at_or_before(selected.applied)
        || custody.domain != NativeNameDomain::from_policy(&policy.body).map_err(err)?
        || write.proof_namespace
            != policy
                .body
                .namespace(policy.original.clone())
                .map_err(err)?
        || preparation.producer != policy.body.writer
        || preparation.observer != policy.body.observer
        || write
            .identity
            .require_catalog_projection(ManagedFormat::Iceberg, &catalog)
            .is_err()
    {
        return Ok(None);
    }
    custody.commitment().map_err(err)?;
    let Some(admission) = selected.admission(permit.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    let Some(subject) = selected.subject(permit.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if write.format != ManagedFormat::Iceberg
        || write.owner != permit.owner
        || write.principal != r.identity.subject.principal
        || write.fingerprint != permit.commit_fingerprint
        || write.query_admission_sha256 != admission.commitment().map_err(err)?
        || write.subject_attestation_sha256 != subject.commitment().map_err(err)?
        || admission.owner != r.identity.subject
        || subject.original_query_admission_sha256 != write.query_admission_sha256
        || subject.query_operation_id != permit.owner.execution_id.as_bytes()
        || subject.tenant != r.identity.subject.tenant
        || subject.principal != r.identity.subject.principal
        || write.identity.storage_namespace_sha256 != refresh.metadata.scope_sha256
        || subject.statement_sha256 != refresh.seed().subject_statement_sha256().map_err(err)?
        || write.identity.table != base.table_identity()
        || write.identity.deployment_incarnation != base.catalog_incarnation
        || write.identity.deployment_revision != base.catalog_revision
        || write.identity.table_uuid != base.table_uuid
        || write.identity.table_root != base.location
        || preparation.commitment(write).map_err(err)? != expected
    {
        return Ok(None);
    }
    let NativePreparedCandidate::Iceberg {
        base: native_base,
        next,
        accepted,
    } = &preparation.candidate
    else {
        return Ok(None);
    };
    if native_base != &refresh.metadata
        || accepted.fingerprint != permit.commit_fingerprint
        || accepted.parent_fingerprint.is_some()
        || accepted.sequence_number != 1
        || write
            .identity
            .object_uri(native_base, MAX_NATIVE_METADATA_BYTES)
            .ok()
            .as_deref()
            != Some(base.metadata_location.as_str())
        || write
            .identity
            .object_uri(next, MAX_NATIVE_METADATA_BYTES)
            .ok()
            .as_deref()
            != Some(next_location)
    {
        return Ok(None);
    }
    let native_key = source_head_identity_key(g, &base.table_identity(), &base.catalog_incarnation)
        .map_err(err)?;
    // This is the actual immutable empty private seed verified before
    // refresh freeze, not an inferred latest snapshot. Like ordinary first
    // APPEND, no native positive head/index may predate its first publication.
    if selected.source(native_key)?.is_some() {
        return Ok(None);
    }
    for index in NativeNameIndex::for_head(&write.identity, ManagedFormat::Iceberg).map_err(err)? {
        let cell = SourceCell::NativeNameIndex(index);
        if selected.source(cell.key(g).map_err(err)?)?.is_some() {
            return Ok(None);
        }
    }
    let head = ManagedFormatHead::Iceberg(IcebergHead {
        identity: write.identity.clone(),
        head_revision: 1,
        metadata: refresh.metadata.clone(),
        previous_metadata: None,
        declaration_sha256: write.declaration_sha256,
        accepted: None,
    });
    // The existing format primitive validates the SDK preparation, original
    // independently verified slot checkpoint, complete membership root and
    // exact base and next immutable object revisions.
    let Ok(next) = preparation.publish(write, &head, None) else {
        return Ok(None);
    };
    preparation
        .require_published_head(write, &next, None)
        .map_err(err)?;
    Ok((!selected.exhausted).then_some(Prepared { journal, next }))
}

/// This is a narrow pointer-plan precheck, never a second publication writer.
/// The enclosing original SQL commit must invoke plan_publication below.
pub(in crate::source) fn validate_private_commit(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    base: &ManagedIcebergTable,
    permit: &IcebergWritePermit,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    if !reserved(&base.namespace, &base.table) {
        return Ok(false);
    }
    let ManagedIcebergCatalogAction::CommitTable {
        next_metadata_location,
        ..
    } = &intent.action
    else {
        return Ok(false);
    };
    let key = refresh_key(selected.generation, &permit.owner.execution_id).map_err(err)?;
    let Some((
        _,
        Cell::Refresh {
            original: refresh, ..
        },
    )) = selected.table_cell(key)?
    else {
        return Ok(false);
    };
    Ok(select(
        selected,
        &refresh,
        permit,
        base,
        next_metadata_location,
        route,
        now,
        provider,
    )?
    .is_some())
}

pub(super) fn plan_publication(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    permit: &IcebergWritePermit,
    cmd: &SourceAuthorityCommand,
    output: &meta_protocol::managed::iceberg::ManagedIcebergCatalogOutcome,
    applied: PersistedLogId,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<Vec<Change>, PlanError> {
    let Some(Prepared { mut journal, next }) = select(
        selected,
        refresh,
        permit,
        &refresh.prepared,
        &output.metadata_location,
        &cmd.route,
        cmd.observed_at,
        provider,
    )?
    else {
        return Err(conflict());
    };
    if next.revision() != output.head_revision
        || next.identity().table_uuid != output.table_uuid
        || journal.created.index >= applied.index
    {
        return Err(conflict());
    }
    let ManagedFormatJournalPhase::Prepared(preparation) = journal.phase else {
        return Err(PlanError::Denied);
    };
    if preparation.prepared_at.index >= applied.index {
        return Err(conflict());
    }
    let head_sha256 = next.commitment().map_err(err)?;
    journal.phase = ManagedFormatJournalPhase::Accepted {
        preparation,
        head_sha256,
        published_reference: None,
        accepted_at: applied,
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
    };
    let ManagedFormatHead::Iceberg(head) = next else {
        return Err(PlanError::Denied);
    };
    let accepted = head.accepted.as_ref().ok_or_else(conflict)?;
    let destination = ManagedIcebergTable {
        head_revision: output.head_revision,
        metadata_location: output.metadata_location.clone(),
        previous_metadata_location: Some(refresh.prepared.metadata_location.clone()),
        ..refresh.prepared.as_ref().clone()
    };
    meta_protocol::managed::iceberg::IcebergSnapshot {
        head_revision: head.head_revision,
        snapshot_id: accepted.snapshot_id,
        head_sha256,
    }
    .require_head(&destination, &head)
    .map_err(err)?;
    let mut cells = NativeNameIndex::for_head(&head.identity, ManagedFormat::Iceberg)
        .map_err(err)?
        .into_iter()
        .map(SourceCell::NativeNameIndex)
        .collect::<Vec<_>>();
    cells.extend([
        SourceCell::IcebergHead(Box::new(head)),
        SourceCell::ManagedFormatJournal(Box::new(journal)),
    ]);
    let changes = cells
        .into_iter()
        .map(|cell| {
            Ok(Change::Put(
                cell.key(selected.generation).map_err(err)?,
                cell.encode(applied.index).map_err(err)?,
            ))
        })
        .collect::<Result<Vec<Change>, PlanError>>()?;
    if selected.exhausted {
        return Err(conflict());
    }
    Ok(changes)
}
