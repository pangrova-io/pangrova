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

/// Private PIM1 custody must be selected at the same application cut as the native journal.
/// Neither a content digest nor an independently supplied immutable URI proves that upload happened.
pub(in crate::source) fn verified_archive(
    selected: &mut Selected<'_, '_>,
    journal: &meta_protocol::managed::format::ManagedFormatJournal,
    policy: &meta_protocol::managed::policy::SignedNativeProofPolicy,
) -> io::Result<bool> {
    use meta_protocol::managed::format::ManagedFormatJournalPhase;
    let ManagedFormatJournalPhase::Prepared(preparation) = &journal.phase else { return Ok(false); };
    let key = meta_protocol::source::publication::iceberg_membership_archive_key(
        selected.generation, &journal.write).map_err(err)?;
    let Some((revision, SourceCell::IcebergMembershipArchive(custody))) =
        selected.table_cell::<SourceCell>(key)? else { return Ok(false); };
    let Ok(verified) = custody.slot.require_verified(&journal.write) else { return Ok(false); };
    Ok(custody.current_applied().index == revision && custody.current_applied().at_or_before(selected.applied)
        && custody.require_journal(journal).is_ok()
        && journal.write.proof_namespace == policy.body.namespace(policy.original.clone()).map_err(err)?
        && verified.ack.admission.start.actor == policy.body.writer && verified.observer == policy.body.observer
        && preparation.producer == policy.body.writer && preparation.observer == policy.body.observer
        && !selected.exhausted)
}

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
        snapshot:(q.expected_head_revision==1).then_some(IcebergSnapshot{head_revision:1,snapshot_id:0,head_sha256:owner.parent}),
        purpose: IcebergReadPurpose::Write,
    };
    let Some(input) =
        crate::source::read::select_iceberg_input(selected, &request, now, lease, true)?
    else {
        return Ok(None);
    };
    // SDK originals are durable effects: do not start a slot when this node is not
    // the producer of an actually installed and currently admitted independent proof namespace.
    let Some(native) = super::native_origin::current_for_table(selected, target, now, provider,&input.table)?
    else {
        return Ok(None);
    };
    if native.body.writer.certificate_sha256 != owner.write.owner.coordinator_certificate_sha256
        || native.body.writer.enrollment_revision
            != owner.write.owner.coordinator_enrollment_revision
    {
        return Ok(None);
    }
    let valid=match input.provenance {
        IcebergInputProvenance::OrdinaryFirstWrite(policy)=>policy==owner.policy && owner.matches(&input.table,policy),
        IcebergInputProvenance::OrdinaryPositiveWrite{policy,..} if policy==owner.policy =>{
            let key=meta_protocol::source::publication::source_head_identity_key(selected.generation,&input.table.table_identity(),&input.table.catalog_incarnation).map_err(err)?;
            matches!(selected.source(key)?,Some(SourceCell::IcebergHead(head)) if
                meta_protocol::managed::iceberg::require_positive_owner(&input.table,&head,owner,policy).is_ok())
        }
        _=>false,
    };
    if !valid || selected.exhausted{return Ok(None);}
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
        let auth=authorize(selected, &i.slot.owner, route, now, provider)?;
        if auth.is_none(){return Ok(None);}
        let owner=&i.slot.owner.write.owner; let g=selected.generation;
        let Some((rev,SourceCell::ManagedFormatJournal(j)))=selected.table_cell::<SourceCell>(published::original_journal_key(g,&owner.execution_id).map_err(err)?)? else{return Ok(None);};
        let Some((original,SourceCell::OrdinaryNativeAdmission(a)))=selected.table_cell::<SourceCell>(published::ordinary_native_admission_key(g,&owner.execution_id).map_err(err)?)? else{return Ok(None);};
        if rev!=j.current_applied().index || original!=j.created.index || a.request.owner!=i.slot.owner || a.require_journal(&j).is_err() || selected.exhausted{return Ok(None);}
        use meta_protocol::managed::{format::ManagedFormatJournalPhase,slots::{NativeSlotKind,NativeSlotPhase}};
        let ok=match (&j.phase,&i.action){
            (ManagedFormatJournalPhase::PendingNeverDispatched,OriginalAction::Reserve)=>true,
            (ManagedFormatJournalPhase::Staging{window,..},action)=>{
                let Some(original)=window.active.iter().find(|n|n.plan.kind==NativeSlotKind::IcebergOriginal&&n.plan.target==i.slot.target) else{return Ok(None);};
                // A real provider admission or independent verification is mandatory; a name
                // reservation, original account inspection or caller assertion alone cannot PUT.
                match (action,&original.phase){
                    (OriginalAction::Reserve,_)=>true,
                    (OriginalAction::Start,NativeSlotPhase::Admitted(_))=>true,
                    (OriginalAction::Verify(proof), NativeSlotPhase::Verified(v))=>v.ack.original==proof.revision,
                    _=>false,
                }
            }
            _=>false,
        };
        if !ok{return Ok(None);}
        return Ok(auth);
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
                // Claim existing ordinary sidecar and actual native window/name in ONE selected CAS.
                // No grant to start I/O follows until the independent provider has admitted this slot.
                let journal_key=published::original_journal_key(g,&slot.owner.write.owner.execution_id).map_err(err)?;
                let custody_key=published::native_global_name_custody_key(g).map_err(err)?;
                let Some((jr,SourceCell::ManagedFormatJournal(j)))=selected.table_cell::<SourceCell>(journal_key.clone())? else{return Err(conflict());};
                let Some((cr,SourceCell::NativeNameCustody(names)))=selected.table_cell::<SourceCell>(custody_key.clone())? else{return Err(conflict());};
                if jr!=j.current_applied().index ||cr!=names.changed_at.index{return Err(conflict());}
                let (domain,id)=self.format_domain.issue_native_slot().map_err(|_|conflict())?;
                let (after,permanent)=meta_protocol::managed::format::reserve_first_original(&j,&names,slot,id,cut).map_err(|_|conflict())?;
                let old=j.future_domain_reserve().map_err(err)?.checked_add(names.future_domain_reserve().map_err(err)?).ok_or_else(conflict)?;
                let new=after.future_domain_reserve().map_err(err)?.checked_add(permanent.future_domain_reserve().map_err(err)?).ok_or_else(conflict)?;
                self.format_domain=domain;self.native_reserve=Some((old,new));
                changes.push(Change::Put(journal_key,SourceCell::ManagedFormatJournal(Box::new(after)).encode(cut.index).map_err(err)?));
                changes.push(Change::Put(custody_key,SourceCell::NativeNameCustody(Box::new(permanent)).encode(cut.index).map_err(err)?));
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

pub fn read_ordinary_iceberg_preparation(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    page: &meta_protocol::managed::iceberg::OrdinaryAppendPreparation,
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
    use meta_protocol::managed::format::{
        ManagedFormat, ManagedFormatJournalPhase, NativePreparedCandidate,
    };
    use meta_protocol::source::publication as published;
    use sha2::{Digest, Sha256};
    let key = published::original_journal_key(g, &q.execution_id).map_err(err)?;
    let Some((rev, SourceCell::ManagedFormatJournal(journal))) =
        selected.table_cell::<SourceCell>(key)?
    else {
        return Ok(None);
    };
    let w = &journal.write;
    let Some(policy) =
        super::native_origin::current_for_identity(&mut selected, target, now, provider,&w.identity)?
    else {
        return Ok(None);
    };
    let Some(admission) = selected.admission(q.execution_id.as_bytes())? else {
        return Ok(None);
    };
    let Some(subject) = selected.subject(q.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if admission.commitment().map_err(err)? != w.query_admission_sha256
        || subject.commitment().map_err(err)? != w.subject_attestation_sha256
        || subject.original_query_admission_sha256 != w.query_admission_sha256
        || !matches!(admission.origin,meta_protocol::source::query::QueryOrigin::Session{id,revision} if id==subject.session_id && revision==subject.session_revision)
        || admission.query_operation_id != subject.query_operation_id
        || admission.query_operation_id != q.execution_id.as_bytes()
        || subject.principal != w.principal
        || subject.tenant != w.identity.table.tenant
    {
        return Ok(None);
    }
    let ManagedFormatJournalPhase::Prepared(prep) = &journal.phase else {
        return Ok(None);
    };
    let NativePreparedCandidate::Iceberg {
        base,
        next,
        accepted,
    } = &prep.candidate
    else {
        return Ok(None);
    };
    let write = &page.owner.write;
    // A positive request is tied to the exact already accepted parent, not merely
    // to the existence of some predecessor in the producer's new preparation.
    let parent_fingerprint = if write.expected_head_revision == 1 {
        None
    } else {
        let parent_key = published::source_head_identity_key(
            g, &w.identity.table, &w.identity.deployment_incarnation).map_err(err)?;
        let Some(SourceCell::IcebergHead(head)) = selected.source(parent_key)? else { return Ok(None); };
        if head.identity != w.identity || head.head_revision != write.expected_head_revision
            || head.metadata != page.owner.base || head.commitment().map_err(err)? != page.owner.parent {
            return Ok(None);
        }
        let Some(prior) = &head.accepted else { return Ok(None); };
        if prior.snapshot_id == accepted.snapshot_id || prior.sequence_number.checked_add(1) != Some(accepted.sequence_number) {
            return Ok(None);
        }
        Some(prior.fingerprint)
    };
    if !verified_archive(&mut selected, &journal, &policy)?
        || prep.prepared_at.index != rev
        || !prep.prepared_at.at_or_before(applied)
        || w.format != ManagedFormat::Iceberg
        || w.owner != *q
        || w.principal != write.scope.principal
        || w.identity.table.tenant != write.scope.target.tenant
        || w.identity.table.catalog != write.scope.target.catalog
        || w.identity.table.schema != write.scope.target.schema
        || w.identity.table.table != write.scope.target.table
        || w.identity.table_uuid != write.scope.target.table_uuid
        || w.identity.deployment_incarnation != write.scope.target.catalog_incarnation
        || w.identity.storage_namespace_sha256 != page.owner.base.scope_sha256
        || w.identity.table_root != page.owner.table_root
        || w.identity.deployment_revision != write.scope.catalog_revision
        || w.proof_namespace
            != policy
                .body
                .namespace(policy.original.clone())
                .map_err(err)?
        || prep.producer != policy.body.writer
        || prep.observer != policy.body.observer
        || w.fingerprint != write.commit_fingerprint
        || accepted.fingerprint != w.fingerprint
        || accepted.snapshot_id != page.snapshot
        || accepted.sequence_number != page.sequence
        || accepted.parent_fingerprint != parent_fingerprint
        || accepted.membership.root.semantic_root_sha256 != page.membership
        || base != &page.owner.base
        || next != &page.metadata
        || w.base_head_revision != write.expected_head_revision
    {
        return Ok(None);
    }
    let mut key = page.owner.slot_prefix(g).map_err(err)?;
    key.extend(&Sha256::digest(page.next_uri.as_bytes())[..16]);
    let Some((sr, SourceCell::OrdinaryIcebergAppendSlot(slot))) =
        selected.table_cell::<SourceCell>(key)?
    else {
        return Ok(None);
    };
    if sr != slot.last().index
        || sr >= rev
        || slot.slot.owner != page.owner
        || slot.slot.uri != page.next_uri
        || !matches!(&slot.phase,FrameTransferPhase::Verified{revision,..} if revision==next)
        || selected.table_cell::<SourceCell>(slot.slot.claim_key(g).map_err(err)?)?
            != Some((
                slot.reserved.index,
                SourceCell::OrdinaryIcebergAppendClaim(Box::new(slot.slot.clone())),
            ))
        || selected.exhausted
    {
        return Ok(None);
    }
    let mut exact = Sha256::digest(page.encode().map_err(err)?).to_vec();
    exact.extend(prep.commitment(w).map_err(err)?);
    Ok(Some(
        meta_protocol::managed::iceberg::OrdinaryAppendObservation {
            exact,
            valid_through: ready.min(until),
        },
    ))
}
