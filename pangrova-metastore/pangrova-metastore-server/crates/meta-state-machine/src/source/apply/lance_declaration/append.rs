//! Only the original SQL APPEND may reopen its parent lineage and authentic observer frame.
//! The Coordinator verifies the exact receipt's sparse membership before it serves one member.
use super::*;
use meta_protocol::source::lance::{AppendExact, AppendOriginal};
#[allow(clippy::too_many_arguments)]
pub(super) fn read(
    s: &mut Selected<'_, '_>,
    q: &Query,
    request: &AppendOriginal,
    head: published::SourceHead,
    declaration: Declaration,
    cap: InstantValue,
    now: InstantValue,
    actor: &meta_protocol::source::transport::SourceTransportActor,
    route: &MetaScopeRoute,
) -> io::Result<Option<Observation>> {
    let g = s.generation;
    let target_version = request.version;
    let Some(base) = head.accepted.as_ref() else {
        return Ok(None);
    };
    if request.parent != base.membership_id
        || target_version == 0
        || target_version > head.version
        || head.version - target_version > 128
    {
        return Ok(None);
    }
    let Some(SourceCell::Allocated(a)) =
        s.source(published::original_reservation_key(g, &request.fingerprint).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Journal(j)) =
        s.source(published::original_journal_key(g, &request.execution).map_err(err)?)?
    else {
        return Ok(None);
    };
    if a.source != head.source
        || a.execution_id != request.execution
        || a.fingerprint != request.fingerprint
        || a.commitment().map_err(err)? != request.allocation
        || a.base_version != head.version
        || a.base_head_revision != head.head_revision
        || a.base_root_sha256 != base.commitment(&head.source).map_err(err)?
        || j.commitment().map_err(err)? != a.exact_elected_journal_sha256
        || j.principal != q.principal
        || j.owner_id != q.coordinator
        || j.owner_incarnation != q.incarnation
        || !s.has_sql_blob_election(&head, &j,now)?
    {
        return Ok(None);
    }
    let Some(SourceCell::TaskPlan(plan)) =
        s.source(published::original_task_plan_key(g, &request.execution).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(anchor) = s.original_execution_anchor(
        &request.execution,
        &j.owner_id,
        &j.owner_incarnation,
        j.fence,
    )?
    else {
        return Ok(None);
    };
    let Some(admission) = s.admission(request.execution.as_bytes())? else {
        return Ok(None);
    };
    if plan.coordinator_certificate_sha256 != actor.certificate_sha256
        || plan.coordinator_enrollment_revision != actor.enrollment_revision
        || admission.owner.tenant != q.table.tenant
        || admission.owner.principal != q.principal
        || admission.expires_at <= now
        || anchor.anchor.expires_at <= now
        || anchor.anchor.acquired_at > now
        || anchor.query_tenant.as_deref() != Some(&q.table.tenant)
        // Opening the accepted parent for native finalization follows the
        // quality gate's work reservation. Only that exact live grant may read.
        || anchor.coordinator_work.as_ref().is_none_or(|work|
            work.exited || work.token != plan.fence || work.incarnation_id != plan.owner_incarnation)
        || admission.origin.maintenance_term().is_some()
    {
        return Ok(None);
    }
    // Registration required the one original issuer. Rejecting that same subject here used to make
    // the real post-election parent lookup impossible. Neither another statement nor a role suffices.
    let Some(signed)=load_task_subject(s,&plan.authority)? else{return Ok(None)};
    let issuer=signed.current(route,now)?;
    if issuer.require(route,&signed.subject).is_err() || signed.admission!=admission || signed.subject.statement_sha256!=plan.commitment().map_err(err)?
        || signed.subject.original_query_admission_sha256!=plan.query_admission_sha256
        || signed.subject.principal!=plan.principal || signed.subject.tenant!=q.table.tenant {return Ok(None);}
    let expires = cap.min(anchor.anchor.expires_at).min(admission.expires_at).min(signed.subject.expires_at);
    exact(
        s,
        head,
        declaration,
        target_version,
        &request.exact,
        expires,
        now,
    )
}

/// Both original SQL reader pins and original APPEND allocations authenticate independently before entering
/// this one exact lineage walk; never seek an unrelated creator by provider filename.
pub(in crate::source) fn exact(
    s: &mut Selected<'_, '_>,
    mut current: published::SourceHead,
    declaration: Declaration,
    target_version: u64,
    exact: &AppendExact,
    expires: InstantValue,
    now: InstantValue,
) -> io::Result<Option<Observation>> {
    let g = s.generation;
    let base_version = current.version;
    if target_version == 0 || target_version > base_version || base_version - target_version > 128 {
        return Ok(None);
    }
    loop {
        let Some(mut owner) = positive_blob::select(s, &current, now)? else {
            return Ok(None);
        };
        let root = current
            .accepted
            .as_ref()
            .ok_or_else(|| err("missing selected native root"))?;
        if current.version == target_version {
            match exact {
                AppendExact::Ancestor(hash) => {
                    if target_version >= base_version
                        || meta_protocol::source::stage::inventory::pack_receipt_sha256(
                            &current.source,
                            root,
                        )
                        .map_err(err)?
                            != *hash
                    {
                        return Ok(None);
                    }
                }
                AppendExact::Member {
                    creator, version, ..
                } => {
                    if *creator != root.membership_id || *version != current.version {
                        return Ok(None);
                    }
                    let Some(SourceCell::Stage(st)) =
                        s.source(published::original_stage_key(g, creator).map_err(err)?)?
                    else {
                        return Ok(None);
                    };
                    let Some(SourceCell::ObservedStage(seal)) =
                        s.source(published::original_stage_seal_key(g, creator).map_err(err)?)?
                    else {
                        return Ok(None);
                    };
                    let Some(obs) = st.observer.as_ref() else {
                        return Ok(None);
                    };
                    let Some(frame) = obs.selection_frame.as_deref() else {
                        return Ok(None);
                    };
                    if st.phase() != 6
                        || st.fingerprint != *creator
                        || seal.candidate != *root
                        || seal.source != current.source
                        || seal.execution_id != owner.execution
                        || st.observed_seal_sha256 != Some(seal.commitment().map_err(err)?)
                        || frame.content_sha256 != obs.selection_sha256
                        || frame.validate(400 * 1024).is_err()
                    {
                        return Ok(None);
                    }
                    owner.selected_frame = Some(Box::new(frame.clone()));
                }
            }
            if s.exhausted {
                return Ok(None);
            }
            return Ok(Some(Observation {
                name_revision: None, sql_release:None, blob_audit:None, custody_counts: None, scalar:None,quality:None, protected_policy: None,
                positive_blob: Some(owner),
                data: Vec::new(),
                valid_through: expires,
                declaration,
                head: current,
            }));
        }
        let Some(parent) = owner.origin.parent_fingerprint else {
            return Ok(None);
        };
        let Some(SourceCell::Reservation(r)) =
            s.source(published::original_reservation_key(g, &parent).map_err(err)?)?
        else {
            return Ok(None);
        };
        if r.source != current.source
            || r.candidate.membership_id != parent
            || r.fingerprint != parent
            || r.candidate.version.checked_add(1) != Some(current.version)
            || Some(r.candidate.extent_pack.content_sha256) != root.parent_pack_sha256
        {
            return Ok(None);
        }
        current = published::SourceHead {
            source: current.source,
            head_revision: r
                .base_head_revision
                .checked_add(1)
                .ok_or_else(|| err("head overflow"))?,
            version: r.candidate.version,
            rows: r.candidate.rows,
            schema_sha256: r.candidate.schema_sha256,
            ordinary: None,
            accepted: Some(r.candidate),
        };
    }
}
