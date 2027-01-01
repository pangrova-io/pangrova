use super::*;

/// Nonblocking rules may explicitly report the committed snapshot alone.
/// An ERROR pass must account for every row elected for this append.
fn measured_extent(base: u64, elected: u64, measured: u64, blocking: bool) -> bool {
    elected > 0 && base.checked_add(elected).is_some_and(|total| {
        measured == total || (!blocking && measured == base)
    })
}

impl Selected<'_, '_> {
    fn blob_counts_match(
        &mut self,
        event: &meta_protocol::source::quality::QualityEvent,
        base: u64,
        elected: u64,
    ) -> io::Result<bool> {
        use meta_protocol::source::quality::QualitySeverity;
        let request = &event.request;
        let Some(gate) = &request.write_gate else { return Ok(false) };
        if gate.measurements.len() != request.rule_ids.len() { return Ok(false) }
        for (id, row) in request.rule_ids.iter().zip(&gate.measurements) {
            let Some(rule) = self.quality_rule(*id)? else { return Ok(false) };
            if !measured_extent(base, elected, row.total_rows, rule.definition.severity == QualitySeverity::Error) {
                return Ok(false);
            }
        }
        Ok(!self.exhausted)
    }

    /// ALLOCATE, the exact parent read and SEAL precede the final SQL CAS. They
    /// carry the elected journal identity, never a caller-supplied gate result.
    /// Resolve its committed measurement in the same view. ACCEPT independently
    /// compares the submitted proof and the live roster before publishing.
    pub(super) fn permits_blob_preparation(
        &mut self,
        head: &published::SourceHead,
        execution: &str,
        fingerprint: [u8; 32],
        route: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<bool> {
        use meta_protocol::source::quality::{quality_execution_key, QualityCell, WriteQualityProof};
        let key = quality_execution_key(self.generation, execution).map_err(err)?;
        let Some((revision, cell)) = self.table_cell::<QualityCell>(key)? else {
            return self.lance_rules_absent(&head.source);
        };
        let QualityCell::Execution { execution_id, event_sha256 } = cell else {
            return Err(err("unexpected Blob quality execution index"));
        };
        let Some(event) = self.quality_event_at(&event_sha256)? else { return Ok(false) };
        let request = &event.request;
        let (Some(gate), Some((cut, _))) = (&request.write_gate, event.committed) else {
            return Ok(false);
        };
        let query = gate.selection(request);
        let source = &head.source;
        let table = &source.table;
        let target = &query.scope.target;
        if execution_id != execution || query.owner.execution_id != execution
            || query.commit_fingerprint != fingerprint || query.expected_head_revision != head.head_revision
            || target.tenant != table.tenant || target.catalog != table.catalog
            || target.schema != table.schema || target.table != table.table
            || target.catalog_incarnation != source.deployment_incarnation
            || target.table_uuid != source.table_uuid().map_err(err)?
            || query.scope.catalog_revision != source.deployment_revision
            || cut.index != revision || !cut.at_or_before(self.applied) || self.exhausted
        {
            return Ok(false);
        }
        let Some(subject) = self.subject(execution.as_bytes())? else { return Ok(false) };
        if !self.blob_plan_quality(&query, &subject, now)? {
            return Ok(false);
        }
        let key = published::original_journal_key(self.generation, execution).map_err(err)?;
        let Some(SourceCell::Journal(journal)) = self.source(key)? else { return Ok(false) };
        if !self.blob_counts_match(&event, head.rows, journal.elected_rows)? {
            return Ok(false);
        }
        let proof = WriteQualityProof {
            event_sha256,
            applied_revision: revision,
            content_sha256: event.draft.target.content_sha256,
            source_sha256: event.draft.source_sha256,
        };
        self.permits_quality_commit(route, &query, request.rule_revision, Some(&proof), now, provider)
    }
}

impl Transition<'_> {
    pub(super) fn accept(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &published::SourceAcceptIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        Ok({
            stage_import::require_parent(
                selected, route, clock, &i.execution_id, &i.source, &i.principal, i.expected_base_version,
            )?;
            let Some(acl) = load_acl(selected, &i.source.table.tenant, &i.principal)? else {
                return Err(PlanError::Denied);
            };
            let refs = acl.refs();
            let current_acl = acl.view(&refs);
            if current_acl
                .require_insert(&i.principal, &i.source.table)
                .is_err()
                || !selected.lance_scope(&current_acl, &i.source.table, &i.principal, &["INSERT"])?
            {
                return Err(PlanError::Denied);
            }
            if !selected.coordinator_owner(
                i.coordinator_certificate_sha256,
                i.coordinator_enrollment_revision,
                &i.owner_id,
                &i.owner_incarnation,
                route,
                clock,
            )? {
                return Err(PlanError::Denied);
            }
            let Some((execution_route, _)) = selected.active_route(&i.execution_scope_id)? else {
                return Err(PlanError::Denied);
            };
            if execution_route.cluster_incarnation != route.cluster_incarnation
                || execution_route.group_id != route.group_id
            {
                return Err(PlanError::Denied);
            }
            let Some(anchor) = selected.original_execution_anchor(
                &i.execution_id,
                &i.owner_id,
                &i.owner_incarnation,
                i.fence,
            )?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Head(head)) =
                selected.source(published::source_head_key(g, &i.source).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Reservation(reservation)) = selected
                .source(published::original_reservation_key(g, &i.fingerprint).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Journal(journal)) = selected
                .source(published::original_journal_key(g, &i.execution_id).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::ObservedStage(stage)) = selected
                .source(published::original_stage_seal_key(g, &i.fingerprint).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            if stage.commitment().map_err(err)? != reservation.seal_receipt_sha256
                || stage.allocation_sha256 != reservation.original_allocation_sha256
                || stage.candidate != reservation.candidate
                || stage.execution_id != reservation.execution_id
                || stage.source != reservation.source
                || stage.elected_objects_sha256 != reservation.elected_objects_sha256
                || stage.original_preparation_sha256 != reservation.original_preparation_sha256
            {
                return Err(PlanError::Denied);
            }

            let Some(CatalogCell::Current(catalog)) = selected
                .catalog(catalog::catalog_current_key(g, &i.source.table.catalog).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let current = CurrentSourceAccept {
                route: route,
                effective_at: clock,
                activation_version: activation,
                acl: current_acl,
                anchor: &anchor,
                execution_route: &execution_route,
                catalog: &catalog,
                head: &head,
                reservation: &reservation,
                journal: &journal,
                exact_eager_insert_authorization_sha256: journal.authorization_receipt_sha256,
                current_coordinator_certificate_sha256: i.coordinator_certificate_sha256,
                current_coordinator_enrollment_revision: i.coordinator_enrollment_revision,
            };
            // The selected journal is the sole exact eager INSERT profile, written
            // only by the original qualified input/seal admission. No request can
            // fabricate its typed state. Missing producer/cell leaves this denied.
            if publication::require_accept(cmd, &current).is_err() {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            if replay.is_none() {
                if let Some(sql) = &i.genesis_sql {
                    let q=i.genesis_query().map_err(err)?;
                    if let Some(proof) = &sql.quality {
                        let Some(event) = selected.quality_event_at(&proof.event_sha256)? else {
                            return Err(PlanError::Denied);
                        };
                        if !selected.blob_counts_match(&event, head.rows, journal.elected_rows)? {
                            return Err(PlanError::Denied);
                        }
                    }
                    if !selected.permits_quality_commit(route,&q,sql.rule_revision,sql.quality.as_ref(),clock,self.provider)?
                        || !(if head.version==0 {selected.elected_lance_genesis(&head,&journal,clock)?.is_some()}
                        else {selected.positive_sql_blob(&head,clock)? && selected.has_sql_blob_election(&head,&journal,clock)?}) {
                        return Err(PlanError::Denied);
                    }
                } else if i.expected_base_version == 0 || selected.positive_sql_blob(&head,clock)? || !selected.lance_rules_absent(&i.source)? {
                    // Never turn an unbound new version zero into an accepted foreground write.
                    return Err(PlanError::Denied);
                }
            }
            // Replaying an old commit cannot create a missing index or refresh its acceptance time.
            let version_key = meta_protocol::source::lance::retention::Origin::key_for(
                g, i.source.table_uuid().map_err(err)?, reservation.candidate.version,
            ).map_err(err)?;
            let index = selected.table_cell::<SourceCell>(version_key)?;
            let life=selected.table_cell::<SourceCell>(meta_protocol::source::lance::retention::Live::key_for(
                g,i.source.table_uuid().map_err(err)?,reservation.candidate.version).map_err(err)?)?;
            if life.is_some() && replay.is_none() {return Err(PlanError::Denied);}
            // An older accepted reservation never acquires new LIVE evidence on a replay.
            if let Some((at,cell))=&life {
                let Some((revision,SourceCell::BlobRetentionOrigin(origin)))=&index else{return Err(PlanError::Denied);};
                if !matches!(cell,SourceCell::BlobRetentionLive(l) if l.matches(origin,&reservation).map_err(err)?)
                    || revision!=at || replay.as_ref().is_none_or(|r|r.applied_revision!=*at){return Err(PlanError::Denied);}
            }
            if replay.is_none() && index.is_some() || replay.is_some() && index.as_ref().is_some_and(|(row_revision, stored)|
                !matches!(stored, SourceCell::BlobRetentionOrigin(v) if v.matches(&reservation).is_ok_and(|same| same)
                    && v.accepted_revision == *row_revision && replay.as_ref().is_some_and(|r| r.applied_revision == *row_revision))) {
                return Err(PlanError::Denied);
            }
            let old = replay.as_ref();
            let Ok(mut plan) = publication::plan_accept(cmd, &current, old, revision) else {
                return Err(PlanError::Denied);
            };
            if old.is_none() {
                track_blob_candidate(selected, &head, true, &mut plan.source_changes)?;
                if i.genesis_sql.is_some() {
                    self.write_commit=Some(journal::write::plan_commit(selected,&i.execution_id,cmd,&plan.receipt,self.applied)?
                        .ok_or(PlanError::Denied)?);
                }
            }
            Mutation {
                changes: source_rows(g, revision, plan.source_changes)?,
                receipt: plan.receipt,
                entered_now: false,
            }
        })
    }
    pub(super) fn prepare(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::source::prepare::SourcePrepareIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        Ok({
            stage_import::require_parent(
                selected, route, clock, &i.execution_id, &i.source, &i.principal, i.expected_base_version,
            )?;
            let Some(acl) = load_acl(selected, &i.source.table.tenant, &i.principal)? else {
                return Err(PlanError::Denied);
            };
            let refs = acl.refs();
            let current_acl = acl.view(&refs);
            if current_acl
                .require_insert(&i.principal, &i.source.table)
                .is_err()
                || !selected.lance_scope(&current_acl, &i.source.table, &i.principal, &["INSERT"])?
            {
                return Err(PlanError::Denied);
            }
            if !selected.coordinator_owner(
                i.coordinator_certificate_sha256,
                i.coordinator_enrollment_revision,
                &i.owner_id,
                &i.owner_incarnation,
                route,
                clock,
            )? {
                return Err(PlanError::Denied);
            }
            let Some((execution_route, _)) = selected.active_route(&i.execution_scope_id)? else {
                return Err(PlanError::Denied);
            };
            let Some(anchor) = selected.original_execution_anchor(
                &i.execution_id,
                &i.owner_id,
                &i.owner_incarnation,
                i.fence,
            )?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Head(head)) =
                selected.source(published::source_head_key(g, &i.source).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Journal(journal)) = selected
                .source(published::original_journal_key(g, &i.execution_id).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(CatalogCell::Current(catalog)) = selected
                .catalog(catalog::catalog_current_key(g, &i.source.table.catalog).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let stored = selected
                .source(published::original_reservation_key(g, &i.fingerprint).map_err(err)?)?;
            let (allocation, sealed) = match stored {
                None => (None, None),
                Some(SourceCell::Allocated(a)) => (Some(a), None),
                Some(SourceCell::Reservation(r)) => (None, Some(r)),
                _ => return Err(err("original reservation key changed kind").into()),
            };
            let observed = match selected
                .source(published::original_stage_seal_key(g, &i.fingerprint).map_err(err)?)?
            {
                None => None,
                Some(SourceCell::ObservedStage(s)) => Some(s),
                _ => return Err(err("original stage seal key changed kind").into()),
            };
            // Only the actual elected-input stage lifecycle can create ObservedStage.
            // SourcePrepare contains no provider or worker receipt body to manufacture it.
            let genesis_stage=if matches!(&i.action,meta_protocol::source::prepare::SourcePrepareAction::SealGenesisObservation{..}){
                if head.version>0 && !(selected.positive_sql_blob(&head,clock)? && selected.has_sql_blob_election(&head,&journal,clock)?) {
                    return Err(PlanError::Denied);
                }
                let Some(SourceCell::Stage(stage))=selected.source(published::original_stage_key(g,&i.fingerprint).map_err(err)?)? else{return Err(PlanError::Denied);};Some(stage)
            }else{None};
            let current = CurrentSourcePrepare {
                observed_genesis_stage: genesis_stage.as_ref(),
                empty_declaration: if head.version == 0 { selected.elected_lance_genesis(&head,&journal,clock)? } else { None },
                route: route,
                execution_route: &execution_route,
                effective_at: clock,
                acl: current_acl,
                anchor: &anchor,
                catalog: &catalog,
                head: &head,
                journal: &journal,
                allocation: allocation.as_ref(),
                sealed: sealed.as_ref(),
                selected_stage: observed.as_ref(),
                coordinator_certificate_sha256: i.coordinator_certificate_sha256,
                coordinator_enrollment_revision: i.coordinator_enrollment_revision,
            };
            if i.require(&current).is_err() {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            if replay.is_none() && !selected.permits_blob_preparation(
                &head, &i.execution_id, i.fingerprint, route, clock, self.provider,
            )? {
                return Err(PlanError::Denied);
            }
            let old = replay.as_ref();
            let Ok((mut changes, receipt)) =
                publication::plan_prepare(cmd, &current, old, revision, activation)
            else {
                return Err(PlanError::Denied);
            };
            if old.is_none() && changes.iter().any(|c| matches!(c, SourceCell::Allocated(_))) {
                track_blob_candidate(selected, &head, false, &mut changes)?;
            }
            Mutation {
                changes: source_rows(g, revision, changes)?,
                receipt,
                entered_now: false,
            }
        })
    }
    pub(super) fn stage(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::source::stage::state::SourceStageIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        let provider = self.provider;
        Ok({
            let w = &i.write;
            stage_import::require_parent(
                selected, route, clock, &w.execution_id, &w.source, &w.principal, w.expected_base_version,
            )?;
            let Some(acl) = load_acl(selected, &w.source.table.tenant, &w.principal)? else {
                return Err(PlanError::Denied);
            };
            let refs = acl.refs();
            let current_acl = acl.view(&refs);
            if current_acl
                .require_insert(&w.principal, &w.source.table)
                .is_err()
                || !selected.lance_scope(&current_acl, &w.source.table, &w.principal, &["INSERT"])?
            {
                return Err(PlanError::Denied);
            }
            if !selected.coordinator_owner(
                w.coordinator_certificate_sha256,
                w.coordinator_enrollment_revision,
                &w.owner_id,
                &w.owner_incarnation,
                route,
                clock,
            )? {
                return Err(PlanError::Denied);
            }
            let Some((execution_route, _)) = selected.active_route(&w.execution_scope_id)? else {
                return Err(PlanError::Denied);
            };
            let Some(anchor) = selected.original_execution_anchor(
                &w.execution_id,
                &w.owner_id,
                &w.owner_incarnation,
                w.fence,
            )?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Head(head)) =
                selected.source(published::source_head_key(g, &w.source).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Journal(journal)) = selected
                .source(published::original_journal_key(g, &w.execution_id).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(CatalogCell::Current(catalog)) = selected
                .catalog(catalog::catalog_current_key(g, &w.source.table.catalog).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Allocated(allocation)) = selected
                .source(published::original_reservation_key(g, &w.fingerprint).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let frame = match selected.source(
                published::original_stage_input_frame_key(g, &w.fingerprint).map_err(err)?,
            )? {
                None => None,
                Some(SourceCell::StageInputFrame(frame)) => Some(frame),
                _ => return Err(err("original frame state wrong kind").into()),
            };
            let transfer = match selected
                .source(published::original_frame_transfer_key(g, &w.fingerprint).map_err(err)?)?
            {
                None => None,
                Some(SourceCell::FrameTransfer(transfer)) => Some(transfer),
                _ => return Err(err("original frame transfer state wrong kind").into()),
            };
            let stage = match selected
                .source(published::original_stage_key(g, &w.fingerprint).map_err(err)?)?
            {
                None => None,
                Some(SourceCell::Stage(s)) => Some(s),
                _ => return Err(err("source stage state has wrong kind").into()),
            };
            let observed = match selected
                .source(published::original_stage_seal_key(g, &w.fingerprint).map_err(err)?)?
            {
                None => None,
                Some(SourceCell::ObservedStage(s)) => Some(s),
                _ => return Err(err("source stage observation key wrong kind").into()),
            };
            let nominated=selected.original_stage_verifier(&w.fingerprint,&i.action)?;
            let original_input = if head.version > 0 {
                match selected.source(published::original_task_plan_key(g,&w.execution_id).map_err(err)?)? {
                    Some(SourceCell::TaskPlan(p)) => Some(p.authority.source),
                    None => None,
                    _ => return Err(PlanError::Denied),
                }
            } else {None};
            let sql_extent_parent=head.version>0 && selected.positive_sql_blob(&head,clock)?;
            if sql_extent_parent && !selected.has_sql_blob_election(&head,&journal,clock)? {return Err(PlanError::Denied);}
            if matches!(&i.action,SourceStageAction::Start{..}|SourceStageAction::Verify{..})
                && nominated.is_some()!=(head.version==0 || sql_extent_parent) {return Err(PlanError::Denied);}
            let expected = match &i.action {
                SourceStageAction::Start{..}|SourceStageAction::Verify{..} if nominated.is_some()=>nominated.as_deref().ok_or(PlanError::Denied)?,
                SourceStageAction::Issue(issue) => &issue.producer,
                SourceStageAction::FrameReserve { stage_issue, .. } => &stage_issue.producer,
                SourceStageAction::FrameStart
                | SourceStageAction::FrameAck { .. }
                | SourceStageAction::FrameVerify { .. } => {
                    let Some(t) = &transfer else {
                        return Err(PlanError::Denied);
                    };
                    &t.stage_issue.producer
                }
                SourceStageAction::IssueObserver { observer, .. } => &observer.observer,
                SourceStageAction::ObserveCandidate { .. } => {
                    let Some(observer) = stage.as_ref().and_then(|s| s.observer.as_ref()) else {
                        return Err(PlanError::Denied);
                    };
                    &observer.observer
                }
                _ => {
                    let Some(stage) = stage.as_ref() else {
                        return Err(PlanError::Denied);
                    };
                    &stage.issue.producer
                }
            };
            let stable = allocation
                .source
                .stable_scope(&allocation.base_schema_sha256)
                .map_err(err)?;
            let Some(worker) = selected.stage_worker(expected, stable, route, clock, provider)?
            else {
                return Err(PlanError::Denied);
            };
            if matches!(&i.action,SourceStageAction::Start{verifier:Some(_),..}){
                let Some(st)=stage.as_ref() else{return Err(PlanError::Denied);};
                let Some(producer)=selected.stage_worker(&st.issue.producer,stable,route,clock,provider)? else{return Err(PlanError::Denied);};
                if producer.current(route,clock).require(&st.issue.producer,&allocation,true).is_err(){return Err(PlanError::Denied);}
            }
            let original = CurrentSourcePrepare {
                observed_genesis_stage:None,
                empty_declaration: if head.version == 0 { selected.elected_lance_genesis(&head,&journal,clock)? } else { None },
                route: route,
                execution_route: &execution_route,
                effective_at: clock,
                acl: current_acl,
                anchor: &anchor,
                catalog: &catalog,
                head: &head,
                journal: &journal,
                allocation: Some(&allocation),
                sealed: None,
                selected_stage: observed.as_ref(),
                coordinator_certificate_sha256: w.coordinator_certificate_sha256,
                coordinator_enrollment_revision: w.coordinator_enrollment_revision,
            };
            // Check current original source owner and both actual actor scopes before
            // the shared ledger. No raw Worker body or historic receipt grants IO.
            if i.action.is_frame() {
                let current = CurrentSourceFrame {
                    original: &original,
                    worker: worker.current(route, clock),
                    transfer: transfer.as_ref(),
                    frame: frame.as_ref(),
                };
                if i.require_frame_current(&current).is_err() {
                    return Err(PlanError::Denied);
                }
                let replay = self.admit(selected)?;
                let old = replay.as_ref();
                if old.is_none() && (stage.is_some() || observed.is_some()) {
                    return Err(PlanError::Denied);
                }
                let Ok((plan, receipt)) =
                    publication::plan_frame(cmd, &current, old, revision, activation)
                else {
                    return Err(PlanError::Denied);
                };
                let changes = source_rows(g, revision, plan.cells)?;
                Mutation {
                    changes,
                    receipt,
                    entered_now: plan.entered_now,
                }
            } else {
                let Some(frame) = frame.as_ref() else {
                    return Err(PlanError::Denied);
                };
                let Some(transfer) = transfer.as_ref() else {
                    return Err(PlanError::Denied);
                };
                if !matches!(&transfer.phase,meta_protocol::source::input::FrameTransferPhase::Verified{revision,..} if revision==&frame.exact_frame)
                {
                    return Err(PlanError::Denied);
                }
                let mut slots = Vec::new();
                let current = CurrentSourceStage {
                    nominated_verifier:nominated.as_deref(),
                    original_input: original_input.as_ref(),
                    original: &original,
                    current_worker: worker.current(route, clock),
                    stage: stage.as_ref(),
                    selected_input_frame: frame,
                    slots: &slots,
                    existing_observed: observed.as_ref(),
                };
                if i.require_current(&current).is_err() {
                    return Err(PlanError::Denied);
                }
                let replay = self.admit(selected)?;
                let old = replay.as_ref();
                if old.is_none() {
                    if let Some(ordinal) = i.action.ordinal() {
                        let Some(SourceCell::StageSlot(slot)) = selected.source(
                            published::original_stage_slot_key(g, &w.fingerprint, ordinal)
                                .map_err(err)?,
                        )?
                        else {
                            return Err(PlanError::Denied);
                        };
                        slots.push(slot);
                    } else if matches!(
                        i.action,
                        SourceStageAction::Finalize { .. }
                            | SourceStageAction::Retire { .. }
                            | SourceStageAction::IssueObserver { .. }
                            | SourceStageAction::ObserveCandidate { .. }
                    ) {
                        let Some(state) = &stage else {
                            return Err(PlanError::Denied);
                        };
                        let Some(initial) = &state.initial else {
                            return Err(PlanError::Denied);
                        };
                        let count = initial
                            .count
                            .checked_add(u16::from(state.terminal.is_some()))
                            .ok_or_else(|| err("source slot count overflow"))?;
                        for ordinal in 0..count {
                            let Some(SourceCell::StageSlot(slot)) = selected.source(
                                published::original_stage_slot_key(g, &w.fingerprint, ordinal)
                                    .map_err(err)?,
                            )?
                            else {
                                return Err(PlanError::Denied);
                            };
                            slots.push(slot);
                        }
                    }
                }
                let current = CurrentSourceStage {
                    nominated_verifier:nominated.as_deref(),
                    original_input: original_input.as_ref(),
                    original: &original,
                    current_worker: worker.current(route, clock),
                    stage: stage.as_ref(),
                    selected_input_frame: frame,
                    slots: &slots,
                    existing_observed: observed.as_ref(),
                };
                let Ok((plan, receipt)) =
                    publication::plan_stage(cmd, &current, old, revision, activation)
                else {
                    return Err(PlanError::Denied);
                };
                let mut changes = source_rows(g, revision, plan.cells)?;
                for ordinal in plan.delete_slots {
                    changes.push(Change::Delete(
                        published::original_stage_slot_key(g, &w.fingerprint, ordinal)
                            .map_err(err)?,
                    ));
                }
                for change in &changes {
                    if let Change::Put(key, _) = change {
                        if !selected.raw.contains_key(&(Family::State, key.clone()))
                            && selected.get(key.clone())?.is_some()
                        {
                            return Err(PlanError::Denied);
                        }
                    }
                }
                Mutation {
                    changes,
                    receipt,
                    entered_now: plan.entered_now,
                }
            }
        })
    }
    pub(super) fn qualify(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::source::qualification::InstallSourceQualification,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let prev = selected.previous;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        let provider = self.provider;
        let scope_policy = self.scope_policy;
        Ok({
            let Some((root, _)) = selected.active_route(ROOT_DIRECTORY_SCOPE)? else {
                return Err(PlanError::Denied);
            };
            let Some(raw) = selected.get(
                directory::actor_enrollment_key(g, i.administrator_certificate_sha256)
                    .map_err(err)?,
            )?
            else {
                return Err(PlanError::Denied);
            };
            let (admin_revision, administrator) = RootActorEnrollment::decode(&raw).map_err(err)?;
            prior(admin_revision, prev)?;
            if !selected.actor_process(&administrator, admin_revision)? {
                return Err(PlanError::Denied);
            }
            let Some(SourceCell::Head(head)) =
                selected.source(published::source_head_key(g, &i.source).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(CatalogCell::Current(descriptor)) = selected
                .catalog(catalog::catalog_current_key(g, &i.source.table.catalog).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            if descriptor
                .require_lance_source(
                    &i.source.table,
                    &i.source.deployment_incarnation,
                    i.source.deployment_revision,
                    &i.source.dataset_uri,
                )
                .is_err()
            {
                return Err(PlanError::Denied);
            }
            let key =
                published::original_source_qualification_key(g, &i.stable_scope().map_err(err)?)
                    .map_err(err)?;
            let current = match selected.source(key.clone())? {
                None => None,
                Some(SourceCell::SourceQualification(v)) => Some(v),
                _ => return Err(err("source qualification key wrong kind").into()),
            };
            let facts = CurrentSourceQualification {
                route: route,
                root_route: &root,
                head: &head,
                policy: scope_policy,
                administrator: &administrator,
                administrator_revision: admin_revision,
                existing: current.as_ref(),
            };
            if facts.require(i).is_err() || i.verify(scope_policy, provider).is_err() {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let Ok((record, receipt)) = publication::plan_qualification(
                cmd, &facts, clock, activation, old, revision, provider,
            ) else {
                return Err(PlanError::Denied);
            };
            let mut changes = Vec::new();
            if let Some(record) = record {
                changes.push(Change::Put(key, record.encode(revision).map_err(err)?));
            }
            Mutation {
                changes,
                receipt,
                entered_now: false,
            }
        })
    }
}

/// Every allocated physical candidate counts, even after abort or a lost acknowledgement. Only a
/// genuine accepted transition closes that original allocation. Replays/skipped history never count.
fn track_blob_candidate(selected: &mut Selected<'_, '_>, head: &published::SourceHead, accepted: bool,
    changes: &mut Vec<SourceCell>) -> Result<(),PlanError> {
    use meta_protocol::source::lance::retention::Coverage;
    let key=Coverage::key_for(selected.generation,head.source.table_uuid().map_err(err)?).map_err(err)?;
    match selected.source(key)? {
        Some(SourceCell::BlobRetentionCoverage(mut c)) => {
            if accepted { c.accepted(head) } else { c.allocated(head) }.map_err(err)?;
            changes.push(SourceCell::BlobRetentionCoverage(c));
        }
        None if !selected.exhausted => {} // A legacy table is not qualified for a complete history claim.
        _ => return Err(PlanError::Denied),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::measured_extent;

    #[test]
    fn blob_gate_binds_the_elected_rows_even_when_the_parent_passed() {
        assert!(measured_extent(0, 2, 2, true));
        assert!(measured_extent(5, 2, 7, true));
        assert!(!measured_extent(5, 2, 5, true));
        assert!(!measured_extent(5, 2, 6, true));
        assert!(measured_extent(5, 2, 5, false));
        assert!(!measured_extent(5, 2, 8, false));
        assert!(!measured_extent(5, 0, 5, true));
        assert!(!measured_extent(u64::MAX, 1, 0, true));
    }
}
