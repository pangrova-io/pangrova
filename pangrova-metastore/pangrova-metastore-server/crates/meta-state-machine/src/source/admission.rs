use super::*;

/// Dispatch and receipt delivery must precede the earliest selected lease
/// expiry, including the execution anchor when an owner is required.
pub struct SourceAuthorization {
    pub expires_at: Option<meta_protocol::command::InstantValue>,
}

impl SourceAuthorization {
    fn bounded_by(self, limit: meta_protocol::command::InstantValue) -> Self {
        Self {
            expires_at: Some(self.expires_at.map_or(limit, |end| end.min(limit))),
        }
    }

    pub(super) fn with_subject(
        self,
        current: &CurrentSubjectIssuer<'_>,
        subject: &SourceSubjectAttestation,
    ) -> Option<Self> {
        // The issuer also verifies the original admission covers this subject.
        current.require(current.route, subject).ok()?;
        Some(self.bounded_by(subject.expires_at))
    }

    pub(super) fn with_worker(
        self,
        current: CurrentStageWorker<'_>,
        expected: &StageWorker,
        stable: [u8; 32],
        issuing: bool,
    ) -> Option<Self> {
        current.require_stable(expected, stable, issuing).ok()?;
        Some(self.bounded_by(current.selected_worker.expires_at))
    }
}

/// Same actual source transport, root/registry and original domain
/// authorization on a strong pinned read. No receipt is disclosed merely
/// because its operation identifier is known, and no write or actor mint
/// occurs here. The status RPC owns a separate live absolute deadline.
pub fn qualify_source_transport(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    intent: &SourceIntent,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    if intent.require_ordinary_authority().is_err() {
        return Ok(None);
    }
    let mut selected = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    macro_rules! no {
        () => {
            return Ok(None)
        };
    }
    let Some((policy, config)) =
        selected_source_transport(&mut selected, target, intent, transport, now, provider)?
    else {
        no!()
    };
    // These are the identical original current ACL/coordinator+anchor and
    // selected signed source worker facts used by the Apply paths.
    fn owner(
        execution: &str,
        id: &str,
        inc: &str,
        fence: i64,
        cert: [u8; 32],
        rev: u64,
    ) -> published::DdlExecutionOwner {
        published::DdlExecutionOwner {
            execution_id: execution.into(),
            owner_id: id.into(),
            owner_incarnation: inc.into(),
            fence,
            coordinator_certificate_sha256: cert,
            coordinator_enrollment_revision: rev,
        }
    }
    fn require_write(
        s: &mut Selected<'_, '_>,
        source: &published::SourceIdentity,
        principal: &str,
        owner: &published::DdlExecutionOwner,
        target: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<Option<(SourceAuthorization, [u8; 32])>> {
        let Some(authorization) = s.ddl_authorization(owner, target, now)? else {
            no!()
        };
        let Some(acl) = load_acl(s, &source.table.tenant, principal)? else {
            no!()
        };
        let refs = acl.refs();
        if acl
            .view(&refs)
            .require_insert(principal, &source.table)
            .is_err()
            || !s.lance_scope(&acl.view(&refs), &source.table, principal, &["INSERT"])?
        {
            no!()
        }
        let Some(CatalogCell::Current(c)) = s.catalog(
            catalog::catalog_current_key(s.generation, &source.table.catalog).map_err(err)?,
        )?
        else {
            no!()
        };
        if c.require_lance_source(
            &source.table,
            &source.deployment_incarnation,
            source.deployment_revision,
            &source.dataset_uri,
        )
        .is_err()
        {
            no!()
        }
        let Some(SourceCell::Head(h)) =
            s.source(published::source_head_key(s.generation, source).map_err(err)?)?
        else {
            no!()
        };
        Ok((&h.source == source).then_some((authorization, h.schema_sha256)))
    }
    fn require_task_write<'a>(
        s: &mut Selected<'_, '_>,
        p: &'a meta_protocol::source::task::OriginalTaskOwner,
        target: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<Option<(SourceAuthorization, &'a published::SourceIdentity)>> {
        let Ok(lance) = p.source.lance() else { no!() };
        let Some((authorization, _)) = require_write(
            s,
            lance,
            &p.principal,
            &owner(
                &p.execution,
                &p.owner,
                &p.owner_incarnation,
                p.fence,
                p.coordinator_certificate_sha256,
                p.coordinator_enrollment_revision,
            ),
            target,
            now,
        )?
        else {
            no!()
        };
        let Some(o) = load_task_subject(s, p)? else {
            no!()
        };
        let Some(authorization) = authorization.with_subject(&o.current(target, now)?, &o.subject)
        else {
            no!()
        };
        if o.subject.principal != p.principal
            || o.subject.tenant != lance.table.tenant
            || o.subject.original_query_admission_sha256 != p.query_admission_sha256
        {
            no!()
        }
        Ok(Some((authorization, lance)))
    }
    let authorization = match intent {
        SourceIntent::Accept(i) => {
            let Some((authorization, _)) = require_write(
                &mut selected,
                &i.source,
                &i.principal,
                &owner(
                    &i.execution_id,
                    &i.owner_id,
                    &i.owner_incarnation,
                    i.fence,
                    i.coordinator_certificate_sha256,
                    i.coordinator_enrollment_revision,
                ),
                target,
                now,
            )?
            else {
                no!()
            };
            authorization
        }
        SourceIntent::Prepare(i) => {
            let Some((authorization, _)) = require_write(
                &mut selected,
                &i.source,
                &i.principal,
                &owner(
                    &i.execution_id,
                    &i.owner_id,
                    &i.owner_incarnation,
                    i.fence,
                    i.coordinator_certificate_sha256,
                    i.coordinator_enrollment_revision,
                ),
                target,
                now,
            )?
            else {
                no!()
            };
            authorization
        }
        SourceIntent::Stage(i) => {
            let w = &i.write;
            let Some((authorization, schema_sha256)) = require_write(
                &mut selected,
                &w.source,
                &w.principal,
                &owner(
                    &w.execution_id,
                    &w.owner_id,
                    &w.owner_incarnation,
                    w.fence,
                    w.coordinator_certificate_sha256,
                    w.coordinator_enrollment_revision,
                ),
                target,
                now,
            )?
            else {
                no!()
            };
            let stable = w.source.stable_scope(&schema_sha256).map_err(err)?;
            let stage =
                selected.source(published::original_stage_key(g, &w.fingerprint).map_err(err)?)?;
            let transfer = selected
                .source(published::original_frame_transfer_key(g, &w.fingerprint).map_err(err)?)?;
            let nominated=selected.original_stage_verifier(&w.fingerprint,&i.action)?;
            let worker = match &i.action {
                SourceStageAction::Start{..}|SourceStageAction::Verify{..} if nominated.is_some()=>*nominated.ok_or_else(||err("missing original verifier"))?,
                SourceStageAction::Issue(v) => v.producer.clone(),
                SourceStageAction::FrameReserve { stage_issue, .. } => stage_issue.producer.clone(),
                SourceStageAction::FrameStart
                | SourceStageAction::FrameAck { .. }
                | SourceStageAction::FrameVerify { .. } => {
                    let Some(SourceCell::FrameTransfer(t)) = &transfer else {
                        no!()
                    };
                    t.stage_issue.producer.clone()
                }
                SourceStageAction::IssueObserver { observer, .. } => observer.observer.clone(),
                SourceStageAction::ObserveCandidate { .. } => {
                    let Some(SourceCell::Stage(s)) = &stage else {
                        no!()
                    };
                    let Some(o) = &s.observer else { no!() };
                    o.observer.clone()
                }
                _ => {
                    let Some(SourceCell::Stage(s)) = &stage else {
                        no!()
                    };
                    s.issue.producer.clone()
                }
            };
            let Some(current) = selected.stage_worker(&worker, stable, target, now, provider)?
            else {
                no!()
            };
            let Some(authorization) = authorization.with_worker(
                current.current(target, now),
                &worker,
                stable,
                i.action.may_enter_io(),
            ) else {
                no!()
            };
            let (role, cert, _) = intent.transport_subject();
            if role == RootActorRole::Worker && cert != worker.certificate_sha256 {
                no!()
            }
            authorization
        }
        SourceIntent::Task(i) => {
            use meta_protocol::source::task::SourceTaskAction;
            let p = &i.plan.authority;
            let Some((authorization, lance)) = require_task_write(&mut selected, p, target, now)?
            else {
                no!()
            };
            let worker = match &i.action {
                SourceTaskAction::Issue { task } => Some((task.worker.clone(), true)),
                SourceTaskAction::Register { task } => {
                    if task.require_plan(&i.plan).is_err() {
                        no!()
                    }
                    Some((task.worker.clone(), true))
                }
                SourceTaskAction::Finish { task_id, .. } | SourceTaskAction::FinishOriginal {task_id,..} => {
                    let Some(SourceCell::Task(t)) = selected.source(
                        published::original_task_key(g, &p.execution, task_id).map_err(err)?,
                    )?
                    else {
                        no!()
                    };
                    Some((t.worker, false))
                }
                _ => None,
            };
            if let Some((worker, issuing)) = worker {
                let stable = lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
                let Some(current) =
                    selected.stage_worker(&worker, stable, target, now, provider)?
                else {
                    no!()
                };
                let Some(authorization) = authorization.with_worker(
                    current.current(target, now),
                    &worker,
                    stable,
                    issuing,
                ) else {
                    no!()
                };
                let (role, cert, _) = intent.transport_subject();
                if role == RootActorRole::Worker && cert != worker.certificate_sha256 {
                    no!()
                }
                authorization
            } else {
                authorization
            }
        }
        SourceIntent::TaskFrame(i) => {
            let p = &i.owner;
            let Some((authorization, lance)) = require_task_write(&mut selected, p, target, now)?
            else {
                no!()
            };
            if selected
                .qualification(
                    lance.stable_scope(&p.base_schema_sha256).map_err(err)?,
                    provider,
                )?
                .is_none()
            {
                no!()
            }
            authorization
        }
        SourceIntent::RevokeInsertRestrict(i) => {
            let Some(authorization) = selected.ddl_authorization(&i.owner, target, now)? else {
                no!()
            };
            if !active_tenant_member(&mut selected, &i.table.tenant, &i.actor_principal)? {
                no!()
            }
            let Some(o) = load_subject(&mut selected, i.owner.execution_id.as_bytes())? else {
                no!()
            };
            let Some(authorization) =
                authorization.with_subject(&o.current(target, now)?, &o.subject)
            else {
                no!()
            };
            if o.subject.principal != i.actor_principal
                || o.subject.tenant != i.table.tenant
                || o.subject.commitment().map_err(err)? != i.subject_attestation_sha256
                || o.subject.statement_sha256
                    != i.statement_sha256(i.owner.execution_id.as_bytes())
                        .map_err(err)?
            {
                no!()
            }
            authorization
        }
        SourceIntent::Catalog(i) => {
            let Some(subject) = exact_catalog_subject(&mut selected, i, &policy)? else {
                no!()
            };
            if let CatalogMutation::Ack {
                actor,
                start,
                revision,
                draft,
                ..
            } = &i.action
            {
                let Some(CatalogCell::ConfigTransfer(t)) = selected.catalog(
                    catalog::catalog_config_transfer_key(g, &draft.projection.name).map_err(err)?,
                )?
                else {
                    no!()
                };
                use meta_protocol::source::input::FrameTransferPhase;
                if !exact_catalog_slot(i, &t, &policy, &config)?
                    || t.start_actor.as_ref() != Some(actor)
                    || draft
                        .target
                        .require_matches(revision, 4 * 1024 * 1024)
                        .is_err()
                    || !matches!(&t.phase,FrameTransferPhase::Started{start_sha256} if start_sha256==start)
                        && !matches!(&t.phase,FrameTransferPhase::Acknowledged{start_sha256,revision:old}|FrameTransferPhase::Verified{start_sha256,revision:old} if start_sha256==start&&old==revision)
                {
                    no!()
                }
            } else if !live_catalog_authority(&mut selected, i, &subject, target, now)? {
                no!()
            }
            SourceAuthorization { expires_at: None }
        }
        SourceIntent::AttestSubject(i) => {
            if !selected.permits_file_subject(i, target, now)? {
                no!()
            }
            let Some(admission) = selected.admission(&i.query_operation_id)? else {
                no!()
            };
            let Some((enrollment, enrollment_revision, root)) =
                selected.issuer(i.issuer_certificate_sha256)?
            else {
                no!()
            };
            let current = CurrentSubjectIssuer {
                route: target,
                root_route: &root,
                enrollment: &enrollment,
                enrollment_revision,
                original_admission: match admission.subject_evidence(i) {
                    Ok(v) => v,
                    Err(_) => no!(),
                },
                current_at: now,
            };
            let Some(authorization) =
                (SourceAuthorization { expires_at: None }).with_subject(&current, i)
            else {
                no!()
            };
            if !active_tenant_member(&mut selected, &i.tenant, &i.principal)? {
                no!()
            }
            authorization
        }
        SourceIntent::SqlSession(i) => {
            let Some((enrollment, enrollment_revision, root)) =
                selected.issuer(i.actor.issuer_certificate_sha256)?
            else {
                no!()
            };
            let current = CurrentSessionIssuer {
                root: &root,
                route: target,
                enrollment: &enrollment,
                enrollment_revision,
                certificate_sha256: i.actor.issuer_certificate_sha256,
                authenticated_owner: &i.actor.owner,
                effective_at: now,
            };
            if current
                .require(
                    target,
                    &i.actor.owner,
                    &i.actor.issuer_certificate_sha256,
                    i.actor.enrollment_revision,
                )
                .is_err()
                || !active_tenant_member(
                    &mut selected,
                    &i.actor.owner.tenant,
                    &i.actor.owner.principal,
                )?
            {
                no!()
            }
            SourceAuthorization { expires_at: None }
        }
        SourceIntent::FreezeQuery(i) => {
            if !live_query_issuer(&mut selected, i, target, now)? {
                no!()
            }
            let expires_at = if let meta_protocol::source::query::QueryOrigin::ScheduledCdc(run) =
                i.origin
            {
                let Some(until) = selected.scheduled_cdc_until(run, &i.actor.owner, None, now)?
                else {
                    no!()
                };
                Some(until)
            } else if let meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(run) =
                i.origin
            {
                let Some(until) = selected.scheduled_materialization_until(run, &i.actor.owner, None, now)?
                else {
                    no!()
                };
                Some(until)
            } else if let meta_protocol::source::query::QueryOrigin::ScheduledRun(run) =
                i.origin
            {
                let Some(until) = selected.scheduled_run_until(run, &i.actor.owner, None, now)?
                else {
                    no!()
                };
                Some(until)
            } else {
                None
            };
            SourceAuthorization { expires_at }
        }
        SourceIntent::Qualify(i) => {
            let Some(SourceCell::Head(h)) =
                selected.source(published::source_head_key(g, &i.source).map_err(err)?)?
            else {
                no!()
            };
            if h.source != i.source
                || h.schema_sha256 != i.physical_schema_sha256
                || i.verify(&policy, provider).is_err()
            {
                no!()
            }
            let Some(CatalogCell::Current(c)) = selected
                .catalog(catalog::catalog_current_key(g, &i.source.table.catalog).map_err(err)?)?
            else {
                no!()
            };
            if c.require_lance_source(
                &i.source.table,
                &i.source.deployment_incarnation,
                i.source.deployment_revision,
                &i.source.dataset_uri,
            )
            .is_err()
            {
                no!()
            }
            SourceAuthorization { expires_at: None }
        }
        SourceIntent::IndexPublication(i) => {
            let Some((auth, _)) = apply::index_publication::authorize(&mut selected, i, target, now)?
            else { no!() };
            auth
        }
        SourceIntent::IndexBuild(i) => {
            if let meta_protocol::source::indexing::build::Action::CommittedText(v)=&i.action {
                let Some((auth,_,_))=apply::index_text_commit::authorize(&mut selected,target,i,v,now)? else{no!()};auth
            }else if let meta_protocol::source::indexing::build::Action::Retire(v)=&i.action {
                let Some((auth,_,_))=apply::index_retirement::authorize(&mut selected,target,i,v,now,provider)? else{no!()};
                auth
            }else{
            if !apply::index_build::require_reference_writer(&mut selected,i,target,now,provider)? {no!()}
            let Some((auth, _)) = apply::index_build::authorize(&mut selected, i, target, now)?
            else {
                no!()
            };
            auth
            }
        }
        SourceIntent::Generation(i) => {
            let Some(auth) = apply::generation::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::CompactionPage(i) => {
            let Some(until) = selected.compaction_authority(i, target, now)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(until),
            }
        }
        SourceIntent::TableMaintenance(i) => {
            let Some(until) = selected.maintenance_authority(i, target, now)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(until),
            }
        }
        SourceIntent::TrainingDataset(i) => {
            let Some(expires) = apply::training::authorize(&mut selected, i, target, now, provider)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::FeatureCatalog(i) => {
            let Some(expires) = apply::feature::authorize(&mut selected, i, target, now)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::LineageDelivery(_) | SourceIntent::SecurityAudit(_) => {
            let Some(until) =
                super::read::selected_reader_deadline(&mut selected, target, transport, now)?
            else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(until),
            }
        }
        SourceIntent::QualityAudit(i) => {
            let Some((until, _)) = selected.quality_audit(target, transport, i, now, provider)?
            else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(until),
            }
        }
        SourceIntent::QualityResult(i) => {
            let Some(auth) =
                quality::authorize_result(&mut selected, i, target, now, &policy, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::Index(i) => {
            let Some((auth, _)) =
                apply::indexing::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::Embedding(i) => {
            let Some(expires) = apply::embedding::authorize(&mut selected, i, target, now)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::AiModel(i) => {
            let Some(expires) = apply::ai_model::authorize(&mut selected, i, target, now)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::StageImport(i) => {
            let Some(expires) = apply::stage_import::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::Cdc(i) => {
            let Some(expires) = apply::cdc::authorize(&mut selected, i, target, now)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::Privilege(i) => {
            let Some((auth, _)) =
                apply::privilege::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::PaimonDropEmpty(i) => {
            let Some((auth, _)) =
                apply::paimon::retirement::authorize(
                    &mut selected,
                    apply::paimon::retirement::Retirement::Empty(i),
                    target, now, provider,
                )?
            else {
                no!()
            };
            auth
        }
        SourceIntent::PaimonRename(i) => {
            let Some((auth, _)) =
                apply::paimon::retirement::authorize(
                    &mut selected,
                    apply::paimon::retirement::Retirement::Rename(i),
                    target, now, provider,
                )?
            else {
                no!()
            };
            auth
        }
        SourceIntent::PaimonDropPublished(i) => {
            let Some((auth, _)) =
                apply::paimon::retirement::authorize(
                    &mut selected,
                    apply::paimon::retirement::Retirement::Published(i),
                    target, now, provider,
                )?
            else {
                no!()
            };
            auth
        }
        SourceIntent::PaimonAddColumn(i) => {
            let Some((auth, _)) =
                apply::paimon::authorize_add(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::PaimonCreate(i) => {
            let Some((auth, _)) =
                apply::paimon::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::TenantMembership(i) => {
            let Some((auth, _)) =
                apply::tenant::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::External(i) => {
            let Some(auth) = external::authorize(&mut selected, i, target, now, provider)? else {
                no!()
            };
            auth
        }
        SourceIntent::Quality(i) => {
            let Some((auth, _)) = quality::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::EventPublication(i) => {
            let Some(auth) =
                apply::event_publication::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::EventSlot(i) => {
            let Some((until, _)) = apply::event_slot::authorize(&mut selected, i, target, now)?
            else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(until),
            }
        }
        SourceIntent::LanceOrdinarySlot(i) => {
            let Some((until, _)) =
                apply::lance_ordinary_slot::authorize(&mut selected, i, target, now)?
            else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(until),
            }
        }
        SourceIntent::PaimonPublication(i) => {
            let Some((auth, _)) = apply::paimon_publication::authorize(&mut selected, i, target, now, provider)? else {
                no!()
            };
            auth
        }
        SourceIntent::GeneratedPublication(i) => {
            let Some((auth, _)) = apply::generated::authorize(&mut selected, i, target, now)? else {
                no!()
            };
            auth
        }
        SourceIntent::LanceDeclaration(i) => {
            let Some(auth) =
                apply::lance_declaration::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::LanceNamespace(i) => {
            let Some(auth) =
                apply::lance_namespace::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::StreamCheckpoint(i) => {
            let Some(until) = apply::checkpoint::authorize(&mut selected, i, target, now)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(until),
            }
        }
        SourceIntent::OrdinaryIcebergAppend(i) => {
            let Some(auth) = apply::iceberg_append::authorize_transfer(&mut selected,i,target,now,provider)? else {no!()};
            auth
        }
        SourceIntent::IcebergCreateSeed(i) => {
            let Some(auth)=apply::iceberg_seed::authorize(&mut selected,i,target,now,provider)? else {no!()};
            auth
        }
        SourceIntent::MaterializationSeed(i) => {
            let Some(auth) = apply::seed::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::LanceProtectedRead(i) => {
            let Some(auth)=apply::lance_protected::authorize(&mut selected,i,target,now,provider)? else {no!()};
            auth
        }
        SourceIntent::LanceBlobReadControl(i) => {
            let Some(auth)=apply::lance_read_control::authorize(&mut selected,i,target,now,provider)? else {no!()};auth
        }
        SourceIntent::PaimonQualityReader(i) => {
            let Some(auth) = apply::paimon_quality_reader::authorize(&mut selected, i, target, transport, now, provider)? else { no!() };
            auth
        }
        SourceIntent::LanceQualityReader(i) => {
            let Some(auth) = apply::lance_quality_reader::authorize(&mut selected, i, target, transport, now, provider)? else { no!() };
            auth
        }
        SourceIntent::LanceOfficialBtree(i) => {
            let Some(auth) = apply::lance_official_btree::authorize(&mut selected, i, target, transport, now, provider)? else { no!() };
            auth
        }
        SourceIntent::LanceBlobReader(i) => {
            let Some(auth)=apply::lance_blob_reader::authorize(&mut selected,i,target,now,provider)? else {no!()};auth
        }
        SourceIntent::PaimonReader(i) => {
            let Some(auth) = apply::paimon_reader::authorize(&mut selected, i, target, now, provider)? else { no!() };
            auth
        }
        SourceIntent::MaterializationModeChange(i)=>{
            let Some(auth)=apply::mode_change::authorize(&mut selected,i,target,now,&policy,provider)? else{no!()};auth
        }
        SourceIntent::MaterializationIntervalPreparation(i)=>{
            let Some(auth)=apply::interval_preparation::authorize(&mut selected,i,target,now,provider)? else{no!()};
            auth
        }
        SourceIntent::MaterializationGc(i) => {
            let Some(auth) = apply::materialization_gc::authorize(&mut selected, i, target, transport, now)? else {no!()};
            auth
        }
        SourceIntent::MaterializationReader(i) => {
            let publication = selected.original_publication_revision(&i.owner)?;
            let Some(auth) = apply::materialization_reader::authorize(
                &mut selected, i, publication, target, now, provider,
            )? else {
                no!()
            };
            auth
        }
        SourceIntent::MaterializationRefresh(i) => {
            let Some(auth) = apply::refresh::authorize(&mut selected, i, target, now, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::Materialization(i) => {
            let Some(auth) = apply::materialization::authorize(
                &mut selected,
                i,
                target,
                now,
                &policy,
                provider,
            )?
            else {
                no!()
            };
            auth
        }
        SourceIntent::Stream(i) => {
            let Some(auth) = stream::authorize(&mut selected, i, target, now, &policy, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::Semantic(i) => {
            let Some(auth) = semantic::authorize(&mut selected, i, target, now, &policy, provider)?
            else {
                no!()
            };
            auth
        }
        SourceIntent::ManagedIcebergCatalog(i) => {
            let Some(expires) = iceberg::authorize(&mut selected, i, target, now, provider)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::FileSpace(_)
        | SourceIntent::StorageProfile(_)
        | SourceIntent::DeclareSnapshot(_) => {
            let Some(expires) = file::require_authority(&mut selected, target, now, intent)? else {
                no!()
            };
            SourceAuthorization {
                expires_at: Some(expires),
            }
        }
        SourceIntent::QualifyNativeProofPolicy(i) if i.inspection_operation().is_ok_and(|v|v.is_some()) || i.fresh_install_operation().is_ok_and(|v|v.is_some()) => {
            let Some(auth)=apply::native_origin::authorize(&mut selected,i,target,now,provider)? else {no!()}; auth
        }
        SourceIntent::ManagedFormat(i) if matches!(&i.action,meta_protocol::managed::format::ManagedFormatAction::AdmitMaterialization(_))=>{
            let Some(auth)=apply::refresh::native_admit::authorize(&mut selected,i,target,now,provider)? else{no!()};auth
        }
        SourceIntent::ManagedFormat(i) if matches!(&i.action,meta_protocol::managed::format::ManagedFormatAction::Control(_)|meta_protocol::managed::format::ManagedFormatAction::BoundEffect{..})=>{
            let Some(auth)=apply::native_slot::authorize(&mut selected,i,transport,target,now,provider)? else{no!()};auth
        }
        SourceIntent::ManagedFormat(i) if matches!(&i.action,meta_protocol::managed::format::ManagedFormatAction::AdmitOrdinary(_))=>{
            let Some(auth)=apply::ordinary_native::authorize(&mut selected,i,target,now,provider)? else{no!()};auth
        }
        SourceIntent::QualifyCatalogConfig(_)
        | SourceIntent::ManagedFormat(_)
        | SourceIntent::QualifyNativeProofPolicy(_) => no!(),
    };
    Ok((!selected.exhausted).then_some(authorization))
}

/// Exact original task-selection verification outside replicated apply. Raw
/// canonical TaskRequest, TaskAdmissionSealRequest and unissued WriteOutputBinding
/// bytes are accepted only after every current original source, ACL, catalog,
/// admission, subject, execution anchor, qualification and Worker check passes.
/// The derived plan/task enter the existing deterministic registration action.
pub fn prepare_original_task_selection(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    route: &MetaScopeRoute,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    request: &meta_protocol::source::task::OriginalTaskSelectionRequest,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<
    Option<(
        meta_protocol::source::task::OriginalSourceTaskPlan,
        meta_protocol::source::task::OriginalSourceTask,
    )>,
> {
    use meta_capability::original_v2::pangrova::protocol::v2::write_output_binding::Binding;
    use meta_protocol::source::acl::TableIdentity;
    use meta_protocol::source::task::{
        frames, CurrentSourceTask, OriginalSourceTaskPlan, OriginalTaskOwner, OriginalTaskSource,
        TaskFrameRole,
    };
    use meta_protocol::worker::{WorkerIdentity, WorkerLeaseRecord, WorkerRegistrationRecord};
    use sha2::Digest;
    macro_rules! no {
        () => {
            return Ok(None)
        };
    }
    if request.validate_selector().is_err() {
        no!()
    }
    let Some(canonical) = frames::decode_canonical_original_task_frames(
        &request.raw_request,
        &request.raw_seal,
        &request.raw_write_binding,
    )
    .map_err(|_| err("noncanonical original task request bytes"))?
    else {
        no!()
    };
    let (raw_request, raw_seal, raw_write) = canonical.messages();
    let Some(attempt) = raw_request.attempt.as_ref() else {
        no!()
    };
    if attempt.query_or_job_id != request.execution_id || attempt.task_id != request.task_id {
        no!()
    }
    if raw_seal.attempt.as_ref() != Some(attempt)
        || raw_seal.deadline_epoch_ms != raw_request.deadline_epoch_ms
    {
        no!()
    }
    let now_ms = i128::from(now.epoch_second) * 1000 + i128::from(now.nano / 1_000_000);
    if raw_request.deadline_epoch_ms == 0 || i128::from(raw_request.deadline_epoch_ms) <= now_ms {
        no!()
    }
    let Some(owner) = attempt.execution_owner.as_ref() else {
        no!()
    };
    if owner.owner_id.is_empty()
        || owner.owner_incarnation.is_empty()
        || owner.fencing_token == 0
        || owner.fencing_token > i64::MAX as u64
    {
        no!()
    }
    let Some(worker_identity) = attempt.worker_execution_identity.as_ref() else {
        no!()
    };
    let Some(sec) = raw_request.security.as_ref() else {
        no!()
    };
    if sec.tenant_id.is_empty() || sec.principal.is_empty() {
        no!()
    }
    let Some(write) = raw_request
        .execution_options
        .as_ref()
        .and_then(|e| e.write.as_ref())
    else {
        no!()
    };
    if write.write_mode != "INSERT" || write.target_table.is_empty() {
        no!()
    }
    let Some(bound) = write
        .output_binding
        .as_ref()
        .and_then(|b| b.binding.as_ref())
    else {
        no!()
    };
    let Binding::Lance(bound) = bound else { no!() };
    let Some(original) = raw_write.binding.as_ref() else {
        no!()
    };
    let Binding::Lance(original) = original else {
        no!()
    };
    if original.original_input_task.is_some()
        || original.ordinary_file.is_some()
        || !original.ordinary_file_vectors.is_empty()
    {
        no!()
    }
    let Some(catalog_ref) = original.catalog.as_ref() else { no!() };
    if catalog_ref.catalog_incarnation_id.is_empty() || catalog_ref.catalog_revision == 0 { no!() }
    let Some(allocation) = original.original_input_allocation.as_ref() else {
        no!()
    };
    if bound.original_input_task.is_none() {
        no!()
    }
    let mut target_parts = write.target_table.split('.');
    let (Some(catalog_name), Some(schema_name), Some(table_name), None) = (
        target_parts.next(),
        target_parts.next(),
        target_parts.next(),
        target_parts.next(),
    ) else {
        no!()
    };
    if catalog_name.is_empty()
        || schema_name.is_empty()
        || table_name.is_empty()
        || catalog_ref.catalog_name != catalog_name
    {
        no!()
    }
    let table = TableIdentity {
        tenant: sec.tenant_id.clone(), catalog: catalog_name.to_owned(),
        schema: schema_name.to_owned(), table: table_name.to_owned(),
    };
    let mut selected = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    let Some(SourceCell::Head(head)) =
        selected.source(published::source_head_identity_key(g, &table, &catalog_ref.catalog_incarnation_id).map_err(err)?)?
    else { no!() };
    let source = head.source.clone();
    if source.table != table || source.deployment_incarnation != catalog_ref.catalog_incarnation_id
        || source.deployment_revision != catalog_ref.catalog_revision || source.dataset_uri != original.dataset_uri { no!() }
    let task_source = match (original.operation, &original.base_snapshot, &head.accepted) {
        (1, None, None) if original.expected_read_version == 0 && selected.original_lance_genesis(&head)?.is_some() =>
            OriginalTaskSource::LanceGenesis(source.clone()),
        (2, Some(base), Some(_)) if base.exact_revision_scope_sha256 == source.exact_storage_scope_sha256
            && base.table_id == source.table_id && base.dataset_uri == source.dataset_uri
            && base.table_generation == source.generation => {
            use meta_protocol::source::task::retained;
            match (&allocation.retained_media, &allocation.retained_file) {
                (None, None) => OriginalTaskSource::Lance(source.clone()),
                (Some(_), None) => {
                    let Ok(media) = retained::Media::from_original(&head, original, &request.execution_id) else { no!() };
                    OriginalTaskSource::LanceRetainedMedia(Box::new(media))
                }
                (None, Some(_)) => {
                    let Ok(input) = retained::file_digest(&head, allocation, &request.execution_id) else { no!() };
                    OriginalTaskSource::LanceRetainedFile { input, target: Box::new(source.clone()) }
                }
                _ => no!(),
            }
        }
        _ => no!(),
    };
    let Some((execution_route, _)) =
        selected.active_route(meta_protocol::root::directory::EXECUTION_OWNER_SCOPE)?
    else {
        no!()
    };
    let Some(anchor) = selected.original_execution_anchor(
        &request.execution_id,
        &owner.owner_id,
        &owner.owner_incarnation,
        owner.fencing_token as i64,
    )?
    else {
        no!()
    };
    let Some(acl) = load_acl(&mut selected, &source.table.tenant, &sec.principal)? else {
        no!()
    };
    let refs = acl.refs();
    let current_acl = acl.view(&refs);
    if current_acl
        .require_insert(&sec.principal, &source.table)
        .is_err()
        || !selected.lance_scope(&current_acl, &source.table, &sec.principal, &["INSERT"])?
    {
        no!()
    }
    if !selected.coordinator_owner(
        transport.certificate_sha256,
        transport.enrollment_revision,
        &owner.owner_id,
        &owner.owner_incarnation,
        route,
        now,
    )? {
        no!()
    }
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &source.table.catalog).map_err(err)?)?
    else {
        no!()
    };
    let Some(admission) = selected.admission(request.execution_id.as_bytes())? else {
        no!()
    };
    let Some(subject) = load_issued_subject(&mut selected, request.execution_id.as_bytes())? else {
        no!()
    };
    let issuer = subject.current(route, now)?;
    if issuer.require(route, &subject.subject).is_err()
        || subject.subject.tenant != source.table.tenant
        || subject.subject.principal != sec.principal
    {
        no!()
    }
    let stable = source.stable_scope(&head.schema_sha256).map_err(err)?;
    let worker_identity = WorkerIdentity {
        worker_id: request.worker_id.clone(),
        admission_domain_id: worker_identity.admission_domain_id.clone(),
        incarnation_id: worker_identity.incarnation_id.clone(),
    };
    if worker_identity.worker_id.is_empty()
        || worker_identity.admission_domain_id.is_empty()
        || worker_identity.incarnation_id.is_empty()
    {
        no!()
    }
    let Some(registration_raw) = selected.get(
        registry::registration_key(g, WORKER_REGISTRY_SCOPE, &worker_identity).map_err(err)?,
    )?
    else {
        no!()
    };
    let registration = WorkerRegistrationRecord::decode(&registration_raw).map_err(err)?;
    let Some(lease_raw) = selected
        .get(registry::lease_key(g, WORKER_REGISTRY_SCOPE, &worker_identity).map_err(err)?)?
    else {
        no!()
    };
    let lease = WorkerLeaseRecord::decode(&lease_raw).map_err(err)?;
    let member = WorkerMember::join_records(registration, lease).map_err(err)?;
    if member.registration.identity != worker_identity {
        no!()
    }
    let Some(process_raw) = selected
        .get(directory::RootActorProcess::worker_identity_key(g, &worker_identity).map_err(err)?)?
    else {
        no!()
    };
    let (process_revision, process) = RootActorProcess::decode(&process_raw).map_err(err)?;
    prior(process_revision, selected.previous)?;
    let Some(actor_raw) = selected
        .get(directory::actor_enrollment_key(g, process.certificate_sha256).map_err(err)?)?
    else {
        no!()
    };
    let (enrollment_revision, enrollment) = RootActorEnrollment::decode(&actor_raw).map_err(err)?;
    if !selected.actor_process(&enrollment, enrollment_revision)? {
        no!()
    }
    let worker = StageWorker {
        fence: member.fence.clone(),
        certificate_sha256: process.certificate_sha256,
        enrollment_revision,
        registration_revision: member.registration_revision,
    };
    let Some(selected_worker) = selected.stage_worker(&worker, stable, route, now, provider)?
    else {
        no!()
    };
    let qualification = selected_worker.qualification.clone();
    let logical_target = meta_protocol::object::ImmutableObjectTarget {
        provider: request.write_binding_frame.provider,
        scope_sha256: request.write_binding_frame.scope_sha256,
        object_key: request.write_binding_frame.object_key.clone(),
        size_bytes: request.write_binding_frame.size_bytes,
        content_sha256: request.write_binding_frame.content_sha256,
    };
    qualification
        .frame_provider
        .require_task_target(
            &OriginalTaskOwner {
                source: task_source.clone(),
                execution_scope: meta_protocol::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
                execution: request.execution_id.clone(),
                principal: sec.principal.clone(),
                owner: owner.owner_id.clone(),
                owner_incarnation: owner.owner_incarnation.clone(),
                fence: owner.fencing_token as i64,
                coordinator_certificate_sha256: transport.certificate_sha256,
                coordinator_enrollment_revision: transport.enrollment_revision,
                query_admission_sha256: admission.commitment().map_err(err)?,
                authorization_receipt_sha256: request.authorization_receipt_sha256,
                base_head_revision: head.head_revision,
                base_version: head.version,
                base_schema_sha256: head.schema_sha256,
            },
            &TaskFrameRole::Logical,
            &logical_target,
        )
        .map_err(|_| err("logical source frame differs from qualification policy"))?;
    let request_role = TaskFrameRole::Request {
        stage: attempt.stage_id,
        partition: attempt.partition_id,
        task: attempt.task_id.clone(),
    };
    let request_target = meta_protocol::object::ImmutableObjectTarget {
        provider: request.request_frame.provider,
        scope_sha256: request.request_frame.scope_sha256,
        object_key: request.request_frame.object_key.clone(),
        size_bytes: request.request_frame.size_bytes,
        content_sha256: request.request_frame.content_sha256,
    };
    let authority = OriginalTaskOwner {
        source: task_source.clone(),
        execution_scope: meta_protocol::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
        execution: request.execution_id.clone(),
        principal: sec.principal.clone(),
        owner: owner.owner_id.clone(),
        owner_incarnation: owner.owner_incarnation.clone(),
        fence: owner.fencing_token as i64,
        coordinator_certificate_sha256: transport.certificate_sha256,
        coordinator_enrollment_revision: transport.enrollment_revision,
        query_admission_sha256: admission.commitment().map_err(err)?,
        authorization_receipt_sha256: request.authorization_receipt_sha256,
        base_head_revision: head.head_revision,
        base_version: head.version,
        base_schema_sha256: head.schema_sha256,
    };
    if let Some(file) = allocation.retained_file.as_ref() {
        if !super::apply::stage_import::retained::require_file(&mut selected, &authority, &head, now, Some(file))? { no!() }
    } else if !selected.original_retained_task(&authority,&head,now)? { no!() }
    qualification
        .frame_provider
        .require_task_target(&authority, &request_role, &request_target)
        .map_err(|_| err("request source frame differs from qualification policy"))?;
    if !request
        .partitions
        .contains(&(attempt.stage_id, attempt.partition_id))
    {
        no!()
    }
    let logical_allocation_sha256: [u8; 32] =
        sha2::Sha256::digest(frames::encode_original_arrow_input_allocation(allocation)).into();
    let plan = OriginalSourceTaskPlan {
        authority,
        logical_allocation_sha256,
        original_write_binding: request.write_binding_frame.clone(),
        partitions: request.partitions.clone(),
    };
    // Native foreground writes from managed declared Blob sources use one original issuer statement.
    if subject.subject.file_plan().is_some_and(|bound| bound != &plan) {no!();}
    if (head.version==0 || selected.positive_sql_blob(&head,now)?)
        && subject.subject.statement_sha256!=plan.commitment().map_err(err)? {no!();}
    let current = CurrentSourceTask {
        head: &head,
        route,
        execution_route: &execution_route,
        acl: current_acl,
        catalog: &catalog,
        anchor: &anchor,
        admission: &admission,
        current_at: now,
        coordinator_certificate_sha256: transport.certificate_sha256,
        coordinator_enrollment_revision: transport.enrollment_revision,
    };
    let selected_worker_view = selected_worker.current(route, now);
    let task = meta_protocol::source::task::verify_original_task_issue(
        &plan,
        &current,
        &selected_worker_view,
        worker,
        request.request_frame.clone(),
        &canonical,
    )
    .map_err(|_| err("original task selection differs from verified request"))?;
    if task.execution != request.execution_id
        || task.task_id != request.task_id
        || task.stage < 0
        || task.partition < 0
        || task.require_plan(&plan).is_err()
    {
        no!()
    }
    let seal_sha: [u8; 32] = sha2::Sha256::digest(&request.raw_seal).into();
    if task.exact_request != request.request_frame || task.admission_seal_sha256 != seal_sha {
        no!()
    }
    Ok(Some((plan, task)))
}
