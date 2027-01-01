// SPDX-License-Identifier: Apache-2.0
//! Persist a request, not a discovery result or a grant to publish files.
use super::*;
mod copy;
mod directory;
mod exact;
mod intake;
mod publication;
mod reader;
pub(in crate::source) mod retained;
pub(super) use publication::{require_ordinary_parent, require_parent};
pub mod work;
use meta_protocol::{
    command::InstantValue,
    source::file::{
        import::{self, Intent, Job, Observation, Query, Submission},
        FileRegistryObservation, FileSpaceType, FileStorageType,
    },
};

/// A recognized Stage child cannot fall through to SQL or CDC when its original authority is lost.
pub(in crate::source) enum Writer {
    Other,
    Child(Option<InstantValue>),
}

pub(in crate::source) fn writer(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    query: &meta_protocol::source::quality::WriteQualityQuery,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Writer> {
    let Some(key) =
        import::possible_child(selected.generation, &query.owner.execution_id).map_err(err)?
    else {
        return Ok(Writer::Other);
    };
    match selected.source(key)? {
        None if !selected.exhausted => Ok(Writer::Other),
        None => Ok(Writer::Child(None)),
        Some(SourceCell::StageChild(edge)) => {
            writer_deadline(selected, route, query, now, provider, &edge).map(Writer::Child)
        }
        Some(_) => Err(err("wrong Stage child record")),
    }
}

/// Resolve admission, current destination and live parent from the same view as the rules.
fn writer_deadline(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    query: &meta_protocol::source::quality::WriteQualityQuery,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
    edge: &import::ChildOwner,
) -> io::Result<Option<InstantValue>> {
    let owner = &query.owner;
    let scope = &query.scope;
    let t = &scope.target;
    let Some((_, job)) = current(selected, &edge.import_id)? else {
        return Ok(None);
    };
    let o = &job.original;
    if o.exact && job.progress.dispatch_authorized != Some(true)
        || o.table_id != t.table_uuid
        || o.catalog_incarnation != t.catalog_incarnation
        || o.catalog_revision != scope.catalog_revision
        || o.table.tenant != t.tenant
        || o.table.catalog != t.catalog
        || o.table.schema != t.schema
        || o.table.table != t.table
        || o.principal != scope.principal
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(scope.authorization_revision))
    {
        return Ok(None);
    }
    let Some(SourceCell::Head(head)) = selected.source(
        published::source_head_identity_key(selected.generation, &o.table, &o.catalog_incarnation)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Some(admission) = selected.admission(owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    let Some(child) = selected.ddl_owner(owner, route, now)? else {
        return Ok(None);
    };
    let Some(parent) = selected.ddl_owner(&edge.parent, route, now)? else {
        return Ok(None);
    };
    if head.head_revision != query.expected_head_revision
        || child.anchor.query_tenant.as_deref() != Some(t.tenant.as_str())
        || child.anchor.coordinator_work.as_ref().is_none_or(|w| {
            w.exited || w.token != owner.fence || w.incarnation_id != owner.owner_incarnation
        })
        || !journal::permits_active_statement(
            selected,
            owner,
            query.acceptance_sha256,
            &admission,
            now,
            provider,
        )?
    {
        return Ok(None);
    }
    match require_ordinary_parent(
        selected,
        route,
        now,
        &owner.execution_id,
        &head.source,
        &scope.principal,
        head.version,
        None,
    ) {
        Ok(()) if !selected.exhausted => Ok(Some(
            child
                .member_expires_at
                .min(parent.member_expires_at)
                .min(child.anchor.anchor.expires_at)
                .min(parent.anchor.anchor.expires_at),
        )),
        Err(PlanError::Storage(e)) => Err(e),
        _ => Ok(None),
    }
}

fn current_scope(
    selected: &mut Selected<'_, '_>,
    o: &Submission,
) -> io::Result<Option<([u8; 32], u64)>> {
    let g = selected.generation;
    let Some(stage) = file::registry::by_id(g, &o.stage, |k| selected.source(k))? else {
        return Ok(None);
    };
    if stage.space_type != FileSpaceType::Stage
        || !stage.external
        || stage.updated_at != o.stage_revision
        || stage.storage_profile != o.profile
    {
        return Ok(None);
    }
    let Some(profile) = file::registry::current_profile(g, &o.profile, |k| selected.source(k))?
    else {
        return Ok(None);
    };
    if profile.incarnation_id != o.profile_incarnation
        || profile.revision != o.profile_revision
        || profile.definition.storage_type != FileStorageType::S3
    {
        return Ok(None);
    }
    let tenant = &o.table.tenant;
    let Some(owned) = load_acl(selected, tenant, &o.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    let permitted = |check| acl.require_file_acl(&o.principal, tenant, &check).is_ok();
    if !["USAGE_STAGE", "READ_STAGE"].iter().all(|p| {
        permitted(FileAclCheck {
            object: FileAclObject::Stage,
            privilege: (*p).into(),
            catalog: Some(stage.catalog.clone()),
            schema: Some(stage.schema.clone()),
            name: Some(stage.name.clone()),
        })
    }) || !permitted(FileAclCheck {
        object: FileAclObject::StorageProfile,
        privilege: "READ_STORAGE_PROFILE".into(),
        catalog: None,
        schema: None,
        name: Some(o.profile.clone()),
    }) || acl.require_insert(&o.principal, &o.table).is_err()
        || !selected.lance_scope(&acl, &o.table, &o.principal, &["INSERT"])?
    {
        return Ok(None);
    }
    let target = import::Target {
        table: o.table.clone(),
        table_id: o.table_id,
        physical_table_id: o.physical_table_id.clone(),
        catalog_incarnation: o.catalog_incarnation.clone(),
        catalog_revision: o.catalog_revision,
    };
    Ok(lance(selected, &target, None)?.filter(|(_, version)| *version >= o.base_version))
}

fn lance(
    selected: &mut Selected<'_, '_>,
    o: &import::Target,
    dataset: Option<&str>,
) -> io::Result<Option<([u8; 32], u64)>> {
    let g = selected.generation;
    let Some(SourceCell::Head(head)) = selected.source(
        published::source_head_identity_key(g, &o.table, &o.catalog_incarnation).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(c)) =
        selected.catalog(catalog::catalog_current_key(g, &o.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if head.source.table_uuid().map_err(err)? != o.table_id
        || head.source.table_id != o.physical_table_id
        || head.source.table != o.table
        || head.source.deployment_revision != o.catalog_revision
        || head.source.deployment_incarnation != o.catalog_incarnation
        || dataset.is_some_and(|uri| uri != head.source.dataset_uri)
        || c.require_lance_source(
            &o.table,
            &o.catalog_incarnation,
            o.catalog_revision,
            &head.source.dataset_uri,
        )
        .is_err()
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some((
        head.source.stable_scope(&head.schema_sha256).map_err(err)?,
        head.version,
    )))
}

fn preparation(intent: &Intent) -> Option<&import::Preparation> {
    match &intent.change.as_ref()?.action {
        import::Action::Exact(_, _, proof) if proof.receipt_only() => None,
        import::Action::Reserve(task, _)
        | import::Action::Exact(task, ..)
        | import::Action::Transfer(task, ..)
        | import::Action::Record(task, ..)
        | import::Action::Redeem(task, _)
        | import::Action::Finish(task, import::Completion::Joined(_)) => Some(task),
        _ => None,
    }
}

fn qualified(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, [u8; 32], u64)>> {
    let Some(expiry) = (if let Some(owner) = intent.owner() {
        selected
            .ddl_owner(&owner, target, now)?
            .filter(|owned| match preparation(intent) {
                Some(task) => {
                    task.coordinator == owner.owner_id
                        && task.incarnation == owner.owner_incarnation
                        && task.fence == owner.fence as u64
                        && task.epoch == owned.execution_route.authority_epoch
                }
                None => true,
            })
            .map(|owned| owned.member_expires_at.min(owned.anchor.anchor.expires_at))
    } else {
        selected.coordinator_owner_purpose(
            intent.certificate,
            intent.enrollment,
            &intent.coordinator,
            &intent.incarnation,
            target,
            now,
            CoordinatorPurpose::NewQuery,
        )?
    }) else {
        return Ok(None);
    };
    Ok(current_scope(selected, &intent.original)?.map(|(scope, version)| (expiry, scope, version)))
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    request: &import::Request,
    target: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    match request {
        import::Request::Reader(q) => reader::authorize(selected, q, target, now, provider),
        import::Request::Retain(q) => {
            Ok(retained::select(selected, q, target, now, provider)?.map(|v| v.expiry))
        }
        import::Request::Directory(q) => directory::authorize(selected, q, target, now),
        import::Request::Copy(q) => Ok(copy::select(selected, q, target, now)?.map(|v| v.expiry)),
        import::Request::Mutation(intent) => {
            Ok(qualified(selected, intent, target, now)?.map(|(expiry, _, _)| expiry))
        }
        import::Request::Expire {
            certificate,
            enrollment,
            coordinator,
            incarnation,
            ..
        } => selected.coordinator_owner_purpose(
            *certificate,
            *enrollment,
            coordinator,
            incarnation,
            target,
            now,
            CoordinatorPurpose::NewQuery,
        ),
    }
}

fn current(selected: &mut Selected<'_, '_>, id: &[u8; 16]) -> io::Result<Observation> {
    let key = import::key(selected.generation, id).map_err(err)?;
    match selected.table_cell(key)? {
        Some((revision, SourceCell::StageImport(job))) => Ok(Some((revision, job))),
        Some((_, SourceCell::StageExpiration(v))) if v.closed => Ok(None),
        None => Ok(None),
        _ => Err(err("unexpected Stage request row")),
    }
}

pub(in crate::source) fn read(
    selected: &mut Selected<'_, '_>,
    q: &Query,
) -> io::Result<Option<FileRegistryObservation>> {
    q.validate().map_err(err)?;
    if !active_tenant_member(selected, &q.tenant, &q.principal)? {
        return Ok(None);
    }
    let row = current(selected, &q.import_id)?;
    if let Some((_, job)) = &row {
        let o = &job.original;
        if o.table.tenant != q.tenant
            || o.principal != q.principal
            || current_scope(selected, o)?.is_none_or(|(scope, _)| scope != job.stable_scope)
        {
            return Ok(None);
        }
    }
    if let Some((revision, job)) = row {
        let entries = if job.original.exact {
            exact::progress(selected, &job)?
        } else {
            publication::roster(selected, &job)?
                .into_iter()
                .map(|v| (v.ordinal, v.evidence.capability.map(|_| v.evidence.content)))
                .collect()
        };
        return Ok(
            (!selected.exhausted).then_some(FileRegistryObservation::StageProgress(
                revision, job, entries,
            )),
        );
    }
    Ok((!selected.exhausted).then_some(FileRegistryObservation::StageImport(None)))
}

fn transition(
    row: Observation,
    i: &Intent,
    scope: [u8; 32],
    version: u64,
    now: InstantValue,
) -> Result<Box<Job>, PlanError> {
    if i.change.as_ref().is_some_and(|step| step.fence == 0) {
        return intake::append(row, i, scope, version, now);
    }
    match row {
        None if i.change.is_none() && i.expected == 0 && i.original.base_version == version => {
            Ok(Box::new(Job {
                original: i.original.clone(),
                stable_scope: scope,
                cancelled: false,
                progress: Default::default(),
            }))
        }
        Some((revision, mut existing))
            if i.expected == revision
                && existing.original == i.original
                && existing.stable_scope == scope
                && existing.progress.intake.is_none()
                && !existing.progress.aborted
                && (!existing.progress.lifecycle.terminal()
                    || i.change
                        .as_ref()
                        .is_some_and(|c| matches!(c.action, import::Action::Retire(..)))) =>
        {
            if let Some(step) = &i.change {
                work::advance(&mut existing, &step.action, now)?;
            } else if !existing.cancelled {
                existing.cancelled = true;
            } else {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
            }
            Ok(existing)
        }
        _ => Err(PlanError::Rejected(SourceAuthorityRejection::Conflict)),
    }
}

impl Transition<'_> {
    pub(super) fn stage_import(
        &mut self,
        selected: &mut Selected<'_, '_>,
        request: &import::Request,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let change = match request {
            import::Request::Reader(q) => return self.stage_reader(selected, q, request),
            import::Request::Retain(q) => return self.retain_stage(selected, q, request),
            import::Request::Directory(q) => return self.directory(selected, q, request),
            import::Request::Copy(q) => return self.copy_source(selected, q, request),
            import::Request::Mutation(i) => {
                let Some((_, scope, version)) =
                    qualified(selected, i, &cmd.route, cmd.observed_at)?
                else {
                    return Err(PlanError::Denied);
                };
                Some((i, scope, version))
            }
            import::Request::Expire { .. } => {
                authorize(
                    selected,
                    request,
                    &cmd.route,
                    cmd.observed_at,
                    self.provider,
                )?
                .ok_or(PlanError::Denied)?;
                None
            }
        };
        if let Some(receipt) = self.admit(selected)? {
            if receipt.operation_id != cmd.operation_id
                || receipt.intent_sha256 != cmd.intent_sha256
                || receipt.absolute_deadline != cmd.absolute_deadline
                || cmd.intent.require_outcome(&receipt.outcome).is_err()
            {
                return Err(PlanError::Denied);
            }
            return Ok(Mutation {
                changes: vec![],
                receipt,
                entered_now: false,
            });
        }
        let Some((i, scope, version)) = change else {
            return intake::expire(selected, cmd, request, self.applied.index);
        };
        let id = &i.original.import_id;
        let row = current(selected, id)?;
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let applied_revision = self.applied.index;
        let job = transition(row.clone(), i, scope, version, cmd.observed_at)?;
        if let Err(cause) = SourceCell::StageImport(job.clone()).encode(applied_revision) {
            return if matches!(cause, meta_protocol::storage::CodecError::Bounds) {
                Err(PlanError::Rejected(SourceAuthorityRejection::Capacity))
            } else {
                Err(err(cause).into())
            };
        }
        let before = row.map(|(revision, job)| work::Row(revision, job));
        let after = work::Row(applied_revision, job);
        let Some(mut changes) =
            selected.plan_row(before.as_ref(), Some(&after), applied_revision)?
        else {
            return Err(PlanError::Rejected(if selected.exhausted {
                SourceAuthorityRejection::Capacity
            } else {
                SourceAuthorityRejection::Conflict
            }));
        };
        if let Some(step) = &i.change {
            if step.fence != 0 {
                publication::require_action(
                    selected,
                    &before.as_ref().ok_or(PlanError::Denied)?.1,
                    &step.action,
                    version,
                    cmd.observed_at,
                )?;
                Self::transfer_receipt_budget(selected)?;
            }
            match &step.action {
                import::Action::Retire(id, digest) => {
                    if let Some(marker) =
                        exact::retire(selected, &after.1, *id, *digest, applied_revision)?
                    {
                        changes.push(marker);
                    }
                }
                import::Action::Freeze(f) => {
                    changes.push(exact::freeze(selected, &after.1, f, applied_revision)?)
                }
                import::Action::Start => {
                    changes.push(child_edge(selected, &after.1, i, applied_revision)?);
                }
                import::Action::NativeClaim(claim) => {
                    if after
                        .1
                        .progress
                        .lifecycle
                        .binding
                        .as_ref()
                        .is_none_or(|b| b.base != version)
                        || publication::child(
                            selected,
                            &before.as_ref().ok_or(PlanError::Denied)?.1,
                            cmd.observed_at,
                        )? != Some(import::Child::Missing)
                        || !native_worker(selected, claim, &cmd.route, cmd.observed_at)?
                        || exact::native_projection(selected, &after.1)? != claim.projection
                    {
                        return Err(PlanError::Denied);
                    }
                    changes.push(child_edge(selected, &after.1, i, applied_revision)?);
                }
                import::Action::AuthorizeNative(_) => {
                    let old = &before.as_ref().ok_or(PlanError::Denied)?.1;
                    let claim = old.progress.native.as_ref().ok_or(PlanError::Denied)?;
                    let binding = old
                        .progress
                        .lifecycle
                        .binding
                        .as_ref()
                        .ok_or(PlanError::Denied)?;
                    let key =
                        import::child_key(selected.generation, &binding.child).map_err(err)?;
                    let Some(SourceCell::StageChild(edge)) = selected.source(key)? else {
                        return Err(PlanError::Denied);
                    };
                    let owner = i.owner().ok_or(PlanError::Denied)?;
                    if binding.base != version
                        || edge.parent != owner
                        || import::ChildOwner::selected(old, owner).map_err(err)? != *edge
                        || !native_worker(selected, claim, &cmd.route, cmd.observed_at)?
                        || publication::child(selected, old, cmd.observed_at)?
                            != Some(import::Child::Missing)
                        || !journal::stage::never_admitted(
                            selected,
                            &edge,
                            &old.original.principal,
                        )?
                    {
                        return Err(PlanError::Denied);
                    }
                }
                import::Action::FrozenRead(_) => {
                    let read = after
                        .1
                        .progress
                        .frozen_read
                        .as_ref()
                        .ok_or(PlanError::Denied)?;
                    let original = &read.issue;
                    let owner = i.owner().ok_or(PlanError::Denied)?;
                    let grant = selected
                        .ddl_owner(&owner, &cmd.route, cmd.observed_at)?
                        .ok_or(PlanError::Denied)?;
                    let now = i128::from(cmd.observed_at.epoch_second) * 1000
                        + i128::from(cmd.observed_at.nano / 1_000_000);
                    let end = grant.anchor.anchor.expires_at;
                    if owner.owner_id != original.coordinator
                        || owner.owner_incarnation != original.incarnation
                        || owner.fence as u64 != original.fence
                        || grant.execution_route.authority_epoch != original.epoch
                        || i128::from(original.deadline)
                            > i128::from(end.epoch_second) * 1000 + i128::from(end.nano / 1_000_000)
                        || i128::from(original.timestamp) > now
                        || i128::from(original.deadline) <= now
                    {
                        return Err(PlanError::Denied);
                    }
                    if !frozen_worker(selected, original, &cmd.route, cmd.observed_at)? {
                        return Err(PlanError::Denied);
                    }
                }
                import::Action::Reserve(task, _) => {
                    require_live(selected, task, &after.1, &cmd.route, cmd.observed_at)?;
                    let key = task.key(selected.generation).map_err(err)?;
                    if selected.source(key.clone())?.is_some() {
                        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
                    }
                    changes.push(Change::Put(
                        key,
                        SourceCell::StagePreparation(task.clone())
                            .encode(applied_revision)
                            .map_err(err)?,
                    ));
                }
                import::Action::Exact(task, ..)
                | import::Action::Transfer(task, ..)
                | import::Action::Record(task, ..)
                | import::Action::Redeem(task, _)
                | import::Action::Finish(task, _) => {
                    let key = task.key(selected.generation).map_err(err)?;
                    let Some(SourceCell::StagePreparation(mut active)) =
                        selected.source(key.clone())?
                    else {
                        return Err(PlanError::Denied);
                    };
                    if task != &active {
                        return Err(PlanError::Denied);
                    }
                    let old = &before.as_ref().ok_or(PlanError::Denied)?.1;
                    if let import::Action::Exact(_, nonce, proof) = &step.action {
                        changes.extend(exact::mutate(
                            selected,
                            old,
                            task,
                            proof,
                            *nonce,
                            applied_revision,
                        )?);
                    }
                    if let import::Action::Transfer(_, _, upload) = &step.action {
                        let page = copy_page(selected, old, task.ordinal)?;
                        if !page.entries.iter().any(|v| {
                            v.ordinal == upload.ordinal && v.evidence.content == upload.content
                        }) {
                            return Err(PlanError::Denied);
                        }
                    }
                    if let import::Action::Record(_, _, proof) = &step.action {
                        let mut page = copy_page(selected, old, task.ordinal)?;
                        let conflict = |_| PlanError::Rejected(SourceAuthorityRejection::Conflict);
                        page.record(task, proof).map_err(conflict)?;
                        page.require_job(&after.1).map_err(conflict)?;
                        let page_key = page.key(selected.generation).map_err(err)?;
                        let value = SourceCell::StageCopyPage(Box::new(page))
                            .encode(applied_revision)
                            .map_err(err)?;
                        changes.push(Change::Put(page_key, value));
                    }
                    if let import::Action::Finish(_, done) = &step.action {
                        if old.original.exact && after.1.progress.joined(task.ordinal) {
                            exact::require_join(selected, old, task, done)?;
                        }
                        if !old.original.exact && after.1.progress.joined(task.ordinal) {
                            copy_page(selected, old, task.ordinal)?
                                .require_join(task, done)
                                .map_err(|_| {
                                    PlanError::Rejected(SourceAuthorityRejection::Conflict)
                                })?;
                        }
                        active.completed = Some(done.clone());
                        changes.push(Change::Put(
                            key,
                            SourceCell::StagePreparation(active)
                                .encode(applied_revision)
                                .map_err(err)?,
                        ));
                    } else if matches!(&step.action,import::Action::Exact(_,_,proof) if proof.receipt_only())
                    {
                        // No new IO. Require a qualified current parent and an expired task or retired fence.
                        let now = cmd.observed_at;
                        if step.fence as u64 == task.fence
                            && i128::from(task.deadline)
                                > i128::from(now.epoch_second) * 1000
                                    + i128::from(now.nano / 1_000_000)
                        {
                            return Err(PlanError::Denied);
                        }
                    } else {
                        require_live(selected, task, &after.1, &cmd.route, cmd.observed_at)?;
                    }
                }
                _ => {}
            }
            if selected.exhausted {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
            }
        }
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::StageImport(i.digest().map_err(err)?),
            },
            entered_now: false,
        })
    }
}

fn copy_page(
    selected: &mut Selected<'_, '_>,
    job: &Job,
    ordinal: usize,
) -> Result<import::CopyPage, PlanError> {
    let index = (ordinal / import::PAGE_WIDTH) as u8;
    let blank = import::CopyPage::empty(job.original.import_id, index);
    let key = blank.key(selected.generation).map_err(err)?;
    let row = selected.source(key)?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    match row {
        None if !job.progress.pages().any(|p| p == index) => Ok(blank),
        Some(SourceCell::StageCopyPage(page)) if page.index == index => {
            page.require_job(job).map_err(err)?;
            Ok(*page)
        }
        _ => Err(err("missing or invalid Stage copy page").into()),
    }
}

fn child_edge(
    selected: &mut Selected<'_, '_>,
    job: &Job,
    i: &Intent,
    applied_revision: u64,
) -> Result<Change, PlanError> {
    let edge =
        import::ChildOwner::selected(job, i.owner().ok_or(PlanError::Denied)?).map_err(err)?;
    let key = edge.key(selected.generation).map_err(err)?;
    if selected.source(key.clone())?.is_some()
        || selected.admission(edge.child.as_bytes())?.is_some()
    {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
    }
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    Ok(Change::Put(
        key,
        SourceCell::StageChild(Box::new(edge))
            .encode(applied_revision)
            .map_err(err)?,
    ))
}
fn native_worker(
    s: &mut Selected<'_, '_>,
    claim: &import::NativeClaim,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<bool> {
    let Some((registry, _)) = s.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(false);
    };
    if registry.group_id != route.group_id
        || registry.cluster_incarnation != route.cluster_incarnation
    {
        return Ok(false);
    }
    Ok(s.registered_worker(&claim.identity(), now)?
        .is_some_and(|m| {
            m.expires_at > now
                && m.lifecycle == registry::WorkerLifecycle::Ready
                && claim.matches_worker(&m.registration)
        }))
}

fn frozen_worker(
    selected: &mut Selected<'_, '_>,
    issue: &import::FrozenIssue,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<bool> {
    let Some((registry, _)) = selected.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(false);
    };
    if registry.group_id != route.group_id
        || registry.cluster_incarnation != route.cluster_incarnation
    {
        return Ok(false);
    }
    Ok(selected
        .registered_worker(&issue.identity, now)?
        .is_some_and(|member| {
            member.expires_at > now
                && member.lifecycle == registry::WorkerLifecycle::Ready
                && issue.eligible(&member.registration)
        }))
}

// The lease, endpoint, parent and immutable source are selected before the
// same group commit. A prior journal event never authorizes a new HTTP send.
fn require_live(
    selected: &mut Selected<'_, '_>,
    task: &import::Preparation,
    job: &Job,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> Result<(), PlanError> {
    let size = task.require_manifest(job).map_err(|_| PlanError::Denied)?;
    let Some((registry, _)) = selected.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Err(PlanError::Denied);
    };
    if registry.group_id != route.group_id
        || registry.cluster_incarnation != route.cluster_incarnation
        || i128::from(task.deadline)
            <= i128::from(now.epoch_second) * 1000 + i128::from(now.nano / 1_000_000)
    {
        return Err(PlanError::Denied);
    }
    let Some(member) = selected.registered_worker(&task.identity, now)? else {
        return Err(PlanError::Denied);
    };
    if member.lifecycle != registry::WorkerLifecycle::Ready
        || member.expires_at <= now
        || !task.eligible(&job.original, &member.registration, size)
    {
        return Err(PlanError::Denied);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
