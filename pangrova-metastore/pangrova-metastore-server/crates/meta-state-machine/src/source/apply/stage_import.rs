// SPDX-License-Identifier: Apache-2.0
//! Persist a request, not a discovery result or a grant to publish files.
use super::*;
pub mod work;
use meta_protocol::{
    command::InstantValue,
    source::file::{
        import::{self, Intent, Job, Observation, Query, Submission},
        FileRegistryObservation, FileSpaceType, FileStorageType,
    },
};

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
        import::Action::Reserve(task) => Some(task),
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
    intent: &Intent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    Ok(qualified(selected, intent, target, now)?.map(|(expiry, _, _)| expiry))
}

fn current(selected: &mut Selected<'_, '_>, id: &[u8; 16]) -> io::Result<Observation> {
    let key = import::key(selected.generation, id).map_err(err)?;
    match selected.table_cell(key)? {
        Some((revision, SourceCell::StageImport(job))) => Ok(Some((revision, job))),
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
    Ok((!selected.exhausted).then_some(FileRegistryObservation::StageImport(row)))
}

fn transition(
    row: Observation,
    i: &Intent,
    scope: [u8; 32],
    version: u64,
    now: InstantValue,
) -> Result<Box<Job>, PlanError> {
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
                && !existing.progress.aborted =>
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
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, scope, version)) = qualified(selected, i, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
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
        if let Some(task) = preparation(i) {
            changes.push(reserve(
                selected,
                task,
                &after.1,
                &cmd.route,
                cmd.observed_at,
                applied_revision,
            )?);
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

// The lease, endpoint, parent and immutable source are selected before the
// same group commit. A prior journal event never authorizes a new HTTP send.
fn reserve(
    selected: &mut Selected<'_, '_>,
    task: &import::Preparation,
    job: &Job,
    route: &MetaScopeRoute,
    now: InstantValue,
    revision: u64,
) -> Result<Change, PlanError> {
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
    let key = task.key(selected.generation).map_err(err)?;
    if selected.source(key.clone())?.is_some() {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
    }
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    Ok(Change::Put(
        key,
        SourceCell::StagePreparation(Box::new(task.clone()))
            .encode(revision)
            .map_err(err)?,
    ))
}

#[cfg(test)]
mod tests;
