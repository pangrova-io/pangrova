// SPDX-License-Identifier: Apache-2.0
//! The private initialization and each unique index share one conditional batch.
//! A table head is never visible during preparation or independent observation.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::event::publication::{Action, Intent, Row},
    worker::WorkerLifecycle,
};

impl table::LogicalRow for Intent {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        let source = &self.original.source;
        vec![
            SourceCell::EventPublication(Row::Creation(Box::new(self.clone()))),
            SourceCell::EventPublication(Row::Root(Box::new(source.clone()))),
            SourceCell::EventPublication(Row::Table(Box::new(source.clone()))),
        ]
    }
}
pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let id = intent.owner.execution_id.as_bytes();
    let source = &intent.original.source;
    let t = &source.table;
    let Some(subject) = selected.subject(id)? else {
        return Ok(None);
    };
    if subject.query_operation_id != id
        || subject.tenant != t.tenant
        || subject.principal != intent.principal
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(mut auth) = statement::authorize(
        selected,
        &intent.owner,
        intent.acceptance,
        subject,
        intent.revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let Some(owned) = load_acl(selected, &t.tenant, &intent.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(grants) = owned
        .view(&refs)
        .scope_privileges(&intent.principal, &t.tenant)
    else {
        return Ok(None);
    };
    if grants
        .require(&t.catalog, Some(&t.schema), None, "CREATE_TABLE")
        .is_err()
        || !read::semantic::visible_catalog(selected, &t.tenant, &t.catalog)?
    {
        return Ok(None);
    }
    let g = selected.generation;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &t.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if catalog
        .require_lance_source(
            t,
            &source.deployment_incarnation,
            source.deployment_revision,
            &source.dataset_uri,
        )
        .is_err()
    {
        return Ok(None);
    }
    let Some((workers, _)) = selected.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(None);
    };
    if workers.group_id != route.group_id {
        return Ok(None);
    }
    let worker = match &intent.action {
        Action::Prepare => &intent.original.preparer.worker,
        Action::Observe(o) | Action::Adopt(o, _, _) => &o.observer.worker,
    };
    let Some(member) = selected.registered_worker_by_id(&worker.worker_id, now)? else {
        return Ok(None);
    };
    if member.lifecycle != WorkerLifecycle::Ready
        || member.fence.identity != *worker
        || member.registration.identity != *worker
        || member.expires_at <= now
        || selected.exhausted
    {
        return Ok(None);
    }
    auth.expires_at = Some(
        auth.expires_at
            .map_or(member.expires_at, |prior| prior.min(member.expires_at)),
    );
    Ok(Some(auth))
}
fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
impl Transition<'_> {
    pub(super) fn event_publication(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let key = intent.key(selected.generation).map_err(err)?;
        let prior = match selected.source(key)? {
            Some(SourceCell::EventPublication(Row::Creation(v))) => Some(v),
            None => None,
            _ => return Err(err("invalid event initialization record").into()),
        };
        if !intent.advances(prior.as_deref())
            || selected
                .source(
                    published::source_head_key(selected.generation, &intent.original.source)
                        .map_err(err)?,
                )?
                .is_some()
        {
            return Err(conflict());
        }
        let head = intent.head().map_err(err)?;
        let applied_revision = self.applied.index;
        let mut changes = selected
            .plan_row(prior.as_deref(), Some(intent), applied_revision)?
            .ok_or_else(conflict)?;
        if let Some(head) = head {
            changes.push(Change::Put(
                published::source_head_key(selected.generation, &head.source).map_err(err)?,
                SourceCell::EventHead(Box::new(head))
                    .encode(applied_revision)
                    .map_err(err)?,
            ));
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: matches!(intent.action, Action::Prepare | Action::Observe(_)),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::EventPublication(
                    intent
                        .operation_id()
                        .map_err(err)?
                        .as_slice()
                        .try_into()
                        .map_err(|_| err("invalid event operation"))?,
                ),
            },
        })
    }
}
