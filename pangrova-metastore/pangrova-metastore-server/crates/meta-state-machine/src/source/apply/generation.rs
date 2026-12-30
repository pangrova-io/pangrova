// SPDX-License-Identifier: Apache-2.0
//! Immutable generation submissions share the parent catalog transaction or
//! bind a separate authenticated SQL acceptance. No queue is written early.
mod control;
mod evidence;
pub(in crate::source) mod grant;
mod lease;
pub(in crate::source) mod multipart;
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::generation::{Cell, Intent, Submission},
};

struct Original(Vec<Cell>);
impl table::LogicalRow for Original {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        self.0
            .iter()
            .cloned()
            .map(|c| SourceCell::Generation(Box::new(c)))
            .collect()
    }
}

pub(in crate::source) fn authorized(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
) -> io::Result<bool> {
    let Some(roster) = load_acl(selected, &input.tenant, &input.principal)? else {
        return Ok(false);
    };
    let refs = roster.refs();
    let acl = roster.view(&refs);
    let Ok(grants) = acl.scope_privileges(&input.principal, &input.tenant) else {
        return Ok(false);
    };
    if selected.exhausted {
        return Ok(false);
    }
    Ok(input.permissions.iter().all(|a| {
        grants
            .require(&a.catalog, Some(&a.schema), Some(&a.table), &a.privilege)
            .is_ok()
    }))
}

pub(super) fn create(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    if !authorized(selected, input)? {
        return Err(PlanError::Denied);
    }
    let row = Original(input.records().map_err(err)?);
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    // Source receipt replay precedes this planner. A distinct operation must
    // not attach even byte-identical work to a second catalog object.
    let plan = selected.plan_row(None, Some(&row), revision)?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    plan.ok_or_else(conflict)
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let intent = match intent {
        Intent::Control(request) => return control::authorize(selected, request, route, now),
        Intent::Start(start) => start,
        Intent::Page(request)
        | Intent::Issue(request, _)
        | Intent::Complete(request, _)
        | Intent::Multipart(request, _)
        | Intent::Publish(request, _, _) => {
            return Ok(lease::authorize(selected, request, route, now)?.map(|v| v.0))
        }
    };
    let query = intent.owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    if subject.query_operation_id != query
        || subject.tenant != intent.submission.tenant
        || subject.principal != intent.submission.principal
        || subject.statement_sha256 != intent.statement_sha256().map_err(err)?
        || !authorized(selected, &intent.submission)?
    {
        return Ok(None);
    }
    statement::authorize(
        selected,
        &intent.owner,
        intent.acceptance,
        subject,
        intent.revision,
        route,
        now,
        provider,
    )
}
impl Transition<'_> {
    pub(super) fn generation(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let page = match intent {
            Intent::Start(_) | Intent::Control(_) => {
                authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?
                    .ok_or(PlanError::Denied)?;
                None
            }
            Intent::Page(request)
            | Intent::Issue(request, _)
            | Intent::Complete(request, _)
            | Intent::Multipart(request, _)
            | Intent::Publish(request, _, _) => Some(
                lease::authorize(selected, request, &cmd.route, cmd.observed_at)?
                    .ok_or(PlanError::Denied)?,
            ),
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let changes = match (intent, page) {
            (Intent::Control(request), None) => {
                control::plan(selected, request, cmd.observed_at, revision)?
            }
            (Intent::Start(start), None) => create(selected, &start.submission, revision)?,
            (
                Intent::Issue(request, _)
                | Intent::Complete(request, _)
                | Intent::Publish(request, _, _),
                Some((_, input, binding, acquired)),
            ) => evidence::plan(
                selected,
                request,
                intent,
                &input,
                binding,
                acquired,
                cmd.observed_at,
                &cmd.route,
                revision,
            )?,
            (Intent::Multipart(request, m), Some((_, _, binding, _))) => {
                multipart::plan(selected, request, m, binding, cmd.observed_at, revision)?
            }
            (Intent::Page(request), Some((_, input, binding, _))) => lease::plan(
                selected,
                request,
                &input,
                binding,
                cmd.observed_at,
                revision,
            )?,
            _ => return Err(PlanError::Denied),
        };
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::Generation(intent.digest().map_err(err)?),
            },
        })
    }
}
