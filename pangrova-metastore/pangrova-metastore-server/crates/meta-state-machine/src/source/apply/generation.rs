// SPDX-License-Identifier: Apache-2.0
//! Immutable generation submissions share the parent catalog transaction or
//! bind a separate authenticated SQL acceptance. No queue is written early.
pub(in crate::source) mod append;
pub(in crate::source) mod reader;
pub(in crate::source) mod native_reader;
mod control;
mod evidence;
pub(in crate::source) mod grant;
mod lease;
pub(in crate::source) use lease::{dataset_input, issued_task};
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
    if !may_observe(selected, input)? {
        return Ok(false);
    }
    if input
        .idempotency
        .starts_with(meta_protocol::source::generation::append::PREFIX)
    {
        let Some((_, c)) = append::read(selected, input)? else {
            return Ok(false);
        };
        let meta_protocol::source::generation::Record::AppendPin(pin) = c.record else {
            return Ok(false);
        };
        if pin.phase != 2 || !append::readable_origin(selected, input, &pin)? {
            return Ok(false);
        }
    }
    Ok(true)
}

// A by-id read can expose the frozen producer and a dispatch grant. Reopen
// the same Native index inputs (including generated models) as execution.
// The caller separately authenticates the append pin and its lifecycle.
pub(in crate::source) fn may_observe(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
) -> io::Result<bool> {
    Ok(permits(selected, input)? && super::indexing::native::current(selected, input, None)?)
}

pub(in crate::source) fn permits(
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
    if input
        .idempotency
        .starts_with(meta_protocol::source::generation::append::PREFIX)
    {
        return Err(PlanError::Denied);
    }
    if meta_protocol::source::indexing::native::is_index(input){return Err(PlanError::Denied);}
    create_original(selected, input, revision)
}

fn create_original(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    if !authorized(selected, input)? {
        return Err(PlanError::Denied);
    }
    insert_original(selected,input,revision)
}

// Exclusive caller: same original Index DDL apply also creates the binding at this revision.
// Its own binding cannot be read in the pre-transaction view.
pub(super) fn create_index(selected:&mut Selected<'_,'_>, input:&Submission,revision:u64)->Result<Vec<Change>,PlanError>{
    if !meta_protocol::source::indexing::native::is_index(input) || !permits(selected,input)? {return Err(PlanError::Denied);}
    insert_original(selected,input,revision)
}
fn insert_original(selected:&mut Selected<'_,'_>, input:&Submission,revision:u64)->Result<Vec<Change>,PlanError>{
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
        Intent::NativeIndexReader(x)=>return native_reader::access(selected,x,route,now,provider),
        Intent::GeneratedReader(x) => return reader::access(selected,x,route,now,provider),
        Intent::Control(request) => return control::authorize(selected, request, route, now),
        Intent::PrepareAppend(x) => {
            let Some((access, work, link)) = super::generated::authorize_original(
                selected,
                &x.principal,
                &x.origin.query,
                x.origin.proposal,
                route,
                now,
            )?
            else {
                return Ok(None);
            };
            return Ok(x
                .planned(link.generated_original().map_err(err)?, &work)
                .ok()
                .map(|_| access));
        }
        Intent::AppendHold(x) => return append::authorize_advance(selected, x, route, now),
        Intent::GeneratedAppend(build) => {
            let Some((access, work, link)) = super::generated::authorize_original(
                selected,
                &build.principal,
                &build.origin.query,
                build.origin.proposal,
                route,
                now,
            )?
            else {
                return Ok(None);
            };
            // A malformed/mismatched client proposal is a rejection, never a journal/apply error.
            if !build
                .matches(link.generated_original().map_err(err)?, &work)
                .unwrap_or(false)
                || !permits(selected, &build.submission)?
            {
                return Ok(None);
            }
            return Ok(Some(access));
        }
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
            Intent::NativeIndexReader(_) | Intent::GeneratedReader(_)
            | Intent::PrepareAppend(_)
            | Intent::AppendHold(_)
            | Intent::GeneratedAppend(_)
            | Intent::Start(_)
            | Intent::Control(_) => {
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
            (Intent::NativeIndexReader(x),None)=>native_reader::acquire(selected,x,revision,cmd.observed_at)?,
            (Intent::GeneratedReader(x),None)=>reader::acquire(selected,x,revision)?,
            (Intent::Control(request), None) => {
                control::plan(selected, request, cmd.observed_at, revision)?
            }
            (Intent::GeneratedAppend(build), None) => append::seed(selected, build, revision)?,
            (Intent::PrepareAppend(x), None) => append::prepare(selected, x, revision)?,
            (Intent::AppendHold(x), None) => append::advance(selected, x, cmd.observed_at, revision)?,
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
            entered_now: intent.enters_provider(),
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
