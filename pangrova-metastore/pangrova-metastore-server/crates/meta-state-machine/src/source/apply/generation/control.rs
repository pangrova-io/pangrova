// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{
    coordinator::CoordinatorPurpose,
    root::directory::EXECUTION_OWNER_SCOPE,
    source::generation::{
        control::{key, Action, Request, State},
        evidence::{evidence_key, publication_key},
        lease::{lease_key, progress_key},
        Binding, Record,
    },
};

pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    request: &Request,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<SourceAuthorization>> {
    if !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)? {
        return Ok(None);
    }
    let Some(current) =
        selected.ddl_owner_purpose(&request.owner, route, now, CoordinatorPurpose::NewQuery)?
    else {
        return Ok(None);
    };
    Ok(Some(SourceAuthorization {
        expires_at: Some(
            current
                .member_expires_at
                .min(current.anchor.anchor.expires_at),
        ),
    }))
}

pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    request: &Request,
    now: InstantValue,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let full = || PlanError::Rejected(SourceAuthorityRejection::Capacity);
    let t = &request.tenant;
    let j = &request.job;
    let g = selected.generation;
    let bytes = crate::source::generation::original(selected, t, j)?.ok_or_else(conflict)?;
    let binding = Binding {
        tenant: t.clone(),
        job: j.clone(),
        digest: request.original,
        total: bytes.len() as u32,
    };
    let input = binding.decode(&bytes).map_err(|_| conflict())?;
    if selected
        .source(publication_key(g, t, j).map_err(err)?)?
        .is_some()
    {
        return Err(conflict());
    }
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut returned = 0;
    if let Some(row) = selected.source(key(g, t, j).map_err(err)?)? {
        let SourceCell::Generation(state) = row else {
            return Err(conflict());
        };
        let Record::Control(control) = &state.record else {
            return Err(conflict());
        };
        if state.binding != binding || control.at > now || control.after.is_none() {
            return Err(conflict());
        }
        returned = control.returned;
        old.push(*state);
    }
    let mut failure=None;
    // Only an original Dataset page with no retry budget can turn a pre-send retry into failure.
    // Every sent task has an issuance marker and will be rejected by the failure transition.
    let action=match request.action {
        Action::Return{position,fence,epoch,..} if input.initial_pages().get(usize::from(position)).is_some_and(|p|p.attempts==1)
            && super::super::training::generated::can_fail_unissued(selected,&input,now)? => Action::Fail{position,fence,epoch},
        ref v => v.clone(),
    };
    let after = match action {
        Action::Cancel => None,
        Action::Fail{position,epoch,fence} => {
            if !super::super::training::generated::can_fail_unissued(selected,&input,now)?
                || !authorized(selected,&input)? {return Err(PlanError::Denied);}
            // Positive exact lease and affirmative absence of a sent command. A timeout or lost reply is not a failure.
            if selected.source(evidence_key(g,t,j,position).map_err(err)?)?.is_some(){return Err(conflict());}
            let Some(SourceCell::Generation(c))=selected.source(lease_key(g,t,j,position).map_err(err)?)? else{return Err(conflict());};
            if c.binding!=binding || !matches!(&c.record,Record::Leased(l) if l.position==position && l.owner==request.owner && l.epoch==epoch && l.fence==fence && l.until>now) {return Err(conflict());}
            let Some(SourceCell::Generation(pr))=selected.source(progress_key(g,t,j).map_err(err)?)? else{return Err(conflict());};
            let Record::Progress{claimed,total}=pr.record else{return Err(conflict())};
            if pr.binding!=binding || position>=claimed || usize::from(total)!=input.pages.len(){return Err(conflict());}
            let report=crate::source::generation::reported_progress(selected,&binding,&input,claimed)?;
            let count=report.map_or(0,|v|v.0);
            if count+1!=u32::from(claimed) || selected.exhausted{return Err(conflict());}
            failure=Some(meta_protocol::source::generation::control::Failure{position,fence,reported:u16::try_from(count).map_err(err)?});
            None
        },
        Action::Defer(until) => {
            if !authorized(selected, &input)? {
                return Err(PlanError::Denied);
            }
            if let Some(SourceCell::Generation(c)) =
                selected.source(progress_key(g, t, j).map_err(err)?)?
            {
                if !matches!(c.record,Record::Progress{claimed,total} if claimed<total) {
                    return Err(conflict());
                }
            }
            Some(until)
        }
        Action::Return {
            position,
            epoch,
            fence,
            after,
        } => {
            if !authorized(selected, &input)? {
                return Err(PlanError::Denied);
            }
            // A lost pre-send acknowledgement is not evidence of a failed dispatch.
            // Returning the unissued tail is safe only when no issued identity exists.
            if selected
                .source(evidence_key(g, t, j, position).map_err(err)?)?
                .is_some()
            {
                return Err(conflict());
            }
            let Some(SourceCell::Generation(c)) =
                selected.source(lease_key(g, t, j, position).map_err(err)?)?
            else {
                return Err(conflict());
            };
            if c.binding != binding
                || !matches!(&c.record,Record::Leased(l) if l.position==position && l.owner==request.owner && l.epoch==epoch && l.fence==fence)
            {
                return Err(conflict());
            }
            returned = revision;
            old.push(*c);
            let Some(SourceCell::Generation(marker)) =
                selected.source(progress_key(g, t, j).map_err(err)?)?
            else {
                return Err(conflict());
            };
            let total = input.initial_pages().len() as u16;
            if marker.binding != binding
                || marker.record
                    != (Record::Progress {
                        claimed: position + 1,
                        total,
                    })
            {
                return Err(conflict());
            }
            old.push(*marker);
            if position > 0 {
                new.push(Cell {
                    binding: binding.clone(),
                    record: Record::Progress {
                        claimed: position,
                        total,
                    },
                });
            }
            Some(after)
        }
    };
    if selected.exhausted {
        return Err(full());
    }
    new.push(Cell {
        binding,
        record: Record::Control(State {
            failure,
            at: now,
            after,
            returned,
            reason: request.reason,
        }),
    });
    // The cursor, lease and scheduling marker have independent revisions.
    // Compare each before-image separately and append to the same atomic batch.
    let mut changes = Vec::new();
    for cell in old {
        let key = cell.key(g).map_err(err)?;
        let mut after = None;
        for (i, value) in new.iter().enumerate() {
            if value.key(g).map_err(err)? == key {
                after = Some(Original(vec![new.remove(i)]));
                break;
            }
        }
        changes.extend(
            selected
                .plan_row(Some(&Original(vec![cell])), after.as_ref(), revision)?
                .ok_or_else(conflict)?,
        );
    }
    if !new.is_empty() {
        changes.extend(
            selected
                .plan_row(None, Some(&Original(new)), revision)?
                .ok_or_else(conflict)?,
        );
    }
    if selected.exhausted {
        return Err(full());
    }
    Ok(changes)
}
