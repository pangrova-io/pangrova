// SPDX-License-Identifier: Apache-2.0
//! Scalar work ownership is distinct from publication.
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::CoordinatorPurpose,
    source::indexing::{
        self,
        build::{Action, Build, Claim, Intent, Outcome},
    },
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    i: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(SourceAuthorization, Box<Build>)>> {
    let owner = &i.owner;
    let purpose = if i.action == Action::Release {
        CoordinatorPurpose::ExistingExecutionRead
    } else {
        CoordinatorPurpose::NewQuery
    };
    let Some(until) = selected.coordinator_owner_purpose(
        owner.certificate,
        owner.enrollment,
        &owner.coordinator,
        &owner.incarnation,
        route,
        now,
        purpose,
    )?
    else {
        return Ok(None);
    };
    let Some(SourceCell::IndexBuild(build)) =
        selected.source(i.id.key(selected.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    if build.id != i.id {
        return Err(err("wrong scalar index build"));
    }
    if i.action != Action::Release {
        let key = indexing::key(selected.generation, &build.target).map_err(err)?;
        let Some(SourceCell::Index(directory)) = selected.source(key)? else {
            return Ok(None);
        };
        if !build.matches(&directory)
            || !directory
                .rows
                .iter()
                .any(|r| r.identity.index_id == i.id.index && !r.identity.dropped)
        {
            return Ok(None);
        }
        let Some(current) = crate::source::table::identity::binding(
            selected,
            &build.target,
            &build.principal,
            true,
        )?
        else {
            return Ok(None);
        };
        if current.root_sha256 != build.root {
            return Ok(None);
        }
    }
    Ok((!selected.exhausted).then_some((
        SourceAuthorization {
            expires_at: Some(until),
        },
        build,
    )))
}

fn change(build: &mut Build, i: &Intent, now: InstantValue) -> bool {
    match (&mut build.claim, i.action) {
        (None, Action::Acquire) => {
            build.claim = Some(Claim {
                owner: i.owner.clone(),
                heartbeat: now,
            })
        }
        (Some(claim), Action::Heartbeat) if claim.owner == i.owner => {
            claim.heartbeat = claim.heartbeat.max(now)
        }
        (Some(claim), Action::Release) if claim.owner == i.owner => build.claim = None,
        (Some(claim), Action::Inspect) if claim.owner == i.owner => {}
        _ => return false,
    }
    true
}

impl Transition<'_> {
    pub(super) fn index_build(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, mut build)) = authorize(selected, i, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let accepted = change(&mut build, i, cmd.observed_at);
        let mut changes = Vec::new();
        let mut heartbeat = None;
        if accepted {
            heartbeat = build.claim.as_ref().map(|c| c.heartbeat);
            if i.action != Action::Inspect {
                changes.push(Change::Put(
                    i.id.key(selected.generation).map_err(err)?,
                    SourceCell::IndexBuild(build)
                        .encode(revision)
                        .map_err(err)?,
                ));
            }
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::IndexBuild(Outcome {
                    operation: i.digest().map_err(err)?,
                    accepted,
                    heartbeat,
                }),
            },
        })
    }
}
