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
) -> io::Result<Option<(SourceAuthorization, (Box<Build>, Option<super::index_rebuild::Successor>))>> {
    let owner = &i.owner;
    let closing = matches!(&i.action, Action::Release | Action::DrainPin);
    let purpose = if closing {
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
    if let Action::ReconcileCommit(proof) = &i.action {
        return Ok(super::index_rebuild::successor(selected,i,proof,&build,route,now,until)?
            .map(|(expires, next)|(SourceAuthorization{expires_at:Some(expires)},(build,Some(next)))));
    }
    let mut valid_through = until;
    if !closing {
        let Some(deadline)=super::index_rebuild::physical_term(selected,&build,owner,route,now,until)? else{return Ok(None);};
        valid_through=deadline;
    }
    if !closing {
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
        let pin = match &i.action {
            Action::ReservePin(source) => Some((source.clone(), None)),
            Action::HoldPin
            | Action::CoverPin(_)
            | Action::Reserve(_)
            | Action::StartObject(..)
            | Action::AckObject(..)
            | Action::SealObject(_)
            | Action::Seal(_)
            | Action::Heartbeat => {
                let key = indexing::pin::key(selected.generation, &i.id, &i.owner).map_err(err)?;
                match selected.source(key)? {
                    Some(SourceCell::IndexPin(pin)) if pin.id == i.id && pin.owner == i.owner => {
                        let phase = if matches!(&i.action, Action::HoldPin | Action::CoverPin(_)) {
                            indexing::pin::Phase::Reserved
                        } else {
                            indexing::pin::Phase::Held
                        };
                        if pin.phase != phase {
                            return Ok(None);
                        }
                        let coverage = match &i.action {
                            Action::CoverPin(proof) => Some(proof.clone()),
                            _ => pin.coverage,
                        };
                        Some((pin.source, coverage))
                    }
                    None if i.action == Action::Heartbeat => None,
                    _ => return Ok(None),
                }
            }
            _ => None,
        };
        if let Some((source, coverage)) = pin {
            if directory.revision != source.directory_revision
                || current.catalog_revision != source.catalog_revision
                || !directory.rows.iter().any(|r| {
                    !r.identity.dropped
                        && r.identity.index_id == i.id.index
                        && r.identity.generation == i.id.generation
                })
            {
                return Ok(None);
            }
            let Some(current) = super::index_publication::authorized_source(
                selected,
                &build,
                source.authorization_revision,
                source.catalog_revision,
                &source.physical,
                valid_through,
                now,
            )?
            else {
                return Ok(None);
            };
            let data = match &i.action {
                Action::Reserve(slot)
                | Action::StartObject(slot, ..)
                | Action::AckObject(slot, _) => Some(&slot.data),
                Action::Seal(mapping) | Action::SealObject(mapping) => Some(&mapping.data),
                _ => None,
            };
            if data.is_some_and(|path| !current.data.contains(path)) {
                return Ok(None);
            }
            let roster = current.roster;
            let expires = current.expires;
            if let Action::StartObject(slot, route, target) = &i.action {
                if roster.is_none()
                    || !route.authorizes(&current.table, &current.metadata, &slot.artifact, target)
                {
                    return Ok(None);
                }
            }
            if !matches!(&i.action, Action::ReservePin(_)) && roster.is_some() != coverage.is_some()
            {
                return Ok(None);
            }
            valid_through = expires;
            if let Some(proof) = coverage {
                if Some(proof.roster) != roster || proof.through <= now {
                    return Ok(None);
                }
                valid_through = valid_through.min(proof.through);
            }
        }
    }
    Ok((!selected.exhausted).then_some((
        SourceAuthorization {
            expires_at: Some(valid_through),
        },
        (build,None),
    )))
}

fn change(build: &mut Build, i: &Intent, now: InstantValue) -> bool {
    match (&mut build.claim, &i.action) {
        (None, Action::Acquire) => {
            build.claim = Some(Claim {
                owner: i.owner.clone(),
                heartbeat: now,
                reserved: 0,
                sealed: 0,
                last_object: None,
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

// The per-file reservation and the counters on the original claim advance in one Raft command.
fn artifact(
    selected: &mut Selected<'_, '_>,
    build: &mut Build,
    i: &Intent,
    revision: u64,
    now: InstantValue,
) -> Result<Option<Change>, PlanError> {
    use meta_protocol::source::indexing::custody::{self, Artifact, Slot};
    let slot = match &i.action {
        Action::Reserve(slot) | Action::StartObject(slot, ..) | Action::AckObject(slot, _) => {
            slot.clone()
        }
        Action::Seal(mapping) | Action::SealObject(mapping) => Slot::of(mapping),
        _ => return Ok(None),
    };
    if !slot.in_attempt(build, &i.owner) {
        return Ok(None);
    }
    let Some(claim) = &mut build.claim else {
        return Ok(None);
    };
    if claim.owner != i.owner {
        return Ok(None);
    }
    let key = custody::key(selected.generation, &i.id, &i.owner, slot.sequence).map_err(err)?;
    let existing = selected.source(key.clone())?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let row = match (&i.action, existing) {
        (Action::Reserve(_), None)
            if u64::from(claim.reserved) == slot.sequence
                && claim
                    .last_object
                    .is_none_or(|prior| slot.object_id() > prior) =>
        {
            claim.reserved += 1;
            claim.last_object = Some(slot.object_id());
            Artifact {
                id: i.id.clone(),
                owner: i.owner.clone(),
                slot,
                sealed: None,
                started: None,
            }
        }
        (Action::StartObject(_, _, target), Some(SourceCell::IndexArtifact(mut a)))
            if a.id == i.id
                && a.owner == i.owner
                && a.slot == slot
                && a.sealed.is_none()
                && a.started.is_none()
                && u64::from(claim.sealed) == slot.sequence
                && claim.sealed < claim.reserved =>
        {
            a.started = Some(indexing::remote::Started {
                target: target.clone(),
                original: None,
            });
            *a
        }
        (Action::AckObject(_, original), Some(SourceCell::IndexArtifact(mut a)))
            if a.id == i.id
                && a.owner == i.owner
                && a.slot == slot
                && a.sealed.is_none()
                && u64::from(claim.sealed) == slot.sequence
                && claim.sealed < claim.reserved =>
        {
            let Some(started) = a.started.as_mut() else {
                return Ok(None);
            };
            if started.original.is_some()
                || started
                    .target
                    .require_matches(original, indexing::remote::MAX_BYTES)
                    .is_err()
            {
                return Ok(None);
            }
            started.original = Some(original.clone());
            *a
        }
        (
            Action::Seal(mapping) | Action::SealObject(mapping),
            Some(SourceCell::IndexArtifact(mut a)),
        ) if u64::from(claim.sealed) == slot.sequence
            && claim.sealed < claim.reserved
            && a.id == i.id
            && a.owner == i.owner
            && a.slot == slot
            && a.sealed.is_none()
            && a.started.as_ref().and_then(|s| s.original.as_ref())
                == mapping.original.as_ref()
            && mapping.original.is_some() == indexing::remote::remote(&slot.artifact)
            && mapping.snapshot == build.definition.snapshot.snapshot_id.to_string() =>
        {
            claim.sealed += 1;
            a.sealed = Some(mapping.clone());
            *a
        }
        _ => return Ok(None),
    };
    claim.heartbeat = claim.heartbeat.max(now);
    Ok(Some(Change::Put(
        key,
        SourceCell::IndexArtifact(Box::new(row))
            .encode(revision)
            .map_err(err)?,
    )))
}

fn pin(
    selected: &mut Selected<'_, '_>,
    build: &mut Build,
    i: &Intent,
    revision: u64,
    now: InstantValue,
) -> Result<Option<Change>, PlanError> {
    use indexing::pin::{Phase, Pin};
    let Some(claim) = &mut build.claim else {
        return Ok(None);
    };
    if claim.owner != i.owner {
        return Ok(None);
    }
    let key = indexing::pin::key(selected.generation, &i.id, &i.owner).map_err(err)?;
    let existing = selected.source(key.clone())?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let row = match (&i.action, existing) {
        (Action::ReservePin(source), None) if claim.reserved == 0 => Pin {
            id: i.id.clone(),
            owner: i.owner.clone(),
            source: source.clone(),
            phase: Phase::Reserved,
            coverage: None,
        },
        (Action::HoldPin, Some(SourceCell::IndexPin(mut row)))
            if row.id == i.id && row.owner == i.owner && row.phase == Phase::Reserved =>
        {
            row.phase = Phase::Held;
            *row
        }
        (Action::CoverPin(proof), Some(SourceCell::IndexPin(mut row)))
            if row.id == i.id && row.owner == i.owner && row.phase == Phase::Reserved =>
        {
            row.phase = Phase::Held;
            row.coverage = Some(proof.clone());
            *row
        }
        (Action::DrainPin, Some(SourceCell::IndexPin(mut row)))
            if row.id == i.id && row.owner == i.owner && row.phase == Phase::Held =>
        {
            row.phase = Phase::Drained;
            *row
        }
        _ => return Ok(None),
    };
    claim.heartbeat = claim.heartbeat.max(now);
    Ok(Some(Change::Put(
        key,
        SourceCell::IndexPin(Box::new(row))
            .encode(revision)
            .map_err(err)?,
    )))
}

impl Transition<'_> {
    pub(super) fn index_build(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, (mut build, successor))) = authorize(selected, i, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let mut changes = Vec::new();
        let accepted = match &i.action {
            Action::ReconcileCommit(_) => {
                let plan=successor.ok_or(PlanError::Denied)?;
                changes.extend(plan.changes(selected.generation,revision)?);
                true
            }
            Action::Reserve(_)
            | Action::StartObject(..)
            | Action::AckObject(..)
            | Action::SealObject(_)
            | Action::Seal(_)
            | Action::ReservePin(_)
            | Action::HoldPin
            | Action::CoverPin(_)
            | Action::DrainPin => {
                let write = if matches!(
                    &i.action,
                    Action::Reserve(_)
                        | Action::Seal(_)
                        | Action::StartObject(..)
                        | Action::AckObject(..)
                        | Action::SealObject(_)
                ) {
                    artifact(selected, &mut build, i, revision, cmd.observed_at)?
                } else {
                    pin(selected, &mut build, i, revision, cmd.observed_at)?
                };
                if let Some(output) = write {
                    changes.push(output);
                    true
                } else {
                    false
                }
            }
            _ => change(&mut build, i, cmd.observed_at),
        };
        let mut heartbeat = None;
        if accepted && !matches!(i.action,Action::ReconcileCommit(_)) {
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
