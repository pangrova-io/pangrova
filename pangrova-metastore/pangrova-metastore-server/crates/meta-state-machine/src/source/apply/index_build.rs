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

/// An ordinary index holder is not automatically the installed native namespace writer.
pub(in crate::source) fn require_reference_writer(selected:&mut Selected<'_,'_>,i:&Intent,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<bool>{
    if !matches!(i.action,Action::StartReference(_)|Action::AckReference{..}|Action::VerifyReference(_)) {return Ok(true)}
    let g=selected.generation;
    let Some((_,SourceCell::IndexBuild(b)))=selected.table_cell::<SourceCell>(i.id.key(g).map_err(err)?)? else{return Ok(false);};
    let Some((_,SourceCell::IndexPin(pin)))=selected.table_cell::<SourceCell>(meta_protocol::source::indexing::pin::key(g,&i.id,&i.owner).map_err(err)?)? else{return Ok(false);};
    if b.id!=i.id || pin.id!=i.id || pin.owner!=i.owner || pin.phase!=meta_protocol::source::indexing::pin::Phase::Held{return Ok(false);}
    let Some(policy)=super::native_origin::current_for_reference(selected,route,now,provider,&b.target,&b.principal,pin.source.authorization_revision,pin.source.catalog_revision)? else{return Ok(false);};
    Ok(policy.body.writer.certificate_sha256==i.owner.certificate && policy.body.writer.enrollment_revision==i.owner.enrollment
       && !matches!(&i.action,Action::VerifyReference(w) if !w.selected(&policy)) && !selected.exhausted)
}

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
    let Some((build_revision,SourceCell::IndexBuild(build))) =
        selected.table_cell(i.id.key(selected.generation).map_err(err)?)?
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
            | Action::StartReference(_) | Action::AckReference{..} | Action::VerifyReference(_)
            | Action::StartObject(..)
            | Action::AckObject(..)
            | Action::SealObject(_)
            | Action::Seal(_)
            | Action::Heartbeat => {
                let key = indexing::pin::key(selected.generation, &i.id, &i.owner).map_err(err)?;
                match selected.table_cell::<SourceCell>(key)? {
                    Some((pin_cut,SourceCell::IndexPin(pin))) if pin.id == i.id && pin.owner == i.owner => {
                        if let Action::StartReference(d)=&i.action {
                            // Versioned protection of the selected original is a prerequisite, not selected from this draft.
                            // Historical detach has a separate publication/reader drain precondition; do not grant it here.
                            if !d.attach || build_revision!=d.claim_revision || pin_cut!=d.pin_revision
                                || pin.coverage.is_none() || pin.source.catalog_revision!=d.catalog_revision
                                || pin.source.authorization_revision!=d.authorization_revision || build.target.table_uuid!=d.table_uuid
                                || build.definition.snapshot.snapshot_id!=d.snapshot || build.definition.snapshot.head_revision>d.head_revision {
                                return Ok(None);
                            }
                        }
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
            if let Action::StartReference(d)=&i.action {
                if current.table!=d.root || current.roster.is_none() {return Ok(None)}
                let Some((table,grant))=crate::source::iceberg::index_reference::physical_base(selected,&build.target,&build.principal,
                    d.authorization_revision,d.catalog_revision)? else{return Ok(None)};
                if table.location!=d.root ||table.head_revision!=d.head_revision||table.metadata_location!=d.previous_uri ||grant.metadata!=d.previous ||grant.snapshot_id!=d.snapshot{return Ok(None)}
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

// This record is only transfer custody. It cannot change a table, prove an SDK read or grant cleanup.
fn reference(selected:&mut Selected<'_,'_>,build:&Build,i:&Intent,revision:u64,now:InstantValue)->Result<Option<Change>,PlanError>{
    use indexing::reference::{self,Transfer};
    if !build.claim.as_ref().is_some_and(|c|c.owner==i.owner){return Ok(None)}
    let attach=match &i.action{Action::StartReference(d)=>d.attach,Action::AckReference{attach,..}=>*attach,Action::VerifyReference(w)=>w.attach,_=>return Ok(None)};
    let key=reference::key(selected.generation,&i.id,&i.owner,attach).map_err(err)?;
    let old=selected.source(key.clone())?;
    let row=match (&i.action,old) {
        (Action::StartReference(d),None) if d.attach => Box::new(Transfer{id:i.id.clone(),owner:i.owner.clone(),draft:(**d).clone(),
            started_at:revision,acknowledged:None,verification:None,published:None}),
        (Action::VerifyReference(w),Some(SourceCell::IndexReference(mut row))) if row.id==i.id && row.owner==i.owner &&
            row.verification.is_none() && row.published.is_none() && w.matches(&row).map_err(err)? => {
            let g=selected.generation;
            if !matches!(selected.table_cell::<SourceCell>(i.id.key(g).map_err(err)?)?,Some((r,SourceCell::IndexBuild(_))) if r==row.draft.claim_revision) ||
                !matches!(selected.table_cell::<SourceCell>(indexing::pin::key(g,&i.id,&i.owner).map_err(err)?)?,Some((r,SourceCell::IndexPin(pin)))
                    if r==row.draft.pin_revision && pin.phase==indexing::pin::Phase::Held && pin.coverage.as_ref().is_some_and(|c|c.through>now)){return Ok(None)}
            row.verification=Some((revision,w.clone()));row
        }
        (Action::AckReference{draft,started_at,original,..},Some(SourceCell::IndexReference(mut row)))
            if row.id==i.id && row.owner==i.owner && row.started_at==*started_at && row.draft.digest().map_err(err)?==*draft
                && row.acknowledged.is_none() && row.draft.target.require_matches(original,reference::MAX).is_ok() => {
            row.acknowledge(revision,original.clone()).map_err(err)?;row
        }
        _ => return Ok(None),
    };
    Ok(Some(Change::Put(key,SourceCell::IndexReference(row).encode(revision).map_err(err)?)))
}

impl Transition<'_> {
    pub(super) fn index_build(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if let Action::CommittedText(v)=&i.action{return self.commit_native_text(selected,i,v);}
        if let Action::Retire(v)=&i.action {return self.retire_native_index(selected,i,v);}
        if !require_reference_writer(selected,i,&cmd.route,cmd.observed_at,self.provider)?{return Err(PlanError::Denied)}
        let Some((_, (mut build, successor))) = authorize(selected, i, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let mut changes = Vec::new();
        let accepted = match &i.action {
            Action::CommittedText(_)=>return Err(PlanError::Denied),
            Action::ReconcileCommit(_) => {
                let plan=successor.ok_or(PlanError::Denied)?;
                changes.extend(plan.changes(selected.generation,revision)?);
                true
            }
            Action::Reserve(_)
            | Action::StartReference(_) | Action::AckReference{..} | Action::VerifyReference(_)
            | Action::StartObject(..)
            | Action::AckObject(..)
            | Action::SealObject(_)
            | Action::Seal(_)
            | Action::ReservePin(_)
            | Action::HoldPin
            | Action::CoverPin(_)
            | Action::DrainPin => {
                let write = if matches!(&i.action,Action::StartReference(_) | Action::AckReference{..} | Action::VerifyReference(_)){
                    reference(selected,&build,i,revision,cmd.observed_at)?
                } else if matches!(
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
            if !matches!(i.action,Action::Inspect|Action::StartReference(_)|Action::AckReference{..}|Action::VerifyReference(_)) {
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
