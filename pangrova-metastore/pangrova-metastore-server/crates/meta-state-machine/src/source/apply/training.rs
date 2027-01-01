// SPDX-License-Identifier: Apache-2.0
//! Dataset declaration, publication intent and each hold share one revision.
mod lineage;
mod history;
pub(in crate::source) use history::{history_metadata, retained_event};
pub(in crate::source) mod ordinary_iceberg;
pub(in crate::source) mod generated;
mod retention;
use super::*;
use crate::source::table::LogicalRow;
use meta_protocol::{
    command::InstantValue,
    source::training::{self, Cell, Command, Control, Key, Row, Selection},
    storage::PersistedStoredMembership,
};

impl LogicalRow for Row {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        std::iter::once(Cell::Version(self.clone()))
            .chain(self.revision_indexes())
            .map(|c| SourceCell::TrainingDataset(Box::new(c)))
            .collect()
    }
}
// Immutable reservation rows retain their admission revision. Replaying an ACK must not
// rewrite every previous handoff as the number of reclaimed objects grows.
struct Reservation(Cell);
impl LogicalRow for Reservation {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        vec![SourceCell::TrainingDataset(Box::new(self.0.clone()))]
    }
}

pub(super) fn lookup(selected: &mut Selected<'_, '_>, key: &Key) -> io::Result<Option<(u64, Row)>> {
    let encoded = key.key(selected.generation).map_err(err)?;
    match selected.table_cell::<SourceCell>(encoded)? {
        None => Ok(None),
        Some((revision, SourceCell::TrainingDataset(row))) => match *row {
            Cell::Version(v) => {
                for index in v.lance_owners() {
                    let k = index.key(selected.generation).map_err(err)?;
                    let observed = selected.table_cell::<SourceCell>(k)?;
                    if selected.exhausted {
                        return Ok(None);
                    }
                    if observed != Some((revision, SourceCell::TrainingDataset(Box::new(index)))) {
                        return Err(err("Lance Dataset owner differs from the original hold"));
                    }
                }
                Ok(Some((revision, v)))
            }
            _ => Err(err("invalid Training Dataset primary")),
        },
        _ => Err(err("invalid Training Dataset key")),
    }
}

/// Revalidate an observed Dataset against the job that owns the export at this same cut.
pub(in crate::source) fn owns_export(
    selected: &mut Selected<'_, '_>, row: &Row, revision: u64,
) -> io::Result<bool> {
    if row.control.job.is_empty() {
        return Ok(false);
    }
    let index = Cell::Job(row.id.clone(), row.control.job.clone());
    let key = index.key(selected.generation).map_err(err)?;
    let observed = selected.table_cell::<SourceCell>(key)?;
    Ok(!selected.exhausted && observed == Some((revision, SourceCell::TrainingDataset(Box::new(index)))))
}

mod ancestor;
pub use ancestor::read_original_dataset_ancestor;

pub fn read_training_dataset(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    key: &Selection,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Option<training::Observation>>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let row = match key {
        Selection::Exact(k) | Selection::PhysicalSnapshot(k) => lookup(&mut selected, k)?,
        Selection::Next(after) => {
            let prefix = training::prefix(generation, 1).map_err(err)?;
            let cursor = after
                .as_ref()
                .map(|k| k.key(generation))
                .transpose()
                .map_err(err)?;
            let mut found = None;
            selected.table_range_after::<SourceCell>(
                &prefix,
                cursor.as_deref(),
                1,
                |_, page| {
                    for (revision, c) in page.rows {
                        let SourceCell::TrainingDataset(cell) = c else {
                            return Err(err("invalid Training Dataset scan"));
                        };
                        let Cell::Version(v) = *cell else {
                            return Err(err("invalid Training Dataset primary"));
                        };
                        found = Some((revision, v));
                    }
                    Ok(())
                },
            )?;
            found
        }
        Selection::Read(_) | Selection::Job(..) | Selection::PaimonOwner(_) => {
            match selected.table_cell::<SourceCell>(key.key(generation).map_err(err)?)? {
                None => None,
                Some((revision, SourceCell::TrainingDataset(cell))) => {
                    let (Cell::Read(k, _) | Cell::Job(k, _) | Cell::PaimonOwner(k, _)) = cell.as_ref() else {
                        return Err(err("invalid Dataset index"));
                    };
                    match lookup(&mut selected, k)? {
                        Some((v, row))
                            if revision == v && row.revision_indexes().contains(&cell) =>
                        {
                            Some((v, row))
                        }
                        _ if selected.exhausted => None,
                        _ => return Err(err("orphan Dataset index")),
                    }
                }
                _ => return Err(err("invalid Dataset index")),
            }
        }
    };
    let mut authorized = false;
    let lineage_available = match (key, &row) {
        (Selection::Exact(_), Some((_, record))) => lineage::available(&mut selected, record, now)?,
        _ => false,
    };
    let physical_read_authorized = match (key, &row) {
        (Selection::PhysicalSnapshot(_), Some((_, record))) => physical_read(&mut selected, record, now)?,
        _ => false,
    };
    let disposition = match (key,&row) {
        (Selection::Exact(_),Some((revision,record))) if record.control.stage >= 5
            && owns_export(&mut selected,record,*revision)? => retention::disposition(&mut selected,record)?,
        _=>retention::Export::Waiting,
    };
    let (cancelled_receipt_count,failed_receipt_count,published_export_drained)=match disposition{
        retention::Export::Waiting=>(None,None,false),
        retention::Export::Published=>(None,None,true),
        retention::Export::Cancelled(n)=>(Some(n),None,false),
        retention::Export::Failed(n)=>(None,Some(n),false),
    };
    let mut retired = false;
    if let (Selection::Read(id), Some((_, record))) = (key, &row) {
        let lease = record
            .control
            .reads
            .iter()
            .find(|l| &l.id == id)
            .ok_or_else(|| err("orphan read"))?;
        authorized = read_authorized(&mut selected, record, lease, now)?;
        retired = selected
            .execution_anchor(id, |_| true)?
            .is_some_and(|(_, a)| a.retired);
    }
    let Some(AclCell::AuthorizationRevision(authorization)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    Ok((!selected.exhausted)
        .then_some(row.map(|(revision, row)| training::Observation {
            revision,
            row,
            read_authorized: authorized,
            execution_retired: retired,
            authorization_revision: authorization,
            lineage_available,
            physical_read_authorized,
            cancelled_receipt_count,failed_receipt_count,published_export_drained,
        })))
}

// An identity or an immutable bundle is not a grant. Use precisely the selected
// snapshot owner and retained-source predicates evaluated by a publication CAS.
pub(super) fn physical_read(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    now: InstantValue,
) -> io::Result<bool> {
    if row.control.stage != 1 || row.expires <= now || row.holds.is_empty()
        || row.holds.iter().any(|hold| hold.phase != 3)
    {
        return Ok(false);
    }
    let id = &row.id;
    let Some(owner) = load_acl(selected, &id.tenant, &row.principal)? else {
        return Ok(false);
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    let Ok(grants) = acl.scope_privileges(&row.principal, &id.tenant) else {
        return Ok(false);
    };
    Ok(grants.require(&id.catalog, Some(&id.schema), Some(&id.dataset), "ALTER").is_ok()
        && allowed(row, &grants)
        && media_authorized(selected, row, &acl)?
        && lineage::sources(selected, row, &acl, &grants)?
        && lineage::authorized(selected, row, &acl, now, false)?)
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Command,
    target: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    let Some(until) = selected.coordinator_owner_purpose(
        intent.certificate,
        intent.enrollment,
        &intent.coordinator,
        &intent.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let row = &intent.next;
    let key = &row.id;
    if intent.revision != 0
        && selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(
                intent.authorization_revision,
            ))
    {
        return Ok(None);
    }
    let mut publishing = false;
    let mut stopping = false;
    if let Some((revision, prior)) = lookup(selected, key)? {
        publishing = prior.control.stage == 0 && row.control.stage == 1;
        stopping = prior.control.stage < 5 && row.control.stage == 5;
        // Expiry and revocation may never block a strict close or retirement.
        let mut closing = prior.clone();
        let mut changed = 0;
        for lease in &mut closing.control.reads {
            if let Some(after) = row.control.reads.iter().find(|r| r.id == lease.id) {
                if after.status >= 2 && after.status > lease.status {
                    changed += 1;
                    lease.status = after.status
                }
            }
        }
        if revision == intent.revision && changed == 1 && &closing == row {
            return Ok(Some(until));
        }
    }
    // A requested retirement closes admission immediately. Releasing pins and
    // reserving objects remain fenced by the original trusted retention deadline.
    if row.control.stage >= 5 && row.expires > now && !stopping {
        return Ok(None);
    }
    let Some(owner) = load_acl(selected, &key.tenant, &row.principal)? else {
        return Ok(None);
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    let Ok(grants) = acl.scope_privileges(&row.principal, &key.tenant) else {
        return Ok(None);
    };
    let permission = if intent.revision == 0 {
        "CREATE_TABLE"
    } else {
        "ALTER"
    };
    if grants
        .require(
            &key.catalog,
            Some(&key.schema),
            Some(&key.dataset),
            permission,
        )
        .is_err()
    {
        return Ok(None);
    }
    let maintenance = row.control.stage >= 5;
    if !maintenance
        && (row.expires <= now || !allowed(row, &grants) || !media_authorized(selected, row, &acl)?
            || !lineage::sources_at(selected, row, &acl, &grants,Some((intent,target,now,provider)))?
            || !lineage::authorized(selected, row, &acl, now, publishing)?)
    {
        return Ok(None);
    }
    Ok((!selected.exhausted).then_some(if maintenance {
        until
    } else {
        until.min(row.expires)
    }))
}

fn allowed(row: &Row, grants: &meta_protocol::source::acl::ScopePrivileges<'_>) -> bool {
    row.holds.iter().all(|hold| {
        let mut parts = hold.source.split('.');
        let (Some(catalog), Some(schema), Some(table)) = (parts.next(), parts.next(), parts.next())
        else {
            return false;
        };
        grants
            .require(catalog, Some(schema), Some(table), "SELECT")
            .is_ok()
    })
}

/// Recheck each distinct Stage on the same apply view as the grant revision and Dataset CAS.
fn media_authorized(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    acl: &CurrentAcl<'_>,
) -> io::Result<bool> {
    stages_authorized(selected, row, acl, &row.principal)
}

fn stages_authorized(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    acl: &CurrentAcl<'_>,
    principal: &str,
) -> io::Result<bool> {
    use meta_protocol::source::file::{FileSpaceType, FileStorageType};

    let g = selected.generation;
    let permitted = |check| {
        acl.require_file_acl(principal, &row.id.tenant, &check)
            .is_ok()
    };
    for original in &row.control.stages {
        let Some(stage) = file::registry::by_id(g, &original.id, |k| selected.source(k))? else {
            return Ok(false);
        };
        if stage.space_type != FileSpaceType::Stage
            || !stage.external
            || stage.updated_at != original.updated_at
        {
            return Ok(false);
        }
        let Some(profile) =
            file::registry::current_profile(g, &stage.storage_profile, |k| selected.source(k))?
        else {
            return Ok(false);
        };
        if profile.incarnation_id != original.profile
            || profile.revision != original.revision
            || profile.definition.storage_type != FileStorageType::S3
            || !["USAGE_STAGE", "READ_STAGE"].iter().all(|privilege| {
                permitted(FileAclCheck {
                    object: FileAclObject::Stage,
                    privilege: (*privilege).into(),
                    catalog: Some(stage.catalog.clone()),
                    schema: Some(stage.schema.clone()),
                    name: Some(stage.name.clone()),
                })
            })
            || !permitted(FileAclCheck {
                object: FileAclObject::StorageProfile,
                privilege: "READ_STORAGE_PROFILE".into(),
                catalog: None,
                schema: None,
                name: Some(stage.storage_profile),
            })
        {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

pub(in crate::source) fn read_authorized(
    selected: &mut Selected<'_, '_>,
    new: &Row,
    value: &training::Lease,
    now: InstantValue,
) -> io::Result<bool> {
    if !matches!(new.control.stage, 1 | 3) || new.expires <= now || value.expires <= now {
        return Ok(false);
    }
    let Some(anchor) = selected.original_execution_anchor(
        &value.id,
        &value.owner,
        &value.incarnation,
        value.fence as i64,
    )?
    else {
        return Ok(false);
    };
    if anchor.anchor.expires_at <= now || anchor.query_tenant.as_deref() != Some(new.id.tenant.as_str()) {
        return Ok(false);
    }
    if !value.worker.is_empty() {
        let Some(member) = selected.registered_worker_by_id(&value.worker, now)? else {
            return Ok(false);
        };
        if member.lifecycle != meta_protocol::worker::WorkerLifecycle::Ready
            || member.expires_at <= now
            || member.fence.identity.incarnation_id != value.worker_incarnation
        {
            return Ok(false);
        }
    }
    let Some(owner) = load_acl(selected, &new.id.tenant, &value.principal)? else {
        return Ok(false);
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    let Ok(grants) = acl.scope_privileges(&value.principal, &new.id.tenant) else {
        return Ok(false);
    };
    if value.principal != new.principal
        || !allowed(new, &grants)
        || !media_authorized(selected, new, &acl)?
        || !lineage::sources(selected, new, &acl, &grants)?
        || !lineage::authorized(selected, new, &acl, now, false)?
        || grants
            .require(
                &new.id.catalog,
                Some(&new.id.schema),
                Some(&new.id.dataset),
                "ALTER",
            )
            .is_err()
    {
        return Ok(false);
    }
    Ok(!selected.exhausted)
}
fn leases(
    selected: &mut Selected<'_, '_>,
    old: &Row,
    new: &Row,
    mut drain: Option<&[u8]>,
    now: InstantValue,
) -> io::Result<bool> {
    let mut count = 0;
    let reads = &new.control.reads;
    for previous in &old.control.reads {
        let Some(current) = reads.iter().find(|v| v.id == previous.id) else {
            return Ok(false);
        };
        let mut expected = previous.clone();
        expected.status = current.status;
        if current != &expected
            || (current.status != previous.status
                && !matches!(
                    (previous.status, current.status),
                    (0, 1) | (0, 2) | (1, 2) | (2, 3)
                ))
        {
            return Ok(false);
        }
    }
    for value in reads {
        let before = old.control.reads.iter().find(|v| v.id == value.id);
        if before == Some(value) {
            continue;
        }
        count += 1;
        if count > 1 || before.is_none() && value.status != 0 {
            return Ok(false);
        }
        if value.status == 3 {
            if !super::dataset_flight::original_drained(selected,value)? {return Ok(false);}
            if !ordinary_iceberg::original_scan_drained(selected,old,value)? {return Ok(false);}
            if !super::lance_read_control::original_read_control_drained(selected.view,selected.generation,selected.previous,&value.id)? {return Ok(false);}
            if value.worker.is_empty() {
                if !selected
                    .execution_anchor(&value.id, |_| true)?
                    .is_some_and(|(_, a)| a.retired)
                {
                    return Ok(false);
                }
            } else if !drain.take().is_some_and(|proof| value.accepts_drain(proof)) {
                return Ok(false);
            }
        } else if value.status < 2 && !read_authorized(selected, new, value, now)? {
            return Ok(false);
        }
    }
    Ok(drain.is_none() && !selected.exhausted)
}

/// One ordering for media pins and irreversible exact-version handoff.
/// A handoff requires an empty pin range and persists after retirement so
/// a delayed publisher cannot revive a removed revision.
fn custody(selected: &mut Selected<'_, '_>, old: &Control, new: &Control) -> io::Result<bool> {
    if old.stages != new.stages
        && new.stage != 6
        && (old.stage != 0
            || new.stage > 1
            || old.records == new.records
            || old.stages.iter().any(|item| !new.stages.contains(item)))
    {
        return Ok(false);
    }
    if old.pins == new.pins && old.reservations == new.reservations {
        return Ok(true);
    }
    if old.records == new.records || old.reads != new.reads {
        return Ok(false);
    }
    if old.pins != new.pins {
        if new.stage == 6 {
            return Ok(old.stage == 5
                && new.pins.is_empty()
                && old.reservations == new.reservations);
        }
        if old.stage != 0
            || new.stage > 1
            || old
                .pins
                .iter()
                .any(|id| new.pins.binary_search(id).is_err())
        {
            return Ok(false);
        }
        for id in &new.pins {
            if old.pins.binary_search(id).is_ok() {
                continue;
            }
            let key = training::reservation_key(selected.generation, id).map_err(err)?;
            if selected.table_cell::<SourceCell>(key)?.is_some() {
                return Ok(false);
            }
        }
    }
    if old.reservations != new.reservations {
        if old.stage != 5
            || new.stage != 5
            || new.reservations.len() != old.reservations.len() + 1
            || old.reads.iter().any(|v| v.status != 3)
            || old
                .reservations
                .iter()
                .any(|id| new.reservations.binary_search(id).is_err())
        {
            return Ok(false);
        }
        let added = new
            .reservations
            .iter()
            .find(|id| old.reservations.binary_search(id).is_err())
            .ok_or_else(|| err("missing new object reservation"))?;
        let prefix = training::pin_prefix(selected.generation, added).map_err(err)?;
        let mut busy = false;
        selected.table_range_after::<SourceCell>(&prefix, None, 1, |_, page| {
            busy = !page.rows.is_empty();
            Ok(())
        })?;
        if busy {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

// None is a conflict. Only a fresh INTENDED -> ENTERED transition grants external I/O.
fn advance(previous: Option<&(u64, Row)>, cmd: &Command) -> Option<bool> {
    let row = &cmd.next;
    let Some((revision, old)) = previous else {
        return (cmd.revision == 0
            && row.intent.is_empty()
            && row.control == Control::default()
            && cmd.build.is_none()
            && cmd.drain.is_none())
        .then_some(false);
    };
    if cmd.revision != *revision
        || row.id != old.id
        || row.document != old.document
        || row.principal != old.principal
        || row.expires != old.expires
        || row.holds.is_empty()
        || row.holds.len() != old.holds.len()
    {
        return None;
    }
    let a = &old.control;
    let b = &row.control;
    if !lineage::transition(a, b) {
        return None;
    }
    if a != b {
        if row.intent != old.intent || row.holds != old.holds || a.stage == 6 {
            return None;
        }
        if a.media != b.media
            && (a.stage != 0
                || b.stage != 0
                || !old.intent.is_empty()
                || !b.media.starts_with(&a.media)
                || a.media.len() % 8 != 0
                || b.media.len() > a.media.len() + 8
                || b.records == a.records)
        {
            return None;
        }
        let building = (a.stage, b.stage) == (0, 2);
        if building != cmd.build.is_some() || !building && a.job != b.job {
            return None;
        }
        if a.stage != b.stage
            && (!matches!(
                (a.stage, b.stage),
                (0, 1 | 2) | (2, 3 | 4) | (0..=4, 5) | (5, 6)
            ) || a.reads != b.reads)
        {
            return None;
        }
        return Some(false);
    }
    if cmd.build.is_some() || a.stage != 0 || row.intent.is_empty() {
        return None;
    }
    let reserve = old.intent.is_empty();
    if !reserve && old.intent != row.intent {
        return None;
    }
    let mut entered = None;
    for (a, b) in old.holds.iter().zip(&row.holds) {
        // An ordinary S3 hold can enter physical custody in this very commit. The
        // qualifier must prove the original publication before we install the index.
        let acquiring = !reserve && (a.phase, b.phase) == (1, 3)
            && b.lance.as_ref().is_some_and(|l| l.co_located);
        let mut expected = a.clone();
        expected.phase = b.phase;
        if acquiring {
            let original = expected.lance.as_mut()?;
            if original.co_located || training::history::is_history(row) {
                return None;
            }
            original.co_located = true;
        }
        if expected != *b {
            return None;
        }
        if reserve {
            if b.phase != 1 {
                return None;
            }
        } else if a.phase != b.phase {
            // In particular an unresolved external effect may never turn into a local pin.
            let valid = if acquiring || training::history::is_history(row) {
                (a.phase, b.phase) == (1, 3)
            } else {
                matches!((a.phase, b.phase), (1, 2) | (2, 3))
            };
            if entered.is_some() || !valid {
                return None;
            }
            entered = Some(b.phase == 2);
        }
    }
    if reserve {
        Some(false)
    } else {
        entered
    }
}

impl Transition<'_> {
    pub(super) fn training_dataset(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let old = lookup(selected, &intent.next.id)?;
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let entered_now = advance(old.as_ref(), intent).ok_or_else(conflict)?;
        let revision = self.applied.index;
        if let Some((before_revision, before)) = &old {
            for (prior, member) in before.holds.iter().zip(&intent.next.holds) {
                if !member.lance.as_ref().is_some_and(|h| h.co_located) {
                    continue;
                }
                let acquiring = prior.phase != member.phase;
                let publishing = before.control.stage == 0 && matches!(intent.next.control.stage, 1 | 2);
                // Publication consumes the already pinned input at stage 0. The proposed
                // export stage is not an independent privilege to read that input.
                let original = if acquiring { &intent.next } else { before };
                if (acquiring || publishing)
                    && !super::lance_declaration::dataset_pin(selected, original, member, cmd.observed_at)?
                {
                    return Err(if selected.exhausted {
                        PlanError::Rejected(SourceAuthorityRejection::Capacity)
                    } else {
                        PlanError::Denied
                    });
                }
            }
            if before.control.export_release_claimed && !intent.next.control.export_release_claimed {
                return Err(conflict());
            }
            let claiming = !before.control.export_release_claimed && intent.next.control.export_release_claimed;
            if claiming && (before.control.stage!=5 || intent.next.control.stage!=5 || before.control.job.is_empty()) {
                return Err(conflict());
            }
            let releasing = claiming || intent.next.control.stage == 6
                || before.control.reservations != intent.next.control.reservations;
            let blocked=if releasing && !before.control.job.is_empty() {
                !owns_export(selected, before, *before_revision)? || match retention::disposition(selected,before)? {
                    retention::Export::Waiting=>true,
                    // No terminal Native report exists for the failed rank. Its absent objects cannot be counted.
                    retention::Export::Failed(_)=>intent.next.control.stage==6,
                    _=>false,
                }
            } else {false};
            if blocked
            {
                return Err(if selected.exhausted {
                    PlanError::Rejected(SourceAuthorityRejection::Capacity)
                } else {
                    conflict()
                });
            }
            if !custody(selected, &before.control, &intent.next.control)? {
                return Err(if selected.exhausted {
                    PlanError::Rejected(SourceAuthorityRejection::Capacity)
                } else {
                    conflict()
                });
            }
            if !leases(selected, before, &intent.next, intent.drain.as_deref(), cmd.observed_at)? {
                return Err(PlanError::Denied);
            }
        }
        let mut changes = selected
            .plan_row(
                old.as_ref().map(|(_, row)| row),
                Some(&intent.next),
                revision,
            )?
            .ok_or_else(conflict)?;
        if old.is_none() {
            for h in intent.next.holds.iter().filter(|h| h.ordinary.is_some()) {
                let original = ordinary_iceberg::selected(selected, &intent.next, h, &intent.next.principal)?
                        .ok_or(PlanError::Denied)?.receipt;
                ordinary_iceberg::install(selected, &mut changes, original, revision)?;
            }
            let originals=generated::capture(selected,&intent.next)?;
            for original in originals {
                changes.extend(selected.plan_row(None,Some(&Reservation(Cell::IcebergOriginal(Box::new(original)))),revision)?.ok_or_else(conflict)?);
            }
        }
        if let Some((_, before)) = &old {
            if before.control.stage != 6 && intent.next.control.stage == 6 && before.holds.iter().any(|h| h.ordinary.is_some()) {
                ordinary_iceberg::release(selected, &mut changes, before, revision)?;
            }
            changes.extend(generated::transitions(selected,before,&intent.next,revision)?);
            for id in &intent.next.control.reservations {
                if before.control.reservations.binary_search(id).is_ok() {
                    continue;
                }
                let marker = Reservation(Cell::Reservation(intent.next.id.clone(), *id));
                changes.extend(
                    selected
                        .plan_row(None, Some(&marker), revision)?
                        .ok_or_else(conflict)?,
                );
            }
        }
        if let Some(input) = &intent.build {
            if !generated::selects_originals(&intent.next, &input.artifact, &input.permissions) {
                return Err(PlanError::Denied);
            }
            changes.extend(generation::create(selected, input, revision)?)
        }
        Ok(Mutation {
            changes,
            entered_now,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::TrainingDataset(
                    intent
                        .operation_id()
                        .map_err(err)?
                        .try_into()
                        .map_err(|_| err("invalid Training Dataset operation"))?,
                ),
            },
        })
    }
}

#[cfg(test)]
mod tests;
