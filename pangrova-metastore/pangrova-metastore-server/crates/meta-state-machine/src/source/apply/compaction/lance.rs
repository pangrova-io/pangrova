// SPDX-License-Identifier: Apache-2.0
//! A signed maintenance run owns one immutable DATA roster, producer and observer.
use super::*;
pub(in crate::source) mod membership;
pub(in crate::source) use membership::members;
use meta_protocol::{
    index::Hash,
    source::{acl::TableIdentity, maintenance::Terminal},
};

use meta_capability::original_v2::pangrova::protocol::v2::WorkerExecutionIdentity;
use meta_common::hex::encode_lower;
use meta_protocol::{
    command::InstantValue,
    object::ImmutableObjectRef,
    root::directory::EXECUTION_OWNER_SCOPE,
    source::{
        catalog::{CatalogCell, catalog_current_key},
        compaction::{
            PageId,
            lance::{self, Issue, Published, Record, Reservation, Value},
            objects::{Ledger, Phase},
        },
        lance::{Slot, declaration_key},
        ordinary::{self, OrdinaryRoot},
        publication::{SourceHead, SourceIdentity},
        task::frames::worker_execution_sha256,
    },
    worker::WorkerLifecycle,
};
use sha2::{Digest, Sha256};

pub(in crate::source) struct Assignment {
    pub task_id: String,
    pub seal_sha256: [u8; 32],
    pub deadline: InstantValue,
    pub worker_id: String,
    pub worker_incarnation_sha256: [u8; 32],
}

fn record(s: &mut Selected<'_, '_>, id: &PageId, part: u8) -> io::Result<Option<Value>> {
    let key = lance::part_key(s.generation, id, u32::from(part)).map_err(err)?;
    match s.compaction_cell(key)? {
        Some(Cell::Lance(v)) if v.id == *id && v.part() == part => Ok(Some(v.value)),
        None => Ok(None),
        _ => Err(err("foreign Lance finalization part")),
    }
}

pub(in crate::source) fn active(
    s: &mut Selected<'_, '_>,
    id: &PageId,
    role: u8,
) -> io::Result<Option<Assignment>> {
    let Some(issue) = (match (role, record(s, id, role)?) {
        (1, Some(Value::Producer(v))) | (2, Some(Value::Observer(v))) => Some(v),
        _ => None,
    }) else {
        return Ok(None);
    };
    if issue.joined.is_some() || s.exhausted {
        return Ok(None);
    }
    let w = if role == 1 {
        &issue.pair.producer.worker
    } else {
        &issue.pair.observer.worker
    };
    Ok(Some(Assignment {
        task_id: format!(
            "lance-finalization-{}-{role}-{}",
            uuid(&id.run),
            issue.invocation
        ),
        seal_sha256: issue.seal,
        deadline: issue.pair.deadline(),
        worker_id: w.worker_id.clone(),
        worker_incarnation_sha256: worker_execution_sha256(&WorkerExecutionIdentity {
            admission_domain_id: w.admission_domain_id.clone(),
            incarnation_id: w.incarnation_id.clone(),
        }),
    }))
}

fn parent(s: &mut Selected<'_, '_>, id: &PageId) -> Result<(Box<Ledger>, InstantValue), PlanError> {
    let Some(Cell::Objects(row, at)) =
        s.compaction_cell(id.objects_key(s.generation, None).map_err(err)?)?
    else {
        return Err(conflict());
    };
    if !row.phase.lance() || row.id != *id || row.group.is_some() {
        return Err(conflict());
    }
    Ok((row, at))
}

pub(super) fn authorize(
    s: &mut Selected<'_, '_>,
    row: &Ledger,
    now: InstantValue,
) -> Result<SourceHead, PlanError> {
    let q = &row.input;
    let run = s.open_compaction(&row.id)?.ok_or(PlanError::Denied)?;
    let Some(deadline) = run
        .detail("compaction_deadline_ms")
        .parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
    else {
        return Err(PlanError::Denied);
    };
    let end = InstantValue {
        epoch_second: deadline / 1000,
        nano: (deadline % 1000) as u32 * 1_000_000,
    };
    if !row.phase.lance() || q.tenant != run.tenant || q.principal != run.actor || end <= now {
        return Err(PlanError::Denied);
    }
    let t = TableIdentity {
        tenant: q.tenant.clone(),
        catalog: q.catalog.clone(),
        schema: q.schema.clone(),
        table: q.table.clone(),
    };
    let g = s.generation;
    let Some(CatalogCell::Current(catalog)) =
        s.catalog(catalog_current_key(g, &t.catalog).map_err(err)?)?
    else {
        return Err(PlanError::Denied);
    };
    let key = published::source_head_identity_key(g, &t, &q.catalog_incarnation).map_err(err)?;
    let Some(SourceCell::Head(head)) = s.source(key)? else {
        return Err(conflict());
    };
    let root = head.ordinary.as_ref().ok_or_else(conflict)?;
    let src = &head.source;
    if head.version != q.snapshot_id
        || head.head_revision != q.head_revision
        || root.fingerprint != q.head_sha256
        || src.table != t
        || src.dataset_uri != row.root
        || src.deployment_revision != q.catalog_revision
        || src.deployment_incarnation != q.catalog_incarnation
        || src.table_uuid().map_err(err)? != row.id.table
        || src.exact_storage_scope_sha256 != row.scope
        || head.accepted.is_some()
        || run.before != format!("{}:{}:{}", src.table_id, head.version, head.head_revision)
        || catalog
            .require_lance_source(&t, &q.catalog_incarnation, q.catalog_revision, &row.root)
            .is_err()
    {
        return Err(conflict());
    }
    let Some(SourceCell::LanceDeclaration(d)) =
        s.source(declaration_key(g, row.id.table).map_err(err)?)?
    else {
        return Err(conflict());
    };
    let Slot::Document(d) = *d else {
        return Err(conflict());
    };
    let physical = Slot::Physical(src.clone());
    if d.source != *src
        || d.schema_sha256 != head.schema_sha256
        || d.event_table()
        || s.source(physical.key(g).map_err(err)?)?
            != Some(SourceCell::LanceDeclaration(Box::new(physical)))
        || !lance_declaration::scalar_read::full_select(
            s,
            &q.principal,
            q.authorization_revision,
            src,
        )?
        || !s.lance_rules_absent(src)?
    {
        return Err(PlanError::Denied);
    }
    let roles = load_acl(s, &q.tenant, &q.principal)?.ok_or(PlanError::Denied)?;
    let refs = roles.refs();
    roles
        .view(&refs)
        .require_scope_privilege(
            &q.principal,
            &q.tenant,
            &q.catalog,
            Some(&q.schema),
            Some(&q.table),
            "ALTER",
        )
        .map_err(|_| PlanError::Denied)?;
    if s.exhausted {
        return Err(conflict());
    }
    Ok(head)
}

pub(super) fn authorize_output(
    owner: &DdlExecutionOwner,
    s: &mut Selected<'_, '_>,
    row: &Ledger,
    now: InstantValue,
) -> Result<(), PlanError> {
    authorize(s, row, now)?;
    if row.group.is_none() && row.phase == Phase::LanceWriting {
        let Some(Value::Reserve(v)) = record(s, &row.id, 0)? else {
            return Err(conflict());
        };
        let Some(Value::Producer(writer)) = record(s, &row.id, 1)? else {
            return Err(conflict());
        };
        validate_window(s, &row.id, owner, 1, None)?;
        live_worker(s, &writer.pair.producer, now)?;
        if writer.joined.is_some()
            || writer.pair.deadline() <= now
            || row.slots.get(1).is_some_and(|m| {
                m.uri
                    != format!(
                        "{}/_pangrova/prepared/{}.manifest",
                        row.root,
                        encode_lower(&v.intent)
                    )
            })
        {
            return Err(conflict());
        }
    }
    Ok(())
}

fn frames(d: &mut Sha256, values: &[&str]) {
    for value in values {
        d.update((value.len() as u32).to_be_bytes());
        d.update(value.as_bytes());
    }
}

pub(in crate::source) fn intent(
    head: &SourceHead,
    root: &Ledger,
    r: &Reservation,
) -> io::Result<Hash> {
    let src = &head.source;
    let receipt = head
        .ordinary
        .as_ref()
        .ok_or_else(|| err("missing original Lance receipt"))?;
    let mut d = Sha256::new();
    frames(
        &mut d,
        &[
            "pangrova-lance-compaction-publication-v1",
            &encode_lower(&r.admission),
            &root.input.principal,
            &src.table.catalog,
            &src.deployment_incarnation,
            &src.deployment_revision.to_string(),
            &src.table.tenant,
            &src.table_id,
            &src.generation.to_string(),
            &src.dataset_uri,
            &head.version.to_string(),
            &encode_lower(&receipt.fingerprint),
            &encode_lower(&receipt.manifest.content_sha256),
            &encode_lower(&head.schema_sha256),
            &encode_lower(&src.exact_storage_scope_sha256),
            &encode_lower(&r.settled),
        ],
    );
    Ok(d.finalize().into())
}

// An external write can only start in the original open producer window.
// An accepted join consumes its physical exit proof, never an arbitrary ACK.
fn validate_window(
    s: &mut Selected<'_, '_>,
    id: &PageId,
    owner: &DdlExecutionOwner,
    role: u8,
    report: Option<Hash>,
) -> Result<(), PlanError> {
    let grant = active(s, id, role)?.ok_or_else(conflict)?;
    let identity = id.finalization_window(role).map_err(err)?;
    let raw = s
        .get(task_window_root_key(s.generation, &identity).map_err(err)?)?
        .ok_or_else(conflict)?;
    let (at, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
    prior(at, s.previous)?;
    let raw = s
        .get(task_window_slot_key(s.generation, &identity, 0).map_err(err)?)?
        .ok_or_else(conflict)?;
    let (at, slot) = TaskWindowSlot::decode(&raw).map_err(err)?;
    prior(at, s.previous)?;
    let [attempt] = slot.attempts.as_slice() else {
        return Err(conflict());
    };
    let dispatch = attempt.dispatch.as_ref().ok_or_else(conflict)?;
    if root.identity != identity
        || root.roster.expected_slots != 1
        || root.quota.slot_count != 1
        || root.quota.reserved_credits != 1
        || root.roster.plan_roster_sha256 != grant.seal_sha256
        || root.roster.manifest.content_sha256 != grant.seal_sha256
        || root.roster.participant_set_sha256 != grant.worker_incarnation_sha256
        || root.owner_fence.owner_id != owner.owner_id
        || root.owner_fence.owner_incarnation != owner.owner_incarnation
        || root.owner_fence.fencing_token != owner.fence
        || slot.identity != identity
        || slot.slot_index != 0
        || slot.task_id != grant.task_id
        || slot.sink != TaskWindowSinkContract::ExternalWrites
        || dispatch.task_id != grant.task_id
        || dispatch.plan_roster_sha256 != grant.seal_sha256
        || dispatch.worker_incarnation_sha256 != grant.worker_incarnation_sha256
        || !dispatch
            .worker
            .as_ref()
            .is_some_and(|w| w.worker_id == grant.worker_id)
        || dispatch.request_checksum == [0; 32]
        || attempt.attempt_number != 1
        || attempt.attempt_id == [0; 16]
    {
        return Err(conflict());
    }
    if let Some(expected) = report {
        let terminal = attempt.terminal.as_ref().ok_or_else(conflict)?;
        if root.state != TaskWindowState::Cancelled
            || !root.released
            || root.credits_used != 0
            || attempt.state != TaskWindowAttemptState::Cancelled
            || !attempt.credit_released
            || terminal.drain_state != TaskWindowDrainState::Drained
            || terminal.report_sha256 != expected
        {
            return Err(conflict());
        }
    } else if root.state != TaskWindowState::Open
        || root.released
        || attempt.state != TaskWindowAttemptState::Dispatched
        || attempt.credit_released
        || attempt.terminal.is_some()
    {
        return Err(conflict());
    }
    Ok(())
}

fn check_issue(
    s: &mut Selected<'_, '_>,
    owner: &DdlExecutionOwner,
    role: u8,
    issue: &Issue,
    route: &MetaScopeRoute,
    now: InstantValue,
    root: &Ledger,
) -> Result<(), PlanError> {
    let id = &root.id;
    let p = &issue.pair;
    let anchor = s.ddl_owner(owner, route, now)?.ok_or(PlanError::Denied)?;
    let Some((execution, _)) = s.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Err(PlanError::Denied);
    };
    if p.deadline() <= now
        || p.acquired != anchor.anchor.anchor.acquired_at
        || p.expires > anchor.anchor.anchor.expires_at
        || execution.group_id != route.group_id
        || execution.authority_epoch != p.epoch
    {
        return Err(PlanError::Denied);
    }
    if role == 2 {
        let Some(Value::Producer(original)) = record(s, id, 1)? else {
            return Err(conflict());
        };
        if original.joined.is_none()
            || original.pair != *p
            || original.invocation == issue.invocation
        {
            return Err(conflict());
        }
    }
    if role == 2 || issue.joined.is_some() {
        if root.slots.len() != 2 || root.seal_digest().is_err() {
            return Err(conflict());
        }
    } else if root.phase != Phase::LanceAdmitted {
        return Err(conflict());
    }
    let prior = record(s, id, role)?;
    if let Some(join) = &issue.joined {
        let mut issued = issue.clone();
        issued.joined = None;
        let expected = if role == 1 {
            Value::Producer(Box::new(issued))
        } else {
            Value::Observer(Box::new(issued))
        };
        if prior != Some(expected) {
            return Err(conflict());
        }
        validate_window(s, id, owner, role, Some(join.report))?;
    } else {
        if prior.is_some() {
            return Err(conflict());
        }
        for target in [&p.producer, &p.observer] {
            if role == 2 && target == &p.producer {
                continue;
            }
            live_worker(s, target, now)?;
        }
    }
    Ok(())
}

pub(super) fn plan(
    s: &mut Selected<'_, '_>,
    owner: &DdlExecutionOwner,
    r: &Record,
    route: &MetaScopeRoute,
    now: InstantValue,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let id = &r.id;
    let (root, at) = parent(s, id)?;
    let head = authorize(s, &root, now)?;
    let g = s.generation;
    let mut changes = vec![put(g, revision, Cell::Lance(Box::new(r.clone())))?];
    let original = record(s, id, 0)?;
    if let Value::Reserve(v) = &r.value {
        if original.is_some()
            || root.phase != Phase::LanceAdmitted
            || at != v.started
            || v.admission != root.fingerprint
            || intent(&head, &root, v)? != v.intent
            || membership::outputs(g, &root, &head.source, |k| s.compaction_cell(k))?.is_none()
            || lance_ordinary_slot::accepted_members(s, &head, None)?.is_none()
            || s.exhausted
        {
            return Err(conflict());
        }
        return Ok(changes);
    }
    let Some(Value::Reserve(v)) = original else {
        return Err(conflict());
    };
    if at != v.started || v.admission != root.fingerprint || intent(&head, &root, &v)? != v.intent {
        return Err(conflict());
    }
    match &r.value {
        Value::Producer(issue) | Value::Observer(issue) => {
            check_issue(s, owner, r.part(), issue, route, now, &root)?
        }
        Value::Adopt(a) => {
            let run = s.compaction_run(id, owner)?.ok_or_else(conflict)?;
            let Some(Value::Producer(writer)) = record(s, id, 1)? else {
                return Err(conflict());
            };
            let Some(Value::Observer(reader)) = record(s, id, 2)? else {
                return Err(conflict());
            };
            let joined = reader.joined.as_ref().ok_or_else(conflict)?;
            if record(s, id, 3)?.is_some()
                || writer.joined.is_none()
                || writer.pair != reader.pair
                || a.observed != joined.digest
                || joined.closure.as_ref() != Some(&a.closure)
                || a.intent != v.intent
                || a.rows != head.rows
                || now >= reader.pair.deadline()
            {
                return Err(conflict());
            }
            let mut details = run.details.clone();
            for (name, value) in [
                ("compaction_publication_metrics_version", String::from("1")),
                ("compaction_publication_input_files", a.inputs.to_string()),
                ("compaction_publication_output_files", a.outputs.to_string()),
                ("lance_compaction_membership", encode_lower(&a.intent)),
                ("lance_compaction_observer_invocation", reader.invocation),
                (
                    "_pangrova/maintenance/finalization/producer",
                    writer.pair.producer.endpoint,
                ),
                (
                    "_pangrova/maintenance/finalization/observer",
                    reader.pair.observer.endpoint,
                ),
            ] {
                details.insert(name.into(), value);
            }
            let time = now
                .epoch_second
                .checked_mul(1_000_000)
                .and_then(|t| t.checked_add(i64::from(now.nano / 1000)))
                .ok_or_else(conflict)?;
            let terminal = Terminal {
                state: 1,
                time,
                after: a.after.clone(),
                details,
            };
            changes.extend(membership::adopt(s, root, at, head, a, revision)?);
            let cells = super::super::maintenance::finish(s, run, &terminal, false)?;
            changes.extend(source_rows(
                g,
                revision,
                cells
                    .into_iter()
                    .map(|c| SourceCell::TableMaintenance(Box::new(c)))
                    .collect(),
            )?);
        }
        _ => return Err(conflict()),
    }
    if s.exhausted {
        return Err(conflict());
    }
    Ok(changes)
}

fn live_worker(
    s: &mut Selected<'_, '_>,
    target: &lance::Target,
    now: InstantValue,
) -> Result<(), PlanError> {
    let worker = &target.worker;
    let member = s
        .registered_worker_by_id(&worker.worker_id, now)?
        .ok_or(PlanError::Denied)?;
    let registration = &member.registration;
    let host = if registration.host.contains(':') && !registration.host.starts_with('[') {
        format!("[{}]", registration.host)
    } else {
        registration.host.clone()
    };
    if registration.copy_tls_port == 0
        || target.endpoint
            != format!(
                "https://{host}:{}/v1/task/maintenance/lance-finalization",
                registration.copy_tls_port
            )
        || member.lifecycle != WorkerLifecycle::Ready
        || member.fence.identity != *worker
        || member.registration.identity != *worker
        || member.expires_at <= now
    {
        return Err(PlanError::Denied);
    }
    Ok(())
}
