// SPDX-License-Identifier: Apache-2.0
//! Original matched DELETE after native dispatch. A failed, unresolved, foreign or generic window
//! is never converted into an INSERT grant. The query owner and active rule gates remain in force.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::{ManagedPaimonSchemaRead, PaimonSchemaPurpose},
    source::{
        paimon::{mutation::Binding, reader},
        quality::WriteQualityQuery,
    },
    task::window::*,
};
use meta_storage::{ScanStart, StateFamily};

/// Select by execution and exact typed length/prefix rather than caller-provided window/fragment identity.
fn roots(g: u64, execution: &str,merge:bool) -> io::Result<(Vec<u8>, Vec<u8>)> {
    let (mut lo, _) = execution_roots_range(g, execution).map_err(err)?;
    let prefix =if merge{meta_protocol::source::paimon::mutation::MERGE_WINDOW}else{meta_protocol::source::paimon::mutation::WINDOW};
    lo.extend(((prefix.len() + 97+usize::from(merge)) as u16).to_be_bytes());
    lo.extend(prefix);
    let hi = meta_protocol::state::prefix_upper_bound(&lo).map_err(err)?;
    Ok((lo, hi))
}

enum Page {
    Empty,
    One(Vec<u8>, Vec<u8>),
    Invalid,
}
fn page(selected: &mut Selected<'_, '_>, (lo, hi): (Vec<u8>, Vec<u8>)) -> io::Result<Page> {
    if !selected.has_record_capacity() || selected.bytes >= selected.max_bytes {
        return Ok(Page::Invalid);
    }
    let page = selected
        .view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?
        .next_page(1, selected.max_bytes - selected.bytes)
        .map_err(err)?;
    if page.has_more {
        return Ok(Page::Invalid);
    }
    let Some(row) = page.records.into_iter().next() else {
        return Ok(Page::Empty);
    };
    let Some(value) = selected
        .cache_preimage((Family::State, row.key.clone()), Some(row.value))?
        .cloned()
    else {
        return Ok(Page::Invalid);
    };
    Ok(Page::One(row.key, value))
}

pub(in crate::source) fn writer(
    selected: &mut Selected<'_, '_>,
    q: &WriteQualityQuery,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(ManagedPaimonSchemaRead, Option<[u8; 32]>)>> {
    let id = &q.owner.execution_id;
    let scope = &q.scope;
    let t = &scope.target;
    let g = selected.generation;
    let delete=page(selected,roots(g,id,false)?)?;
    let merge=page(selected,roots(g,id,true)?)?;
    let (key, raw) = match (delete,merge) {
        (Page::Empty,Page::Empty) => {
            use crate::source::table::declaration::private_writer;
            return Ok(private_writer::parent(
                selected,
                &t.tenant,
                &scope.principal,
                &t.catalog,
                &t.catalog_incarnation,
                scope.catalog_revision,
                &t.schema,
                &t.table,
                id,
                private_writer::Issuer::Accepted(&q.owner, q.acceptance_sha256),
                route,
                now,
            )?
            .map(|row| (row, None)));
        }
        (Page::One(k,v),Page::Empty)|(Page::Empty,Page::One(k,v))=>(k,v),
        _=>return Ok(None),
    };
    let Some((_, redo, _)) = journal::write::original_redo(selected, q)? else {
        return Ok(None);
    };
    let (revision, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let identity = &root.identity;
    let fence = &root.owner_fence;
    if revision >= redo.index
        || fence.execution_id != *id
        || fence.owner_id != q.owner.owner_id
        || fence.owner_incarnation != q.owner.owner_incarnation
        || fence.fencing_token != q.owner.fence
        || identity.execution_id != *id
        || identity.attempt_number != 1
        || task_window_root_key(g, identity).map_err(err)? != key
        || root.state != TaskWindowState::Complete
        || root.quota.slot_count != 1
        || root.quota.reserved_credits != 1
        || root.roster.expected_slots != 1
        || root.slots_reserved != 1
        || root.credits_used != 0
        || root.coverage.bits != 1
        || root.confirmed_frontier != 1
    {
        return Ok(None);
    }
    let Some(binding) = Binding::parse(&identity.window_id).map_err(err)? else {
        return Ok(None);
    };
    if !matches!(page(selected,execution_roots_range(g,id).map_err(err)?)?,Page::One(k,_) if k==key)
    {
        return Ok(None);
    }
    let Page::One(key, bytes) = page(selected, task_window_slots_range(g, identity).map_err(err)?)?
    else {
        return Ok(None);
    };
    let (cut, slot) = TaskWindowSlot::decode(&bytes).map_err(err)?;
    if cut != revision
        || slot.identity != *identity
        || task_window_slot_key(g, identity, 0).map_err(err)? != key
        || slot.slot_index != 0
        || slot.sink != TaskWindowSinkContract::ExternalWrites
    {
        return Ok(None);
    }
    root.validate_with_slots(std::slice::from_ref(&slot))
        .map_err(err)?;
    let [a] = slot.attempts.as_slice() else {
        return Ok(None);
    };
    let (Some(dispatch), Some(terminal)) = (&a.dispatch, &a.terminal) else {
        return Ok(None);
    };
    if a.state != TaskWindowAttemptState::Completed
        || a.attempt_number != 1
        || !a.credit_released
        || dispatch.worker.is_none()
        || dispatch.request_checksum == [0; 32]
        || dispatch.worker_incarnation_sha256 != root.roster.participant_set_sha256
        || dispatch.plan_roster_sha256 != root.roster.plan_roster_sha256
        || root.roster.manifest.content_sha256 != dispatch.plan_roster_sha256
        || terminal.outcome != TaskWindowOutcome::Finished
        || terminal.drain_state != TaskWindowDrainState::Drained
        || terminal.winning_attempt_number != Some(1)
        || terminal.output_manifest.is_none()
        || terminal.native_fragment_sha256.is_none()
    {
        return Ok(None);
    }
    let Some(acl) = crate::source::load_acl(selected, &t.tenant, &scope.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let Ok(grants) = acl
        .view(&refs)
        .scope_privileges(&scope.principal, &t.tenant)
    else {
        return Ok(None);
    };
    if meta_protocol::source::paimon::mutation::required_privileges(binding.merge_actions).any(|p| {
        grants
            .require(&t.catalog, Some(&t.schema), None, p)
            .is_err()
    }) {
        return Ok(None);
    }
    let Some(parent) = crate::source::table::declaration::current_parent(
        selected,
        &t.tenant,
        &scope.principal,
        &t.catalog,
        &t.catalog_incarnation,
        scope.catalog_revision,
        &t.schema,
        &t.table,
        PaimonSchemaPurpose::Describe,
    )?
    else {
        return Ok(None);
    };
    let Some(head) = parent.publication.as_ref() else {
        return Ok(None);
    };
    let table = &parent.declaration.table;
    if !binding
        .matches_parent(&parent, &t.tenant, &scope.principal, q.acceptance_sha256)
        .map_err(err)?
        || parent.declaration.uuid != t.table_uuid
        || parent.authorization_revision != scope.authorization_revision
        || q.expected_head_revision != head.applied
    {
        return Ok(None);
    }
    let key = reader::owner_key(g, id, table, head.snapshot).map_err(err)?;
    let Some(SourceCell::PaimonReader(cell)) = selected.source(key)? else {
        return Ok(None);
    };
    let reader::Cell::Owner(pin) = *cell else {
        return Ok(None);
    };
    if pin.intent.owner != q.owner
        || pin.intent.acceptance != q.acceptance_sha256
        || pin.intent.actor.principal != scope.principal
        || pin.intent.actor.tenant != t.tenant
        || pin.intent.uuid != t.table_uuid
        || pin.intent.table != *table
        || pin.intent.incarnation != t.catalog_incarnation
        || pin.intent.catalog_revision != scope.catalog_revision
        || pin.intent.authorization_revision != scope.authorization_revision
        || pin.intent.snapshot != head.snapshot
        || pin.head_revision != head.applied
        || pin.request_sha256 != head.request_sha256
        || pin.reference != head.reference
        || super::paimon_reader::current(selected, &pin.intent)?.is_none()
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some((parent, terminal.native_fragment_sha256)))
}
