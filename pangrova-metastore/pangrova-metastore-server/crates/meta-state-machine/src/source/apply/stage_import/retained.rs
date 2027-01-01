// SPDX-License-Identifier: Apache-2.0
//! A positive FILE root belongs to one admitted query and one native Stage publication.
use super::*;
use import::{
    exact as x,
    retained::{Pin, Root, Selection},
};
use meta_protocol::source::{lance, ordinary};
use rustls::crypto::CryptoProvider;

pub(super) struct Held {
    pub expiry: InstantValue,
    pub control_epoch: u64,
    pub anchor_expiry: InstantValue,
    pub pin: Pin,
    pub root: Root,
    pub changed: bool,
}

pub(super) fn select(
    s: &mut Selected<'_, '_>,
    q: &Selection,
    target: &MetaScopeRoute,
    now: InstantValue,
    provider: &CryptoProvider,
) -> io::Result<Option<Held>> {
    let owner = &q.owner;
    let id = &owner.execution_id;
    let t = &q.source.table;
    let Some(work) = s.ddl_owner(owner, target, now)? else {
        return Ok(None);
    };
    if work.anchor.query_tenant.as_deref() != Some(t.tenant.as_str())
        || work.anchor.coordinator_work.is_some()
    {
        return Ok(None);
    }
    let Some(admission) = s.admission(id.as_bytes())? else {
        return Ok(None);
    };
    let expiry = work
        .member_expires_at
        .min(work.anchor.anchor.expires_at)
        .min(admission.expires_at);
    if expiry <= now || admission.owner.tenant != t.tenant {
        return Ok(None);
    }
    let Some((accepted, acceptance)) = journal::accepted_foreground_original(s, id, &admission)?
    else {
        return Ok(None);
    };
    if accepted != *owner
        || !journal::permits_ddl_statement(s, owner, acceptance, &admission, now, provider)?
    {
        return Ok(None);
    }
    let Some((pin, root, changed)) = resolve_pin(s, q, &admission.owner.principal, acceptance, now)?
    else { return Ok(None) };
    Ok(Some(Held {
        expiry,
        control_epoch: work.execution_route.authority_epoch,
        anchor_expiry: work.anchor.anchor.expires_at,
        pin, root, changed,
    }))
}

fn resolve_pin(
    s: &mut Selected<'_, '_>, q: &Selection, principal: &str,
    acceptance: [u8; 32], now: InstantValue,
) -> io::Result<Option<(Pin, Root, bool)>> {
    let id = &q.owner.execution_id;
    let t = &q.source.table;
    let Some(AclCell::AuthorizationRevision(policy)) = s.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let g = s.generation;
    let uuid = q.source.table_uuid().map_err(err)?;
    if !super::super::lance_blob_reader::untransformed(
        s,
        t,
        principal,
        uuid,
        &q.source.deployment_incarnation,
        false,
    )? {
        return Ok(None);
    }
    let target = import::Target {
        table: t.clone(),
        table_id: uuid,
        physical_table_id: q.source.table_id.clone(),
        catalog_incarnation: q.source.deployment_incarnation.clone(),
        catalog_revision: q.source.deployment_revision,
    };
    let Some((scope, version)) = lance(s, &target, Some(&q.source.dataset_uri))? else {
        return Ok(None);
    };
    if version < q.version || scope != q.source.stable_scope(&q.schema).map_err(err)? {
        return Ok(None);
    }
    let name = lance::namespace::Name::for_source(&q.source);
    let Some(SourceCell::LanceNamespace(ns)) = s.source(name.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let physical = lance::Slot::Physical(q.source.clone());
    if !ns.live
        || ns.name != name
        || s.source(physical.key(g).map_err(err)?)?
            != Some(SourceCell::LanceDeclaration(Box::new(physical)))
    {
        return Ok(None);
    }
    let Some(SourceCell::LanceVersion(version)) =
        s.source(ordinary::version_key(g, uuid, q.version).map_err(err)?)?
    else {
        return Ok(None);
    };
    let child = &version.execution;
    let Some(SourceCell::LancePublication(published)) =
        s.source(ordinary::publication_key(g, child).map_err(err)?)?
    else {
        return Ok(None);
    };
    if published.source != q.source
        || ordinary::Version::accepted(&published).map_err(err)? != version
        || published.original.manifest_bytes != q.manifest_bytes
        || published.original.stage_projection.is_none()
    {
        return Ok(None);
    }
    // Not every ordinary write carries a Stage child. Never interpret another writer as a Stage member.
    let Some(key) = import::possible_child(g, child).map_err(err)? else {
        return Ok(None);
    };
    let Some(SourceCell::StageChild(edge)) = s.source(key)? else {
        return Ok(None);
    };
    let Some((_, job)) = current(s, &edge.import_id)? else {
        return Ok(None);
    };
    if edge.child != *child
        || import::ChildOwner::selected(&job, edge.parent.clone()).map_err(err)? != *edge
        || publication::child(s, &job, now)?
            != Some(import::Child::Accepted(import::Accepted {
                fingerprint: q.fingerprint,
                snapshot: q.manifest,
            }))
    {
        return Ok(None);
    }
    let Some(SourceCell::StageExact(v)) = s.source(x::frozen(g, edge.import_id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let x::Cell::Frozen(frozen) = *v else {
        return Ok(None);
    };
    let Some(ordinal) = q.member(&job, &frozen) else {
        return Ok(None);
    };
    let Some(slot) = exact::current_slot(s, &job, ordinal)? else {
        return Ok(None);
    };
    let Some(winner) = exact::selected(s, &job, &slot)? else {
        return Ok(None);
    };
    let Some(root) = q.resolve(&job, &frozen, ordinal, winner) else {
        return Ok(None);
    };
    let physical = root.winner.physical(root.backend).map_err(err)?;
    // A logical publication and a subsequent row check name one hold. Always store the
    // verified witness, regardless of which form acquired it.
    let mut selection = q.clone();
    selection.expected = Some(root.digest().map_err(err)?);
    let mut pin = Pin {
        selection,
        policy,
        acceptance,
        job: edge.import_id,
        ordinal,
        physical,
        read: None,
    };
    let changed = match s.source(x::pin(g, id).map_err(err)?)? {
        None => true,
        Some(SourceCell::StageExact(old)) => {
            let x::Cell::Pin(v) = *old else {
                return Ok(None);
            };
            pin.read = v.read;
            if *v != pin {
                return Ok(None);
            }
            false
        }
        _ => return Ok(None),
    };
    Ok((!s.exhausted).then_some((pin, root, changed)))
}

/// Registration verifies the canonical FILE witness against the selected native
/// publication. Every subsequent task transition reopens that same durable pin.
pub(in crate::source) fn require_file(
    s: &mut Selected<'_, '_>,
    task: &meta_protocol::source::task::OriginalTaskOwner,
    head: &published::SourceHead,
    now: InstantValue,
    actual: Option<&meta_capability::original_v2::pangrova::protocol::v2::OriginalArrowRetainedFileInput>,
) -> io::Result<bool> {
    use meta_protocol::source::{query::QueryOrigin, task::OriginalTaskSource};
    let OriginalTaskSource::LanceRetainedFile { input, target } = &task.source else { return Ok(false) };
    let id = &task.execution;
    let Some(SourceCell::StageExact(cell)) = s.source(x::pin(s.generation, id).map_err(err)?)?
    else { return Ok(false) };
    let x::Cell::Pin(pin) = *cell else { return Ok(false) };
    let q = &pin.selection;
    let owner = &q.owner;
    if pin.read.is_some() || owner.execution_id != *id || owner.owner_id != task.owner
        || owner.owner_incarnation != task.owner_incarnation || owner.fence != task.fence
        || owner.coordinator_certificate_sha256 != task.coordinator_certificate_sha256
        || owner.coordinator_enrollment_revision != task.coordinator_enrollment_revision
        || target.as_ref() != &head.source || task.require_head(head).is_err()
        || q.source.table.tenant != target.table.tenant || q.source.table == target.table
        || q.source.table_id == target.table_id || q.source.dataset_uri == target.dataset_uri
        || !q.source.dataset_uri.starts_with("s3://") || !target.dataset_uri.starts_with("s3://")
        || !s.positive_sql_blob(head, now)?
    { return Ok(false); }
    let Some(admission) = s.admission(id.as_bytes())? else { return Ok(false) };
    if !matches!(admission.origin, QueryOrigin::Ordinary | QueryOrigin::Session { .. }) || admission.expires_at <= now
        || admission.owner.principal != task.principal || admission.owner.tenant != target.table.tenant
        || admission.commitment().map_err(err)? != task.query_admission_sha256
        || journal::accepted_foreground_original(s, id, &admission)? != Some((owner.clone(), pin.acceptance))
    { return Ok(false); }
    let Some((current, root, false)) = resolve_pin(s, q, &task.principal, pin.acceptance, now)?
    else { return Ok(false) };
    if current != *pin || root.winner.target.provider != 1 { return Ok(false); }
    let Some(file) = actual else { return Ok(!s.exhausted) };
    let target_key = lance::declaration_key(s.generation, target.table_uuid().map_err(err)?).map_err(err)?;
    let Some(SourceCell::LanceDeclaration(cell)) = s.source(target_key)? else { return Ok(false) };
    let lance::Slot::Document(declaration) = *cell else { return Ok(false) };
    if declaration.source != head.source || declaration.schema_sha256 != head.schema_sha256
        || !lance::dataset_blob::unique_blob(&declaration.document, &file.destination_column) {
        return Ok(false);
    }
    use meta_protocol::source::catalog::{catalog_current_key, CatalogCell};
    let key = catalog_current_key(s.generation, &q.source.table.catalog).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = s.catalog(key)? else { return Ok(false) };
    Ok(!s.exhausted && meta_protocol::source::task::retained::matches_file(
        file, input, q, &root, &catalog.configuration_fingerprint_sha256,
    ))
}

impl Transition<'_> {
    pub(super) fn retain_stage(
        &mut self,
        s: &mut Selected<'_, '_>,
        q: &Selection,
        request: &import::Request,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let held =
            select(s, q, &cmd.route, cmd.observed_at, self.provider)?.ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let applied_revision = self.applied.index;
        let changes = if held.changed {
            let cell = x::Cell::Pin(Box::new(held.pin));
            source_rows(
                s.generation,
                applied_revision,
                vec![SourceCell::StageExact(Box::new(cell))],
            )?
        } else {
            vec![]
        };
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::StageImport(request.digest().map_err(err)?),
            },
        })
    }
}

/// The execution retirement transaction compares this exact preimage together with the terminal
/// journal. Expiry, ACL changes and process shutdown alone never remove the physical hold.
pub(in crate::source::apply) fn retire(
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    original: &meta_protocol::command::AnchorReceipt,
    rows: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> io::Result<Option<Pin>> {
    let key = x::pin(generation, &original.execution_id).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(None);
    };
    let (at, SourceCell::StageExact(row)) = SourceCell::decode(&raw).map_err(err)? else {
        return Err(err("wrong Stage FILE execution pin"));
    };
    let x::Cell::Pin(pin) = *row else {
        return Err(err("wrong Stage FILE pin"));
    };
    let owner = &pin.selection.owner;
    if at > applied
        || owner.execution_id != original.execution_id
        || owner.owner_id != original.owner_id
        || owner.owner_incarnation != original.owner_incarnation
        || owner.fence != original.fencing_token
    {
        return Err(err("Stage FILE retirement owner changed"));
    }
    if !joined(view, generation, applied, &pin)? {
        return Err(err("attempted to retire outstanding Stage FILE read"));
    }
    rows.push((key, raw));
    Ok(Some(*pin))
}

pub(in crate::source::apply) fn drained(
    view: &ReadView<'_>,
    g: u64,
    applied: u64,
    id: &str,
) -> io::Result<bool> {
    let Some(raw) = view
        .read(Family::State, &x::pin(g, id).map_err(err)?)
        .map_err(err)?
    else {
        return Ok(true);
    };
    let (at, SourceCell::StageExact(row)) = SourceCell::decode(&raw).map_err(err)? else {
        return Err(err("wrong Stage FILE execution pin"));
    };
    let x::Cell::Pin(pin) = *row else {
        return Err(err("wrong Stage FILE pin"));
    };
    if at > applied || pin.selection.owner.execution_id != id {
        return Err(err("changed Stage FILE drain owner"));
    }
    joined(view, g, applied, &pin)
}

fn joined(view: &ReadView<'_>, generation: u64, applied: u64, pin: &Pin) -> io::Result<bool> {
    let Some(event) = pin.read else {
        return Ok(true);
    };
    let audit = view
        .read(Family::State, &x::audit(generation, event).map_err(err)?)
        .map_err(err)?
        .ok_or_else(|| err("Stage FILE issuance absent"))?;
    let (at, SourceCell::StageExact(record)) = SourceCell::decode(&audit).map_err(err)? else {
        return Err(err("foreign Stage FILE issuance"));
    };
    let x::Cell::Audit(a) = *record else {
        return Err(err("invalid Stage FILE issuance"));
    };
    if at > applied || a.pin != *pin || a.window.event != event {
        return Err(err("changed Stage FILE issuance"));
    }
    // An unclaimed window has never returned a locator. Its claim must compare the live pin again.
    Ok(!a.outstanding())
}
