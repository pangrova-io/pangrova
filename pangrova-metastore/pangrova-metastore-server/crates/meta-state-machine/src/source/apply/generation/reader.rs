// SPDX-License-Identifier: Apache-2.0
//! A foreground query cannot borrow maintenance identity to read a published overlay.
use super::*;
use meta_protocol::{
    managed::iceberg::ManagedIcebergCatalogAction,
    source::{
        generated,
        generation::{
            self as gen,
            reader::{self, Hold, Request},
            Binding, Record,
        },
        input::FrameTransferPhase,
    },
};

pub(in crate::source) fn access(
    selected: &mut Selected<'_, '_>,
    r: &Request,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(owner) = selected.ddl_owner(&r.owner, route, now)? else {
        return Ok(None);
    };
    if owner.anchor.query_tenant.as_deref() != Some(r.subject.tenant.as_str())
        || owner.anchor.coordinator_work.is_some()
        || selected.subject(r.owner.execution_id.as_bytes())?.is_some()
    {
        return Ok(None);
    }
    let Some(admission) = selected.admission(r.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if admission.owner != r.subject
        || admission.expires_at <= now
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(r.authorization_revision))
        || !journal::permits_ddl_statement(
            selected,
            &r.owner,
            r.acceptance,
            &admission,
            now,
            provider,
        )?
    {
        return Ok(None);
    }
    let expires = owner
        .member_expires_at
        .min(owner.anchor.anchor.expires_at)
        .min(admission.expires_at);
    Ok(
        (expires > now && !selected.exhausted).then_some(SourceAuthorization {
            expires_at: Some(expires),
        }),
    )
}

pub(in crate::source) type AuthorizedSource = (
    meta_protocol::managed::iceberg::GeneratedColumns,
    Box<meta_protocol::managed::iceberg::GeneratedWork>,
    [u8; 32],
);

/// Sign only the live security surface, never the moving metadata head. Both
/// observations must independently prove a whole unmasked table and model grant.
fn grant_shape(
    policy: &meta_protocol::source::acl::IcebergReadPolicy,
    tag_revision: u64,
) -> [u8; 32] {
    fn word(out: &mut Vec<u8>, s: &str) {
        out.extend((s.len() as u64).to_be_bytes());
        out.extend(s.as_bytes());
    }
    let mut p = b"PANGROVA-GENERATED-SELECT-GRANT-V1\0".to_vec();
    p.extend(tag_revision.to_be_bytes());
    p.extend(policy.authorization_revision.to_be_bytes());
    p.extend(policy.table_uuid);
    for v in [
        &policy.table.tenant,
        &policy.table.catalog,
        &policy.table.schema,
        &policy.table.table,
        &policy.catalog_incarnation,
        &policy.principal,
    ] {
        word(&mut p, v);
    }
    p.extend((policy.direct_roles.len() as u64).to_be_bytes());
    for role in &policy.direct_roles {
        word(&mut p, role);
    }
    p.extend((policy.columns.len() as u64).to_be_bytes());
    for c in &policy.columns {
        p.extend(c.field_id.to_be_bytes());
        word(&mut p, &c.name);
    }
    meta_common::digest::sha256(&p)
}

/// The same exact source is used by two distinct owners. This carries no authority on its own.
pub(in crate::source) struct SourceSelection {
    pub subject: meta_protocol::source::session::SqlOwner,
    pub table: meta_protocol::source::acl::TableIdentity,
    pub authorization_revision: u64,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub uuid: [u8; 16],
    pub snapshot: u64,
    pub declaration: [u8; 32],
}
impl From<&Request> for SourceSelection {
    fn from(r: &Request) -> Self {
        Self {
            subject: r.subject.clone(),
            table: r.table.clone(),
            authorization_revision: r.authorization_revision,
            incarnation: r.incarnation.clone(),
            catalog_revision: r.catalog_revision,
            uuid: r.uuid,
            snapshot: r.snapshot,
            declaration: r.declaration,
        }
    }
}
pub(in crate::source) struct PriorSource<'a> {
    pub work: &'a meta_protocol::managed::iceberg::GeneratedWork,
    pub metadata: [u8; 32],
    pub grant_shape: Option<[u8; 32]>,
}
pub(in crate::source) fn authorized_original(
    selected: &mut Selected<'_, '_>,
    r: &SourceSelection,
    held: Option<&PriorSource<'_>>,
) -> io::Result<Option<AuthorizedSource>> {
    let g = selected.generation;
    let t = &r.table;
    let tenant = &r.subject.tenant;
    let user = &r.subject.principal;
    let Some(CatalogCell::Current(c)) =
        selected.catalog(catalog::catalog_current_key(g, &t.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if c.incarnation != r.incarnation
        || c.revision != r.catalog_revision
        || !iceberg::serving(&c, tenant)
    {
        return Ok(None);
    }
    let Some(table) = iceberg::identity::resolve(
        selected,
        tenant,
        &t.catalog,
        &c.incarnation,
        c.revision,
        &t.schema,
        &t.table,
        Some(r.uuid),
    )?
    else {
        return Ok(None);
    };
    let Some(head) = table.generated.as_deref() else {
        return Ok(None);
    };
    if head.declaration != r.declaration || table.column_tags.requires_mask() {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, tenant, user)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    let Ok(privileges) = acl.scope_privileges(user, tenant) else {
        return Ok(None);
    };
    if privileges
        .require(&t.catalog, Some(&t.schema), Some(&t.table), "SELECT")
        .is_err()
    {
        return Ok(None);
    }
    // No output overlay while a row filter, column redaction or model revocation could expose hidden values.
    let Some(policy) =
        selected.table_read_policy(&table, &owned, user, r.authorization_revision)?
    else {
        return Ok(None);
    };
    if policy.metadata != head.metadata
        || Some(policy.snapshot_id) != head.snapshot.map(|s| s.0)
        || policy.members.is_empty()
        || policy.row_filter.is_some()
        || policy.columns.is_empty()
        || policy
            .columns
            .iter()
            .any(|c| !c.readable || c.mask.is_some())
    {
        return Ok(None);
    }
    let shape = grant_shape(&policy, table.column_tags.revision);
    if held.is_some_and(|h| h.grant_shape.is_some_and(|v| v != shape)) {
        return Ok(None);
    }
    for model in &head.models {
        if !acl.covers_model(&model.name, false) {
            return Ok(None);
        }
        let Some(SourceCell::Embedding(actual)) = selected
            .source(meta_protocol::source::embedding::key(g, tenant, &model.name).map_err(err)?)?
        else {
            return Ok(None);
        };
        if !model.matches(&actual).map_err(err)? {
            return Ok(None);
        }
    }
    let position = generated::TenantPosition {
        tenant: tenant.clone(),
        table: r.uuid,
        head: held.map_or(table.head_revision, |h| h.work.head_revision),
    };
    let Some(SourceCell::GeneratedWork(work)) = selected.source(position.key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(link) = journal::write::committed(selected, &work.owner.execution_id)? else {
        return Ok(None);
    };
    let original = link.generated_original().map_err(err)?;
    let ManagedIcebergCatalogAction::CommitTable {
        namespace,
        table: physical,
        next_metadata_location,
        table_uuid,
        permit: Some(permit),
        ..
    } = &original.action
    else {
        return Ok(None);
    };
    let Some(append) = &permit.generated else {
        return Ok(None);
    };
    let before = &append.head;
    if link.generated_work().map_err(err)?.as_ref() != Some(&*work)
        || original.catalog != t.catalog
        || original.tenant != *tenant
        || original.catalog_incarnation != r.incarnation
        || original.catalog_revision != r.catalog_revision
        || namespace != &t.schema
        || physical != &t.table
        || table_uuid != &r.uuid
        || before.snapshot.map(|s| s.0) != Some(r.snapshot)
        || before.declaration != r.declaration
        || before.models != head.models
        || held.is_some_and(|h| h.work != &*work || before.metadata.content_sha256 != h.metadata)
    {
        return Ok(None);
    }
    if position.head == table.head_revision {
        if next_metadata_location != &table.metadata_location || before != head {
            return Ok(None);
        }
    } else if position.head > table.head_revision
        || !held.is_some_and(|h| h.grant_shape == Some(shape))
        || head.metadata.scope_sha256 != before.metadata.scope_sha256
    {
        // No grant resurrected from the writer or an unversioned historical holder.
        return Ok(None);
    }
    Ok((!selected.exhausted).then_some((before.clone(), work, shape)))
}

fn observed(
    selected: &mut Selected<'_, '_>,
    r: &Request,
    retained: Option<&Hold>,
) -> io::Result<Option<(Binding, Hold)>> {
    if retained.is_some_and(|h| h.request != *r) {
        return Ok(None);
    }
    let prior = retained.map(|h| PriorSource {
        work: &h.work,
        metadata: h.source_metadata,
        grant_shape: h.grant_shape,
    });
    let Some((head, work, shape)) =
        authorized_original(selected, &SourceSelection::from(r), prior.as_ref())?
    else {
        return Ok(None);
    };
    let Some((b, p)) = publication(selected, &SourceSelection::from(r), &r.target, head, work)?
    else {
        return Ok(None);
    };
    Ok(Some((
        b,
        Hold {
            grant_shape: retained.map_or(Some(shape), |h| h.grant_shape),
            request: r.clone(),
            work: p.work,
            source_metadata: p.metadata,
            generation_owner: p.owner,
            native_manifest: p.native,
            reports: p.reports,
            source_publication_revision: p.source_at,
            native_publication_revision: p.native_at,
            native_published_at: p.at,
            manifest: p.object,
        },
    )))
}
pub(in crate::source) fn publication(
    selected: &mut Selected<'_, '_>,
    r: &SourceSelection,
    target: &str,
    head: meta_protocol::managed::iceberg::GeneratedColumns,
    work: Box<meta_protocol::managed::iceberg::GeneratedWork>,
) -> io::Result<Option<(Binding, gen::dataset::Publication)>> {
    let g = selected.generation;
    let tenant = &r.subject.tenant;
    let Some((at, SourceCell::GeneratedPublication(source))) =
        selected.table_cell::<SourceCell>(generated::key(g, &work).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(published) = source.published else {
        return Ok(None);
    };
    let FrameTransferPhase::Verified { revision, .. } = &source.phase else {
        return Ok(None);
    };
    let Some(policy) = selected.source_policy()? else {
        return Ok(None);
    };
    if *work != source.work
        || source.latest() != published
        || at != published.index
        || !published.at_or_before(selected.applied)
        || source
            .manifest
            .require_policy(&policy.frame_provider)
            .is_err()
    {
        return Ok(None);
    }
    let origin = gen::append::Origin {
        query: work.owner.execution_id.clone(),
        proposal: work.proposal_sha256,
        target: target.to_owned(),
    };
    let slot = origin.slot().map_err(err)?;
    let Some(SourceCell::Generation(index)) =
        selected.source(gen::append::slot_key(g, tenant, &slot).map_err(err)?)?
    else {
        return Ok(None);
    };
    let b = index.binding.clone();
    if b.tenant != *tenant || !matches!(index.record,Record::Idempotency(k) if k==slot) {
        return Ok(None);
    }
    let Some(SourceCell::Generation(pin)) =
        selected.source(gen::append::Pin::key(g, tenant, &b.job).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Record::AppendPin(p) = pin.record else {
        return Ok(None);
    };
    if pin.binding != b
        || p.phase != 2
        || p.table != r.uuid
        || p.snapshot != r.snapshot
        || p.metadata != head.metadata.content_sha256
        || p.origin != origin
    {
        return Ok(None);
    }
    let Some((native_at, SourceCell::Generation(native))) = selected.table_cell::<SourceCell>(
        gen::evidence::publication_key(g, tenant, &b.job).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Record::Published(proof) = native.record else {
        return Ok(None);
    };
    if native.binding != b || native_at >= at || selected.exhausted {
        return Ok(None);
    }
    Ok(Some((
        b,
        gen::dataset::Publication {
            work: *work,
            metadata: p.metadata,
            owner: p.owner,
            native: proof.manifest,
            reports: proof.reports,
            source_at: at,
            native_at,
            at: proof.at,
            object: revision.clone(),
        },
    )))
}

fn cells(b: &Binding, h: &Hold) -> Vec<Cell> {
    [false, true]
        .into_iter()
        .map(|reverse| Cell {
            binding: b.clone(),
            record: Record::Reader(reverse, Box::new(h.clone())),
        })
        .collect()
}
/// Reopen the producer in the same view as its index. The build principal's old grants
/// cannot substitute for the current caller's exact source and deployed model.
pub(in crate::source) fn index_input(
    selected: &mut Selected<'_, '_>,
    request: &Request,
    head: &meta_protocol::managed::iceberg::GeneratedColumns,
    job: &Submission,
    source_head: u64,
    issued: u64,
) -> io::Result<Option<Vec<Cell>>> {
    let Some((input, held)) = observed(selected, request, None)? else {
        return Ok(None);
    };
    if held.source_publication_revision >= issued || held.work.head_revision != source_head {
        return Ok(None);
    }
    let Some(raw) = crate::source::generation::original(selected, &input.tenant, &input.job)? else {
        return Ok(None);
    };
    let producer = input.decode(&raw).map_err(err)?;
    let mut signatures = Vec::with_capacity(head.models.len());
    for model in &head.models {
        let key = meta_protocol::source::embedding::key(selected.generation, &input.tenant, &model.name).map_err(err)?;
        let Some(SourceCell::Embedding(actual)) = selected.source(key)? else {
            return Ok(None);
        };
        if !model.matches(&actual).map_err(err)? {
            return Ok(None);
        }
        signatures.push(actual.deployment_signature);
    }
    if selected.exhausted || !gen::native_reader::generated::matches(
        job, &producer, request, &held.native_manifest, &signatures,
    ) {
        return Ok(None);
    }
    Ok(Some(cells(&input, &held)))
}

/// A reader pair can only be borrowed by the identical request, including the
/// original execution, authorization revision, publication and grant shape.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Pair {
    Vacant,
    Held(u64),
    Conflict,
}

pub(super) fn pair(selected: &mut Selected<'_, '_>, rows: &[Cell]) -> io::Result<Pair> {
    let mut state = None;
    for row in rows {
        let lower = match &row.record {
            Record::Reader(_, h) => h.source_publication_revision,
            Record::NativeIndexReader(_, h) => h.published,
            _ => return Err(err("wrong reader pair")),
        };
        let next = match selected.table_cell::<SourceCell>(row.key(selected.generation).map_err(err)?)? {
            None => Pair::Vacant,
            Some((at, SourceCell::Generation(actual))) if *actual == *row && at > lower => Pair::Held(at),
            _ => return Ok(Pair::Conflict),
        };
        if state.is_some_and(|prior| prior != next) {
            return Ok(Pair::Conflict);
        }
        state = Some(next);
    }
    Ok(if selected.exhausted || rows.len() != 2 { Pair::Conflict } else { state.unwrap_or(Pair::Conflict) })
}

pub(super) fn require_capacity(
    selected: &mut Selected<'_, '_>,
    execution: &str,
) -> Result<(), PlanError> {
    let prefix =
        reader::prefix_by_execution(selected.generation, execution).map_err(err)?;
    let mut count = 0;
    if !selected.table_range::<SourceCell>(&prefix, reader::MAX_READS, |_, p| {
        count += p.rows.len();
        Ok(())
    })? || count >= reader::MAX_READS
    {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    Ok(())
}

pub(super) fn acquire(
    selected: &mut Selected<'_, '_>,
    r: &Request,
    at: u64,
) -> Result<Vec<Change>, PlanError> {
    let (b, h) = observed(selected, r, None)?.ok_or(PlanError::Denied)?;
    let entries = cells(&b, &h);
    match pair(selected, &entries)? {
        Pair::Held(_) => return Ok(Vec::new()),
        Pair::Conflict => return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict)),
        Pair::Vacant => {}
    }
    require_capacity(selected, &r.owner.execution_id)?;
    let changes = selected.plan_row(None, Some(&Original(entries)), at)?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    changes.ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))
}

pub(in crate::source) fn current(
    selected: &mut Selected<'_, '_>,
    r: &Request,
    rank: Option<u16>,
) -> io::Result<Option<gen::Observation>> {
    let Some(SourceCell::Generation(primary)) =
        selected.source(r.key(selected.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Record::Reader(false, held) = &primary.record else {
        return Ok(None);
    };
    let Some((b, h)) = observed(selected, r, Some(held))? else {
        return Ok(None);
    };
    let entries = cells(&b, &h);
    let mut cut = None;
    for cell in entries {
        let Some((at, SourceCell::Generation(actual))) =
            selected.table_cell::<SourceCell>(cell.key(selected.generation).map_err(err)?)?
        else {
            return Ok(None);
        };
        if *actual != cell || cut.is_some_and(|rev| rev != at) {
            return Ok(None);
        }
        cut = Some(at);
    }
    // This observation carries only the one held target. The consumer validates the provider bytes,
    // the original submission and its sealed Native receipts before serving an overlay.
    let Some(original) = crate::source::generation::original(selected, &b.tenant, &b.job)? else {
        return Ok(None);
    };
    if meta_common::digest::sha256(&original) != b.digest || selected.exhausted {
        return Ok(None);
    }
    if let Some(rank) = rank {
        return native_receipt(selected, &b, &original, rank);
    }
    Ok(Some(gen::Observation {
        generated_publication: Some(h.canonical().map_err(err)?),
        original: Some(original),
        ..Default::default()
    }))
}

pub(in crate::source) fn native_receipt(
    selected: &mut Selected<'_, '_>,
    b: &Binding,
    original: &[u8],
    rank: u16,
) -> io::Result<Option<gen::Observation>> {
    let input = b.decode(original).map_err(err)?;
    if usize::from(rank) >= input.initial_pages().len() {
        return Ok(None);
    }
    let Some(SourceCell::Generation(e)) = selected.source(
        gen::evidence::evidence_key(selected.generation, &b.tenant, &b.job, rank).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Generation(l)) = selected.source(
        gen::lease::lease_key(selected.generation, &b.tenant, &b.job, rank).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if &e.binding != b || &l.binding != b {
        return Err(err("foreign reader Native proof"));
    }
    let (Record::Evidence(proof), Record::Leased(lease)) = (e.record, l.record) else {
        return Err(err("invalid reader Native receipt kind"));
    };
    if proof.completed.is_none() || lease.position != rank || selected.exhausted {
        return Ok(None);
    }
    proof.verify(&lease, &input).map_err(err)?;
    return Ok(Some(gen::Observation {
        completion: Some((*lease, *proof)),
        ..Default::default()
    }));
}

/// Stage the two exact preimages only in the shared, positively drained original execution retirement.
pub(in crate::source) fn retire(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
) -> io::Result<(Vec<(Vec<u8>, Vec<u8>)>, Vec<Request>)> {
    use meta_storage::{ScanStart, StateFamily};
    let prefix = reader::prefix_by_execution(g, &original.execution_id).map_err(err)?;
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut rows = vec![];
    let mut intents = vec![];
    loop {
        let page = cursor
            .next_page(
                crate::source::SOURCE_PAGE_RECORDS,
                crate::source::SOURCE_PAGE_BYTES,
            )
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("generated reader retirement cannot progress"));
        }
        for record in page.records {
            let (at, SourceCell::Generation(cell)) =
                SourceCell::decode(&record.value).map_err(err)?
            else {
                return Err(err("wrong generated reader kind"));
            };
            let Record::Reader(false, hold) = cell.record else {
                return Err(err("wrong generated primary index"));
            };
            let r = &hold.request;
            if r.key(g).map_err(err)? != record.key
                || at > applied.index
                || r.owner.execution_id != original.execution_id
                || r.owner.owner_id != original.owner_id
                || r.owner.owner_incarnation != original.owner_incarnation
                || r.owner.fence != original.fencing_token
            {
                return Err(err("foreign generated read retirement"));
            }
            intents.push(r.clone());
            let reverse = SourceCell::Generation(Box::new(Cell {
                binding: cell.binding,
                record: Record::Reader(true, hold),
            }));
            let key = reverse.key(g).map_err(err)?;
            let raw = view
                .read(Family::State, &key)
                .map_err(err)?
                .ok_or_else(|| err("missing generated secondary hold"))?;
            if SourceCell::decode(&raw).map_err(err)? != (at, reverse)
                || intents.len() > reader::MAX_READS
            {
                return Err(err("invalid generated reader reverse roster"));
            }
            rows.push((record.key, record.value));
            rows.push((key, raw));
        }
        if !page.has_more {
            break;
        }
    }
    Ok((rows, intents))
}

pub(in crate::source) fn select(
    selected: &mut Selected<'_, '_>,
    s: &reader::Selection,
    certificate: [u8; 32],
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<gen::Observation>> {
    let (r, rank) = match s {
        reader::Selection::IndexInput(input) => {
            if input.owner.coordinator_certificate_sha256 != certificate {
                return Ok(None);
            }
            let Some((binding, held)) = lease::index_input(selected, input, route, now)? else {
                return Ok(None);
            };
            let Some(original) = crate::source::generation::original(selected, &binding.tenant, &binding.job)? else {
                return Ok(None);
            };
            if selected.exhausted || meta_common::digest::sha256(&original) != binding.digest {
                return Ok(None);
            }
            if let Some(rank) = input.rank {
                return native_receipt(selected, &binding, &original, rank);
            }
            return Ok(Some(gen::Observation {
                generated_publication: Some(input.publication(&held).map_err(err)?),
                original: Some(original),
                ..Default::default()
            }));
        }
        reader::Selection::Availability {
            request,
            definitions,
        } => {
            if request.owner.coordinator_certificate_sha256 != certificate
                || access(selected, request, route, now, provider)?.is_none()
            {
                return Ok(None);
            }
            let Some((head, work, _)) =
                authorized_original(selected, &SourceSelection::from(request), None)?
            else {
                return Ok(None);
            };
            if !gen::append::roster(definitions, &head)
                .is_ok_and(|names| names.contains(&request.target))
            {
                return Ok(None);
            }
            let state = selected.table_cell::<SourceCell>(
                generated::key(selected.generation, &work).map_err(err)?,
            )?;
            let ready = match state {
                None => false,
                Some((at, SourceCell::GeneratedPublication(p)))
                    if p.work == *work && p.latest().index == at =>
                {
                    p.published.is_some()
                }
                _ => return Err(err("foreign generated SELECT publication")),
            };
            return Ok((!selected.exhausted).then_some(gen::Observation {
                generated_publication: Some(vec![u8::from(ready)]),
                ..Default::default()
            }));
        }
        reader::Selection::Exact { request, rank } => (request.clone(), *rank),
        reader::Selection::Held {
            owner,
            acceptance,
            subject,
            revision,
            artifact,
            generation,
            manifest,
        } => {
            if owner.coordinator_certificate_sha256 != certificate
                || selected.ddl_owner(owner, route, now)?.is_none()
            {
                return Ok(None);
            }
            let prefix = reader::prefix_by_execution(selected.generation, &owner.execution_id)
                .map_err(err)?;
            let mut target = None;
            if !selected.table_range::<SourceCell>(&prefix, reader::MAX_READS, |_, p| {
                for (_, c) in p.rows {
                    let SourceCell::Generation(cell) = c else {
                        return Err(err("invalid generated reader primary index"));
                    };
                    let Record::Reader(false, h) = cell.record else {
                        return Err(err("invalid generated read primary"));
                    };
                    let r = &h.request;
                    if r.owner != *owner
                        || r.acceptance != *acceptance
                        || r.subject != *subject
                        || r.authorization_revision != *revision
                        || h.native_manifest != *manifest
                    {
                        continue;
                    }
                    if target.replace((r.clone(), cell.binding)).is_some() {
                        return Err(err("ambiguous original generated artifact binding"));
                    }
                }
                Ok(())
            })? || selected.exhausted
            {
                return Ok(None);
            }
            let Some((r, b)) = target else {
                return Ok(None);
            };
            let Some(bytes) = crate::source::generation::original(selected, &b.tenant, &b.job)?
            else {
                return Ok(None);
            };
            let job = b.decode(&bytes).map_err(err)?;
            if job.artifact != *artifact || job.generation != *generation {
                return Ok(None);
            }
            (r, None)
        }
    };
    if r.owner.coordinator_certificate_sha256 != certificate
        || access(selected, &r, route, now, provider)?.is_none()
    {
        return Ok(None);
    }
    current(selected, &r, rank)
}
