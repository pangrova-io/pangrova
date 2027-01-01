// SPDX-License-Identifier: Apache-2.0
//! Independent physical SELECT custody for a Native index. The build principal and its
//! privileges are not the foreground reader's credentials. Every response reopens both sides.
use super::*;
use meta_protocol::{
    managed::iceberg::IcebergSnapshot,
    source::{
        generation::{
            self as gen,
            native_reader::{self as model, Hold, Request},
            Record,
        },
        indexing::{self, native::Binding as Issued},
    },
};
pub(in crate::source) fn access(
    s: &mut Selected<'_, '_>,
    r: &Request,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(owner) = s.ddl_owner(&r.owner, route, now)? else {
        return Ok(None);
    };
    if owner.anchor.query_tenant.as_deref() != Some(&r.subject.tenant)
        || owner.anchor.coordinator_work.is_some()
        || s.subject(r.owner.execution_id.as_bytes())?.is_some()
    {
        return Ok(None);
    }
    let Some(a) = s.admission(r.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if a.owner != r.subject
        || a.expires_at <= now
        || a.raw_request_fingerprint != r.fingerprint()
        || s.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(r.authorization))
        || !journal::permits_ddl_statement(s, &r.owner, r.acceptance, &a, now, provider)?
    {
        return Ok(None);
    }
    let expires = owner
        .member_expires_at
        .min(owner.anchor.anchor.expires_at)
        .min(a.expires_at);
    Ok(
        (expires > now && !s.exhausted).then_some(SourceAuthorization {
            expires_at: Some(expires),
        }),
    )
}
struct Observation {
    binding: gen::Binding,
    index: Hold,
    original: Vec<u8>,
    overlay: Vec<Cell>,
}

impl Observation {
    /// A foreground projection may already own this overlay when ANN planning begins.
    /// Revalidate it in the same view without renewing it or replacing an earlier pair.
    fn held(&self, s: &mut Selected<'_, '_>) -> io::Result<(reader::Pair, Option<reader::Pair>)> {
        let index = reader::pair(s, &cells(&self.binding, &self.index))?;
        let input = if self.overlay.is_empty() { None } else { Some(reader::pair(s, &self.overlay)?) };
        Ok((index, input))
    }
}

fn retained(index: reader::Pair, input: Option<reader::Pair>) -> bool {
    use reader::Pair::Held;
    match (index, input) {
        (Held(_), None) => true,
        (Held(at), Some(Held(source))) => source <= at,
        _ => false,
    }
}

fn observed(
    s: &mut Selected<'_, '_>,
    r: &Request,
    now: InstantValue,
) -> io::Result<Option<Observation>> {
    let t = &r.table;
    let g = s.generation;
    let p = &r.subject.principal;
    let Some(acl) = load_acl(s, &t.tenant, p)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let grants = acl.view(&refs);
    let Ok(grants) = grants.scope_privileges(p, &t.tenant) else {
        return Ok(None);
    };
    if grants
        .require(&t.catalog, Some(&t.schema), Some(&t.table), "SELECT")
        .is_err()
    {
        return Ok(None);
    }
    let Some(root) = crate::source::table::identity::binding_with_acl(s, t, p, false, &acl)? else {
        return Ok(None);
    };
    let Some(table) = crate::source::iceberg::identity::resolve(
        s,
        &t.tenant,
        &t.catalog,
        &t.catalog_incarnation,
        r.catalog_revision,
        &t.schema,
        &t.table,
        Some(t.table_uuid),
    )?
    else {
        return Ok(None);
    };
    let Some(policy) = s.table_read_policy(&table, &acl, p, r.authorization)? else {
        return Ok(None);
    };
    // Text and plain physical jobs cannot stand in for a generated VECTOR producer.
    if table.generated.is_some() && r.text_reader
        || table.column_tags.requires_mask()
        || root.catalog_revision != r.catalog_revision
        || policy.row_filter.is_some()
        || policy.columns.is_empty()
        || policy
            .columns
            .iter()
            .any(|c| !c.readable || c.mask.is_some())
        || !policy.columns.iter().any(|c| c.name == r.column)
        || policy.members.is_empty()
        || policy.roster_sha256().map_err(err)? != r.roster
        || IcebergSnapshot::signed_metadata(&table, &policy).map_err(err)? != r.snapshot
    {
        return Ok(None);
    }
    let Some(SourceCell::Index(dir)) = s.source(indexing::key(g, t).map_err(err)?)? else {
        return Ok(None);
    };
    let Some(row) = dir.rows.iter().find(|row| {
        !row.identity.dropped
            && row.identity.index_id == r.index
            && row.identity.generation == r.generation
    }) else {
        return Ok(None);
    };
    let (metric, _) = r.shape().map_err(err)?;
    if r.text_reader {
        let shape=model::text::parse(&r.sql,&r.table,&r.column).map_err(err)?;
        if !policy.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&shape.projected_id)) ||
           shape.vector_column.as_ref().is_some_and(|name|!policy.columns.iter().any(|c|c.name.eq_ignore_ascii_case(name))) {return Ok(None);}
    }
    if dir.root_sha256 != root.root_sha256
        || dir.target != *t
        || row.definition.kind != if r.text_reader {2}else{11}
        || row.definition.columns.as_slice() != [r.column.as_str()]
        || row.definition.snapshot != r.snapshot
        || !r.text_reader && !row.definition.properties.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("metric")
                && v.eq_ignore_ascii_case(if metric == 1 { "L2" } else { "COSINE" })
        })
    {
        return Ok(None);
    }
    let key = Issued::key_for(
        g,
        &t.tenant,
        &meta_protocol::source::compaction::uuid(&r.index),
        &r.generation.to_string(),
    )
    .map_err(err)?;
    let Some((issued, SourceCell::IndexNativeBinding(b))) = s.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    if b.root != root.root_sha256
        || b.roster != r.roster
        || b.protected_until <= now
        || b.declaration.target != *t
        || b.declaration.index_id != r.index
        || b.generation() != r.generation
        || b.declaration.catalog_revision != r.catalog_revision
        || b.definition().as_ref() != Some(&row.definition)
        || issued > dir.revision
    {
        return Ok(None);
    }
    let Some(bytes) = crate::source::generation::original(s, &t.tenant, &b.job)? else {
        return Ok(None);
    };
    let job = Submission::decode(&bytes).map_err(err)?;
    if !b.matches(&job).map_err(err)? || job.artifact_type != if r.text_reader {"TEXT_INDEX"}else{"VECTOR_INDEX"} {
        return Ok(None);
    }
    let Some((rev, SourceCell::Generation(done))) = s.table_cell::<SourceCell>(
        gen::evidence::publication_key(g, &t.tenant, &b.job).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Record::Published(proof) = &done.record else {
        return Err(err("wrong indexed native publication kind"));
    };
    if done.binding.tenant != t.tenant
        || done.binding.job != b.job
        || done.binding.digest != b.digest
        || rev <= issued
        || proof.at > now
        || proof.at > b.protected_until
        || s.exhausted
    {
        return Ok(None);
    }
    let overlay = if let Some(head) = table.generated.as_deref() {
        let request = model::generated::projection(r, head.declaration);
        let Some(rows) = reader::index_input(s, &request, head, &job, r.snapshot.head_revision, issued)? else {
            return Ok(None);
        };
        rows
    } else {
        if !r.text_reader && !model::generated::physical(&job) {
            return Ok(None);
        }
        Vec::new()
    };
    let h = Hold {
        request: r.clone(),
        issued,
        published: rev,
        native_manifest: proof.manifest,
        reports: proof.reports,
        at: proof.at,
    };
    Ok(Some(Observation {
        binding: done.binding.clone(),
        index: h,
        original: bytes,
        overlay,
    }))
}
fn cells(b: &gen::Binding, h: &Hold) -> Vec<Cell> {
    [false, true]
        .into_iter()
        .map(|reverse| Cell {
            binding: b.clone(),
            record: Record::NativeIndexReader(reverse, Box::new(h.clone())),
        })
        .collect()
}
pub(super) fn acquire(
    s: &mut Selected<'_, '_>,
    r: &Request,
    revision: u64,
    now: InstantValue,
) -> Result<Vec<Change>, PlanError> {
    let observation = observed(s, r, now)?.ok_or(PlanError::Denied)?;
    let (index, input) = observation.held(s)?;
    if retained(index, input) {
        return Ok(Vec::new());
    }
    if index != reader::Pair::Vacant || input == Some(reader::Pair::Conflict) {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
    }
    let prefix = model::execution_prefix(s.generation,&r.owner.execution_id,r.text_reader).map_err(err)?;
    let mut count = 0;
    if !s.table_range::<SourceCell>(&prefix, model::MAX_READS, |_, p| {
        count += p.rows.len();
        Ok(())
    })? || count >= model::MAX_READS
    {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let mut rows = cells(&observation.binding, &observation.index);
    if input == Some(reader::Pair::Vacant) {
        reader::require_capacity(s, &r.owner.execution_id)?;
        rows.extend(observation.overlay);
    }
    let changes = s.plan_row(None, Some(&Original(rows)), revision)?;
    if s.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    changes.ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))
}
pub(in crate::source) fn select(
    s: &mut Selected<'_, '_>,
    q: &model::Selection,
    cert: [u8; 32],
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<gen::Observation>> {
    let r = &q.request;
    if cert != r.owner.coordinator_certificate_sha256
        || access(s, r, route, now, provider)?.is_none()
    {
        return Ok(None);
    }
    let current = observed(s, r, now)?;
    // No output, bytes, mutation or generation identity is returned by optional discovery.
    if q.probe {
        return Ok((!s.exhausted).then_some(gen::Observation {
            native_index_reader: (!r.text_reader).then(||vec![u8::from(current.is_some())]),
            native_text_reader: r.text_reader.then(||vec![u8::from(current.is_some())]),
            ..Default::default()
        }));
    }
    let Some(observation) = current else {
        return Ok(None);
    };
    let h = &observation.index;
    let (index, input) = observation.held(s)?;
    if !retained(index, input) || s.exhausted {
        return Ok(None);
    }
    let mut result = if let Some(rank) = q.rank {
        let Some(reply) = reader::native_receipt(s, &observation.binding, &observation.original, rank)? else {
            return Ok(None);
        };
        reply
    } else {
        gen::Observation {
            original: Some(observation.original),
            ..Default::default()
        }
    };
    if r.text_reader {result.native_text_reader=Some(h.canonical().map_err(err)?);}else{result.native_index_reader=Some(h.canonical().map_err(err)?);}
    Ok(Some(result))
}

pub(in crate::source) fn retire(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
) -> io::Result<(Vec<(Vec<u8>, Vec<u8>)>, Vec<Request>)> {
    let (mut rows,mut requests)=retire_purpose(view,g,applied,original,false)?;
    let (text_rows,text_requests)=retire_purpose(view,g,applied,original,true)?;
    rows.extend(text_rows);requests.extend(text_requests);
    Ok((rows,requests))
}
fn retire_purpose(view:&ReadView<'_>,g:u64,applied:meta_protocol::storage::PersistedLogId,original:&meta_protocol::command::AnchorReceipt,text:bool)
   ->io::Result<(Vec<(Vec<u8>, Vec<u8>)>,Vec<Request>)>{
    use meta_storage::{ScanStart, StateFamily};
    let prefix = model::execution_prefix(g,&original.execution_id,text).map_err(err)?;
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
            return Err(err("native index reader retirement cannot progress"));
        }
        for record in page.records {
            let (at, SourceCell::Generation(cell)) =
                SourceCell::decode(&record.value).map_err(err)?
            else {
                return Err(err("wrong native index reader kind"));
            };
            let Record::NativeIndexReader(false, hold) = cell.record else {
                return Err(err("wrong native index primary index"));
            };
            let r = &hold.request;
            if r.text_reader!=text || r.key(g, false).map_err(err)? != record.key
                || at > applied.index
                || r.owner.execution_id != original.execution_id
                || r.owner.owner_id != original.owner_id
                || r.owner.owner_incarnation != original.owner_incarnation
                || r.owner.fence != original.fencing_token
            {
                return Err(err("foreign native index read retirement"));
            }
            intents.push(r.clone());
            let reverse = SourceCell::Generation(Box::new(Cell {
                binding: cell.binding,
                record: Record::NativeIndexReader(true, hold),
            }));
            let key = reverse.key(g).map_err(err)?;
            let raw = view
                .read(Family::State, &key)
                .map_err(err)?
                .ok_or_else(|| err("missing native index secondary hold"))?;
            if SourceCell::decode(&raw).map_err(err)? != (at, reverse)
                || intents.len() > model::MAX_READS
            {
                return Err(err("invalid native index reader reverse roster"));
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

#[cfg(test)]
mod generated_tests {
    use super::{reader::Pair::*, retained};

    #[test]
    fn only_an_identical_earlier_or_atomic_overlay_can_back_an_index_reader() {
        assert!(retained(Held(10), None));
        assert!(retained(Held(10), Some(Held(10))));
        assert!(retained(Held(10), Some(Held(9))));
        assert!(!retained(Held(10), Some(Held(11))));
        assert!(!retained(Held(10), Some(Vacant)));
        assert!(!retained(Held(10), Some(Conflict)));
        assert!(!retained(Conflict, Some(Held(10))));
        assert!(!retained(Vacant, Some(Held(10))));
    }
}
