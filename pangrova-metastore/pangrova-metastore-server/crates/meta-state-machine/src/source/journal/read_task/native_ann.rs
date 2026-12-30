// SPDX-License-Identifier: Apache-2.0
//! Read an original held physical index, not a capability guessed from a Worker seal.
use super::*;
use meta_protocol::source::{
    generation::{self as gen, native_reader as model},
    indexing::native::Binding as Issued,
};
pub(super) fn current(
    s: &mut Selected<'_, '_>,
    a: &gen::ann_task::Task,
    approval: &ReadTaskApproval,
    accepted: &journal::QueryJournalAcceptance,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    let g = s.generation;
    let mut key =
        model::prefix_by_execution(g, &accepted.original_owner.execution_id).map_err(err)?;
    key.extend(a.index);
    key.extend(a.generation.to_be_bytes());
    let Some((cut, SourceCell::Generation(stored))) = s.table_cell::<SourceCell>(key.clone())?
    else {
        return Ok(None);
    };
    let gen::Record::NativeIndexReader(false, h) = &stored.record else {
        return Ok(None);
    };
    let r = &h.request;
    if r.key(g, false).map_err(err)? != key
        || cut <= h.published
        || r.owner != accepted.original_owner
        || r.subject != accepted.subject
        || r.acceptance != approval.acceptance_sha256
        || r.index != a.index
        || r.generation != a.generation
        || r.task_shape().map_err(err)? != a.query
        || h.native_manifest != a.manifest
        || meta_common::digest::sha256(&h.canonical().map_err(err)?) != a.hold
    {
        return Ok(None);
    }
    let query = model::Selection {
        request: r.clone(),
        rank: Some(a.rank),
        probe: false,
    };
    let Some(view) = crate::source::apply::generation::native_reader::select(
        s,
        &query,
        approval.coordinator_certificate_sha256,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let Some((_, proof)) = view.completion else {
        return Ok(None);
    };
    let Some((_, raw)) = proof.completed else {
        return Ok(None);
    };
    let table = format!("{}.{}.{}", r.table.catalog, r.table.schema, r.table.table);
    if !a.matches_original(&raw, &table, r.snapshot.snapshot_id) {
        return Ok(None);
    }
    let key = Issued::key_for(
        g,
        &r.subject.tenant,
        &meta_protocol::source::compaction::uuid(&r.index),
        &r.generation.to_string(),
    )
    .map_err(err)?;
    let Some((issue, SourceCell::IndexNativeBinding(b))) = s.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    Ok((issue == h.issued && b.protected_until > now && !s.exhausted).then_some(b.protected_until))
}
