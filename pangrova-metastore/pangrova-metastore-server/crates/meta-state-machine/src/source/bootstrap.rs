//! Source provisioning owns the pinned policy and canonical primary reads
//! shared by catalog qualification and signed page import.
mod catalog;
pub(crate) mod page;
pub(crate) mod root;

use meta_protocol::{
    source::policy::{source_scope_policy_key, SourceScopePolicy},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn read_only_primary(view: &ReadView<'_>, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
    if view.read(Family::Auxiliary, key).map_err(err)?.is_some() {
        return Err(err("source bootstrap canonical primary in wrong family"));
    }
    view.read(Family::State, key).map_err(err)
}

fn selected_policy(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    policy: &SourceScopePolicy,
) -> io::Result<(Vec<u8>, Vec<u8>, u64)> {
    let key = source_scope_policy_key(generation).map_err(err)?;
    let raw = read_only_primary(view, &key)?.ok_or_else(|| err("source policy unavailable"))?;
    let (revision, current) = SourceScopePolicy::decode(&raw).map_err(err)?;
    if revision > previous.index || &current != policy {
        return Err(err("source bootstrap policy mismatch"));
    }
    Ok((key, raw, revision))
}
