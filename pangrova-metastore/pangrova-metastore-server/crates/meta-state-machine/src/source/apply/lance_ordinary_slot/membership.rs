// SPDX-License-Identifier: Apache-2.0
//! The manifest of an append can reference files from any preceding publication.
//! Walk only that physical table's accepted versions in the original read view.
use super::super::lance_declaration::version::{self, Record};
use super::*;
use meta_protocol::object::ImmutableObjectRef;
use meta_protocol::source::lance::official_btree::claim::SourceCut;
use meta_protocol::source::lance::scalar_read::Index;

struct Chain {
    files: Vec<ImmutableObjectRef>,
    index: Option<Index>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Selection {
    Data,
    Exact,
    PublishedIndex,
}

pub(in crate::source::apply) fn accepted_members(
    selected: &mut Selected<'_, '_>,
    head: &published::SourceHead,
    writer: Option<(&str, u64)>,
) -> io::Result<Option<Vec<ImmutableObjectRef>>> {
    if !(1..=256).contains(&head.version) || !selected.lance_rules_absent(&head.source)? {
        return Ok(None);
    }
    let purpose = if writer.is_some() { Selection::Exact } else { Selection::Data };
    Ok(accepted_chain(selected, head, writer, purpose)?.map(|v| v.files))
}

pub(in crate::source::apply) fn accepted_scalar_members(
    selected: &mut Selected<'_, '_>,
    proof: &super::super::lance_declaration::scalar_read::ScalarCut<'_>,
) -> io::Result<Option<Vec<ImmutableObjectRef>>> {
    // Quality publication rules govern WRITE. They do not erase an earlier accepted DATA roster.
    // This opaque token can only be made by the same-cut current ACL and original SQL/task verifier.
    Ok(accepted_chain(selected, proof.head(), None, Selection::Exact)?.map(|v| v.files))
}

/// A retained S3 source may span SQL appends by distinct authorized publishers.
/// No writer identity is borrowed. Index records require a separate publisher and cannot enter this cut.
pub(in crate::source::apply) fn accepted_dataset_members(
    selected: &mut Selected<'_, '_>,
    proof: &super::super::lance_declaration::DatasetCut<'_>,
) -> io::Result<Option<Vec<ImmutableObjectRef>>> {
    let head = proof.head();
    if !head.source.dataset_uri.starts_with("s3://") || head.accepted.is_some() {
        return Ok(None);
    }
    Ok(accepted_chain(selected, head, None, Selection::Exact)?.map(|v| v.files))
}

/// Require the original publisher throughout the append chain and the joined index build.
/// An ordinary OSS append without this exact published index never becomes a scalar reader.
pub(in crate::source::apply) fn accepted_btree_members(
    selected: &mut Selected<'_, '_>,
    proof: &super::super::lance_declaration::scalar_read::ScalarCut<'_>,
    principal: &str,
    revision: u64,
) -> io::Result<Option<(Index, Vec<ImmutableObjectRef>)>> {
    let head = proof.head();
    if !selected.lance_rules_absent(&head.source)? { return Ok(None); }
    Ok(accepted_chain(selected, head, Some((principal, revision)), Selection::PublishedIndex)?
        .and_then(|chain| Some((chain.index?, chain.files))))
}

fn accepted_chain(
    selected: &mut Selected<'_, '_>,
    head: &published::SourceHead,
    writer: Option<(&str, u64)>,
    purpose: Selection,
) -> io::Result<Option<Chain>> {
    if !(1..=256).contains(&head.version) {
        return Ok(None);
    }
    let mut members = Vec::new();
    let mut index = None;
    let mut previous: Option<ordinary::OrdinaryRoot> = None;
    let mut rows = 0_u64;
    for version in 1..=head.version {
        let row = match version::lookup(selected, &head.source, version)? {
            Some(Record::Data(row)) => row,
            Some(Record::Compacted(p)) => {
                let Some(parent) = previous.as_ref() else { return Ok(None); };
                if parent.fingerprint != p.parent || rows != p.head.rows
                    || p.head.schema_sha256 != head.schema_sha256
                    || purpose == Selection::PublishedIndex {
                    return Ok(None);
                }
                // Replace the roster. Retired inputs are still valid at older
                // versions but must never leak into the new Worker grant.
                let Some(files) = super::super::compaction::lance::members(selected, &p, &members)?
                else { return Ok(None); };
                if files.len() as u64 != p.members || selected.exhausted { return Ok(None); }
                previous = p.head.ordinary.as_deref().cloned();
                members = files;
                continue;
            }
            Some(Record::Index(ledger)) => {
                // Only an authorized full-roster read can include INDEX objects. A
                // compaction planner or a new index builder needs ordinary DATA only.
                let (Some((principal, revision)), Some(parent)) = (writer, previous.as_ref())
                else {
                    return Ok(None);
                };
                let capture = &ledger.original.intent.source;
                if version != head.version
                    || capture.actor.principal != principal
                    || capture.authorization_revision != revision
                    || ledger.original.count as usize != members.len()
                    || version::indexed_head(&ledger, parent, rows, head.schema_sha256).as_ref()
                        != Some(head)
                {
                    return Ok(None);
                }
                // Replay the original joined build/observe evidence against these
                // DATA files. The output paths alone do not establish membership.
                let key =
                    catalog::catalog_current_key(selected.generation, &head.source.table.catalog)
                        .map_err(err)?;
                let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {
                    return Ok(None);
                };
                if catalog.incarnation != head.source.deployment_incarnation
                    || catalog.revision != head.source.deployment_revision
                    || ledger
                        .validate(SourceCut {
                            parent,
                            data: &members,
                            rows,
                            catalog_fingerprint: catalog.configuration_fingerprint_sha256,
                        })
                        .is_none()
                {
                    return Ok(None);
                }
                let Some(indexes) = ledger.index_members() else {
                    return Ok(None);
                };
                if !(1..=8).contains(&indexes.len()) {
                    return Ok(None);
                }
                let data_count = members.len();
                members.extend(indexes);
                if purpose == Selection::PublishedIndex {
                    let Some(field) = ledger.published_field() else { return Ok(None); };
                    index = Index::new(&head.source, &members, field, data_count);
                    if index.is_none() { return Ok(None); }
                }
                previous = head.ordinary.as_deref().cloned();
                break;
            }
            None => return Ok(None),
        };
        let scope = &row.original.query.scope;
        if writer.is_some_and(|(principal, revision)| {
            scope.principal != principal || scope.authorization_revision != revision
        }) {
            return Ok(None);
        }
        let (base, added) = match finalize::winners(selected, &row.original, Some(&mut members)) {
            Ok(pair) => pair,
            Err(PlanError::Storage(e)) => return Err(e),
            Err(_) => return Ok(None),
        };
        if base.source != row.logical_source() || row.source != head.source
            || base.schema != head.schema_sha256
            || rows.checked_add(added) != Some(row.original.rows)
            || previous
                .as_ref()
                .map(|p: &ordinary::OrdinaryRoot| &p.manifest)
                != base.manifest.as_ref()
            || previous
                .as_ref()
                .is_some_and(|p| p.payload_sha256 != base.source_digest)
        {
            return Ok(None);
        }
        rows = row.original.rows;
        previous = Some(row.root().map_err(err)?);
    }
    let mut seen = std::collections::BTreeSet::new();
    Ok((!selected.exhausted
        // Only an exact, authorized publication may attest a real empty roster.
        // The loop above proved every elected zero-row sidecar, the SQL journal, and the positive manifest.
        // Compaction (no original writer) must still have material to compact.
        && (!members.is_empty() || (rows == 0 && purpose == Selection::Exact))
        && rows == head.rows
        && previous.as_ref() == head.ordinary.as_deref()
        && members.iter().all(|file| seen.insert(file.object_key.clone())))
    .then_some(Chain { files: members, index }))
}
