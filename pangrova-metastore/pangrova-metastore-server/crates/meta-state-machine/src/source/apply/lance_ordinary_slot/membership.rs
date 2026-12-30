// SPDX-License-Identifier: Apache-2.0
//! The manifest of an append can reference files from any preceding publication.
//! Walk only that physical table's accepted versions in the original read view.
use super::*;
use meta_protocol::object::ImmutableObjectRef;

pub(in crate::source::apply) fn accepted_members(
    selected: &mut Selected<'_, '_>,
    head: &published::SourceHead,
    writer: Option<(&str, u64)>,
) -> io::Result<Option<Vec<ImmutableObjectRef>>> {
    if !(1..=256).contains(&head.version) || !selected.lance_rules_absent(&head.source)? {return Ok(None);}
    accepted_chain(selected,head,writer,writer.is_some())
}

pub(in crate::source::apply) fn accepted_scalar_members(selected:&mut Selected<'_, '_>,
    proof:&super::super::lance_declaration::scalar_read::ScalarCut<'_>) -> io::Result<Option<Vec<ImmutableObjectRef>>> {
    // Quality publication rules govern WRITE. They do not erase an earlier accepted DATA roster.
    // This opaque token can only be made by the same-cut current ACL and original SQL/task verifier.
    accepted_chain(selected,proof.head(),None,true)
}

fn accepted_chain(selected:&mut Selected<'_, '_>, head:&published::SourceHead, writer:Option<(&str,u64)>,
    exact_empty:bool) -> io::Result<Option<Vec<ImmutableObjectRef>>> {
    if !(1..=256).contains(&head.version) {return Ok(None);}
    let table = head.source.table_uuid().map_err(err)?;
    let mut members = Vec::new();
    let mut previous = None;
    let mut rows = 0_u64;
    for version in 1..=head.version {
        let key = ordinary::version_key(selected.generation, table, version).map_err(err)?;
        let Some(SourceCell::LanceVersion(index)) = selected.source(key)? else {
            return Ok(None);
        };
        let key = ordinary::publication_key(selected.generation, &index.execution).map_err(err)?;
        let Some(SourceCell::LancePublication(row)) = selected.source(key)? else {
            return Ok(None);
        };
        let scope = &row.original.query.scope;
        if writer.is_some_and(|(principal, revision)| {
            scope.principal != principal || scope.authorization_revision != revision
        }) || row.source != head.source
            || index.table != table
            || index.version != version
            || ordinary::Version::accepted(&row).map_err(err)? != index
            || row.original.query.expected_head_revision != version
        {
            return Ok(None);
        }
        let Some(link) = journal::write::committed(selected, &index.execution)? else {
            return Ok(None);
        };
        if link.require_lance_pair(&row).is_err() {
            return Ok(None);
        }
        let (base, added) = match finalize::winners(selected, &row.original, Some(&mut members)) {
            Ok(pair) => pair,
            Err(PlanError::Storage(e)) => return Err(e),
            Err(_) => return Ok(None),
        };
        if base.source != head.source
            || base.schema != head.schema_sha256
            || rows.checked_add(added) != Some(row.original.rows)
            || previous.as_ref().map(|p: &ordinary::OrdinaryRoot| &p.manifest) != base.manifest.as_ref()
            || previous.as_ref().is_some_and(|p| p.payload_sha256 != base.source_digest)
        {
            return Ok(None);
        }
        rows = row.original.rows;
        previous = Some(row.root().map_err(err)?);
    }
    let mut seen = std::collections::BTreeSet::new();
    Ok((!selected.exhausted
        // Only the exact writer's pinned original may attest a real empty publication.
        // The loop above proved every elected zero-row sidecar, the SQL journal, and the positive manifest.
        // Compaction (no original writer) must still have material to compact.
        && (!members.is_empty() || (rows == 0 && exact_empty))
        && rows == head.rows
        && previous.as_ref() == head.ordinary.as_deref()
        && members.iter().all(|file| seen.insert(file.object_key.clone())))
        .then_some(members))
}
