// SPDX-License-Identifier: Apache-2.0
//! Only the original query's confirmed generation pin authorizes this private
//! input. No ordinary physical namespace permission is installed or inferred.
use super::*;
use meta_protocol::{
    managed::iceberg::{
        IcebergInput, IcebergInputProvenance, IcebergInputRequest, IcebergSnapshot,
    },
    source::acl::{IcebergReadPolicy, ReadColumn},
};

/// A private owner's response, not a public materialization directory field.
pub(in crate::source) fn locations(
    selected: &mut Selected<'_, '_>,
    row: &ReaderRow,
) -> io::Result<Option<(String, String)>> {
    let ReaderSelection::Pinned(generation) = &row.selection else {
        return Ok(None);
    };
    let g = selected.generation;
    let Some((at, Cell::Capture(capture))) =
        selected.table_cell::<Cell>(capture_key(g, &generation.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::ManagedIcebergTable(table)) =
        selected.source(capture.table_key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    if at != generation.generation_revision
        || capture.declaration.identity.name != row.intent.logical
        || capture.declaration.identity.subject != row.intent.subject
        || native_capture(selected, &capture)?.as_ref() != Some(generation.as_ref())
        || selected.exhausted
    {
        return Ok(None);
    }
    let table = *table;
    Ok(Some((table.location, table.metadata_location)))
}

/// Select exact Native input under the original pin and unchanged ACL cut.
/// Columns is the complete SDK-decoded output roster, not a query projection.
/// The worker independently verifies it against the exact metadata bytes and
/// same native receipt before any physical read is admitted.
pub(in crate::source) fn select_native(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    pin_revision: u64,
    request: &IcebergInputRequest,
    columns: &[ReadColumn],
    route: &MetaScopeRoute,
    now: InstantValue,
    transport_through: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<IcebergInput>> {
    let original = selected.original_publication_revision(&intent.owner)?;
    let Some(auth) = authorize(selected, intent, original, route, now, provider)? else {
        return Ok(None);
    };
    let Some((revision, row)) = current(selected, intent, now)? else {
        return Ok(None);
    };
    let ReaderSelection::Pinned(generation) = &row.selection else {
        return Ok(None);
    };
    let snapshot = IcebergSnapshot {
        head_revision: generation.native_head_revision,
        snapshot_id: generation.native_snapshot,
        head_sha256: generation.native_head_sha256,
    };
    if pin_revision != revision
        || request.tenant != intent.subject.tenant
        || request.principal != intent.subject.principal
        || request.authorization_revision != intent.authorization_revision
        || request.catalog != intent.logical.catalog
        || request.catalog_incarnation != generation.catalog_incarnation
        || request.catalog_revision != generation.catalog_revision
        || request.schema != meta_protocol::source::materialization::CANDIDATE_SCHEMA
        || request.table != generation.physical
        || request.table_uuid != Some(generation.table_uuid)
        || request.snapshot.as_ref() != Some(&snapshot)
        || !complete_unmasked_columns(columns)
    {
        return Ok(None);
    }
    let g = selected.generation;
    let Some((at, Cell::Capture(capture))) =
        selected.table_cell::<Cell>(capture_key(g, &generation.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    if at != generation.generation_revision
        || capture.refresh.request.revision != intent.authorization_revision
        || capture.declaration.identity.subject != intent.subject
        || native_capture(selected, &capture)?.as_ref() != Some(generation.as_ref())
    {
        return Ok(None);
    }
    let Some(SourceCell::ManagedIcebergTable(table)) =
        selected.source(capture.table_key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let native_key =
        published::source_head_identity_key(g, &table.table_identity(), &table.catalog_incarnation)
            .map_err(err)?;
    let Some(SourceCell::IcebergHead(head)) = selected.source(native_key)? else {
        return Ok(None);
    };
    let Some(accepted) = &head.accepted else {
        return Ok(None);
    };
    if ReaderGeneration::select(&capture, &table, &head).map_err(err)? != *generation.as_ref()
        || table.column_tags.requires_mask()
        || table.column_tags.bindings.keys().any(|(id, _)| {
            columns
                .binary_search_by_key(id, |column| column.field_id)
                .is_err()
        })
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, &intent.subject.tenant, &intent.subject.principal)? else {
        return Ok(None);
    };
    let valid_through = transport_through
        .min(row.valid_through)
        .min(auth.expires_at.unwrap_or(transport_through));
    if valid_through <= now || selected.exhausted {
        return Ok(None);
    }
    let policy = IcebergReadPolicy {
        table: table.table_identity(),
        catalog_incarnation: table.catalog_incarnation.clone(),
        table_uuid: table.table_uuid,
        principal: intent.subject.principal.clone(),
        authorization_revision: intent.authorization_revision,
        direct_roles: owned.direct_roles.roles.clone(),
        head_revision: snapshot.head_revision,
        metadata_location: table.metadata_location.clone(),
        snapshot_id: snapshot.snapshot_id,
        metadata: head.metadata.clone(),
        members: Vec::new(),
        row_filter: None,
        columns: columns.to_vec(),
    };
    // The Native membership proof binds the output's exact file roster,
    // not copied from the source or a later head.
    let membership = accepted
        .membership
        .commitment(&head.identity, ManagedFormat::Iceberg, accepted.fingerprint)
        .map_err(err)?;
    Ok(Some(IcebergInput {
        table: *table,
        snapshot,
        provenance: IcebergInputProvenance::NativeMembership(membership),
        policy,
        valid_through,
    }))
}

fn complete_unmasked_columns(columns: &[ReadColumn]) -> bool {
    if columns.is_empty() || columns.len() > 1024 {
        return false;
    }
    let mut prior = 0;
    let mut names = std::collections::BTreeSet::new();
    columns.iter().all(|column| {
        let valid = column.field_id > prior
            && column.field_id <= i32::MAX as u32
            && !column.name.is_empty()
            && column.name.len() <= 256
            && !column.name.contains('\0')
            && column.readable
            && column.mask.is_none()
            && names.insert(&column.name);
        prior = column.field_id;
        valid
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dedicated_reader_requires_sorted_unique_unmasked_full_field_roster() {
        let column = |id, name: &str| ReadColumn {
            field_id: id,
            name: name.into(),
            readable: true,
            mask: None,
        };
        assert!(complete_unmasked_columns(&[
            column(1, "id"),
            column(2, "value")
        ]));
        assert!(!complete_unmasked_columns(&[]));
        assert!(!complete_unmasked_columns(&[
            column(2, "id"),
            column(1, "value")
        ]));
        assert!(!complete_unmasked_columns(&[
            column(1, "id"),
            column(2, "id")
        ]));
        let mut masked = column(1, "id");
        masked.mask = Some("masked".into());
        assert!(!complete_unmasked_columns(&[masked]));
    }
}
