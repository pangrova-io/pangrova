//! One logical row owns the name, stable UUID and native storage root.
//! DROP removes the name, but cannot prove external data was purged.
use super::*;
use crate::source::table::LogicalRow;
use meta_protocol::managed::iceberg::IcebergIdentity;

impl LogicalRow for ManagedIcebergNamespace {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        vec![SourceCell::ManagedIcebergNamespace(Box::new(self.clone()))]
    }
}

impl LogicalRow for ManagedIcebergTable {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        let mut cells = vec![SourceCell::ManagedIcebergTable(Box::new(self.clone()))];
        cells.extend(live_indexes(self));
        cells
    }
}

pub(in crate::source) fn indexes(identity: IcebergIdentity) -> [SourceCell; 2] {
    [
        SourceCell::IcebergUuid(Box::new(identity.clone())),
        SourceCell::IcebergRoot(Box::new(identity)),
    ]
}

pub(in crate::source) fn live_indexes(
    table: &ManagedIcebergTable,
) -> impl Iterator<Item = SourceCell> + '_ {
    indexes(table.identity()).into_iter().chain(
        table
            .model_references()
            .map(|r| SourceCell::ModelReference(Box::new(r))),
    )
}

enum DropImage<'a> {
    Live(&'a ManagedIcebergTable),
    Retained(IcebergIdentity),
}

impl LogicalRow for DropImage<'_> {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        match self {
            Self::Live(table) => table.records(),
            Self::Retained(identity) => indexes(identity.clone()).into(),
        }
    }
}

pub(super) fn plan_drop(
    selected: &mut Selected<'_, '_>,
    table: &ManagedIcebergTable,
    revision: u64,
) -> io::Result<Option<Vec<Change>>> {
    selected.plan_row(
        Some(&DropImage::Live(table)),
        Some(&DropImage::Retained(table.retained().map_err(err)?)),
        revision,
    )
}

/// One point selection verifies the live name, parent, UUID and storage root. No raw
/// pointer escapes unless all three records agree at the same committed revision.
pub(in crate::source) fn resolve(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    catalog: &str,
    inc: &str,
    catalog_revision: u64,
    namespace: &str,
    table: &str,
    uuid: Option<[u8; 16]>,
) -> io::Result<Option<ManagedIcebergTable>> {
    let generation = selected.generation;
    let key = table_key(generation, tenant, catalog, inc, namespace, table).map_err(err)?;
    if let Some((version, value)) = decode_table(selected, key, catalog_revision)? {
        if uuid.is_some_and(|uuid| uuid != value.table_uuid) {
            return Err(err("managed Iceberg UUID differs from name binding"));
        }
        if decode_namespace(
            selected,
            namespace_key(generation, tenant, catalog, inc, namespace).map_err(err)?,
            catalog_revision,
        )?
        .is_none()
        {
            if selected.exhausted {
                return Ok(None);
            }
            return Err(err("managed Iceberg table lacks parent namespace"));
        }
        for index in live_indexes(&value) {
            let key = index.key(generation).map_err(err)?;
            if selected.table_cell::<SourceCell>(key)? != Some((version, index)) {
                if selected.exhausted {
                    return Ok(None);
                }
                return Err(err("managed Iceberg table index mismatch"));
            }
        }
        return Ok(Some(value));
    } else if uuid.is_some() && !selected.exhausted {
        return Err(err("managed Iceberg UUID lacks a live binding"));
    }
    Ok(None)
}
