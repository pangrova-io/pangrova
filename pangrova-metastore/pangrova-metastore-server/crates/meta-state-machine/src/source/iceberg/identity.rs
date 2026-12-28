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
        cells.extend(indexes(self.identity()));
        cells
    }
}

pub(in crate::source) fn indexes(identity: IcebergIdentity) -> [SourceCell; 2] {
    [
        SourceCell::IcebergUuid(Box::new(identity.clone())),
        SourceCell::IcebergRoot(Box::new(identity)),
    ]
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
