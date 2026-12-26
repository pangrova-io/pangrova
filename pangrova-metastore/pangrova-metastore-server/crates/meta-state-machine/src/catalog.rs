//! Current catalog baseline and invalidation scans on the pinned view.
pub mod baseline {
    pub(crate) mod scan;
    pub use scan::{scan_current_catalogs, CatalogRosterScan};
}
pub mod invalidation {
    pub(crate) mod scan;
    pub use scan::{scan_catalog_events, CatalogEventScan};
}
