//! Isolated official OpenRaft storage adapter candidate, not a production TypeConfig.
//! The canonical typed codec and actual lifecycle owner must be supplied by the Meta workspace.
mod bounds;
mod order;
pub(crate) mod retention;
mod source_reservation;
mod coverage_reservation;
mod receipt_reservation;
mod store;
mod startup;
pub use startup::StartupRelation;
mod canonical;
pub use canonical::CanonicalLogCodec;
pub use store::{LogCodec, Marker, StoreAdapter, StoreReader, StoreLimits};

#[cfg(test)]
pub mod qualification;
#[cfg(test)]
mod continuous_retention_qualification;

#[cfg(test)]
pub mod official_suite;

#[cfg(test)]
pub mod renewal_case;
