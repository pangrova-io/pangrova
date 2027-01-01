//! Snapshot grant preimages and current administrator qualification.
pub(crate) mod admin;
pub use admin::{
    observe_scoped_archive_selection, require_current_admin, require_current_scoped_admin,
    require_qualified_recovery_admin, AdminPreimages, ScopedArchiveSelection,
};
