//! Receipt admission, coverage selection and staged retirement.
pub(crate) mod admission;
pub(crate) mod control;
pub(crate) mod retirement;
pub use admission::{
    decide_selected, select_current_archive_read, OperationIdentity, SelectedArchiveRead,
};
pub use control::{
    preview_receipt_archive_control, require_current_archive_maintenance,
    require_original_provider_slot_custody, select_coverage_current_read,
    select_coverage_extension, select_coverage_extension_after_admit, select_coverage_maintenance,
    CoverageExtensionPurpose, SelectedCoverageExtension, SelectedCoverageMaintenance,
    SelectedCoverageRead,
};
