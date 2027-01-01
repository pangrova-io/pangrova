//! Recovery horizon and the selected scope roster for floor advancement.
pub mod floor;
pub(crate) mod horizon;
pub use horizon::{requires_live_ordinary_floor, source_custody_completion};
