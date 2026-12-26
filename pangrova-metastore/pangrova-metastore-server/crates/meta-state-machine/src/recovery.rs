//! Recovery horizon and the selected scope roster for floor advancement.
pub(crate) mod horizon;
pub use horizon::{requires_live_ordinary_floor, source_custody_completion};
pub mod floor {
    pub(crate) mod advance;
    pub use advance::{
        read_floor_advance_roster, read_floor_scope_routes, SelectedFloorAdvanceRoster,
    };
}
