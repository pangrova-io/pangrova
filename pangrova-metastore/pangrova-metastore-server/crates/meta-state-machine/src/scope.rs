//! Group recovery under the current scope grants.
pub mod recovery {
    pub(crate) mod apply;
    pub(crate) mod roster;
    pub use roster::{
        read_current_floor_roster, read_group_recovery_roster, SelectedFloorRoster,
        SelectedRecoveryGrant, SelectedRecoveryRoster,
    };
}
