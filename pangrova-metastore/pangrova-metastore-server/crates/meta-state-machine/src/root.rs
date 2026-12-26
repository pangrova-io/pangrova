//! Root authority, group bootstrap and conditional transitions.
pub(crate) mod actor {
    pub(crate) mod apply;
}
pub(crate) mod admin {
    pub(crate) mod authority;
}
pub mod backup {
    pub(crate) mod apply;
    pub use apply::{require_capture_grants, require_floor_read_grants};
}
pub mod emergency {
    pub(crate) mod apply;
    pub use apply::{
        prepare_current_emergency, read_post_release_authority_cut, EmergencyPreflight,
    };
}
pub mod genesis {
    mod apply;
    pub use apply::{initial_capacity, preflight, stage, stage_ready, stage_retention};
}
pub mod group {
    pub(crate) mod apply;
    pub use apply::stage_target;
}
pub(crate) mod recovery {
    pub(crate) mod anchor;
}
pub(crate) mod scope {
    pub(crate) mod apply;
}
