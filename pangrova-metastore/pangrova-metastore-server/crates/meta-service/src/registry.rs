//! Membership and registry RPCs. Host assembly sees the two services and
//! their limits. Only the identity conversions cross into execution.
mod coordinator;
mod watch;
mod worker;
pub(crate) use coordinator::{fence, wire_coordinator_fence};
pub use coordinator::{required_catalog_memory, CoordinatorMembershipService};
pub(crate) use worker::wire_worker_fence;
pub use worker::WorkerRegistryService;
