//! Membership and registry RPCs. Host assembly sees the two services and
//! their limits. Only the identity conversions cross into execution.
mod coordinator;
mod watch;
mod worker;
mod worker_registry_transport;
pub use coordinator::{CoordinatorMembershipService, required_catalog_memory};
pub(crate) use coordinator::{fence, wire_coordinator_fence};
pub use worker::WorkerRegistryService;
pub(crate) use worker::wire_worker_fence;
pub use worker_registry_transport::WorkerRegistryTransport;
