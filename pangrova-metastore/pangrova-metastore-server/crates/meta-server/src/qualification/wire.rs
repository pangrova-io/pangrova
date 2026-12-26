//! Exact wire fields used by qualification clients. Missing fields fail the test.
use super::{shift, AdvancingClock};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    rpc as wire,
    storage::PersistedLogId,
};
use meta_raft::state_machine::TrustedReadClock;
use tonic::transport::Channel;

pub(super) type ExecutionClient =
    wire::execution_owner_service_client::ExecutionOwnerServiceClient<Channel>;

pub(crate) fn wire_time(t: InstantValue) -> wire::AnchorInstant {
    wire::AnchorInstant {
        epoch_second: Some(t.epoch_second),
        nano: Some(t.nano),
    }
}

pub(crate) fn from_wire_time(t: &wire::AnchorInstant) -> InstantValue {
    InstantValue {
        epoch_second: t.epoch_second.unwrap(),
        nano: t.nano.unwrap(),
    }
}

pub(crate) fn wire_log(id: PersistedLogId) -> wire::RaftLogId {
    wire::RaftLogId {
        term: Some(id.term),
        node_id: Some(id.node_id),
        index: Some(id.index),
    }
}

pub(crate) fn from_wire_log(id: &wire::RaftLogId) -> PersistedLogId {
    PersistedLogId {
        term: id.term.unwrap(),
        node_id: id.node_id.unwrap(),
        index: id.index.unwrap(),
    }
}

pub(crate) fn wire_route(r: &MetaScopeRoute) -> wire::ReadRoute {
    wire::ReadRoute {
        cluster_incarnation: r.cluster_incarnation.clone(),
        group_id: r.group_id.clone(),
        scope_id: r.scope_id.clone(),
        owner_epoch: Some(r.owner_epoch),
        directory_revision: Some(r.directory_revision),
        authority_epoch: Some(r.authority_epoch),
    }
}

pub(crate) fn from_wire_route(r: &wire::ReadRoute) -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: r.cluster_incarnation.clone(),
        group_id: r.group_id.clone(),
        scope_id: r.scope_id.clone(),
        owner_epoch: r.owner_epoch.unwrap(),
        directory_revision: r.directory_revision.unwrap(),
        authority_epoch: r.authority_epoch.unwrap(),
    }
}

pub(crate) fn wire_deadline(clock: &AdvancingClock, seconds: i64) -> wire::AnchorInstant {
    wire_time(shift(clock.now().unwrap(), seconds))
}
