//! Shared v1 fields at the gRPC boundary. Domain-specific constraints, including
//! when a zero log index or digest is forbidden, stay with the consuming operation.
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    rpc as wire,
    storage_model::PersistedLogId,
};
use meta_raft::state_machine::ReadFailure;
use tonic::Status;

// The proposal already committed. Losing authorization while encoding
// its receipt cannot turn an unknown outcome into a definite rejection.
pub(crate) fn post_commit_failure(error: ReadFailure) -> ReadFailure {
    match error {
        ReadFailure::PermissionDenied => ReadFailure::Unavailable,
        other => other,
    }
}

pub(crate) fn invalid(name: &str) -> Status {
    Status::invalid_argument(name.to_owned())
}

pub(crate) fn required<T>(v: Option<T>, name: &str) -> Result<T, Status> {
    v.ok_or_else(|| invalid(name))
}

pub(crate) fn route(w: wire::ReadRoute) -> Result<MetaScopeRoute, Status> {
    let r = MetaScopeRoute {
        cluster_incarnation: w.cluster_incarnation,
        group_id: w.group_id,
        scope_id: w.scope_id,
        owner_epoch: required(w.owner_epoch, "owner epoch presence")?,
        directory_revision: required(w.directory_revision, "directory revision presence")?,
        authority_epoch: required(w.authority_epoch, "authority epoch presence")?,
    };
    r.validate().map_err(|_| invalid("invalid exact route"))?;
    Ok(r)
}

pub(crate) fn time(w: wire::AnchorInstant) -> Result<InstantValue, Status> {
    let t = InstantValue {
        epoch_second: required(w.epoch_second, "epoch second presence")?,
        nano: required(w.nano, "nano presence")?,
    };
    t.validate().map_err(|_| invalid("invalid exact time"))?;
    Ok(t)
}

pub(crate) fn wire_route(r: MetaScopeRoute) -> wire::ReadRoute {
    wire::ReadRoute {
        cluster_incarnation: r.cluster_incarnation,
        group_id: r.group_id,
        scope_id: r.scope_id,
        owner_epoch: Some(r.owner_epoch),
        directory_revision: Some(r.directory_revision),
        authority_epoch: Some(r.authority_epoch),
    }
}

pub(crate) fn wire_time(t: InstantValue) -> wire::AnchorInstant {
    wire::AnchorInstant {
        epoch_second: Some(t.epoch_second),
        nano: Some(t.nano),
    }
}

/// Decode a wire digest at its exact width. Callers decide whether the
/// all-zero value is valid for the particular field.
pub(crate) fn require_sha256_bytes(value: Vec<u8>) -> Result<[u8; 32], Status> {
    value
        .try_into()
        .map_err(|_| invalid("exact SHA-256 required"))
}

pub(crate) fn log(w: wire::RaftLogId) -> Result<PersistedLogId, Status> {
    Ok(PersistedLogId {
        term: required(w.term, "term")?,
        node_id: required(w.node_id, "node")?,
        index: required(w.index, "index")?,
    })
}

pub(crate) fn wire_log(v: PersistedLogId) -> wire::RaftLogId {
    wire::RaftLogId {
        term: Some(v.term),
        node_id: Some(v.node_id),
        index: Some(v.index),
    }
}

/// v1 directory, registry and membership all use this exact wire result.
pub(crate) fn worker_unavailable(v: ReadFailure) -> wire::WorkerUnavailable {
    use wire::worker_unavailable::Reason as R;
    wire::WorkerUnavailable {
        reason: match v {
            ReadFailure::NoQuorum => R::NoQuorum,
            ReadFailure::Unavailable => R::Unavailable,
            ReadFailure::StaleRoute => R::StaleRoute,
            ReadFailure::PermissionDenied => R::PermissionDenied,
            ReadFailure::DeadlineExceeded => R::DeadlineExceeded,
        } as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[test]
    fn route_preserves_all_fences_and_rejects_missing_or_zero_revisions() {
        let expected = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: b"scope".to_vec(),
            owner_epoch: 7,
            directory_revision: 23,
            authority_epoch: 11,
        };
        let mut encoded = wire_route(expected.clone());
        assert_eq!(route(encoded.clone()).unwrap(), expected);
        for revision in [None, Some(0)] {
            encoded.directory_revision = revision;
            assert_eq!(
                route(encoded.clone()).unwrap_err().code(),
                Code::InvalidArgument
            );
        }
    }

    #[test]
    fn zero_and_absence_are_distinct_on_the_wire() {
        let instant = InstantValue {
            epoch_second: -1,
            nano: 0,
        };
        assert_eq!(time(wire_time(instant)).unwrap(), instant);
        for nano in [None, Some(1_000_000_000)] {
            let invalid = wire::AnchorInstant {
                nano,
                ..wire_time(instant)
            };
            assert_eq!(time(invalid).unwrap_err().code(), Code::InvalidArgument);
        }
        let id = PersistedLogId {
            term: 3,
            node_id: 0,
            index: 7,
        };
        let mut encoded = wire_log(id);
        assert_eq!(log(encoded.clone()).unwrap(), id);
        encoded.node_id = None;
        assert_eq!(log(encoded).unwrap_err().code(), Code::InvalidArgument);
    }

    #[test]
    fn sha256_bytes_preserve_the_exact_digest_and_report_wrong_widths() {
        let digest: [u8; 32] = std::array::from_fn(|n| n as u8);
        assert_eq!(require_sha256_bytes(digest.to_vec()).unwrap(), digest);
        assert_eq!(require_sha256_bytes(vec![0; 32]).unwrap(), [0; 32]);
        assert_eq!(require_sha256_bytes(vec![1; 32]).unwrap(), [1; 32]);
        for length in [31, 33] {
            let error = require_sha256_bytes(vec![1; length]).unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument);
            assert_eq!(error.message(), "exact SHA-256 required");
        }
    }
}
