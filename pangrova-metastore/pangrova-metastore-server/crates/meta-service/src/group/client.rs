//! One RPC per command. Only Resolve asks about the outcome of a prior submission.
use super::{
    MAX_RESPONSE_BYTES,
    reply::{self, Expected, GroupStatus},
};
use crate::codec::{wire_route, wire_time};
use meta_protocol::{
    command::InstantValue,
    group::provision::{MAX_ROOT_GROUP_RPC_BYTES, RootGroupAction, RootGroupIntent},
    rpc as wire,
};
use meta_raft::state_machine::{
    TrustedReadClock,
    read::deadline::{DeadlineFailure, ReadDeadline},
};
use std::{io, time::Duration};
use tonic::{Request, transport::Channel};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GroupOperation {
    Submit,
    Resolve,
    Read,
}

pub enum GroupReply {
    Receipt(Vec<u8>),
    Status(GroupStatus),
}

pub struct GroupCommand(Prepared);

enum Prepared {
    Submit {
        original: wire::RootGroupMutationRequest,
        expected: Expected,
        start: InstantValue,
        end: InstantValue,
    },
    Resolve {
        original: wire::RootGroupMutationRequest,
        expected: Expected,
    },
    Read {
        route: wire::ReadRoute,
        group_id: Vec<u8>,
    },
}

fn bad_intent() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "expected canonical signed root group provision or refresh",
    )
}

fn timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "root group deadline exceeded, resolve any unknown submission with resolve-root-group and the exact original intent",
    )
}

fn clock_error(e: DeadlineFailure) -> io::Error {
    match e {
        DeadlineFailure::Exceeded => timeout(),
        DeadlineFailure::ClockRegressed => io::Error::other("root group operator clock regressed"),
    }
}

fn unavailable(v: wire::RootRecoveryUnavailable) -> io::Error {
    use wire::RootRecoveryUnavailableReason as Reason;
    match v.reason() {
        Reason::Unspecified => reply::invalid(),
        Reason::PermissionDenied => io::Error::new(
            io::ErrorKind::PermissionDenied,
            "root group permission denied",
        ),
        Reason::Deadline => timeout(),
        reason => io::Error::new(
            io::ErrorKind::WouldBlock,
            format!(
                "root group unavailable ({}), never reissue automatically",
                reason.as_str_name()
            ),
        ),
    }
}

fn rpc_error(s: tonic::Status) -> io::Error {
    if s.code() == tonic::Code::DeadlineExceeded {
        return timeout();
    }
    io::Error::other(format!(
        "root group RPC failed ({:?}), resolve any unknown submission with resolve-root-group, never reissue automatically",
        s.code()
    ))
}

fn bounded<T>(value: T, limit: ReadDeadline) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(limit.remaining_monotonic());
    request
}

impl GroupCommand {
    /// Decode and bind all fields before opening the connection. Activation is internal.
    pub fn prepare(operation: GroupOperation, raw: &[u8]) -> io::Result<Self> {
        use wire::root_group_mutation_request::Action;
        let (intent, intent_sha256) =
            RootGroupIntent::decode_with_digest(raw).map_err(|_| bad_intent())?;
        let group_id = intent.group_id().to_vec();
        let (route, start, expiry) = match &intent.action {
            RootGroupAction::Provision(v) => {
                let m = &v.manifest;
                (&m.body.root_route, m.not_before, m.expires_at)
            }
            RootGroupAction::Refresh {
                authorization: a, ..
            } => (&a.current_root_route, a.not_before, a.expires_at),
            RootGroupAction::Activate { .. } => return Err(bad_intent()),
        };
        let route = wire_route(route.clone());
        // Current state does not require serializing signatures or a mutation.
        if operation == GroupOperation::Read {
            return Ok(Self(Prepared::Read { route, group_id }));
        }
        let expected_receipt = intent.action.expected_receipt().map_err(|_| bad_intent())?;
        let action = match intent.action {
            RootGroupAction::Provision(v) => Action::Provision(wire::RootGroupProvision {
                signed_canonical_manifest: v.encode().map_err(|_| bad_intent())?,
            }),
            RootGroupAction::Refresh {
                authorization: a, ..
            } => Action::Refresh(wire::RootGroupRefresh {
                group_id: group_id.clone(),
                signed_canonical_refresh: a.encode().map_err(|_| bad_intent())?,
            }),
            RootGroupAction::Activate { .. } => return Err(bad_intent()),
        };
        let original = wire::RootGroupMutationRequest {
            root_route: Some(route),
            operation_id: intent.operation_id.clone(),
            original_admin_certificate_sha256: intent.administrator_certificate.to_vec(),
            original_admin_enrollment_revision: Some(intent.administrator_revision),
            absolute_deadline: Some(wire_time(intent.absolute_deadline)),
            intent_sha256: intent_sha256.to_vec(),
            action: Some(action),
        };
        let expected = Expected {
            absolute_deadline: intent.absolute_deadline,
            operation_id: intent.operation_id,
            intent_sha256,
            group_id,
            expected_receipt,
        };
        Ok(Self(if operation == GroupOperation::Submit {
            Prepared::Submit {
                original,
                expected,
                start,
                end: expiry.min(intent.absolute_deadline),
            }
        } else {
            Prepared::Resolve { original, expected }
        }))
    }

    fn deadline(&self, now: InstantValue, cap: Duration) -> io::Result<ReadDeadline> {
        if cap.is_zero() || cap > Duration::from_secs(5) {
            return Err(bad_intent());
        }
        let mut until = meta_protocol::state::plus_millis(now, cap.as_millis() as i64)
            .map_err(|_| bad_intent())?;
        if let Prepared::Submit { start, end, .. } = &self.0 {
            if now < *start {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "root group authorization has not started",
                ));
            }
            until = until.min(*end);
        }
        ReadDeadline::start(now, until).map_err(clock_error)
    }

    /// Include the pinned handshake and reply validation in the same wall/monotonic budget.
    pub async fn execute(
        self,
        endpoint: tonic::transport::Endpoint,
        clock: &dyn TrustedReadClock,
        cap: Duration,
    ) -> io::Result<GroupReply> {
        let limit = self.deadline(clock.now()?, cap)?;
        let request = async {
            let channel = endpoint
                .connect_timeout(limit.remaining_monotonic())
                .connect()
                .await
                .map_err(|_| io::Error::other("root group mTLS connection failed"))?;
            let observed = clock.now()?;
            limit.check(observed, None).map_err(clock_error)?;
            let reply = self.call(channel, limit).await?;
            limit
                .check(clock.now()?, Some(observed))
                .map_err(clock_error)?;
            Ok(reply)
        };
        tokio::time::timeout_at(limit.monotonic_end(), request)
            .await
            .map_err(|_| timeout())?
    }

    async fn call(self, channel: Channel, limit: ReadDeadline) -> io::Result<GroupReply> {
        use wire::root_group_provision_service_client::RootGroupProvisionServiceClient;
        let mut client = RootGroupProvisionServiceClient::new(channel)
            .max_encoding_message_size(MAX_ROOT_GROUP_RPC_BYTES)
            .max_decoding_message_size(MAX_RESPONSE_BYTES);
        let deadline = limit.absolute_deadline();
        match self.0 {
            Prepared::Submit {
                original, expected, ..
            } => {
                use wire::root_group_mutation_response::Result as R;
                let result = client
                    .mutate_root_group(bounded(original, limit))
                    .await
                    .map_err(rpc_error)?
                    .into_inner();
                match result.result.ok_or_else(reply::invalid)? {
                    R::Receipt(r) => expected.receipt(r).map(GroupReply::Receipt),
                    R::Unavailable(v) => Err(unavailable(v)),
                }
            }
            Prepared::Resolve { original, expected } => {
                use wire::resolve_root_group_response::Result as R;
                let value = wire::ResolveRootGroupRequest {
                    original: Some(original),
                    status_deadline: Some(wire_time(deadline)),
                };
                let result = client
                    .resolve_root_group(bounded(value, limit))
                    .await
                    .map_err(rpc_error)?
                    .into_inner();
                match result.result.ok_or_else(reply::invalid)? {
                    R::Receipt(r) => expected.receipt(r).map(GroupReply::Receipt),
                    R::Missing(m) => Err(expected.missing(m)),
                    R::Unavailable(v) => Err(unavailable(v)),
                }
            }
            Prepared::Read { route, group_id } => {
                use wire::read_root_group_status_response::Result as R;
                let value = wire::ReadRootGroupStatusRequest {
                    root_route: Some(route),
                    group_id: group_id.clone(),
                    absolute_deadline: Some(wire_time(deadline)),
                };
                let result = client
                    .read_root_group_status(bounded(value, limit))
                    .await
                    .map_err(rpc_error)?
                    .into_inner();
                match result.result.ok_or_else(reply::invalid)? {
                    R::Observation(v) => {
                        reply::observation(group_id, v, deadline).map(GroupReply::Status)
                    }
                    R::Unavailable(v) => Err(unavailable(v)),
                }
            }
        }
    }
}
#[cfg(test)]
mod tests;
