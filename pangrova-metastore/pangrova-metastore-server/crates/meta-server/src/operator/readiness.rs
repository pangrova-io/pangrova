//! Genuine read-only readiness probe over pinned mTLS RootDirectoryReadService.
//! Requires a fresh authorized leader ReadIndex observation; never accepts a
//! live PID, open port, or TLS handshake alone as readiness.
use crate::{
    clock::SystemReadClock,
    config::input::{hex, invalid, read_local, TLS_FILE_MAX},
};
use meta_protocol::{
    command::InstantValue, root::directory::ROOT_DIRECTORY_SCOPE, rpc as wire,
    storage::PersistedLogId,
};
use meta_raft::replica::TrustedReadClock;
use meta_service::peer::RemoteDirectoryClient;
use meta_service::transport::PinnedPeerVerifier;
use rustls::{
    pki_types::{pem::PemObject, CertificateDer},
    RootCertStore,
};
use std::{io, path::Path, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tonic::transport::{ClientTlsConfig, Endpoint, Identity};

pub const USAGE: &str = crate::cli::PROBE_READY_USAGE;
pub const REMOTE_USAGE: &str = crate::cli::PROBE_REMOTE_READY_USAGE;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadinessProof {
    pub applied_term: u64,
    pub applied_node_id: u64,
    pub applied_index: u64,
    pub group_membership: PersistedLogId,
    pub observed_epoch_second: i64,
    pub observed_nano: u32,
    pub expires_epoch_second: i64,
    pub expires_nano: u32,
}

impl ReadinessProof {
    pub fn to_json(&self) -> String {
        serde_json::json!({
            "ready": true,
            "applied_term": self.applied_term,
            "applied_node_id": self.applied_node_id,
            "applied_index": self.applied_index,
            "group_membership": self.group_membership,
            "observed_epoch_second": self.observed_epoch_second,
            "observed_nano": self.observed_nano,
            "expires_epoch_second": self.expires_epoch_second,
            "expires_nano": self.expires_nano,
        })
        .to_string()
    }
}

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

#[cfg(test)]
use super::limits::parse_probe_timeout as parse_timeout;

fn log_id(value: Option<wire::RaftLogId>) -> io::Result<PersistedLogId> {
    let id = value.ok_or_else(|| invalid("missing readiness log id"))?;
    Ok(PersistedLogId {
        term: id.term.ok_or_else(|| invalid("missing log term"))?,
        node_id: id.node_id.ok_or_else(|| invalid("missing log node id"))?,
        index: id.index.ok_or_else(|| invalid("missing log index"))?,
    })
}

fn observation_time(value: Option<wire::AnchorInstant>) -> io::Result<InstantValue> {
    let value = value.ok_or_else(|| invalid("missing readiness timestamp"))?;
    let time = InstantValue {
        epoch_second: value
            .epoch_second
            .ok_or_else(|| invalid("missing epoch second"))?,
        nano: value.nano.ok_or_else(|| invalid("missing nanoseconds"))?,
    };
    time.validate()
        .map_err(|_| invalid("invalid readiness timestamp"))?;
    Ok(time)
}

fn verify_response(
    expected: &wire::ReadRoute,
    response: wire::ResolveScopeRouteResponse,
    deadline: InstantValue,
    received: InstantValue,
) -> io::Result<ReadinessProof> {
    use wire::resolve_scope_route_response::Result as R;
    use wire::worker_unavailable::Reason;
    let resolved = match response.result {
        Some(R::Route(route)) => route,
        Some(R::Unavailable(u)) => {
            let kind = match u.reason() {
                Reason::PermissionDenied => io::ErrorKind::PermissionDenied,
                Reason::DeadlineExceeded => io::ErrorKind::TimedOut,
                Reason::NoQuorum | Reason::Unavailable | Reason::StaleRoute | Reason::Capacity => {
                    io::ErrorKind::WouldBlock
                }
                _ => io::ErrorKind::InvalidData,
            };
            return Err(io::Error::new(
                kind,
                format!("meta-server not ready (reason={})", u.reason),
            ));
        }
        None => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "empty readiness response",
            ))
        }
    };
    if resolved.route.as_ref() != Some(expected) {
        return Err(invalid(
            "resolved route differs from expected cluster/group/scope/epochs",
        ));
    }
    let applied = log_id(resolved.root_applied)?;
    let membership = log_id(resolved.group_membership)?;
    if !membership.at_or_before(applied)
        || expected
            .directory_revision
            .is_none_or(|rev| rev == 0 || rev > applied.index)
    {
        return Err(invalid(
            "readiness cut does not cover membership and directory revision",
        ));
    }
    let observed = observation_time(resolved.observed_at)?;
    let expires = observation_time(resolved.expires_at)?;
    // The server may shorten the grant to the remaining membership lease.
    // Network transit and decoding consume that grant as well.
    if observed > received || observed >= expires || expires > deadline {
        return Err(invalid("inconsistent readiness observation window"));
    }
    if received >= expires {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "readiness observation expired in transit",
        ));
    }
    Ok(ReadinessProof {
        applied_term: applied.term,
        applied_node_id: applied.node_id,
        applied_index: applied.index,
        group_membership: membership,
        observed_epoch_second: observed.epoch_second,
        observed_nano: observed.nano,
        expires_epoch_second: expires.epoch_second,
        expires_nano: expires.nano,
    })
}

pub async fn run(args: &[String]) -> io::Result<ReadinessProof> {
    run_with_clock(args, &SystemReadClock::default()).await
}

/// Execute one already parsed `probe-ready` command.
pub async fn execute(args: crate::cli::ProbeReadyArgs) -> io::Result<ReadinessProof> {
    run_probe_ready(args, &SystemReadClock::default()).await
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteReadinessProof {
    pub group_id_hex: String,
    pub local_applied: PersistedLogId,
    pub group_membership: PersistedLogId,
    pub bootstrap_committed: PersistedLogId,
    pub observed_nano: u32,
    pub expires_nano: u32,
    pub applied_term: u64,
    pub applied_node_id: u64,
    pub applied_index: u64,
    pub observed_epoch_second: i64,
    pub expires_epoch_second: i64,
}

impl RemoteReadinessProof {
    pub fn to_json(&self) -> String {
        serde_json::json!({
            "ready": true,
            "group_id_hex": self.group_id_hex,
            "local_applied": self.local_applied,
            "group_membership": self.group_membership,
            "bootstrap_committed": self.bootstrap_committed,
            "observed_nano": self.observed_nano,
            "expires_nano": self.expires_nano,
            "applied_term": self.applied_term,
            "applied_node_id": self.applied_node_id,
            "applied_index": self.applied_index,
            "observed_epoch_second": self.observed_epoch_second,
            "expires_epoch_second": self.expires_epoch_second,
        })
        .to_string()
    }
}

fn wire_log(id: PersistedLogId) -> wire::RaftLogId {
    wire::RaftLogId {
        term: Some(id.term),
        node_id: Some(id.node_id),
        index: Some(id.index),
    }
}

/// Dial the actual configured local socket. A signed advertised name supplies
/// TLS verification only. It may resolve to an external address behind NAT.
fn local_endpoint(
    mut bind: std::net::SocketAddr,
    advertised: &str,
) -> io::Result<(Endpoint, String)> {
    use std::net::{Ipv4Addr, Ipv6Addr};
    if bind.ip().is_unspecified() {
        bind.set_ip(if bind.is_ipv4() {
            Ipv4Addr::LOCALHOST.into()
        } else {
            Ipv6Addr::LOCALHOST.into()
        });
    }
    let endpoint = Endpoint::from_shared(advertised.to_owned()).map_err(ioerr)?;
    let uri = endpoint.uri();
    if uri.scheme_str() != Some("https")
        || uri.path() != "/"
        || uri.query().is_some()
        || uri
            .authority()
            .is_none_or(|value| value.as_str().contains('@'))
    {
        return Err(invalid("invalid qualified peer address"));
    }
    let host = uri.host().ok_or_else(|| invalid("missing peer TLS name"))?;
    let host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    Ok((
        Endpoint::from_shared(format!("https://{bind}")).map_err(ioerr)?,
        host,
    ))
}

/// The root and target are separate logs. A matching root placement alone
/// cannot replace an authenticated observation from this exact local voter.
fn local_readiness_cut(
    result: Result<wire::PeerLocalGroupReadinessResponse, tonic::Status>,
    original: &wire::PeerLocalGroupReadinessRequest,
    leaf: [u8; 32],
    root_applied: PersistedLogId,
    membership: PersistedLogId,
    bootstrap: PersistedLogId,
) -> io::Result<(PersistedLogId, PersistedLogId, InstantValue)> {
    let reply = result.map_err(|status| match status.code() {
        tonic::Code::Unimplemented => io::Error::new(
            io::ErrorKind::Unsupported,
            "peer lacks local readiness RPC; upgrade the server and probe together",
        ),
        _ => io::Error::other("local target readiness not confirmed"),
    })?;
    let root = log_id(reply.root_applied)?;
    let actual_membership = log_id(reply.group_membership)?;
    let actual_bootstrap = log_id(reply.bootstrap_committed)?;
    let applied = log_id(reply.local_applied)?;
    let observed = observation_time(reply.observed_at)?;
    if reply.original.as_ref() != Some(original)
        || reply.responder_certificate_sha256 != leaf
        || !root_applied.at_or_before(root)
        || actual_membership != membership
        || actual_bootstrap != bootstrap
        || !membership.at_or_before(bootstrap)
        || !bootstrap.at_or_before(applied)
    {
        return Err(invalid(
            "local target observation differs from the qualified placement",
        ));
    }
    Ok((root, applied, observed))
}

/// Both a current root placement and the local voter's durable target
/// observation are mandatory. A stopped voter retains its root enrollment.
pub async fn run_remote(args: &[String]) -> io::Result<RemoteReadinessProof> {
    run_remote_with_clock(args, Arc::new(SystemReadClock::default())).await
}

/// Execute one already parsed `probe-remote-ready` command.
pub async fn execute_remote(
    args: crate::cli::ProbeRemoteReadyArgs,
) -> io::Result<RemoteReadinessProof> {
    run_remote_parsed(args, Arc::new(SystemReadClock::default())).await
}

pub(crate) async fn run_remote_with_clock(
    args: &[String],
    clock: Arc<dyn TrustedReadClock>,
) -> io::Result<RemoteReadinessProof> {
    let args = crate::cli::parse_probe_remote_ready(args)?;
    run_remote_parsed(args, clock).await
}
async fn run_remote_parsed(
    args: crate::cli::ProbeRemoteReadyArgs,
    clock: Arc<dyn TrustedReadClock>,
) -> io::Result<RemoteReadinessProof> {
    let cap = args.timeout;
    let group = hex(&args.group_hex)?;
    let process = hex(&args.process_hex)?;
    let operator = crate::config::OperatorConfig::load(Path::new(&args.config))?;
    crate::runtime::require_local_group(&operator, &args.group_hex)?;
    let mut validated = operator.validate()?;
    let remote = validated.take_remote_authority()?;
    let crate::config::ValidatedHost {
        peer_bind,
        tls,
        groups,
        connect,
        peer_rpc,
        root_directory_requests,
        ..
    } = validated;
    let placement = groups
        .iter()
        .find(|group_config| group_config.placement.group_id == group)
        .map(|group_config| group_config.placement.clone())
        .ok_or_else(|| invalid("configured local remote group absent"))?;
    let tls = crate::runtime::trust(tls)?;
    let leaf = tls.leaf;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let client = RemoteDirectoryClient::new(
        remote.seeds,
        tls.identity.clone(),
        tls.chain.clone(),
        process.clone(),
        tls.roots.clone(),
        provider.clone(),
        clock.clone(),
        connect,
        peer_rpc.min(cap),
        Arc::new(Semaphore::new(root_directory_requests)),
    )?;
    let now = clock.now()?;
    let bounded = Duration::from_millis(
        u64::try_from(cap.as_millis().min(5000))
            .map_err(|_| invalid("invalid remote readiness deadline"))?,
    );
    let absolute = crate::clock::add_duration(now, bounded)
        .ok_or_else(|| invalid("invalid remote readiness deadline"))?;
    let deadline = meta_raft::replica::ReadDeadline::start(now, absolute)
        .map_err(|error| ioerr(format!("remote readiness deadline rejected: {error:?}")))?;
    let verified = tokio::time::timeout_at(
        deadline.monotonic_end(),
        client.current(&placement, deadline),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "remote readiness probe timed out"))??;
    verified
        .qualified
        .require_descriptor(&verified.descriptor, verified.root_applied)
        .map_err(ioerr)?;
    let voter = verified
        .descriptor
        .require_peer(placement.node_id, placement.storage_generation, leaf)
        .map_err(|_| invalid("remote voter not enrolled"))?;
    if !voter.voter || voter.placement != placement || voter.process_incarnation != process {
        return Err(invalid(
            "remote readiness placement differs from local enrollment",
        ));
    }
    let (endpoint, host) = local_endpoint(peer_bind, &voter.peer_endpoint)?;
    let pin = PinnedPeerVerifier::new(tls.roots, leaf, provider)?;
    let tls = ClientTlsConfig::new()
        .domain_name(host)
        .identity(tls.identity);
    let original = wire::PeerLocalGroupReadinessRequest {
        cluster_incarnation: placement.cluster_incarnation.clone(),
        group_id: placement.group_id.clone(),
        node_id: Some(placement.node_id),
        storage_generation: Some(placement.storage_generation),
        process_incarnation: process,
        root_applied: Some(wire_log(verified.root_applied)),
        qualification_sha256: verified.qualification_sha256()?.to_vec(),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(absolute.epoch_second),
            nano: Some(absolute.nano),
        }),
    };
    let expired = || {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "remote readiness deadline exceeded",
        )
    };
    let membership = verified.descriptor.membership_log_id;
    let bootstrap = verified.qualified.bootstrap_committed;
    let call = async {
        let channel = endpoint
            .tls_config_with_verifier(tls, pin)
            .map_err(ioerr)?
            .connect_timeout(connect.min(deadline.remaining_monotonic()))
            .connect()
            .await
            .map_err(|_| io::Error::other("local target peer unavailable"))?;
        let mut peer = wire::meta_peer_service_client::MetaPeerServiceClient::new(channel)
            .max_encoding_message_size(4096)
            .max_decoding_message_size(4096);
        deadline
            .check(clock.now()?, Some(now))
            .map_err(|_| expired())?;
        let mut request = tonic::Request::new(original.clone());
        request.set_timeout(deadline.remaining_monotonic());
        let result = peer
            .read_local_group_readiness(request)
            .await
            .map(|v| v.into_inner());
        local_readiness_cut(
            result,
            &original,
            leaf,
            verified.root_applied,
            membership,
            bootstrap,
        )
    };
    let (root, applied, observed) = tokio::time::timeout_at(deadline.monotonic_end(), call)
        .await
        .map_err(|_| expired())??;
    if observed < now || observed >= absolute {
        return Err(invalid(
            "local target observation differs from the qualified placement",
        ));
    }
    deadline
        .check(clock.now()?, Some(observed))
        .map_err(|_| expired())?;
    Ok(RemoteReadinessProof {
        group_id_hex: meta_common::hex::encode_lower(&placement.group_id),
        local_applied: applied,
        group_membership: membership,
        bootstrap_committed: bootstrap,
        applied_term: root.term,
        applied_node_id: root.node_id,
        applied_index: root.index,
        observed_epoch_second: observed.epoch_second,
        observed_nano: observed.nano,
        expires_epoch_second: absolute.epoch_second,
        expires_nano: absolute.nano,
    })
}

pub(crate) async fn run_with_clock(
    args: &[String],
    clock: &dyn TrustedReadClock,
) -> io::Result<ReadinessProof> {
    let args = crate::cli::parse_probe_ready(args)?;
    run_probe_ready(args, clock).await
}
async fn run_probe_ready(
    args: crate::cli::ProbeReadyArgs,
    clock: &dyn TrustedReadClock,
) -> io::Result<ReadinessProof> {
    let endpoint = Endpoint::from_shared(args.transport.endpoint.clone()).map_err(ioerr)?;
    if endpoint.uri().scheme_str() != Some("https")
        || endpoint.uri().authority().is_none()
        || endpoint
            .uri()
            .authority()
            .is_some_and(|authority| authority.as_str().contains('@'))
        || endpoint
            .uri()
            .path_and_query()
            .is_some_and(|v| v.as_str() != "/")
        || args.transport.tls_server_name.is_empty()
    {
        return Err(invalid(
            "explicit HTTPS endpoint and TLS server name required",
        ));
    }
    let expected_leaf: [u8; 32] = hex(&args.transport.server_leaf_sha256)?
        .try_into()
        .map_err(|_| invalid("exact server leaf pin required"))?;
    if expected_leaf == [0; 32] {
        return Err(invalid("nonzero exact server leaf pin required"));
    }
    let ca = read_local(Path::new(&args.transport.ca), TLS_FILE_MAX, false)?;
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&ca) {
        roots.add(cert.map_err(ioerr)?).map_err(ioerr)?;
    }
    let pin = PinnedPeerVerifier::new(
        Arc::new(roots),
        expected_leaf,
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )?;
    let tls = ClientTlsConfig::new()
        .domain_name(&args.transport.tls_server_name)
        .identity(Identity::from_pem(
            read_local(Path::new(&args.transport.certificate), TLS_FILE_MAX, false)?,
            read_local(Path::new(&args.transport.key), TLS_FILE_MAX, true)?,
        ));
    let cluster = hex(&args.cluster_hex)?;
    let group = hex(&args.group_hex)?;
    let scope = hex(&args.scope_id_hex)?;
    let owner_epoch = args.owner_epoch;
    let directory_rev = args.directory_revision;
    let authority_epoch = args.authority_epoch;
    let cap = args.timeout;
    let end = tokio::time::Instant::now() + cap;
    let deadline = crate::clock::add_duration(clock.now()?, cap)
        .ok_or_else(|| invalid("invalid readiness deadline"))?;
    let expected = wire::ReadRoute {
        cluster_incarnation: cluster,
        group_id: group,
        scope_id: scope,
        owner_epoch: Some(owner_epoch),
        directory_revision: Some(directory_rev),
        authority_epoch: Some(authority_epoch),
    };
    let req = wire::ResolveScopeRouteRequest {
        root_route: Some(wire::ReadRoute {
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            ..expected.clone()
        }),
        scope_id: expected.scope_id.clone(),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(deadline.epoch_second),
            nano: Some(deadline.nano),
        }),
    };
    let call = async {
        let channel = endpoint
            .tls_config_with_verifier(tls, pin)
            .map_err(ioerr)?
            .connect_timeout(cap)
            .timeout(cap)
            .connect()
            .await
            .map_err(ioerr)?;
        let mut client =
            wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(channel);
        let reply = client
            .resolve_scope_route(req)
            .await
            .map_err(ioerr)?
            .into_inner();
        let proof = verify_response(&expected, reply, deadline, clock.now()?)?;
        // A ready future can win the timeout race after a long scheduler stall.
        if tokio::time::Instant::now() >= end {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "readiness deadline exceeded",
            ));
        }
        Ok(proof)
    };
    tokio::time::timeout_at(end, call).await.map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "meta-server readiness probe timed out",
        )
    })?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_probe_dials_only_the_configured_socket() {
        for (bind, actual) in [
            ("0.0.0.0:9000", "https://127.0.0.1:9000/"),
            ("[::]:9001", "https://[::1]:9001/"),
            ("192.0.2.2:9002", "https://192.0.2.2:9002/"),
        ] {
            let (endpoint, name) =
                local_endpoint(bind.parse().unwrap(), "https://peer.example:8443").unwrap();
            assert_eq!(endpoint.uri().to_string(), actual);
            assert_eq!(name, "peer.example");
        }
        for bad in [
            "http://peer.example:8443",
            "https://caller@peer.example",
            "https://peer.example/path",
        ] {
            assert!(local_endpoint("127.0.0.1:9000".parse().unwrap(), bad).is_err());
        }
    }

    #[tokio::test]
    async fn remote_readiness_probe_requires_exact_command_bounds() {
        let clock = Arc::new(SystemReadClock::default());
        let args = ["probe-remote-ready", "/missing", "0001", "02", "3000"].map(String::from);
        let mut extra = args.to_vec();
        extra.push("extra".into());
        let mut wrong = args.clone();
        wrong[0] = "probe-ready".into();
        for bad in [&args[..1], &wrong[..], &extra[..]] {
            let error = run_remote_with_clock(bad, clock.clone()).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(error.to_string(), REMOTE_USAGE);
        }
        // A missing configuration cannot count as an argument rejection.
        for (field, input, reason) in [
            (2, "", "invalid canonical scope identity hex length"),
            (2, "AB", "noncanonical lowercase hex identity"),
            (3, "1", "invalid canonical scope identity hex length"),
            (3, "0F", "noncanonical lowercase hex identity"),
            (4, "0", "readiness probe timeout must be 1..10000 ms"),
            (4, "10001", "readiness probe timeout must be 1..10000 ms"),
        ] {
            let mut bad = args.clone();
            bad[field] = input.into();
            let error = run_remote_with_clock(&bad, clock.clone())
                .await
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(error.to_string(), reason);
        }
    }

    #[test]
    fn remote_probe_requires_the_local_peer_and_both_exact_log_histories() {
        fn wire_time(t: InstantValue) -> wire::AnchorInstant {
            wire::AnchorInstant {
                epoch_second: Some(t.epoch_second),
                nano: Some(t.nano),
            }
        }
        let log = |term, node_id, index| PersistedLogId {
            term,
            node_id,
            index,
        };
        let root = log(2, 1, 9);
        let membership = log(0, 0, 0);
        let bootstrap = log(3, 2, 22);
        let local = log(3, 2, 24);
        let leaf = [2; 32];
        let original = wire::PeerLocalGroupReadinessRequest {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"target".to_vec(),
            node_id: Some(2),
            storage_generation: Some(1),
            process_incarnation: b"target-process".to_vec(),
            root_applied: Some(wire_log(root)),
            qualification_sha256: vec![3; 32],
            absolute_deadline: Some(wire_time(at(105))),
        };
        let reply = wire::PeerLocalGroupReadinessResponse {
            original: Some(original.clone()),
            responder_certificate_sha256: leaf.to_vec(),
            root_applied: Some(wire_log(root)),
            group_membership: Some(wire_log(membership)),
            bootstrap_committed: Some(wire_log(bootstrap)),
            local_applied: Some(wire_log(local)),
            observed_at: Some(wire_time(at(101))),
        };
        let check =
            |result| local_readiness_cut(result, &original, leaf, root, membership, bootstrap);
        assert_eq!(check(Ok(reply.clone())).unwrap(), (root, local, at(101)));
        let mut other = reply.clone();
        other.original.as_mut().unwrap().process_incarnation.push(1);
        assert!(check(Ok(other)).is_err());
        let mut other = reply.clone();
        other.responder_certificate_sha256[0] ^= 1;
        assert!(check(Ok(other)).is_err());
        for wrong in [
            wire::PeerLocalGroupReadinessResponse {
                root_applied: Some(wire_log(log(2, 2, 9))),
                ..reply.clone()
            },
            wire::PeerLocalGroupReadinessResponse {
                group_membership: Some(wire_log(log(0, 1, 0))),
                ..reply.clone()
            },
            wire::PeerLocalGroupReadinessResponse {
                bootstrap_committed: Some(wire_log(log(3, 2, 21))),
                ..reply.clone()
            },
            wire::PeerLocalGroupReadinessResponse {
                local_applied: Some(wire_log(log(3, 1, 22))),
                ..reply
            },
        ] {
            assert!(check(Ok(wrong)).is_err());
        }
        let absent = check(Err(tonic::Status::unimplemented("old peer"))).unwrap_err();
        assert_eq!(absent.kind(), io::ErrorKind::Unsupported);
        let denied = check(Err(tonic::Status::permission_denied("peer detail"))).unwrap_err();
        assert_eq!(denied.to_string(), "local target readiness not confirmed");
    }

    #[test]
    fn readiness_probe_bounds_and_response_verification() {
        for bad in [
            "",
            "0",
            "10001",
            "-1",
            "+1",
            "abc",
            "000000000000000000001",
            "18446744073709551616",
        ] {
            assert_eq!(
                parse_timeout(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        assert_eq!(parse_timeout("1").unwrap(), Duration::from_millis(1));
        assert_eq!(parse_timeout("10000").unwrap(), Duration::from_secs(10));

        let route = current_route();
        let proof = verify_response(&route, reply(current()), at(105), at(101)).unwrap();
        assert_eq!(proof.applied_index, 3);
        assert_eq!(proof.group_membership.index, 0);
        assert!(proof.to_json().contains("\"ready\":true"));
        let foreign = wire::ReadRoute {
            cluster_incarnation: b"other".to_vec(),
            ..route
        };
        assert!(verify_response(&foreign, reply(current()), at(105), at(101)).is_err());
    }

    fn at(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }

    fn current_route() -> wire::ReadRoute {
        wire::ReadRoute {
            cluster_incarnation: b"c".to_vec(),
            group_id: b"g".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: Some(1),
            directory_revision: Some(2),
            authority_epoch: Some(1),
        }
    }

    fn current() -> wire::ResolvedScopeRoute {
        wire::ResolvedScopeRoute {
            route: Some(current_route()),
            root_applied: Some(wire::RaftLogId {
                term: Some(1),
                node_id: Some(0),
                index: Some(3),
            }),
            group_membership: Some(wire::RaftLogId {
                term: Some(0),
                node_id: Some(0),
                index: Some(0),
            }),
            observed_at: Some(wire::AnchorInstant {
                epoch_second: Some(100),
                nano: Some(0),
            }),
            expires_at: Some(wire::AnchorInstant {
                epoch_second: Some(105),
                nano: Some(0),
            }),
        }
    }

    fn reply(route: wire::ResolvedScopeRoute) -> wire::ResolveScopeRouteResponse {
        wire::ResolveScopeRouteResponse {
            result: Some(wire::resolve_scope_route_response::Result::Route(route)),
        }
    }

    #[test]
    fn readiness_requires_complete_membership_and_applied_directory_cut() {
        let mut route = current();
        let applied = route.root_applied.unwrap();
        let check =
            |candidate| verify_response(&current_route(), reply(candidate), at(105), at(102));
        for membership in [
            None,
            Some(wire::RaftLogId {
                term: None,
                ..applied
            }),
            Some(wire::RaftLogId {
                index: Some(4),
                ..applied
            }),
            Some(wire::RaftLogId {
                node_id: Some(1),
                ..applied
            }),
            Some(wire::RaftLogId {
                term: Some(2),
                index: Some(2),
                ..applied
            }),
        ] {
            route.group_membership = membership;
            assert!(check(route.clone()).is_err());
        }
        route.group_membership = Some(applied);
        assert!(check(route.clone()).is_ok());
        route.root_applied = Some(wire::RaftLogId {
            index: Some(1),
            ..applied
        });
        route.group_membership = route.root_applied;
        assert!(check(route).is_err());
    }

    #[test]
    fn readiness_requires_live_bounded_observation_on_receipt() {
        let mut route = current();
        route.expires_at = Some(wire::AnchorInstant {
            epoch_second: Some(102),
            nano: Some(1000),
        });
        let check =
            |r, deadline, received| verify_response(&current_route(), reply(r), deadline, received);
        let expiry = InstantValue {
            epoch_second: 102,
            nano: 1000,
        };
        assert!(check(route.clone(), at(105), at(102)).is_ok());
        assert_eq!(
            check(route.clone(), at(105), expiry).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert!(check(route.clone(), at(105), at(103)).is_err());
        assert!(check(route.clone(), at(105), at(99)).is_err());
        assert!(check(route.clone(), at(102), at(101)).is_err());
        route.observed_at.as_mut().unwrap().nano = Some(1_000_000_000);
        assert!(check(route, at(105), at(102)).is_err());
        let mut bad_expiry = current();
        bad_expiry.expires_at.as_mut().unwrap().nano = None;
        assert!(check(bad_expiry, at(106), at(101)).is_err());
    }

    #[test]
    fn readiness_preserves_typed_directory_failures() {
        for (reason, kind) in [
            (1, io::ErrorKind::WouldBlock),
            (2, io::ErrorKind::WouldBlock),
            (4, io::ErrorKind::PermissionDenied),
            (5, io::ErrorKind::TimedOut),
            (0, io::ErrorKind::InvalidData),
            (99, io::ErrorKind::InvalidData),
        ] {
            let response = wire::ResolveScopeRouteResponse {
                result: Some(wire::resolve_scope_route_response::Result::Unavailable(
                    wire::WorkerUnavailable { reason },
                )),
            };
            assert_eq!(
                verify_response(&current_route(), response, at(105), at(101))
                    .unwrap_err()
                    .kind(),
                kind
            );
        }
    }
}
