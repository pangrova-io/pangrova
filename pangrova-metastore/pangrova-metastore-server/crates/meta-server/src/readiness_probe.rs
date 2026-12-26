//! Genuine read-only readiness probe over pinned mTLS RootDirectoryReadService.
//! Requires a fresh authorized leader ReadIndex observation; never accepts a
//! live PID, open port, or TLS handshake alone as readiness.
use std::{io, path::Path, sync::Arc, time::Duration};
use meta_service::remote_directory_client::RemoteDirectoryClient;
use tokio::sync::Semaphore;
use meta_protocol::{command_model::InstantValue, root_directory_model::ROOT_DIRECTORY_SCOPE, rpc as wire};
use meta_raft::state_machine::TrustedReadClock;
use meta_service::peer_tls::PinnedPeerVerifier;
use rustls::{RootCertStore, pki_types::{CertificateDer, pem::PemObject}};
use tonic::transport::{ClientTlsConfig, Endpoint, Identity};
use crate::{config_model::{TLS_FILE_MAX, hex, invalid, read_local}, system_clock::SystemReadClock};

pub const USAGE: &str = "meta-server probe-ready <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <client.pem> <client.key> <cluster-hex> <group-hex> <scope-id-hex> <owner-epoch> <directory-rev> <authority-epoch> <timeout-ms>";
pub const REMOTE_USAGE: &str = "meta-server probe-remote-ready <config.json> <group-id-hex> <process-incarnation-hex> <timeout-ms>";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadinessProof {
    pub applied_term: u64,
    pub applied_node_id: u64,
    pub applied_index: u64,
    pub observed_epoch_second: i64,
    pub expires_epoch_second: i64,
}

impl ReadinessProof {
    pub fn to_json(&self) -> String {
        serde_json::json!({
            "ready": true,
            "applied_term": self.applied_term,
            "applied_node_id": self.applied_node_id,
            "applied_index": self.applied_index,
            "observed_epoch_second": self.observed_epoch_second,
            "expires_epoch_second": self.expires_epoch_second,
        })
        .to_string()
    }
}

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn parse_timeout(text: &str) -> io::Result<Duration> {
    let millis = text.parse::<u64>().map_err(ioerr)?;
    if !(1..=10_000).contains(&millis) {
        return Err(invalid("readiness probe timeout must be 1..10000 ms"));
    }
    Ok(Duration::from_millis(millis))
}

fn parse_positive_u64(text: &str, name: &'static str) -> io::Result<u64> {
    let value = text.parse::<u64>().map_err(|_| invalid(name))?;
    if value == 0 {
        return Err(invalid(name));
    }
    Ok(value)
}

fn wall_deadline(now: InstantValue, cap: Duration) -> io::Result<InstantValue> {
    let nanos = u64::from(now.nano) + u64::from(cap.subsec_nanos());
    let secs = cap.as_secs().checked_add(nanos / 1_000_000_000)
        .and_then(|v| i64::try_from(v).ok())
        .ok_or_else(|| invalid("readiness deadline overflow"))?;
    Ok(InstantValue {
        epoch_second: now.epoch_second.checked_add(secs).ok_or_else(|| invalid("readiness deadline overflow"))?,
        nano: (nanos % 1_000_000_000) as u32,
    })
}

pub(crate) fn verify_response(
    expected_cluster: &[u8],
    expected_group: &[u8],
    expected_scope: &[u8],
    expected_owner_epoch: u64,
    expected_directory_rev: u64,
    expected_authority_epoch: u64,
    response: wire::ResolveScopeRouteResponse,
) -> io::Result<ReadinessProof> {
    use wire::resolve_scope_route_response::Result as R;
    let resolved = match response.result {
        Some(R::Route(route)) => route,
        Some(R::Unavailable(u)) => {
            let kind = match u.reason {
                2 => io::ErrorKind::PermissionDenied,
                5 => io::ErrorKind::TimedOut,
                _ => io::ErrorKind::WouldBlock,
            };
            return Err(io::Error::new(kind, format!("meta-server not ready (reason={})", u.reason)));
        }
        None => return Err(io::Error::new(io::ErrorKind::InvalidData, "empty readiness response")),
    };
    let route = resolved.route.ok_or_else(|| invalid("missing resolved scope route"))?;
    if route.cluster_incarnation != expected_cluster
        || route.group_id != expected_group
        || route.scope_id != expected_scope
        || route.owner_epoch != Some(expected_owner_epoch)
        || route.directory_revision != Some(expected_directory_rev)
        || route.authority_epoch != Some(expected_authority_epoch)
    {
        return Err(invalid("resolved route differs from expected cluster/group/scope/epochs"));
    }
    let applied = resolved.root_applied.ok_or_else(|| invalid("missing root_applied cut"))?;
    let term = applied.term.ok_or_else(|| invalid("missing applied term"))?;
    let node_id = applied.node_id.ok_or_else(|| invalid("missing applied node_id"))?;
    let index = applied.index.filter(|&v| v > 0).ok_or_else(|| invalid("non-positive applied index"))?;
    let observed = resolved.observed_at.ok_or_else(|| invalid("missing observed_at"))?;
    let expires = resolved.expires_at.ok_or_else(|| invalid("missing expires_at"))?;
    let obs_sec = observed.epoch_second.ok_or_else(|| invalid("missing observed epoch_second"))?;
    let exp_sec = expires.epoch_second.ok_or_else(|| invalid("missing expires epoch_second"))?;
    let obs_nano = observed.nano.ok_or_else(|| invalid("missing observed nano"))?;
    let exp_nano = expires.nano.ok_or_else(|| invalid("missing expires nano"))?;
    if (obs_sec, obs_nano) >= (exp_sec, exp_nano) {
        return Err(invalid("readiness observation already expired"));
    }
    Ok(ReadinessProof {
        applied_term: term,
        applied_node_id: node_id,
        applied_index: index,
        observed_epoch_second: obs_sec,
        expires_epoch_second: exp_sec,
    })
}

pub async fn run(args: &[String]) -> io::Result<ReadinessProof> {
    run_with_clock(args, &SystemReadClock::default()).await
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteReadinessProof {
    pub group_id_hex: String,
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
            "applied_term": self.applied_term,
            "applied_node_id": self.applied_node_id,
            "applied_index": self.applied_index,
            "observed_epoch_second": self.observed_epoch_second,
            "expires_epoch_second": self.expires_epoch_second,
        })
        .to_string()
    }
}

/// Genuine readiness for a non-root remote placement host. It obtains one
/// fresh read-only qualified placement observation for this host's pinned
/// root seeds over the production pinned-mTLS peer role. Pending, unqualified,
/// revoked, foreign or unavailable placements fail closed.
pub async fn run_remote(args: &[String]) -> io::Result<RemoteReadinessProof> {
    run_remote_with_clock(args, Arc::new(SystemReadClock::default())).await
}

pub(crate) async fn run_remote_with_clock(
    args: &[String],
    clock: Arc<dyn TrustedReadClock>,
) -> io::Result<RemoteReadinessProof> {
    if args.len() != 5 || args.iter().any(|v| v.len() > 4096) || args[0] != "probe-remote-ready" {
        return Err(invalid(REMOTE_USAGE));
    }
    let cap = parse_timeout(&args[4])?;
    let group = hex(&args[2])?;
    let process = hex(&args[3])?;
    let mut validated = crate::config::OperatorConfig::load(Path::new(&args[1]))?.validate()?;
    let remote = validated.take_remote_authority()?;
    let crate::config::ValidatedHost {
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
        tls.identity,
        leaf,
        process.clone(),
        tls.roots,
        provider,
        clock.clone(),
        connect,
        peer_rpc.min(cap),
        Arc::new(Semaphore::new(root_directory_requests)),
    )?;
    let now = clock.now()?;
    let absolute = wall_deadline(now, cap)?;
    let deadline = meta_raft::state_machine::read_deadline::ReadDeadline::start(now, absolute)
        .map_err(|error| ioerr(format!("remote readiness deadline rejected: {error:?}")))?;
    let verified = tokio::time::timeout(cap, client.current(&placement, deadline))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "remote readiness probe timed out"))??;
    if verified.descriptor.cluster_incarnation != placement.cluster_incarnation
        || verified.descriptor.group_id != placement.group_id
        || !verified.descriptor.replica_nodes.iter().any(|node| {
            node.voter
                && node.placement == placement
                && node.peer_certificate_sha256 == leaf
                && node.process_incarnation == process
        })
    {
        return Err(invalid("remote readiness placement differs from local enrollment"));
    }
    verified
        .qualified
        .require_descriptor(&verified.descriptor, verified.root_applied)
        .map_err(ioerr)?;
    Ok(RemoteReadinessProof {
        group_id_hex: hex_encode(&placement.group_id),
        applied_term: verified.root_applied.term,
        applied_node_id: verified.root_applied.node_id,
        applied_index: verified.root_applied.index,
        observed_epoch_second: now.epoch_second,
        expires_epoch_second: absolute.epoch_second,
    })
}

pub(crate) async fn run_with_clock(args: &[String], clock: &dyn TrustedReadClock) -> io::Result<ReadinessProof> {
    if args.len() != 14 || args.iter().any(|v| v.len() > 4096) || args[0] != "probe-ready" {
        return Err(invalid(USAGE));
    }
    let endpoint = Endpoint::from_shared(args[1].clone()).map_err(ioerr)?;
    if endpoint.uri().scheme_str() != Some("https")
        || endpoint.uri().authority().is_none()
        || endpoint.uri().authority().is_some_and(|authority| authority.as_str().contains('@'))
        || endpoint.uri().path_and_query().is_some_and(|v| v.as_str() != "/")
        || args[2].is_empty()
    {
        return Err(invalid("explicit HTTPS endpoint and TLS server name required"));
    }
    let expected_leaf: [u8; 32] = hex(&args[3])?.try_into().map_err(|_| invalid("exact server leaf pin required"))?;
    if expected_leaf == [0; 32] {
        return Err(invalid("nonzero exact server leaf pin required"));
    }
    let ca = read_local(Path::new(&args[4]), TLS_FILE_MAX, false)?;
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
        .domain_name(&args[2])
        .identity(Identity::from_pem(
            read_local(Path::new(&args[5]), TLS_FILE_MAX, false)?,
            read_local(Path::new(&args[6]), TLS_FILE_MAX, true)?,
        ));
    let cluster = hex(&args[7])?;
    let group = hex(&args[8])?;
    let scope = hex(&args[9])?;
    let owner_epoch = parse_positive_u64(&args[10], "positive owner_epoch required")?;
    let directory_rev = parse_positive_u64(&args[11], "positive directory_rev required")?;
    let authority_epoch = parse_positive_u64(&args[12], "positive authority_epoch required")?;
    let cap = parse_timeout(&args[13])?;
    let now = clock.now()?;
    let deadline = wall_deadline(now, cap)?;
    let root_route = wire::ReadRoute {
        cluster_incarnation: cluster.clone(),
        group_id: group.clone(),
        scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
        owner_epoch: Some(owner_epoch),
        directory_revision: Some(directory_rev),
        authority_epoch: Some(authority_epoch),
    };
    let req = wire::ResolveScopeRouteRequest {
        root_route: Some(root_route),
        scope_id: scope.clone(),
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
        let mut client = wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(channel);
        let reply = client.resolve_scope_route(req).await.map_err(ioerr)?.into_inner();
        verify_response(&cluster, &group, &scope, owner_epoch, directory_rev, authority_epoch, reply)
    };
    tokio::time::timeout(cap, call)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "meta-server readiness probe timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn remote_readiness_probe_requires_exact_command_bounds() {
        let clock = Arc::new(SystemReadClock::default());
        for bad in [
            vec!["probe-remote-ready".to_string()],
            vec!["probe-ready".to_string(), "a".into(), "b".into(), "c".into(), "3000".into()],
            vec!["probe-remote-ready".to_string(), "/missing".into(), "00".into(), "00".into(), "0".into()],
            vec!["probe-remote-ready".to_string(), "/missing".into(), "00".into(), "00".into(), "10001".into()],
        ] {
            assert!(run_remote_with_clock(&bad, clock.clone()).await.is_err(), "{bad:?}");
        }
    }

    #[test]
    fn readiness_probe_bounds_and_response_verification() {
        for bad in ["0", "10001", "-1", "abc"] {
            assert!(parse_timeout(bad).is_err());
        }
        assert_eq!(parse_timeout("1").unwrap(), Duration::from_millis(1));
        assert_eq!(parse_timeout("10000").unwrap(), Duration::from_secs(10));

        let good = wire::ResolveScopeRouteResponse {
            result: Some(wire::resolve_scope_route_response::Result::Route(wire::ResolvedScopeRoute {
                route: Some(wire::ReadRoute {
                    cluster_incarnation: b"c".to_vec(),
                    group_id: b"g".to_vec(),
                    scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                    owner_epoch: Some(1),
                    directory_revision: Some(2),
                    authority_epoch: Some(1),
                }),
                root_applied: Some(wire::RaftLogId { term: Some(1), node_id: Some(0), index: Some(3) }),
                group_membership: Some(wire::RaftLogId { term: Some(0), node_id: Some(0), index: Some(0) }),
                observed_at: Some(wire::AnchorInstant { epoch_second: Some(100), nano: Some(0) }),
                expires_at: Some(wire::AnchorInstant { epoch_second: Some(105), nano: Some(0) }),
            })),
        };
        let proof = verify_response(b"c", b"g", ROOT_DIRECTORY_SCOPE, 1, 2, 1, good.clone()).unwrap();
        assert_eq!(proof.applied_index, 3);
        assert!(proof.to_json().contains("\"ready\":true"));

        assert!(verify_response(b"other", b"g", ROOT_DIRECTORY_SCOPE, 1, 2, 1, good).is_err());
        let denied = wire::ResolveScopeRouteResponse {
            result: Some(wire::resolve_scope_route_response::Result::Unavailable(
                wire::WorkerUnavailable { reason: 2 },
            )),
        };
        assert_eq!(
            verify_response(b"c", b"g", ROOT_DIRECTORY_SCOPE, 1, 2, 1, denied).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
