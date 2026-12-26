//! Remote-only placement resolution through the same current root peer
//! listener and actual fresh ReadIndex. Configured seeds are bounded
//! discovery pins only, no authorization cache or arbitrary redirect.
mod channel;
#[cfg(test)]
use super::transport_fixture;
use super::Client;
use crate::task::TaskGroup;
use crate::{codec::wire_time, transport::ClientIdentity};
use channel::Seed;
use meta_protocol::{
    command::InstantValue,
    root::directory::{self, GroupDescriptor},
    rpc as wire,
    state::GroupPlacementIdentity,
    storage::PersistedLogId,
};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use rustls::{
    crypto::CryptoProvider,
    pki_types::{CertificateDer, UnixTime},
    RootCertStore,
};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tonic::{
    transport::{Endpoint, Identity},
    Request,
};
#[derive(Clone)]
pub struct RootDirectorySeed {
    pub placement: GroupPlacementIdentity,
    pub process_incarnation: Vec<u8>,
    pub certificate_sha256: [u8; 32],
    pub https: String,
    pub dns_name: String,
}
pub struct RemoteDirectoryClient {
    seeds: Vec<Seed>,
    identity: ClientIdentity,
    certificate: [u8; 32],
    process: Vec<u8>,
    roots: Arc<RootCertStore>,
    crypto: Arc<CryptoProvider>,
    clock: Arc<dyn TrustedReadClock>,
    connect_timeout: Duration,
    seed_timeout: Duration,
    max_response: usize,
    admission: Arc<tokio::sync::Semaphore>,
    // Only rejects an older/out-of-order root cut; never grants authority,
    // stores descriptor data or serves a request without a new actual read.
    observed: Mutex<Option<PersistedLogId>>,
}
fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "exact current remote root placement authority denied",
    )
}
fn unavailable() -> io::Error {
    io::Error::other("fresh current remote root placement unavailable")
}
fn rpc_failure(status: tonic::Status) -> io::Error {
    crate::error::remote_directory_rpc_failure(&status)
}
fn required<T>(v: Option<T>) -> io::Result<T> {
    v.ok_or_else(denied)
}
/// Shared exact wire/admission cap for both current and explicitly pending
/// root placement. Scope proof and pending witness have their actual model
/// maxima, not only the smaller ordinary descriptor response.
pub fn max_directory_response_bytes() -> io::Result<usize> {
    let group = directory::max_group_encoded_bytes().map_err(|_| denied())?;
    let scope = directory::scope_descriptor_max_encoded_bytes().map_err(|_| denied())?;
    let pending = meta_protocol::group::provision::GroupProvisionWitness::max_encoded_bytes()
        .map_err(|_| denied())?;
    let bound = group
        .checked_add(group.max(scope).checked_add(pending).ok_or_else(denied)?)
        .and_then(|v| v.checked_add(4096))
        .ok_or_else(denied)?;
    if bound > wire::canonical_codec::MAX_WIRE_BYTES {
        return Err(denied());
    }
    Ok(bound)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedActivePlacement {
    pub descriptor: GroupDescriptor,
    pub qualified: meta_protocol::group::provision::QualifiedGroupProvision,
    pub root_applied: PersistedLogId,
}
impl VerifiedActivePlacement {
    /// Bind both observations to the full qualified witness, including the
    /// original creator, activation and bootstrap cuts and descriptor digest.
    pub fn qualification_sha256(&self) -> io::Result<[u8; 32]> {
        use meta_protocol::group::provision::GroupProvisionWitness;
        let canonical = GroupProvisionWitness::Qualified(self.qualified.clone())
            .encode()
            .map_err(|_| denied())?;
        Ok(Sha256::digest(canonical).into())
    }
}
pub struct VerifiedPendingPlacement {
    pub verified: meta_protocol::group::provision::VerifiedPendingGroupBootstrap,
    pub current_root: GroupDescriptor,
    pub root_applied: PersistedLogId,
}
fn validate_root(
    seed: &RootDirectorySeed,
    raw: &[u8],
    applied: PersistedLogId,
    certificate: &[u8],
    process: &[u8],
) -> io::Result<GroupDescriptor> {
    if certificate != seed.certificate_sha256 || process != seed.process_incarnation {
        return Err(denied());
    }
    let (revision, root) = GroupDescriptor::decode(raw).map_err(|_| denied())?;
    if revision == 0
        || revision > applied.index
        || root.cluster_incarnation != seed.placement.cluster_incarnation
        || root.group_id != seed.placement.group_id
        || !root.membership_log_id.at_or_before(applied)
        || !root.replica_nodes.iter().any(|n| {
            n.voter
                && n.placement == seed.placement
                && n.process_incarnation == seed.process_incarnation
                && n.peer_certificate_sha256 == seed.certificate_sha256
                && n.peer_endpoint == seed.https
        })
    {
        return Err(denied());
    }
    Ok(root)
}

fn endpoint(seed: &RootDirectorySeed) -> io::Result<Endpoint> {
    let ep = Endpoint::from_shared(seed.https.clone()).map_err(|_| denied())?;
    if ep.uri().scheme_str() != Some("https")
        || ep.uri().host() != Some(seed.dns_name.as_str())
        || ep.uri().path() != "/"
        || ep.uri().query().is_some()
        || ep
            .uri()
            .authority()
            .is_none_or(|v| v.as_str().contains('@'))
    {
        return Err(denied());
    }
    Ok(ep)
}
impl RootDirectorySeed {
    pub fn validate(&self) -> io::Result<()> {
        self.placement.encode().map_err(|_| denied())?;
        if self.process_incarnation.is_empty()
            || self.process_incarnation.len() > 128
            || self.certificate_sha256 == [0; 32]
            || self.https.len() > 512
            || self.dns_name.is_empty()
            || self.dns_name.len() > 253
        {
            return Err(denied());
        }
        endpoint(self)?;
        Ok(())
    }
}
fn validate_response(
    seed: &RootDirectorySeed,
    requester: &GroupPlacementIdentity,
    process: &[u8],
    certificate: [u8; 32],
    original: &wire::PeerDirectoryPlacementRequest,
    out: wire::PeerDirectoryPlacementResponse,
) -> io::Result<VerifiedActivePlacement> {
    if out.original.as_ref() != Some(original) {
        return Err(denied());
    }
    let applied = crate::codec::log(required(out.root_applied)?).map_err(|_| denied())?;
    validate_root(
        seed,
        &out.canonical_root_descriptor,
        applied,
        &out.responder_certificate_sha256,
        &out.responder_process_incarnation,
    )?;
    let (revision, target) =
        GroupDescriptor::decode(&out.canonical_requester_group_descriptor).map_err(|_| denied())?;
    if target.cluster_incarnation != requester.cluster_incarnation
        || target.group_id != requester.group_id
        || !target.replica_nodes.iter().any(|n| {
            n.placement == *requester
                && n.process_incarnation == process
                && n.peer_certificate_sha256 == certificate
        })
    {
        return Err(denied());
    }
    use meta_protocol::group::provision::GroupProvisionWitness;
    let GroupProvisionWitness::Qualified(qualified) =
        GroupProvisionWitness::decode(&out.canonical_qualified_group_witness)
            .map_err(|_| denied())?
    else {
        return Err(denied());
    };
    qualified
        .require_descriptor_record(revision, &target, applied)
        .map_err(|_| denied())?;
    Ok(VerifiedActivePlacement {
        descriptor: target,
        qualified,
        root_applied: applied,
    })
}
fn observe_current(prior: &mut Option<PersistedLogId>, next: PersistedLogId) -> io::Result<()> {
    if prior.is_some_and(|old| !old.at_or_before(next)) {
        return Err(unavailable());
    }
    *prior = Some(next);
    Ok(())
}
/// Reserve time for every remaining pinned seed, including this one.
/// Recompute after admission and each response so an early connection
/// refusal leaves the unused time available to later voters. The same cut
/// governs TLS, the gRPC timeout and the request's absolute wall deadline.
fn seed_deadline(
    deadline: ReadDeadline,
    now: InstantValue,
    per_seed: Duration,
    remaining: usize,
) -> io::Result<ReadDeadline> {
    let bounded = deadline
        .shorten_recovery_to(now, deadline.absolute_deadline())
        .map_err(|_| unavailable())?;
    let count = u32::try_from(remaining).map_err(|_| unavailable())?;
    let share = bounded
        .remaining_monotonic()
        .checked_div(count)
        .ok_or_else(unavailable)?
        .min(per_seed);
    let micros = u64::try_from(share.as_micros())
        .map_err(|_| unavailable())?
        .checked_add(u64::from(now.nano / 1000))
        .ok_or_else(unavailable)?;
    let upper = InstantValue {
        epoch_second: now
            .epoch_second
            .checked_add((micros / 1_000_000) as i64)
            .ok_or_else(unavailable)?,
        nano: (micros % 1_000_000) as u32 * 1000,
    };
    bounded
        .shorten_recovery_to(now, upper)
        .map_err(|_| unavailable())
}
impl RemoteDirectoryClient {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        seeds: Vec<RootDirectorySeed>,
        identity: Identity,
        chain: Arc<[CertificateDer<'static>]>,
        process: Vec<u8>,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        clock: Arc<dyn TrustedReadClock>,
        connect_timeout: Duration,
        seed_timeout: Duration,
        admission: Arc<tokio::sync::Semaphore>,
    ) -> io::Result<Self> {
        Self::new_with_tasks(
            seeds,
            identity,
            chain,
            process,
            roots,
            crypto,
            clock,
            connect_timeout,
            seed_timeout,
            admission,
            TaskGroup::new(),
        )
    }
    /// Construct a directory client whose idle timers are owned by the host.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_tasks(
        seeds: Vec<RootDirectorySeed>,
        identity: Identity,
        chain: Arc<[CertificateDer<'static>]>,
        process: Vec<u8>,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        clock: Arc<dyn TrustedReadClock>,
        connect_timeout: Duration,
        seed_timeout: Duration,
        admission: Arc<tokio::sync::Semaphore>,
        tasks: TaskGroup,
    ) -> io::Result<Self> {
        let identity = ClientIdentity::new(identity, chain, roots.clone(), crypto.clone())
            .map_err(|_| denied())?;
        let certificate = identity.leaf();
        if seeds.is_empty()
            || seeds.len() > 5
            || process.is_empty()
            || process.len() > 128
            || certificate == [0; 32]
            || roots.is_empty()
            || connect_timeout.is_zero()
            || seed_timeout.is_zero()
        {
            return Err(denied());
        }
        for (i, seed) in seeds.iter().enumerate() {
            seed.validate()?;
            if seed.placement.cluster_incarnation != seeds[0].placement.cluster_incarnation
                || seed.placement.group_id != seeds[0].placement.group_id
                || seed.process_incarnation.is_empty()
                || seed.process_incarnation.len() > 128
                || seed.certificate_sha256 == [0; 32]
                || seeds[..i].iter().any(|s| {
                    s.placement.node_id == seed.placement.node_id
                        || s.certificate_sha256 == seed.certificate_sha256
                        || s.https == seed.https
                })
            {
                return Err(denied());
            }
        }
        let max_response = max_directory_response_bytes()?;
        let seeds = seeds
            .into_iter()
            .map(|pin| Seed::new(pin, tasks.clone()))
            .collect();
        Ok(Self {
            seeds,
            identity,
            certificate,
            process,
            roots,
            crypto,
            clock,
            connect_timeout,
            seed_timeout,
            max_response,
            admission,
            observed: Mutex::new(None),
        })
    }
    pub fn deadline(&self) -> io::Result<ReadDeadline> {
        let now = self.clock.now()?;
        let absolute = InstantValue {
            epoch_second: now.epoch_second.checked_add(5).ok_or_else(unavailable)?,
            nano: now.nano,
        };
        ReadDeadline::start(now, absolute).map_err(|_| unavailable())
    }
    /// The only remembered result of discovery is the monotonic root cut.
    /// Every use of a pooled socket needs a new authenticated observation.
    async fn discover<'a, T, F, Fut>(
        &'a self,
        requester: &GroupPlacementIdentity,
        deadline: ReadDeadline,
        mut query: F,
    ) -> io::Result<T>
    where
        F: FnMut(&'a RootDirectorySeed, Client, ReadDeadline) -> Fut,
        Fut: Future<Output = io::Result<(PersistedLogId, Option<InstantValue>, T)>>,
    {
        requester.encode().map_err(|_| denied())?;
        let root = &self.seeds[0].pin.placement;
        if requester.cluster_incarnation != root.cluster_incarnation
            || requester.group_id == root.group_id
        {
            return Err(denied());
        }
        tokio::time::timeout_at(deadline.monotonic_end(), async {
            let _permit = self
                .admission
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| unavailable())?;
            // One pass over distinct locally pinned seeds. No redirects or
            // replay on the same peer, including after a transport failure.
            for (index, seed) in self.seeds.iter().enumerate() {
                let attempt = seed_deadline(
                    deadline,
                    self.clock.now()?,
                    self.seed_timeout,
                    self.seeds.len() - index,
                )?;
                let read = async {
                    let transport = self.checkout(seed, attempt).await?;
                    transport.check_identity(self, UnixTime::now())?;
                    let before = self.clock.now()?;
                    attempt.check(before, None).map_err(|_| unavailable())?;
                    let response = query(&seed.pin, transport.client(), attempt).await;
                    if transport.rejected() {
                        return Err(denied());
                    }
                    let response = response?;
                    transport.check_identity(self, UnixTime::now())?;
                    Ok::<_, io::Error>((response, transport, before))
                };
                match tokio::time::timeout_at(attempt.monotonic_end(), read).await {
                    Ok(Ok((response, transport, before))) => {
                        let (cut, expires, value) = response;
                        let mut observed = self.observed.lock().map_err(|_| unavailable())?;
                        let mut next = *observed;
                        observe_current(&mut next, cut)?;
                        let now = self.clock.now()?;
                        attempt
                            .check(now, Some(before))
                            .map_err(|_| unavailable())?;
                        if expires.is_some_and(|end| now >= end) {
                            return Err(unavailable());
                        }
                        transport.confirm(self.idle_limit())?;
                        *observed = next;
                        return Ok(value);
                    }
                    // An explicit denial cannot be converted into a grant by
                    // asking a different, possibly stale voter.
                    Ok(Err(error)) if error.kind() == io::ErrorKind::PermissionDenied => {
                        return Err(error)
                    }
                    _ => (),
                }
            }
            Err(unavailable())
        })
        .await
        .map_err(|_| unavailable())?
    }
    fn claim(
        &self,
        seed: &RootDirectorySeed,
        requester: &GroupPlacementIdentity,
        deadline: ReadDeadline,
    ) -> wire::PeerDirectoryPlacementRequest {
        wire::PeerDirectoryPlacementRequest {
            cluster_incarnation: requester.cluster_incarnation.clone(),
            root_group_id: seed.placement.group_id.clone(),
            root_node_id: Some(seed.placement.node_id),
            root_storage_generation: Some(seed.placement.storage_generation),
            requester_group_id: requester.group_id.clone(),
            requester_node_id: Some(requester.node_id),
            requester_storage_generation: Some(requester.storage_generation),
            requester_process_incarnation: self.process.clone(),
            absolute_deadline: Some(wire_time(deadline.absolute_deadline())),
        }
    }
    pub async fn current(
        &self,
        requester: &GroupPlacementIdentity,
        deadline: ReadDeadline,
    ) -> io::Result<VerifiedActivePlacement> {
        self.discover(
            requester,
            deadline,
            |seed, mut client, deadline| async move {
                let original = self.claim(seed, requester, deadline);
                let mut request = Request::new(original.clone());
                request.set_timeout(deadline.remaining_monotonic());
                let out = client
                    .read_directory_placement(request)
                    .await
                    .map_err(rpc_failure)?
                    .into_inner();
                let target = validate_response(
                    seed,
                    requester,
                    &self.process,
                    self.certificate,
                    &original,
                    out,
                )?;
                Ok((target.root_applied, None, target))
            },
        )
        .await
    }
    /// Explicit pending bootstrap only. An active placement denial never calls
    /// this method; a current pending witness is independently signature-checked
    /// against the provisioned original public operator pin on this actual voter.
    pub async fn pending(
        &self,
        requester: &GroupPlacementIdentity,
        root_created: PersistedLogId,
        manifest_sha256: [u8; 32],
        operator_pin: [u8; 32],
        membership: meta_protocol::storage::MembershipLimits,
        deadline: ReadDeadline,
    ) -> io::Result<VerifiedPendingPlacement> {
        if root_created.index == 0 || manifest_sha256 == [0; 32] || operator_pin == [0; 32] {
            return Err(denied());
        }
        self.discover(
            requester,
            deadline,
            |seed, mut client, deadline| async move {
                use meta_protocol::{
                    group::provision::{GroupProvisionWitness, VerifiedPendingGroupBootstrap},
                    root::directory::{RouteState, ScopeRoute, ROOT_DIRECTORY_SCOPE},
                };
                let original = wire::PeerPendingGroupPlacementRequest {
                    placement: Some(self.claim(seed, requester, deadline)),
                    root_created: Some(crate::codec::wire_log(root_created)),
                    original_manifest_sha256: manifest_sha256.to_vec(),
                };
                let mut request = Request::new(original.clone());
                request.set_timeout(deadline.remaining_monotonic());
                let out = client
                    .read_pending_group_placement(request)
                    .await
                    .map_err(rpc_failure)?
                    .into_inner();
                if out.original.as_ref() != Some(&original) {
                    return Err(denied());
                }
                let applied =
                    crate::codec::log(required(out.root_applied)?).map_err(|_| denied())?;
                let root = validate_root(
                    seed,
                    &out.canonical_root_descriptor,
                    applied,
                    &out.responder_certificate_sha256,
                    &out.responder_process_incarnation,
                )?;
                let scope = ScopeRoute::decode(&out.canonical_root_scope).map_err(|_| denied())?;
                if scope.directory_revision > applied.index
                    || scope.stable_scope_id != ROOT_DIRECTORY_SCOPE
                    || scope.cluster_incarnation != root.cluster_incarnation
                    || scope.home_group_id != root.group_id
                    || scope.state != RouteState::Active
                    || scope.transfer_id.is_some()
                {
                    return Err(denied());
                }
                let GroupProvisionWitness::Pending(pending) =
                    GroupProvisionWitness::decode(&out.canonical_pending_group_witness)
                        .map_err(|_| denied())?
                else {
                    return Err(denied());
                };
                if pending.created != root_created
                    || pending.original.manifest.digest().map_err(|_| denied())? != manifest_sha256
                {
                    return Err(denied());
                }
                let now = self.clock.now()?;
                deadline.check(now, None).map_err(|_| unavailable())?;
                let verified = VerifiedPendingGroupBootstrap::qualify(
                    pending,
                    &scope.binding().map_err(|_| denied())?,
                    root.membership_log_id,
                    &out.canonical_root_descriptor,
                    applied,
                    operator_pin,
                    self.crypto.as_ref(),
                    now,
                    requester,
                    self.certificate,
                    &self.process,
                    membership,
                )
                .map_err(|_| denied())?;
                let after = self.clock.now()?;
                if after >= verified.pending().expires_at() {
                    return Err(unavailable());
                }
                deadline
                    .check(after, Some(now))
                    .map_err(|_| unavailable())?;
                Ok((
                    applied,
                    Some(verified.pending().expires_at()),
                    VerifiedPendingPlacement {
                        verified,
                        current_root: root,
                        root_applied: applied,
                    },
                ))
            },
        )
        .await
    }

    pub fn certificate(&self) -> [u8; 32] {
        self.certificate
    }
    pub fn process(&self) -> &[u8] {
        &self.process
    }
}

#[cfg(test)]
mod tests;
