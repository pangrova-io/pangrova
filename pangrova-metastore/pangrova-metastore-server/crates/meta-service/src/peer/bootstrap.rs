//! Root-to-target bootstrap proof request and signed pending authorization.
use super::{remaining, required, Client};
use crate::transport::tls::PinnedPeerVerifier;
use meta_protocol::{
    rpc as wire, state_model::GroupPlacementIdentity, storage_model::PersistedLogId,
};
use rustls::{crypto::CryptoProvider, RootCertStore};
use std::{future::Future, io, sync::Arc, time::Duration};
use tonic::{
    transport::{ClientTlsConfig, Endpoint, Identity},
    Request,
};

/// Explicit root-to-pending-target witness authority. The actual host
/// implementation re-reads the same original root quorum before each call.
pub struct GroupBootstrapCollectorClaim {
    pub root: GroupPlacementIdentity,
    pub root_process: Vec<u8>,
    pub root_certificate: [u8; 32],
    pub root_membership: meta_protocol::storage_model::PersistedLogId,
    pub target: GroupPlacementIdentity,
    pub root_created: meta_protocol::storage_model::PersistedLogId,
    pub manifest_sha256: [u8; 32],
    pub authorization_sha256: [u8; 32],
}
pub trait PendingGroupBootstrapAuthority: Send + Sync {
    fn authorize<'a>(
        &'a self,
        claim: &'a GroupBootstrapCollectorClaim,
        deadline: meta_raft::state_machine::read_deadline::ReadDeadline,
    ) -> std::pin::Pin<
        Box<
            dyn Future<
                    Output = io::Result<
                        meta_protocol::group_provision_model::VerifiedPendingGroupBootstrap,
                    >,
                > + Send
                + 'a,
        >,
    >;
}

/// Actual root-host collector for the exact target bootstrap witness over
/// the same pinned mTLS peer service. Every response is independently
/// authenticated against the original target voter certificate/process and
/// the current pending authorization bytes, never a caller-supplied ack.
pub struct GroupBootstrapClient {
    identity: Identity,
    roots: Arc<RootCertStore>,
    crypto: Arc<CryptoProvider>,
    connect_timeout: Duration,
    clock: Arc<dyn meta_raft::state_machine::TrustedReadClock>,
}
impl GroupBootstrapClient {
    fn err(msg: &str) -> io::Error {
        io::Error::other(msg.to_owned())
    }
    pub fn new(
        identity: Identity,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        connect_timeout: Duration,
        clock: Arc<dyn meta_raft::state_machine::TrustedReadClock>,
    ) -> io::Result<Self> {
        if roots.is_empty() || connect_timeout.is_zero() {
            return Err(Self::err("invalid group bootstrap collector TLS admission"));
        }
        Ok(Self {
            identity,
            roots,
            crypto,
            connect_timeout,
            clock,
        })
    }
    pub async fn collect(
        &self,
        root: &GroupPlacementIdentity,
        root_process: &[u8],
        root_membership: PersistedLogId,
        pending: &meta_protocol::group_provision_model::PendingGroupProvision,
        target: &meta_protocol::root_directory_model::ReplicaNode,
        deadline: meta_raft::state_machine::read_deadline::ReadDeadline,
    ) -> io::Result<meta_protocol::group_provision_model::GroupBootstrapAck> {
        use meta_protocol::group_provision_model::GroupBootstrapAck;
        let manifest = &pending.original.manifest;
        let descriptor = &manifest.descriptor;
        if pending.created.index == 0
            || root_process.is_empty()
            || root_process.len() > 128
            || root.cluster_incarnation != descriptor.cluster_incarnation
            || root.group_id == descriptor.group_id
            || !descriptor.replica_nodes.iter().any(|n| n == target)
            || target.placement.cluster_incarnation != descriptor.cluster_incarnation
            || target.placement.group_id != descriptor.group_id
            || !target.voter
        {
            return Err(Self::err(
                "pending group bootstrap collector exact target/root placement denied",
            ));
        }
        let manifest_sha256 = manifest
            .digest()
            .map_err(|_| Self::err("pending group bootstrap manifest digest invalid"))?;
        let body_sha256 = manifest
            .body
            .digest()
            .map_err(|_| Self::err("pending group bootstrap body digest invalid"))?;
        let initial_membership_sha256 = manifest.body.initial_membership_sha256;
        let authorization_sha256 = pending
            .authorization_sha256()
            .map_err(|_| Self::err("pending group bootstrap authorization digest invalid"))?;
        let request = wire::PeerGroupBootstrapAppliedRequest {
            cluster_incarnation: descriptor.cluster_incarnation.clone(),
            root_group_id: root.group_id.clone(),
            root_node_id: Some(root.node_id),
            root_storage_generation: Some(root.storage_generation),
            root_process_incarnation: root_process.to_vec(),
            target_group_id: descriptor.group_id.clone(),
            target_node_id: Some(target.placement.node_id),
            target_storage_generation: Some(target.placement.storage_generation),
            root_created: Some(crate::codec::wire_log(pending.created)),
            original_manifest_sha256: manifest_sha256.to_vec(),
            bootstrap_body_sha256: body_sha256.to_vec(),
            initial_membership_sha256: initial_membership_sha256.to_vec(),
            absolute_deadline: Some(crate::codec::wire_time(deadline.absolute_deadline())),
            authorization_sha256: authorization_sha256.to_vec(),
            root_membership: Some(crate::codec::wire_log(root_membership)),
        };
        let endpoint = Endpoint::from_shared(target.peer_endpoint.clone())
            .map_err(|_| Self::err("pending group bootstrap target endpoint invalid"))?;
        let uri = endpoint.uri();
        if uri.scheme_str() != Some("https")
            || uri.path() != "/"
            || uri.query().is_some()
            || uri.authority().is_none_or(|a| a.as_str().contains('@'))
        {
            return Err(Self::err(
                "pending group bootstrap target endpoint must be exact HTTPS authority",
            ));
        }
        let dns_name = uri
            .host()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| Self::err("pending group bootstrap target host absent"))?
            .to_owned();
        let pin = PinnedPeerVerifier::new(
            self.roots.clone(),
            target.peer_certificate_sha256,
            self.crypto.clone(),
        )
        .map_err(|_| Self::err("pending group bootstrap target pin invalid"))?;
        let tls = ClientTlsConfig::new()
            .domain_name(dns_name)
            .identity(self.identity.clone());
        let end = deadline.monotonic_end();
        tokio::time::timeout_at(end,async{
   let channel=endpoint.connect_timeout(self.connect_timeout.min(deadline.remaining_monotonic())).tls_config_with_verifier(tls,pin).map_err(|_|Self::err("pending group bootstrap TLS configuration rejected"))?.connect().await.map_err(|_|Self::err("pending group bootstrap target TLS connect unavailable"))?;
   let mut client=Client::new(channel).max_encoding_message_size(4096).max_decoding_message_size(4096);
   let mut req=Request::new(request.clone());req.set_timeout(remaining(end)?);
   let out=client.read_group_bootstrap_applied(req).await.map_err(|status|Self::err(&format!("pending group bootstrap witness RPC rejected: {:?} {}",status.code(),status.message())))?.into_inner();
   if out.original.as_ref()!=Some(&request){return Err(Self::err("pending group bootstrap witness original echo differs"))}
   let decode_id=|v:Option<wire::RaftLogId>|->io::Result<PersistedLogId>{crate::codec::log(required(v).map_err(|_|Self::err("pending group bootstrap witness missing LogId"))?).map_err(|_|Self::err("pending group bootstrap witness invalid LogId"))};
   let hash=|v:Vec<u8>|->io::Result<[u8;32]>{let h:[u8;32]=v.try_into().map_err(|_|Self::err("pending group bootstrap witness hash length"))?;if h==[0;32]{return Err(Self::err("pending group bootstrap witness zero hash"))}Ok(h)};
   let initial_membership=decode_id(out.initial_membership)?;
   let committed_at=decode_id(out.bootstrap_committed)?;
   let applied=decode_id(out.local_applied)?;
   let authorization=hash(out.authorization_sha256)?;
   if out.responder_process_incarnation!=target.process_incarnation||out.responder_certificate_sha256!=target.peer_certificate_sha256||
    initial_membership!=descriptor.membership_log_id||committed_at.index==0||!initial_membership.at_or_before(committed_at)||!committed_at.at_or_before(applied)||
    authorization!=authorization_sha256{return Err(Self::err("pending group bootstrap witness responder identity, membership or authorization differs"))}
   let now=self.clock.now().map_err(|_|Self::err("pending group bootstrap witness clock invalid"))?;deadline.check(now,None).map_err(|_|Self::err("pending group bootstrap witness deadline exceeded"))?;
   Ok(GroupBootstrapAck{placement:target.placement.clone(),process_incarnation:target.process_incarnation.clone(),
    certificate_sha256:target.peer_certificate_sha256,root_created:pending.created,authorization_sha256,manifest_sha256,
    body_sha256,initial_membership,initial_membership_sha256,committed_at,applied})
  }).await.map_err(|_|Self::err("pending group bootstrap witness RPC deadline expired"))?
    }
}
