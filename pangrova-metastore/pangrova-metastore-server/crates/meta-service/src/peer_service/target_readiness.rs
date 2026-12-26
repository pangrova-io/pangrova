//! Read-only local-voter readiness. This is separate from ordinary peer
//! authorization, which never allows a Raft sender to be its own recipient.
use super::*;
use crate::{
    codec::{time, wire_time},
    remote_directory_client::RemoteDirectoryClient,
};
use meta_raft::state_machine::read_deadline::ReadDeadline;

pub(super) struct LocalReadiness {
    directory: Arc<RemoteDirectoryClient>,
    active: Box<dyn Fn() -> bool + Send + Sync>,
}

fn same_host<T>(request: &Request<T>) -> bool {
    request
        .local_addr()
        .zip(request.remote_addr())
        .is_some_and(|(local, remote)| {
            local.ip() == remote.ip() || (local.ip().is_loopback() && remote.ip().is_loopback())
        })
}

impl<R: CommittedPeerResolver> PeerService<R> {
    /// Only remote-only hosts possess this directory client. The readiness
    /// latch is armed after all local owners have recovered or been activated.
    pub fn with_target_readiness(
        mut self,
        directory: Arc<RemoteDirectoryClient>,
        active: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        self.readiness = Some(LocalReadiness {
            directory,
            active: Box::new(active),
        });
        self
    }

    pub(super) async fn local_readiness_request(
        &self,
        request: Request<wire::PeerLocalGroupReadinessRequest>,
    ) -> Result<wire::PeerLocalGroupReadinessResponse, Status> {
        let deny = || Status::permission_denied("local target readiness denied");
        let down = || Status::unavailable("target host is not active");
        let expired = || Status::deadline_exceeded("local target readiness deadline");
        let authority = self.readiness.as_ref().ok_or_else(deny)?;
        let leaf = certificate(&request)?;
        if !same_host(&request)
            || leaf != self.local_recovery.certificate_sha256
            || leaf != authority.directory.certificate()
        {
            return Err(deny());
        }
        let raw = request.into_inner();
        if raw.process_incarnation != self.local_recovery.process_incarnation
            || raw.process_incarnation.as_slice() != authority.directory.process()
        {
            return Err(deny());
        }
        let target = GroupPlacementIdentity {
            cluster_incarnation: raw.cluster_incarnation.clone(),
            group_id: raw.group_id.clone(),
            node_id: required(raw.node_id, "target node")?,
            storage_generation: required(raw.storage_generation, "target storage generation")?,
        };
        target
            .encode()
            .map_err(|_| invalid("invalid target placement"))?;
        let slot = self
            .groups
            .read()
            .map_err(|_| down())?
            .get(&target.group_id)
            .filter(|slot| slot.placement == target)
            .cloned()
            .ok_or_else(deny)?;
        let earlier = meta_raft::codec::log_from_library(&id(required(
            raw.root_applied.clone(),
            "root cut",
        )?)?);
        if earlier.index == 0 || raw.qualification_sha256.len() != 32 {
            return Err(invalid("invalid root placement observation"));
        }
        let absolute = time(required(
            raw.absolute_deadline.clone(),
            "readiness deadline",
        )?)?;
        let now = self.clock.now().map_err(peer_error)?;
        let rpc_millis = i64::try_from(self.timeout.as_millis()).map_err(|_| expired())?;
        let local_end = meta_protocol::state_model::plus_millis(now, rpc_millis)
            .map_err(|_| expired())?;
        let deadline = ReadDeadline::start(now, absolute.min(local_end)).map_err(|_| expired())?;
        if !(authority.active)() {
            return Err(down());
        }

        tokio::time::timeout_at(deadline.monotonic_end(), async {
            // Resolve the active witness independently. No pending or static
            // enrollment can be substituted for a current root quorum read.
            let current = authority
                .directory
                .current(&target, deadline)
                .await
                .map_err(peer_error)?;
            if !earlier.at_or_before(current.root_applied)
                || current
                    .qualification_sha256()
                    .map_err(peer_error)?
                    .as_slice()
                    != raw.qualification_sha256.as_slice()
            {
                return Err(deny());
            }
            let membership = current.descriptor.membership_log_id;
            let bootstrap = current.qualified.bootstrap_committed;
            let applied = slot
                .ingress
                .local_target_applied(
                    current.descriptor,
                    current.qualified,
                    current.root_applied,
                    self.local_recovery.clone(),
                )
                .await
                .map_err(peer_error)?;
            let observed = self.clock.now().map_err(peer_error)?;
            deadline.check(observed, None).map_err(|_| expired())?;
            if !(authority.active)() {
                return Err(down());
            }
            let log = |value| Some(encode_id(meta_raft::codec::log_to_library(value)));
            Ok(wire::PeerLocalGroupReadinessResponse {
                original: Some(raw),
                responder_certificate_sha256: leaf.to_vec(),
                root_applied: log(current.root_applied),
                group_membership: log(membership),
                bootstrap_committed: log(bootstrap),
                local_applied: log(applied),
                observed_at: Some(wire_time(observed)),
            })
        })
        .await
        .map_err(|_| expired())?
    }
}
