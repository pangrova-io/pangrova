//! The root activation collector starts only after committed readiness.
//! It uses the same provider, local enrollment and trusted clock as root recovery.
use super::provider::RootProviderAssembly;
use super::{absolute_after, fail, report_held, RunningHost, Tls};
use meta_protocol::{
    command::TypedResponse,
    group::provision::{GroupActivationProof, RootGroupAction, RootGroupIntent, RootGroupOutcome},
};
use meta_raft::{
    node::{GroupRecoveryRuntime, RunningGroup},
    replica::ReadDeadline,
};
use meta_service::peer::GroupBootstrapClient;
use rustls::{crypto::CryptoProvider, RootCertStore};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::oneshot;
use tonic::transport::Identity;

pub(super) struct GroupActivationConfig {
    root_group_id: Vec<u8>,
    identity: Identity,
    roots: Arc<RootCertStore>,
    crypto: Arc<CryptoProvider>,
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
    connect: Duration,
    operation: Duration,
    leaf: [u8; 32],
    process: Vec<u8>,
}
fn read_failure(error: meta_raft::replica::ReadFailure) -> io::Error {
    io::Error::other(format!("root group authority unavailable: {error:?}"))
}
impl RunningHost {
    pub(super) fn for_root(
        assembly: &RootProviderAssembly,
        recovery: &GroupRecoveryRuntime,
        tls: &Tls,
        connect: Duration,
        operation: Duration,
        shutdown: Duration,
    ) -> Self {
        let mut host = Self::new_with_tasks(shutdown, recovery.recovery_timeout, assembly.tasks());
        host.witness_spool = Some(assembly.witness_spool());
        #[cfg(test)]
        {
            host.provider_budget = Some(recovery.authority.provider_io_permits());
        }
        host.activation_config = Some(GroupActivationConfig {
            root_group_id: recovery.placement.group_id.clone(),
            identity: tls.identity.clone(),
            roots: tls.roots.clone(),
            crypto: recovery.crypto.clone(),
            clock: recovery.clock.clone(),
            connect,
            operation,
            leaf: recovery.local.certificate_sha256,
            process: recovery.local.process_incarnation.clone(),
        });
        host
    }

    pub(super) fn start_group_activation(&mut self) -> io::Result<()> {
        if self.activation_task.is_some() {
            return Err(fail("pending group activation task already started"));
        }
        let config = self
            .activation_config
            .take()
            .ok_or_else(|| fail("root activation configuration absent"))?;
        let root = self
            .groups
            .get(&config.root_group_id)
            .cloned()
            .ok_or_else(|| fail("actual root activation owner absent"))?;
        let bootstrap = GroupBootstrapClient::new(
            config.identity.clone(),
            config.roots.clone(),
            config.crypto.clone(),
            config.connect,
            config.clock.clone(),
        )?;
        let (stop, mut stopped) = oneshot::channel();
        let task = self.monitor.spawn("group_activation_exited", async move {
            let mut previous = None;
            loop {
                // Cancellation wakes the fixed poll immediately. The activation
                // itself is a committed root-log state; there is no separate
                // notification channel that the read does not itself perturb.
                tokio::select! {
                    biased;
                    _ = &mut stopped => break,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
                match collect_pending_group_activations(&root, &bootstrap, &config).await {
                    Ok(()) => previous = None,
                    Err(error) => report_held("pending group activation", &error, &mut previous),
                }
            }
        });
        self.activation_task = Some((stop, task));
        Ok(())
    }
}
async fn collect_pending_group_activations(
    root: &Arc<RunningGroup>,
    bootstrap: &GroupBootstrapClient,
    config: &GroupActivationConfig,
) -> io::Result<()> {
    if !root.is_local_leader().await {
        return Ok(());
    }
    let now = config.clock.now()?;
    let cap = config.operation;
    let absolute = absolute_after(now, cap)?;
    let deadline = ReadDeadline::start_recovery(now, absolute, cap)
        .map_err(|_| fail("pending group activation read deadline"))?;
    let pending = root
        .pending_group_activations(deadline, config.clock.clone())
        .await
        .map_err(read_failure)?;
    for candidate in pending {
        let root_node = candidate
            .root_descriptor
            .replica_nodes
            .iter()
            .find(|node| node.placement == *root.placement())
            .ok_or_else(|| fail("current root descriptor omits activation collector"))?;
        if !root_node.voter
            || root_node.peer_certificate_sha256 != config.leaf
            || root_node.process_incarnation != config.process
        {
            return Err(fail("current root activation collector enrollment differs"));
        }
        let descriptor = &candidate.pending.original.manifest.descriptor;
        if descriptor.cluster_incarnation != root.placement().cluster_incarnation
            || descriptor.group_id == root.placement().group_id
        {
            return Err(fail("pending target descriptor differs from current root"));
        }
        let authorization_sha256 = candidate
            .pending
            .authorization_sha256()
            .map_err(|_| fail("pending target authorization digest invalid"))?;
        let manifest_sha256 = candidate
            .pending
            .original
            .manifest
            .digest()
            .map_err(|_| fail("pending target manifest digest invalid"))?;
        let mut acks = Vec::with_capacity(descriptor.replica_nodes.len());
        for node in &descriptor.replica_nodes {
            if !node.voter {
                return Err(fail("pending target descriptor contains non-voter"));
            }
            let now = config.clock.now()?;
            let expires = candidate.pending.expires_at();
            if now >= expires {
                return Err(fail("pending target authorization expired"));
            }
            let absolute = absolute_after(now, cap)?.min(expires);
            let target_deadline = ReadDeadline::start_recovery(now, absolute, cap)
                .map_err(|_| fail("pending target witness deadline"))?;
            acks.push(
                bootstrap
                    .collect(
                        root.placement(),
                        &config.process,
                        candidate.root_membership,
                        &candidate.pending,
                        node,
                        target_deadline,
                    )
                    .await?,
            );
        }
        acks.sort_by_key(|ack| ack.placement.node_id);
        let committed_at = acks
            .first()
            .ok_or_else(|| fail("pending target returned no voter acks"))?
            .committed_at;
        if acks.iter().any(|ack| ack.committed_at != committed_at) {
            return Err(fail("pending target voter bootstrap witnesses differ"));
        }
        let proof = GroupActivationProof {
            root_created: candidate.pending.created,
            authorization_sha256,
            committed_at,
            acks,
        };
        let proof_digest = proof
            .digest()
            .map_err(|_| fail("pending target activation proof invalid"))?;
        proof
            .canonical_bytes()
            .map_err(|_| fail("pending target activation proof noncanonical"))?;
        let mut operation_id = b"PANGROVA-GROUP-ACTIVATE-V1\0".to_vec();
        operation_id.extend(manifest_sha256);
        let now = config.clock.now()?;
        let absolute = absolute_after(now, cap)?;
        let intent = RootGroupIntent {
            operation_id,
            administrator_certificate: candidate.administrator_certificate,
            administrator_revision: candidate.administrator_revision,
            absolute_deadline: absolute,
            action: RootGroupAction::Activate {
                group_id: descriptor.group_id.clone(),
                proof,
            },
        };
        intent
            .digest()
            .map_err(|_| fail("pending target activation intent invalid"))?;
        let deadline = ReadDeadline::start_recovery(now, absolute, cap)
            .map_err(|_| fail("pending target activation deadline"))?;
        match root
            .submit_original_root_group(
                candidate.route.clone(),
                intent,
                candidate.administrator_certificate,
                deadline,
                config.clock.clone(),
            )
            .await
        {
            Ok(TypedResponse::RootGroup(receipt))
                if receipt.outcome == RootGroupOutcome::Activated
                    && receipt.group_id == descriptor.group_id
                    && receipt.created == candidate.pending.created
                    && receipt.commitment_sha256 == proof_digest => {}
            Ok(_) => {
                return Err(fail(
                    "pending target activation returned unexpected response",
                ))
            }
            Err(error) => {
                return Err(io::Error::other(format!(
                    "pending target activation denied: {error:?}"
                )))
            }
        }
    }
    Ok(())
}
