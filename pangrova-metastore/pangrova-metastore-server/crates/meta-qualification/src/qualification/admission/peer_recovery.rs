//! Observe the actual Completed record before the first voter can release it.
use super::*;
use meta_raft::{node::RunningGroup, replica::RootBackupRecoveryStatus};
use tokio::sync::oneshot;
use tonic::Code;
use wire::meta_peer_service_client::MetaPeerServiceClient as Client;

type Resume = (oneshot::Sender<()>, wire::AnchorInstant);

#[derive(Clone, Default)]
pub(super) struct RetainedRead(Arc<Mutex<Option<oneshot::Sender<Resume>>>>);

impl RetainedRead {
    fn arm(&self) -> oneshot::Receiver<Resume> {
        let (tx, rx) = oneshot::channel();
        assert!(self.0.lock().unwrap().replace(tx).is_none());
        rx
    }
    pub(super) async fn authorized(&self, deadline: &wire::AnchorInstant) -> Result<(), Status> {
        let waiting = self.0.lock().unwrap().take();
        if let Some(tx) = waiting {
            let (resume, paused) = oneshot::channel();
            tx.send((resume, *deadline))
                .map_err(|_| Status::cancelled("observation closed"))?;
            paused
                .await
                .map_err(|_| Status::cancelled("authorized read interrupted"))?;
        }
        Ok(())
    }
}

fn route(group: &GroupDescriptor, from: &ReplicaNode, to: &ReplicaNode) -> wire::PeerRoute {
    wire::PeerRoute {
        cluster_incarnation: group.cluster_incarnation.clone(),
        group_id: group.group_id.clone(),
        sender_node_id: Some(from.placement.node_id),
        target_node_id: Some(to.placement.node_id),
        sender_storage_generation: Some(from.placement.storage_generation),
        target_storage_generation: Some(to.placement.storage_generation),
        membership_revision: Some(group.membership_log_id.index),
    }
}

async fn connect(provider: &ProviderStub, from: &ReplicaNode, to: &ReplicaNode) -> Client<Channel> {
    let address = to
        .peer_endpoint
        .strip_prefix("https://")
        .unwrap()
        .parse()
        .unwrap();
    let cert = format!("peer-{}", from.placement.node_id);
    Client::new(mtls_channel(&provider.root, address, &cert).await)
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Initial,
    Source,
}

pub(super) async fn observe(
    provider: &ProviderStub,
    groups: &[Option<Arc<RunningGroup>>],
    users: &[SocketAddr],
    phase: Phase,
    recovery: impl std::future::Future<Output = usize>,
) -> usize {
    let observe = provider.retained.arm();
    tokio::pin!(recovery);
    let (resume, deadline) = tokio::select! {
        reached = observe => reached.expect("retained object observation closed"),
        result = &mut recovery => panic!("missing authorized retention read on voter {result}"),
    };
    let endpoint = *provider.root_addr.lock().unwrap();
    let owner = users.iter().position(|addr| *addr == endpoint).unwrap();
    Box::pin(check(groups, owner, provider, phase, deadline)).await;
    resume.send(()).unwrap();
    let released = recovery.await;
    assert_eq!(released, owner);
    released
}

async fn check(
    groups: &[Option<Arc<RunningGroup>>],
    owner: usize,
    provider: &ProviderStub,
    phase: Phase,
    recovery_deadline: wire::AnchorInstant,
) {
    let leader = groups[owner].as_ref().unwrap();
    let clock = provider.clock.clone();
    let now = clock.now().unwrap();
    let status = leader
        .root_backup_recovery_status(
            provider.admin_leaf,
            clock,
            ReadDeadline::start(now, shift(now, 5)).unwrap(),
        )
        .await
        .unwrap();
    let RootBackupRecoveryStatus::Completed {
        completed,
        group,
        ready,
        pending,
        ..
    } = status
    else {
        panic!("peer proof must name the current Completed record");
    };
    assert_eq!(pending.is_some(), matches!(phase, Phase::Source));
    let local = group
        .replica_nodes
        .iter()
        .find(|n| n.placement == *leader.placement())
        .unwrap();
    // The supervisor iterates in roster order. Voter zero has not been allowed
    // to finish its read, so submit our own proof request to a different voter.
    let target = group
        .replica_nodes
        .iter()
        .skip(1)
        .find(|n| n.placement != local.placement)
        .unwrap();
    let other = group
        .replica_nodes
        .iter()
        .find(|n| n.placement != local.placement && n.placement != target.placement)
        .unwrap();
    let back = route(&group, target, local);
    let forward = route(&group, local, target);
    // A committed command need not have reached every follower when a
    // different voter starts its provider read. Never retry a failed probe.
    let replica = groups
        .iter()
        .flatten()
        .find(|g| g.placement() == &target.placement)
        .unwrap();
    let mut metrics = replica.metrics();
    let limit = ReadDeadline::start(now, shift(now, 5)).unwrap();
    tokio::time::timeout_at(limit.monotonic_end(), async {
        use openraft::async_runtime::WatchReceiver;
        loop {
            if metrics.borrow_watched().last_applied.is_some_and(|last| {
                completed
                    .completed_at
                    .at_or_before(meta_raft::codec::log_from_library(&last))
            }) {
                break;
            }
            metrics.changed().await.unwrap();
        }
    })
    .await
    .expect("follower did not apply the original completion");
    let role = wire::PeerBackupProviderRoleRequest {
        route: Some(back.clone()),
        provider_certificate_sha256: provider.provider_leaf.to_vec(),
        absolute_deadline: Some(wire_time(shift(now, 10))),
    };
    let mut wrong = connect(provider, other, local).await;
    assert_eq!(
        wrong
            .read_backup_provider_role(role.clone())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let mut voter = connect(provider, target, local).await;
    let grant = voter
        .read_backup_provider_role(role)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grant.reversed_route, Some(forward.clone()));
    assert_eq!(grant.process_incarnation, local.process_incarnation);
    assert_eq!(grant.peer_certificate_sha256, local.peer_certificate_sha256);
    assert_eq!(grant.provider_certificate_sha256, provider.provider_leaf);
    assert!(completed
        .completed_at
        .at_or_before(from_wire_log(grant.applied.as_ref().unwrap())));
    assert!(grant.provider_enrollment_revision.unwrap() > 0);
    for digest in [
        grant.provider_enrollment_sha256,
        grant.permanent_process_sha256,
    ] {
        assert_eq!(digest.len(), 32);
        assert_ne!(digest, [0; 32]);
    }
    let proof = &completed.proof;
    let original = proof.original_refs().0;
    let manifest = provider.objects.lock().unwrap()[&original.object_key]
        .bytes
        .clone();
    assert_eq!(
        Sha256::digest(&manifest).as_slice(),
        original.content_sha256
    );
    let request = wire::PeerRootRecoveryRequest {
        route: Some(forward),
        completed_at: Some(wire_log(completed.completed_at)),
        backup_proof_sha256: proof.commitment().unwrap().to_vec(),
        canonical_snapshot_manifest: manifest,
        absolute_deadline: Some(recovery_deadline),
    };
    let mut wrong = connect(provider, other, target).await;
    let mut current = connect(provider, local, target).await;
    if matches!(phase, Phase::Source) {
        assert_eq!(
            wrong
                .read_scope_recovery(request.clone())
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        let ack = current
            .read_scope_recovery(request.clone())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(ack.reversed_route, Some(back));
        assert_eq!(ack.process_incarnation, target.process_incarnation);
        assert_eq!(ack.peer_certificate_sha256, target.peer_certificate_sha256);
        assert!(completed
            .completed_at
            .at_or_before(from_wire_log(ack.local_applied.as_ref().unwrap())));
        assert_eq!(ack.immutable_backup_sha256, request.backup_proof_sha256);
        assert_eq!(ack.complete_grant_roster_sha256.len(), 32);
        assert_ne!(ack.complete_grant_roster_sha256, [0; 32]);
        assert_eq!(ack.complete_grant_roster_count, Some(2));
        assert!(from_wire_time(ack.retained_through.as_ref().unwrap()) >= proof.required_horizon());
    } else {
        assert_eq!(
            wrong
                .read_root_recovery(request.clone())
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        let ack = current
            .read_root_recovery(request.clone())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(ack.reversed_route, Some(back));
        assert_eq!(ack.process_incarnation, target.process_incarnation);
        assert_eq!(ack.peer_certificate_sha256, target.peer_certificate_sha256);
        assert!(completed
            .completed_at
            .at_or_before(from_wire_log(ack.local_applied.as_ref().unwrap())));
        assert_eq!(ack.ready_at, Some(wire_log(ready)));
        let issued = from_wire_log(ack.grant_issued_at.as_ref().unwrap());
        assert!(ready.at_or_before(issued) && ready.index < issued.index);
        assert!(issued.at_or_before(proof.applied()));
        for digest in [ack.grant_sha256, ack.role_sha256] {
            assert_eq!(digest.len(), 32);
            assert_ne!(digest, [0; 32]);
        }
        assert_eq!(
            ack.recoverable_snapshot_applied,
            Some(wire_log(proof.applied()))
        );
        assert_eq!(ack.snapshot_manifest_sha256, original.content_sha256);
        assert_eq!(
            ack.immutable_archive_proof_sha256,
            request.backup_proof_sha256
        );
        assert!(from_wire_time(ack.retained_through.as_ref().unwrap()) >= proof.required_horizon());
    }
}
