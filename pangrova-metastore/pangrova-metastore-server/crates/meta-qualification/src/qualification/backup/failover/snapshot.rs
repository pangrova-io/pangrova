//! Send the exact retained artifact to a voter which already applied release.
//! A successful full-stream response must not roll the voter back.
use super::*;
use meta_protocol::snapshot::SnapshotManifest;
use meta_raft::{codec::log_from_library, replica::RootBackupPlan};
use meta_server::qualification_support::QualificationPeerHost;
use openraft::async_runtime::WatchReceiver;
use wire::{meta_peer_service_client::MetaPeerServiceClient as Client, peer_snapshot_frame::Value};

fn frames(
    header: &wire::PeerSnapshotHeader,
    data: &[u8],
    chunk: usize,
) -> Vec<wire::PeerSnapshotFrame> {
    let mut frames = vec![wire::PeerSnapshotFrame {
        value: Some(Value::Header(header.clone())),
    }];
    for (index, part) in data.chunks(chunk).enumerate() {
        frames.push(wire::PeerSnapshotFrame {
            value: Some(Value::Chunk(wire::PeerSnapshotChunk {
                offset: Some((index * chunk) as u64),
                data: part.to_vec(),
            })),
        });
    }
    frames
}

pub(super) async fn transfer(
    dir: &Path,
    settings: &QualificationPeerHost,
    leader: &RunningGroup,
    follower: &RunningGroup,
    plan: &RootBackupPlan,
    provider: &ProviderCounters,
    released: PersistedLogId,
) {
    let descriptor = leader.local_root_peer_descriptor().await.unwrap();
    let target = descriptor
        .replica_nodes
        .iter()
        .find(|n| n.placement == *follower.placement())
        .unwrap();
    let other = descriptor
        .replica_nodes
        .iter()
        .find(|n| n.placement != *leader.placement() && n.placement != target.placement)
        .unwrap();
    let sender = leader.placement().node_id;
    let original = plan.capture();
    let limits = settings.group().storage.snapshot;
    let manifest = SnapshotManifest::decode(plan.manifest(), limits).unwrap();
    assert_eq!(manifest.last_applied, Some(original.applied));
    assert_eq!(manifest.content.sha256, original.canonical_stream_sha256);
    assert!(original.applied.at_or_before(released) && original.applied.index < released.index);
    let data = {
        let objects = provider.objects.lock().unwrap();
        let bytes = |hash| {
            objects
                .values()
                .find(|obj| obj.content_sha256 == hash)
                .unwrap()
                .bytes
                .clone()
        };
        assert_eq!(bytes(original.manifest_sha256), plan.manifest());
        bytes(original.content_sha256)
    };
    assert_eq!(data.len() as u64, original.content_bytes);
    assert_eq!(Sha256::digest(&data).as_slice(), original.content_sha256);
    let mut stream = follower.metrics();
    let vote = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            {
                let state = stream.borrow_watched();
                if state
                    .last_applied
                    .is_some_and(|id| released.at_or_before(log_from_library(&id)))
                {
                    assert_eq!(state.current_leader, Some(sender));
                    assert!(state.vote.committed);
                    assert_eq!(state.vote.leader_id.node_id, sender);
                    break wire::RaftVote {
                        term: Some(state.vote.leader_id.term),
                        node_id: Some(sender),
                        committed: Some(true),
                    };
                }
            }
            stream.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let header = wire::PeerSnapshotHeader {
        route: Some(wire::PeerRoute {
            cluster_incarnation: descriptor.cluster_incarnation,
            group_id: descriptor.group_id,
            sender_node_id: Some(sender),
            target_node_id: Some(target.placement.node_id),
            sender_storage_generation: Some(leader.placement().storage_generation),
            target_storage_generation: Some(target.placement.storage_generation),
            membership_revision: Some(descriptor.membership_log_id.index),
        }),
        vote: Some(vote),
        last_log_id: Some(wire_log(original.applied)),
        canonical_stored_membership: manifest.membership.encode(limits.membership).unwrap(),
        canonical_snapshot_manifest: plan.manifest().to_vec(),
        artifact_bytes: Some(original.content_bytes),
        artifact_sha256: original.content_sha256.to_vec(),
    };
    let address = target
        .peer_endpoint
        .strip_prefix("https://")
        .unwrap()
        .parse()
        .unwrap();
    let chunk = usize::try_from(settings.group().raft.snapshot_max_chunk_size).unwrap();
    let stream_request = || tonic::Request::new(tokio_stream::iter(frames(&header, &data, chunk)));
    let transfer = || {
        let mut request = stream_request();
        request.set_timeout(Duration::from_secs(5));
        request
    };
    let mut wrong =
        Client::new(mtls_channel(dir, address, &format!("peer-{}", other.placement.node_id)).await);
    assert_eq!(
        wrong.install_snapshot(transfer()).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let mut current = Client::new(mtls_channel(dir, address, &format!("peer-{sender}")).await);
    let missing = current
        .install_snapshot(stream_request())
        .await
        .unwrap_err();
    assert_eq!(missing.code(), tonic::Code::InvalidArgument);
    assert_eq!(missing.message(), "snapshot sender timeout required");
    let ack = current
        .install_snapshot(transfer())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ack.vote, header.vote);
    assert!(released.at_or_before(log_from_library(
        &stream.borrow_watched().last_applied.unwrap()
    )));
}
