//! Directional probes against the signed voters after ordinary reopen.
//! No new entry, candidate term, commit index or selected snapshot is proposed.
mod snapshot;

use super::{mtls_channel, runtime, CurrentRootAuthority, PersistedLogId, RunningHost};
use crate::config::ValidatedHost;
use meta_protocol::{rpc as wire, storage_model::PersistedStoredMembership};
use meta_raft::{
    codec::{log_from_library, stored_from_library, MetaConfig},
    node::{PeerTransportLimits, RunningGroup},
    peer::PeerFrameGuard,
    store_adapter::CanonicalLogCodec,
};
use meta_service::{
    peer::{
        authority::PeerEndpointResolver,
        network::{PeerConnection, PeerNetworkFactory},
    },
    transport::tls::ClientIdentity,
};
use openraft::{
    async_runtime::WatchReceiver,
    impls::{BasicNode, Vote},
    network::RPCOption,
    raft::{AppendEntriesRequest, VoteRequest},
    type_config::alias::{LogIdOf, VoteOf},
    RaftNetworkFactory, RaftNetworkV2,
};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tonic::{transport::Channel, Code};
use wire::meta_peer_service_client::MetaPeerServiceClient;

type Client = MetaPeerServiceClient<Channel>;
const LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq)]
struct Cut {
    vote: VoteOf<MetaConfig>,
    last: LogIdOf<MetaConfig>,
    membership: PersistedStoredMembership,
    snapshot: Option<LogIdOf<MetaConfig>>,
}

fn settled(group: &RunningGroup, leader: u64) -> Option<Cut> {
    let watch = group.metrics();
    let state = watch.borrow_watched();
    let last = state.last_applied?;
    assert!(state.running_state.is_ok());
    (state.vote.committed
        && state.vote.leader_id.node_id == leader
        && state.current_leader == Some(leader)
        && state.local_committed == Some(last)
        && state.last_log_index == Some(last.index))
    .then(|| Cut {
        vote: state.vote,
        last,
        membership: stored_from_library(&state.committed_membership_config),
        snapshot: state.snapshot,
    })
}

fn requests(group: &RunningGroup, name: &str) -> u64 {
    group
        .activity_counters()
        .find(|(k, _)| *k == name)
        .unwrap()
        .1
}

// Use the production client with the same bound resolver, local identity,
// physical log guard and pinned HTTPS endpoint as the reopened voter.
async fn connect(
    settings: ValidatedHost,
    authority: Arc<CurrentRootAuthority>,
    target: u64,
    address: &str,
) -> PeerConnection<Arc<CurrentRootAuthority>> {
    let group = &settings.groups[0];
    let tls = runtime::trust(settings.tls).unwrap();
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let identity =
        ClientIdentity::new(tls.identity, tls.chain, tls.roots.clone(), crypto.clone()).unwrap();
    let storage = group.storage;
    let guard = PeerFrameGuard::new(
        storage.horizon,
        CanonicalLogCodec::new(storage.entry),
        storage.log,
        &group.raft,
    )
    .unwrap();
    // This client only sends empty heartbeats. Keep the envelope at one
    // entry even when the signed host permits larger batches.
    let limits = PeerTransportLimits {
        entry: storage.entry,
        snapshot: storage.snapshot,
        max_append_entries: 1,
        max_append_bytes: storage.entry.max_encoded_entry_bytes().unwrap() + 8,
        max_chunk_bytes: group.raft.snapshot_max_chunk_size.try_into().unwrap(),
        grpc_message_bytes: wire::canonical_codec::MAX_WIRE_BYTES,
    };
    let mut network = PeerNetworkFactory::new(
        group.placement.clone(),
        authority,
        tls.roots,
        crypto,
        identity,
        guard,
        limits,
        settings.connect,
        Arc::new(Semaphore::new(1)),
    )
    .unwrap();
    network.new_client(target, &BasicNode::new(address)).await
}

async fn exercise(
    mut peer: PeerConnection<Arc<CurrentRootAuthority>>,
    target: &RunningGroup,
    cut: &Cut,
) {
    let before = requests(target, "vote_requests_total");
    let candidate = VoteRequest::<MetaConfig>::new(
        Vote::new(
            cut.vote.leader_id.term.checked_sub(1).unwrap(),
            cut.vote.leader_id.node_id,
        ),
        None,
    );
    // A stale campaign returns the follower's actual persisted vote and
    // last log id. Only Vote reaches OpenRaft's vote IO path and recorder.
    let reply = peer
        .pre_vote(candidate.clone(), RPCOption::new(LIMIT))
        .await
        .unwrap();
    assert_eq!(reply.vote, cut.vote);
    assert_eq!(reply.last_log_id, Some(cut.last));
    assert!(!reply.vote_granted);
    assert_eq!(requests(target, "vote_requests_total"), before);
    let voted = peer.vote(candidate, RPCOption::new(LIMIT)).await.unwrap();
    assert_eq!(voted.vote, cut.vote);
    assert_eq!(voted.last_log_id, Some(cut.last));
    assert!(!voted.vote_granted);
    assert_eq!(requests(target, "vote_requests_total"), before + 1);

    let heartbeat = AppendEntriesRequest {
        vote: cut.vote,
        prev_log_id: Some(cut.last),
        entries: Vec::new(),
        leader_commit: Some(cut.last),
    };
    let appends = requests(target, "append_requests_total");
    let accepted = peer
        .append_entries(heartbeat, RPCOption::new(LIMIT))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(accepted, Some(cut.last));
    // Ordinary leader heartbeats can run concurrently.
    assert!(requests(target, "append_requests_total") > appends);
}

// A different, fully enrolled voter with a valid chain cannot claim this
// leader's exact route, even if it repeats the right membership revision.
async fn denied_unary(
    client: &mut Client,
    route: &wire::PeerRoute,
    vote: &wire::RaftVote,
    last: &wire::RaftLogId,
) {
    let campaign = wire::PeerVoteRequest {
        route: Some(route.clone()),
        vote: Some(wire::RaftVote {
            committed: Some(false),
            ..vote.clone()
        }),
        last_log_id: None,
        leadership_transfer_from: None,
    };
    assert_eq!(
        client.pre_vote(campaign.clone()).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(
        client.vote(campaign).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let append = wire::PeerAppendRequest {
        route: Some(route.clone()),
        vote: Some(vote.clone()),
        previous_log_id: Some(last.clone()),
        entries: Vec::new(),
        leader_commit: Some(last.clone()),
    };
    assert_eq!(
        client.append_entries(append).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

pub(super) async fn verify(
    dir: &Path,
    hosts: &[RunningHost],
    leader: &RunningGroup,
    authority: Arc<CurrentRootAuthority>,
    settings: ValidatedHost,
    genesis: PersistedLogId,
) {
    let sender = leader.placement().node_id;
    assert_eq!(leader.placement(), &settings.groups[0].placement);
    let mut followers = hosts
        .iter()
        .map(|host| host.group(b"root").unwrap())
        .filter(|group| group.placement().node_id != sender);
    let target = followers.next().unwrap();
    let other = followers.next().unwrap().placement().node_id;
    let to = target.placement().node_id;
    let endpoint = authority
        .resolve_endpoint(leader.placement(), to)
        .await
        .unwrap();
    assert_eq!(endpoint.remote, *target.placement());
    let address = endpoint
        .https_uri
        .strip_prefix("https://")
        .unwrap()
        .parse()
        .unwrap();
    let descriptor = leader.local_root_peer_descriptor().await.unwrap();
    let limits = settings.groups[0].storage.snapshot;
    let peer = connect(settings, authority, to, &endpoint.https_uri).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut wrong = Client::new(mtls_channel(dir, address, &format!("peer-{other}")).await);
        let mut valid = Client::new(mtls_channel(dir, address, &format!("peer-{sender}")).await);
        let cut = loop {
            if let Some(cut) = settled(leader, sender) {
                if settled(&target, sender).as_ref() == Some(&cut) {
                    break cut;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let last = log_from_library(&cut.last);
        descriptor
            .require_current_membership(&cut.membership, last)
            .unwrap();
        assert_eq!(descriptor.membership_log_id, endpoint.membership_log_id);
        exercise(peer, &target, &cut).await;
        let route = wire::PeerRoute {
            cluster_incarnation: endpoint.local.cluster_incarnation,
            group_id: endpoint.local.group_id,
            sender_node_id: Some(sender),
            target_node_id: Some(to),
            sender_storage_generation: Some(endpoint.local.storage_generation),
            target_storage_generation: Some(endpoint.remote.storage_generation),
            membership_revision: Some(endpoint.membership_log_id.index),
        };
        let vote = wire::RaftVote {
            term: Some(cut.vote.leader_id.term),
            node_id: Some(sender),
            committed: Some(true),
        };
        let id = wire::RaftLogId {
            term: Some(last.term),
            node_id: Some(last.node_id),
            index: Some(last.index),
        };
        let votes = requests(&target, "vote_requests_total");
        denied_unary(&mut wrong, &route, &vote, &id).await;
        let stale = wire::PeerRoute {
            membership_revision: Some(endpoint.membership_log_id.index + 1),
            ..route.clone()
        };
        denied_unary(&mut valid, &stale, &vote, &id).await;
        let header = snapshot::header(&descriptor, genesis, &cut, limits, route, vote, id);
        snapshot::denied_and_interrupted(&mut wrong, &mut valid, header).await;
        assert_eq!(requests(&target, "vote_requests_total"), votes);
        assert_eq!(settled(&target, sender).as_ref(), Some(&cut));
        assert_eq!(settled(leader, sender).as_ref(), Some(&cut));
        assert_eq!(
            target.local_root_peer_descriptor().await.unwrap(),
            descriptor
        );
    })
    .await
    .expect("stable committed peer RPCs after ordinary reopen");
}
