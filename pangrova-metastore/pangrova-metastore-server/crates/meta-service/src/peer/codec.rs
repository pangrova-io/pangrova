//! OpenRaft-specific conversions and exact peer route direction.
use super::authority::PeerEndpoint;
use crate::codec::{log, required, wire_log};
use meta_protocol::rpc as wire;
use meta_raft::codec::{log_from_library, log_to_library, MetaConfig};
use openraft::{
    impls::Vote,
    raft::{AppendError, AppendResult, VoteResponse},
    type_config::alias::{LogIdOf, VoteOf},
};
use tonic::Status;

pub(super) fn id(value: wire::RaftLogId) -> Result<LogIdOf<MetaConfig>, Status> {
    log(value).map(log_to_library)
}

pub(super) fn optional_id(
    value: Option<wire::RaftLogId>,
) -> Result<Option<LogIdOf<MetaConfig>>, Status> {
    value.map(id).transpose()
}

pub(super) fn encode_id(value: LogIdOf<MetaConfig>) -> wire::RaftLogId {
    wire_log(log_from_library(&value))
}

pub(super) fn vote(w: wire::RaftVote) -> Result<VoteOf<MetaConfig>, Status> {
    let term = required(w.term, "vote term presence")?;
    let node = required(w.node_id, "vote node presence")?;
    Ok(if required(w.committed, "vote committed presence")? {
        Vote::new_committed(term, node)
    } else {
        Vote::new(term, node)
    })
}
pub(super) fn encode_vote(v: VoteOf<MetaConfig>) -> wire::RaftVote {
    wire::RaftVote {
        term: Some(v.leader_id.term),
        node_id: Some(v.leader_id.node_id),
        committed: Some(v.committed),
    }
}
pub(super) fn encode_vote_response(v: VoteResponse<MetaConfig>) -> wire::PeerVoteResponse {
    wire::PeerVoteResponse {
        vote: Some(encode_vote(v.vote)),
        vote_granted: Some(v.vote_granted),
        last_log_id: v.last_log_id.map(encode_id),
    }
}
pub(super) fn encode_append_response(v: AppendResult<MetaConfig>) -> wire::PeerAppendResponse {
    use wire::peer_append_response::Result as ResultWire;
    let result = match v {
        Ok(id) => ResultWire::Accepted(wire::PeerAppendAccepted {
            last_accepted: id.map(encode_id),
        }),
        Err(AppendError::HigherVote(vote)) => ResultWire::HigherVote(encode_vote(vote)),
        Err(AppendError::Conflict { log_id, hint }) => {
            ResultWire::Conflict(wire::PeerAppendConflict {
                log_id: Some(encode_id(log_id)),
                hint: hint.map(|h| wire::PeerConflictHint {
                    log_ids: h.log_ids.into_iter().map(encode_id).collect(),
                }),
            })
        }
    };
    wire::PeerAppendResponse {
        result: Some(result),
    }
}

pub(super) fn wire_route(e: &PeerEndpoint) -> wire::PeerRoute {
    wire::PeerRoute {
        cluster_incarnation: e.local.cluster_incarnation.clone(),
        group_id: e.local.group_id.clone(),
        sender_node_id: Some(e.local.node_id),
        target_node_id: Some(e.remote.node_id),
        sender_storage_generation: Some(e.local.storage_generation),
        target_storage_generation: Some(e.remote.storage_generation),
        membership_revision: Some(e.membership_log_id.index),
    }
}

pub(super) fn reverse_route(mut route: wire::PeerRoute) -> wire::PeerRoute {
    std::mem::swap(&mut route.sender_node_id, &mut route.target_node_id);
    std::mem::swap(
        &mut route.sender_storage_generation,
        &mut route.target_storage_generation,
    );
    route
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reverse_preserves_membership_and_swaps_the_entire_peer_identity() {
        let forward = wire::PeerRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            sender_node_id: Some(0),
            target_node_id: Some(9),
            sender_storage_generation: Some(12),
            target_storage_generation: Some(31),
            membership_revision: Some(0),
        };
        let reverse = reverse_route(forward.clone());
        assert_eq!(reverse.sender_node_id, Some(9));
        assert_eq!(reverse.target_node_id, Some(0));
        assert_eq!(reverse.sender_storage_generation, Some(31));
        assert_eq!(reverse.target_storage_generation, Some(12));
        assert_eq!(reverse.membership_revision, Some(0));
        assert_eq!(reverse_route(reverse), forward);
    }

    #[test]
    fn peer_log_and_vote_require_presence_even_for_zero_values() {
        let log = wire::RaftLogId {
            term: Some(0),
            node_id: Some(0),
            index: Some(0),
        };
        assert_eq!(encode_id(id(log.clone()).unwrap()), log);
        assert!(id(wire::RaftLogId {
            node_id: None,
            ..log
        })
        .is_err());
        let zero = wire::RaftVote {
            term: Some(0),
            node_id: Some(0),
            committed: Some(false),
        };
        assert_eq!(encode_vote(vote(zero.clone()).unwrap()), zero);
        assert!(vote(wire::RaftVote {
            committed: None,
            ..zero
        })
        .is_err());
        assert!(optional_id(None).unwrap().is_none());
    }
}
