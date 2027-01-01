//! Sole actual MetaConfig peer ingress semantic boundary. Transport authentication
//! and committed directory membership/placement are the external authority;
//! this layer does not infer identity from request fields, Raft terms or DNS.
use crate::{
    codec::MetaConfig,
    live_horizon::LiveHorizon,
    log_store::{CanonicalLogCodec, LogCodec, LogStoreLimits},
};
use meta_protocol::{state::GroupPlacementIdentity, storage::PersistedLogId};
use openraft::{
    entry::RaftEntry,
    raft::{
        AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, VoteRequest,
        VoteResponse,
    },
    type_config::alias::{LogIdOf, SnapshotMetaOf, VoteOf},
    Config,
};
use std::{future::Future, io};

/// Current trusted membership/placement, from the authenticated service's
/// committed directory resolver. Not a public wire object or bearer token.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerRole {
    Voter,
    Learner,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedPeer {
    pub placement: GroupPlacementIdentity,
    pub process_incarnation: Vec<u8>,
    pub role: PeerRole,
    pub membership_log_id: PersistedLogId,
}
/// Must verify listener's actual mTLS identity, current exact source process
/// incarnation, source/target group placement and role from original committed
/// directory; may grant an authorized learner bootstrap route. No default or
/// permissive implementation. Context is transport-authenticated, not RPC data.
pub trait PeerAuthorizer: Send + Sync {
    type Context: Sync;
    fn authorize<'a>(
        &'a self,
        context: &'a Self::Context,
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<VerifiedPeer>> + Send + 'a;
}
fn fail(s: &str) -> io::Error {
    io::Error::other(s)
}
#[derive(Clone, Copy)]
pub struct PeerFrameGuard {
    horizon: LiveHorizon,
    codec: CanonicalLogCodec,
    max_append: usize,
    max_bytes: usize,
}
impl PeerFrameGuard {
    pub fn new(
        horizon: LiveHorizon,
        codec: CanonicalLogCodec,
        limits: LogStoreLimits,
        config: &Config,
    ) -> io::Result<Self> {
        let worst = codec
            .max_encoded_entry_bytes()?
            .checked_add(8)
            .ok_or_else(|| fail("peer entry bound overflow"))?;
        let max_append = limits.max_entries.min(limits.max_bytes / worst);
        let allowed = u64::try_from(max_append).map_err(|_| fail("peer append bound overflow"))?;
        if allowed == 0
            || config.max_payload_entries == 0
            || config.max_payload_entries > allowed
            || config
                .max_append_entries
                .is_none_or(|n| n == 0 || n > allowed)
        {
            return Err(fail(
                "OpenRaft replication/merge count exceeds exact bounded physical append",
            ));
        }
        let max_append = usize::try_from(config.max_payload_entries)
            .map_err(|_| fail("peer payload count overflow"))?;
        let max_bytes = worst
            .checked_mul(max_append)
            .ok_or_else(|| fail("peer append byte bound overflow"))?;
        Ok(Self {
            horizon,
            codec,
            max_append,
            max_bytes: limits.max_bytes.min(max_bytes),
        })
    }
    pub(crate) fn transport_bounds(
        self,
    ) -> (meta_protocol::storage::entry::EntryLimits, usize, usize) {
        (self.codec.entry_limits(), self.max_append, self.max_bytes)
    }
    pub(crate) fn verify_principal(
        &self,
        local: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        sender: u64,
    ) -> io::Result<()> {
        peer.placement
            .encode()
            .map_err(|e| io::Error::other(e.to_string()))?;
        self.horizon
            .check_id(&crate::codec::log_to_library(peer.membership_log_id))?;
        if peer.placement.cluster_incarnation != local.cluster_incarnation
            || peer.placement.group_id != local.group_id
            || peer.placement.node_id != sender
            || sender == local.node_id
            || peer.process_incarnation.is_empty()
            || peer.process_incarnation.len() > 128
            || peer.role != PeerRole::Voter
        {
            return Err(fail(
                "authenticated source is not exact permitted same-group voter",
            ));
        }
        Ok(())
    }
    fn id(&self, id: Option<&LogIdOf<MetaConfig>>) -> io::Result<()> {
        if let Some(id) = id {
            self.horizon.check_id(id)?;
        }
        Ok(())
    }
    pub(crate) fn append(
        &self,
        local: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        req: &AppendEntriesRequest<MetaConfig>,
    ) -> io::Result<()> {
        self.verify_principal(local, peer, req.vote.leader_id.node_id)?;
        self.horizon.check_vote(&req.vote)?;
        if !req.vote.committed {
            return Err(fail("append source has no committed leader vote"));
        }
        self.id(req.prev_log_id.as_ref())?;
        self.id(req.leader_commit.as_ref())?;
        if req
            .prev_log_id
            .as_ref()
            .is_some_and(|x| x.leader_id > req.vote.leader_id)
            || req
                .leader_commit
                .as_ref()
                .is_some_and(|x| x.leader_id > req.vote.leader_id)
        {
            return Err(fail("append claims newer leader than authenticated vote"));
        }
        if req.entries.len() > self.max_append {
            return Err(fail("peer append entry count exceeds actual bound"));
        }
        let mut previous = req.prev_log_id;
        let mut bytes = 0usize;
        for entry in &req.entries {
            let id = entry.log_id();
            self.horizon.check_id(&id)?;
            let contiguous = match previous {
                Some(p) => p.index.checked_add(1) == Some(id.index) && p < id,
                None => id.index == 0,
            };
            if id.leader_id > req.vote.leader_id || !contiguous {
                return Err(fail("peer append advanced identity not exact contiguous"));
            }
            let len = self.codec.encode_entry(entry)?.len();
            bytes = bytes
                .checked_add(len)
                .and_then(|v| v.checked_add(8))
                .ok_or_else(|| fail("peer append bytes overflow"))?;
            if bytes > self.max_bytes {
                return Err(fail("peer append bytes exceed actual bound"));
            }
            previous = Some(id);
        }
        // leader_commit may legitimately exceed this particular append window.
        Ok(())
    }
    pub(crate) fn vote(
        &self,
        local: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        req: &VoteRequest<MetaConfig>,
    ) -> io::Result<()> {
        self.verify_principal(local, peer, req.vote.leader_id.node_id)?;
        self.horizon.check_vote(&req.vote)?;
        if req.vote.committed {
            return Err(fail("vote request must be an uncommitted candidate vote"));
        }
        self.id(req.last_log_id.as_ref())?;
        if let Some(transfer) = &req.leadership_transfer_from {
            self.horizon.check_vote(transfer)?;
            if !transfer.committed {
                return Err(fail(
                    "leadership transfer must name a committed leader vote",
                ));
            }
        }
        // Original leadership_transfer_from is the previous leader's vote,
        // not the candidate's TLS identity; actual OpenRaft verifies semantics.
        Ok(())
    }
    pub(crate) fn snapshot(
        &self,
        local: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        vote: &VoteOf<MetaConfig>,
        meta: &SnapshotMetaOf<MetaConfig>,
    ) -> io::Result<()> {
        self.verify_principal(local, peer, vote.leader_id.node_id)?;
        self.horizon.check_vote(vote)?;
        if !vote.committed {
            return Err(fail("snapshot source has no committed leader vote"));
        }
        self.id(meta.last_log_id.as_ref())?;
        self.id(meta.last_membership.log_id().as_ref())?;
        if meta
            .last_log_id
            .as_ref()
            .is_some_and(|x| x.leader_id > vote.leader_id)
            || meta.last_membership.log_id().as_ref().is_some_and(|m| {
                meta.last_log_id
                    .as_ref()
                    .is_none_or(|a| m.index > a.index || m > a || (m.index == a.index && m != a))
            })
        {
            return Err(fail(
                "snapshot membership/applied identity outside leader proof",
            ));
        }
        Ok(())
    }
    /// Called on the authenticated expected target's response before handing
    /// it to the original OpenRaft network engine. A response vote can name
    /// another leader (or the candidate); it is not the responder identity.
    pub fn validate_vote_response(&self, response: &VoteResponse<MetaConfig>) -> io::Result<()> {
        self.horizon.check_vote(&response.vote)?;
        self.id(response.last_log_id.as_ref())
    }
    pub fn validate_snapshot_response(
        &self,
        response: &SnapshotResponse<MetaConfig>,
    ) -> io::Result<()> {
        self.horizon.check_vote(&response.vote)
    }
    pub fn validate_append_response(
        &self,
        request: &AppendEntriesRequest<MetaConfig>,
        response: &AppendResult<MetaConfig>,
    ) -> io::Result<()> {
        // Exact pinned OpenRaft 0.10.2 following_handler::MAX_CONFLICT_HINT_LOG_IDS.
        const MAX_HINT_IDS: usize = 8;
        match response {
            Ok(id) => {
                self.id(id.as_ref())?;
                // Successful reply can report an accepted exact prefix. A
                // claimed ID beyond the request, or not from its actual roster,
                // must not be counted toward durable quorum.
                let valid = match id {
                    None => request.prev_log_id.is_none(),
                    Some(id) => {
                        request.prev_log_id.as_ref() == Some(id)
                            || request.entries.iter().any(|entry| entry.log_id() == *id)
                    }
                };
                if !valid {
                    return Err(fail(
                        "peer append reply differs from exact requested prefix",
                    ));
                }
            }
            Err(AppendError::HigherVote(vote)) => self.horizon.check_vote(vote)?,
            Err(AppendError::Conflict { log_id, hint }) => {
                self.id(Some(log_id))?;
                if request.prev_log_id.as_ref() != Some(log_id) {
                    return Err(fail("peer conflict refers to another request"));
                }
                if let Some(hint) = hint {
                    if hint.log_ids.len() > MAX_HINT_IDS {
                        return Err(fail("peer conflict hint count exceeds bound"));
                    }
                    let mut previous = None;
                    for id in &hint.log_ids {
                        self.horizon.check_id(id)?;
                        if previous
                            .is_some_and(|p: &LogIdOf<MetaConfig>| p.index >= id.index || p >= id)
                        {
                            return Err(fail(
                                "peer conflict hint is not ordered advanced log roster",
                            ));
                        }
                        previous = Some(id);
                    }
                }
            }
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        command::FEATURE_RENEW_OWNED, storage::entry::EntryLimits, storage::MembershipLimits,
    };
    use meta_storage::BatchLimits;
    use openraft::{
        impls::{leader_id_adv::LeaderId, Vote},
        raft::ConflictHint,
        type_config::alias::EntryOf,
        LogId,
    };
    use std::time::Duration;
    fn placement(node_id: u64) -> GroupPlacementIdentity {
        GroupPlacementIdentity {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            node_id,
            storage_generation: 2,
        }
    }
    fn e(term: u64, node_id: u64, index: u64) -> EntryOf<MetaConfig> {
        EntryOf::<MetaConfig>::new_blank(LogId::new(LeaderId { term, node_id }, index))
    }
    fn guard(config: Config) -> io::Result<PeerFrameGuard> {
        let entry = EntryLimits {
            max_entry_payload_bytes: 65536,
            max_command_bytes: 32768,
            membership: MembershipLimits {
                max_configs: 4,
                max_voters_per_config: 16,
                max_nodes: 32,
                max_endpoint_bytes: 256,
                max_payload_bytes: 4096,
            },
            supported_features: FEATURE_RENEW_OWNED,
        };
        PeerFrameGuard::new(
            LiveHorizon::new(8, 8).unwrap(),
            CanonicalLogCodec::new(entry),
            LogStoreLimits {
                batch: BatchLimits::new(512, 4096, 262144, 16 * 1024 * 1024).unwrap(),
                max_entries: 128,
                max_bytes: 1024 * 1024,
                page_entries: 16,
                page_bytes: 131072,
                recovery_timeout: Duration::from_secs(60),
            },
            &config,
        )
    }
    #[test]
    fn actual_peer_frame_bound_identity_and_original_response_variants() {
        assert!(guard(Config::default()).is_err()); // actual defaults300/4096 exceed store
        let g = guard(Config {
            max_payload_entries: 2,
            max_append_entries: Some(4),
            ..Default::default()
        })
        .unwrap();
        let local = placement(0);
        let mut peer = VerifiedPeer {
            placement: placement(1),
            process_incarnation: b"live".to_vec(),
            role: PeerRole::Voter,
            membership_log_id: PersistedLogId {
                term: 0,
                node_id: 0,
                index: 0,
            },
        };
        let mut request = AppendEntriesRequest {
            vote: Vote::new_committed(3, 1),
            prev_log_id: Some(e(1, 0, 1).log_id()),
            entries: vec![e(2, 0, 2), e(3, 1, 3)],
            leader_commit: Some(e(3, 1, 7).log_id()),
        };
        assert!(g.append(&local, &peer, &request).is_ok()); // commit can be ahead of window
        peer.role = PeerRole::Learner;
        assert!(g.append(&local, &peer, &request).is_err());
        peer.role = PeerRole::Voter;
        peer.placement.group_id.push(1);
        assert!(g.append(&local, &peer, &request).is_err());
        peer.placement = placement(1);
        request.entries.push(e(3, 1, 4));
        assert!(g.append(&local, &peer, &request).is_err());
        request.entries.pop();
        request.entries[1] = e(3, 1, 4);
        assert!(g.append(&local, &peer, &request).is_err());
        request.entries[1] = e(3, 1, 3);
        request.leader_commit = Some(e(3, 1, 9).log_id());
        assert!(g.append(&local, &peer, &request).is_err());
        request.leader_commit = Some(e(3, 1, 7).log_id());
        assert!(g
            .validate_append_response(&request, &Ok(Some(e(3, 1, 3).log_id())))
            .is_ok());
        assert!(g
            .validate_append_response(&request, &Ok(Some(e(3, 0, 3).log_id())))
            .is_err());
        assert!(g
            .validate_append_response(
                &request,
                &Err(AppendError::Conflict {
                    log_id: e(1, 0, 1).log_id(),
                    hint: Some(ConflictHint::new(vec![
                        e(1, 0, 0).log_id(),
                        e(2, 0, 2).log_id()
                    ]))
                })
            )
            .is_ok());
        assert!(g
            .validate_append_response(
                &request,
                &Err(AppendError::Conflict {
                    log_id: e(1, 0, 1).log_id(),
                    hint: Some(ConflictHint::new(vec![
                        e(2, 0, 2).log_id(),
                        e(1, 0, 3).log_id()
                    ]))
                })
            )
            .is_err());
        assert!(g
            .validate_append_response(&request, &Err(AppendError::HigherVote(Vote::new(9, 0))))
            .is_err());
    }
}
