//! Vote, pre-vote and bounded AppendEntries ingress.
use super::*;
use crate::peer::codec::{encode_append_response, encode_vote_response};
use meta_raft::codec::decode_entry;
use openraft::raft::{AppendEntriesRequest, VoteRequest};
impl<R: CommittedPeerResolver> PeerService<R> {
    pub(super) async fn vote_request(
        &self,
        request: Request<wire::PeerVoteRequest>,
        pre: bool,
    ) -> Result<wire::PeerVoteResponse, Status> {
        let leaf = certificate(&request)?;
        let req = request.into_inner();
        let context = TlsPeerContext {
            leaf,
            claim: ClaimedRoute::decode(required(req.route, "peer route presence")?)?,
        };
        let request = VoteRequest {
            vote: vote(required(req.vote, "vote presence")?)?,
            last_log_id: optional_id(req.last_log_id)?,
            leadership_transfer_from: req.leadership_transfer_from.map(vote).transpose()?,
        };
        let slot = self.group(&context.claim)?;
        let response = if pre {
            slot.ingress.pre_vote(&context, request).await
        } else {
            slot.ingress.vote(&context, request).await
        }
        .map_err(peer_error)?;
        Ok(encode_vote_response(response))
    }
    pub(super) async fn append_request(
        &self,
        request: Request<wire::PeerAppendRequest>,
    ) -> Result<wire::PeerAppendResponse, Status> {
        let leaf = certificate(&request)?;
        let req = request.into_inner();
        let context = TlsPeerContext {
            leaf,
            claim: ClaimedRoute::decode(required(req.route, "peer route presence")?)?,
        };
        let slot = self.group(&context.claim)?;
        let limit = slot.limits;
        if req.entries.len() > limit.max_append_entries {
            return Err(invalid("peer append count"));
        }
        let max_entry = limit
            .entry
            .max_encoded_entry_bytes()
            .map_err(|_| Status::internal("invalid canonical entry budget"))?;
        let mut bytes = 0usize;
        let mut entries = Vec::with_capacity(req.entries.len());
        for entry in req.entries {
            if entry.canonical_entry.is_empty() || entry.canonical_entry.len() > max_entry {
                return Err(invalid("peer append entry bound"));
            }
            bytes = bytes
                .checked_add(entry.canonical_entry.len())
                .and_then(|v| v.checked_add(8))
                .ok_or_else(|| invalid("peer append overflow"))?;
            if bytes > limit.max_append_bytes {
                return Err(invalid("peer append byte bound"));
            }
            entries.push(
                decode_entry(
                    required(entry.index, "entry expected index presence")?,
                    &entry.canonical_entry,
                    limit.entry,
                )
                .map_err(|_| invalid("invalid exact canonical entry"))?,
            );
        }
        let request = AppendEntriesRequest {
            vote: vote(required(req.vote, "vote presence")?)?,
            prev_log_id: optional_id(req.previous_log_id)?,
            entries,
            leader_commit: optional_id(req.leader_commit)?,
        };
        Ok(encode_append_response(
            slot.ingress
                .append(&context, request)
                .await
                .map_err(peer_error)?,
        ))
    }
}
