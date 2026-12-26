//! Actual selected MetaConfig and the sole typed S09 codec. This module only
//! delegates; no independent log key, version/identity or payload format.
use super::{LogCodec, Marker};
use crate::codec::{self as raft_codec, MetaConfig};
use meta_protocol::{
    storage::entry::EntryLimits,
    storage::{self, PersistedLogId, PersistedVote},
};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use std::io;

#[derive(Clone, Copy)]
pub struct CanonicalLogCodec {
    limits: EntryLimits,
}
impl CanonicalLogCodec {
    pub fn new(limits: EntryLimits) -> Self {
        Self { limits }
    }
    pub(crate) fn entry_limits(self) -> EntryLimits {
        self.limits
    }
}
fn error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
impl LogCodec<MetaConfig> for CanonicalLogCodec {
    fn id_term(&self, id: &LogIdOf<MetaConfig>) -> u64 {
        id.leader_id.term
    }
    fn membership_limits(&self) -> storage::MembershipLimits {
        self.limits.membership
    }
    fn vote_term(&self, vote: &VoteOf<MetaConfig>) -> u64 {
        vote.leader_id.term
    }
    fn marker_key(&self, marker: Marker) -> &[u8] {
        match marker {
            Marker::Vote => storage::VOTE_KEY,
            Marker::Committed => storage::COMMITTED_KEY,
            Marker::Purged => storage::PURGED_KEY,
            Marker::First => storage::FIRST_KEY,
            Marker::Last => storage::LAST_KEY,
        }
    }
    fn log_key(&self, index: u64) -> [u8; 8] {
        storage::log_key(index)
    }
    fn log_end(&self) -> Vec<u8> {
        storage::log_end()
    }
    fn max_encoded_entry_bytes(&self) -> io::Result<usize> {
        self.limits.max_encoded_entry_bytes().map_err(error)
    }
    // The selected model has fixed-width full identity/Vote envelopes. The
    // actual writer codec computes their encoded size; no duplicated header.
    fn max_encoded_id_bytes(&self) -> io::Result<usize> {
        PersistedLogId {
            term: u64::MAX,
            node_id: u64::MAX,
            index: u64::MAX,
        }
        .encode()
        .map(|v| v.len())
        .map_err(error)
    }
    fn max_encoded_vote_bytes(&self) -> io::Result<usize> {
        PersistedVote {
            term: u64::MAX,
            node_id: u64::MAX,
            committed: true,
        }
        .encode()
        .map(|v| v.len())
        .map_err(error)
    }
    fn encode_vote(&self, vote: &VoteOf<MetaConfig>) -> io::Result<Vec<u8>> {
        raft_codec::vote_from_library(vote).encode().map_err(error)
    }
    fn decode_vote(&self, bytes: &[u8]) -> io::Result<VoteOf<MetaConfig>> {
        PersistedVote::decode(bytes)
            .map(raft_codec::vote_to_library)
            .map_err(error)
    }
    fn encode_id(&self, id: &LogIdOf<MetaConfig>) -> io::Result<Vec<u8>> {
        raft_codec::log_from_library(id).encode().map_err(error)
    }
    fn decode_id(&self, bytes: &[u8]) -> io::Result<LogIdOf<MetaConfig>> {
        PersistedLogId::decode(bytes)
            .map(raft_codec::log_to_library)
            .map_err(error)
    }
    fn encode_entry(&self, entry: &EntryOf<MetaConfig>) -> io::Result<Vec<u8>> {
        raft_codec::encode_entry(entry, self.limits).map_err(error)
    }
    fn decode_entry(&self, expected_index: u64, bytes: &[u8]) -> io::Result<EntryOf<MetaConfig>> {
        raft_codec::decode_entry(expected_index, bytes, self.limits).map_err(error)
    }
}
