//! Single live Raft group safety envelope. Physical codecs retain full u64.
//! OpenRaft uses ordinary ++ and interval end arithmetic; a qualified runtime
//! may choose a smaller lifecycle horizon but never approach terminal values.
use crate::codec::MetaConfig;
use openraft::type_config::alias::{LogIdOf, VoteOf};
use std::io;
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct LiveHorizon {
    index: u64,
    term: u64,
}
impl LiveHorizon {
    pub const MAX_SAFE: u64 = u64::MAX / 2;
    pub fn new(index: u64, term: u64) -> io::Result<Self> {
        if index == 0 || term == 0 || index > Self::MAX_SAFE || term > Self::MAX_SAFE {
            return Err(io::Error::other("unsafe live Raft lifecycle horizon"));
        }
        Ok(Self { index, term })
    }
    pub fn check(self, index: u64, term: u64) -> io::Result<()> {
        if index > self.index || term > self.term {
            return Err(io::Error::other("live Raft lifecycle horizon exhausted"));
        }
        Ok(())
    }
    pub(crate) fn check_id(self, id: &LogIdOf<MetaConfig>) -> io::Result<()> {
        self.check(id.index, id.leader_id.term)
    }
    pub(crate) fn check_vote(self, vote: &VoteOf<MetaConfig>) -> io::Result<()> {
        self.check(0, vote.leader_id.term)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_live_horizon_never_wraps() {
        let cap = LiveHorizon::new(4, 2).unwrap();
        assert!(cap.check(4, 2).is_ok());
        assert!(cap.check(5, 2).is_err());
        assert!(cap.check(4, 3).is_err());
        assert!(LiveHorizon::new(u64::MAX, 1).is_err());
        assert!(LiveHorizon::new(1, u64::MAX).is_err());
        assert!(LiveHorizon::new(LiveHorizon::MAX_SAFE, LiveHorizon::MAX_SAFE).is_ok());
    }
}
