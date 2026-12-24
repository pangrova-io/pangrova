//! Local pre-Raft cross-owner validation, not readiness or an election vote.
//! Persistent state may be ahead of local log flush; upstream must recover
//! that hole with a durable snapshot before serving. An overlap disagreement
//! cannot be silently repaired. Physical storage retains the full u64 domain.
use crate::codec::MetaConfig;
use openraft::type_config::alias::LogIdOf;
use std::io;
type Id=LogIdOf<MetaConfig>;

#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum StartupRelation {
    Empty,
    LocalConsistent,
    /// Quorum-committed durable marker ahead of the local applied boundary;
    /// normal OpenRaft recovery must reapply exact retained entries.
    ReplayCommitted,
    /// Persistent state is legitimately ahead of the locally flushed log.
    /// Normal recovery must rebuild/cover the hole, never serve yet.
    AppliedAheadOfLocalLog,
}
fn bad(msg:&str)->io::Error{io::Error::other(msg)}
pub(super) fn validate(first:Option<Id>,last:Option<Id>,purged:Option<Id>,committed:Option<Id>,
    applied:Option<Id>, mut exact:impl FnMut(u64)->io::Result<Id>)->io::Result<StartupRelation>{
    // Raft next_index/ApplyBatch::end cannot represent MAX+1. Storage
    // still accepts MAX for exact diagnostic/recovery; no live Raft start.
    for id in [&first,&last,&purged,&committed,&applied].into_iter().flatten() {
        if id.index==u64::MAX || id.leader_id.term==u64::MAX {
            return Err(bad("live Raft index or term exhausted"));
        }
    }
    let tail=last.or(purged);
    if let Some(p)=purged {
        if applied.is_none_or(|a| a.index<p.index || a<p || (a.index==p.index&&a!=p)){
            return Err(bad("durable applied disagrees with exact purged boundary"));
        }
    }
    if let Some(a)=applied {
        if let Some(t)=tail {
            if a.index<=t.index {
                if purged.is_none_or(|p|a.index>p.index) &&
                    (first.is_none_or(|f|a.index<f.index)||exact(a.index)?!=a) {
                    return Err(bad("durable applied disagrees with exact retained LogId"));
                }
            } else if a<=t {
                return Err(bad("durable applied ahead by index but not advanced LogId"));
            }
        }
    } else if first.is_some_and(|f|f.index!=0) {
        return Err(bad("nonempty initial log does not start at index zero"));
    }
    if let (Some(c),Some(a))=(committed,applied) {
        if c.index==a.index && c!=a {return Err(bad("durable committed/applied exact identity mismatch"))}
        if (c.index>a.index&&c<a)||(c.index<a.index&&c>a){
            return Err(bad("durable committed/applied inverted advanced order"));
        }
    }
    if let Some(c)=committed {
        if applied.is_none_or(|a|c.index>a.index) {
            if first.is_none_or(|f|c.index<f.index)||last.is_none_or(|l|c.index>l.index)||exact(c.index)?!=c {
                return Err(bad("committed recovery boundary has no exact retained entry"));
            }
            return Ok(StartupRelation::ReplayCommitted);
        }
    }
    if applied.is_some_and(|a|tail.is_none_or(|t|a.index>t.index)){
        return Ok(StartupRelation::AppliedAheadOfLocalLog);
    }
    if tail.is_none()&&applied.is_none()&&committed.is_none(){Ok(StartupRelation::Empty)}
    else{Ok(StartupRelation::LocalConsistent)}
}
#[cfg(test)]
mod tests{
    use super::*;
    use openraft::{LogId,impls::leader_id_adv::LeaderId};
    fn id(term:u64,node_id:u64,index:u64)->Id{LogId::new(LeaderId{term,node_id},index)}
    #[test]fn exact_local_startup_relation_and_exhaustion(){
        let p=id(1,0,1);let a=id(2,0,2);let t=id(2,1,3);
        let read=|i|match i{2=>Ok(a),3=>Ok(t),_=>Err(bad("unexpected retained index"))};
        assert_eq!(validate(Some(a),Some(t),Some(p),Some(t),Some(a),read).unwrap(),StartupRelation::ReplayCommitted);
        assert_eq!(validate(Some(a),Some(t),Some(p),Some(a),Some(a),read).unwrap(),StartupRelation::LocalConsistent);
        assert!(validate(Some(a),Some(t),Some(p),Some(t),Some(id(1,0,2)),read).is_err());
        assert!(validate(Some(a),Some(t),Some(p),Some(t),Some(id(1,1,1)),read).is_err());
        assert!(validate(Some(a),Some(t),Some(p),None,None,read).is_err());
        assert!(validate(Some(a),Some(t),Some(p),Some(id(2,1,4)),Some(a),read).is_err());
        assert!(validate(Some(a),Some(t),Some(p),Some(id(2,1,2)),Some(a),read).is_err());
        assert_eq!(validate(Some(a),Some(t),Some(p),Some(t),Some(id(3,0,4)),read).unwrap(),StartupRelation::AppliedAheadOfLocalLog);
        assert!(validate(Some(a),Some(t),Some(p),Some(t),Some(id(1,0,4)),read).is_err());
        assert!(validate(Some(id(1,0,u64::MAX)),Some(id(1,0,u64::MAX)),None,None,None,read).is_err());
        assert!(validate(None,None,None,None,Some(id(u64::MAX,0,0)),read).is_err());
        assert_eq!(validate(None,None,None,None,None,read).unwrap(),StartupRelation::Empty);
    }
}
