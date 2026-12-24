//! Derived signed root log charge, never a second durable authority.
//! Ordinary admission reserves at least the upper half of the signed
//! capacity for exact internal recovery/control. The hard cap remains on
//! every actual append, including Raft-generated blanks and replication.
use std::io;
pub(super) fn require_hard(used_entries:u64,used_bytes:u64,max_entries:u64,max_bytes:u64)->io::Result<()>{
    if max_entries==0||max_bytes==0||used_entries>max_entries||used_bytes>max_bytes{
        return Err(io::Error::new(io::ErrorKind::StorageFull,"original signed unreleased root log capacity exhausted"))
    }
    Ok(())
}
pub(crate) fn require_proposal(used:(u64,u64,u64,u64),max_encoded_entry_bytes:usize,reserved_control:bool)->io::Result<()>{
    let(count,bytes,max_count,max_bytes)=used;
    let charge=u64::try_from(max_encoded_entry_bytes).map_err(io::Error::other)?.checked_add(8).ok_or_else(||io::Error::other("root proposal byte overflow"))?;
    let next=count.checked_add(1).ok_or_else(||io::Error::other("root proposal count overflow"))?;
    let next_bytes=bytes.checked_add(charge).ok_or_else(||io::Error::other("root proposal byte overflow"))?;
    // This is admission only, not deterministic applied business state. A
    // conservative reservation can deny a request that could physically fit.
    let (limit_count,limit_bytes)=if reserved_control{(max_count,max_bytes)}else{(max_count/2,max_bytes/2)};
    require_hard(next,next_bytes,limit_count,limit_bytes)
}
#[cfg(test)]
mod tests{
 use super::*;
 #[test]fn exact_hard_cap_and_reserved_half(){
  assert!(require_hard(16,1024,16,1024).is_ok());
  assert!(require_hard(17,1024,16,1024).is_err());assert!(require_hard(16,1025,16,1024).is_err());
  assert!(require_proposal((7,496,16,1024),8,false).is_ok()); // exact half including 8-byte key
  assert!(require_proposal((8,496,16,1024),8,false).is_err());
  assert!(require_proposal((7,497,16,1024),8,false).is_err());
  assert!(require_proposal((15,1008,16,1024),8,true).is_ok());
  assert!(require_proposal((16,1008,16,1024),8,true).is_err());
  assert!(require_proposal((15,1009,16,1024),8,true).is_err());
  assert!(require_proposal((u64::MAX,0,u64::MAX,u64::MAX),8,true).is_err());
 }
}
