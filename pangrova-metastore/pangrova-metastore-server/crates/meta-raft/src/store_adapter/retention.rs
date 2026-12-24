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
/// The source provision command must reserve the exact signed count of
/// bounded original pages, catalog configuration qualification, final source qualification, and one root
/// recovery-anchor renewal while those pages are imported. Recovery
/// controls after import have the independent upper-half reserve below.
/// Neither pages nor qualification can claim generic privileged capacity.
pub(crate) fn require_source_provision(
    used:(u64,u64,u64,u64),max_encoded_entry_bytes:usize,pages:u32,scope_count_after:u64,voters:u64,
)->io::Result<()>{
    if pages==0||scope_count_after==0||![1,3,5].contains(&voters){return Err(io::Error::other("invalid exact source recovery roster"))}
    let(count,bytes,max_count,max_bytes)=used;
    // Provision + QualifyCatalogConfig + exact pages + VerifyComplete + one bounded root anchor
    // refresh while importing. Every page/command includes the real maximum
    // canonical encoded entry and the eight-byte physical log key.
    let ordinary=u64::from(pages).checked_add(4).ok_or_else(||io::Error::other("source ordinary count overflow"))?;
    let charge=entry_charge(max_encoded_entry_bytes)?;
    let next=count.checked_add(ordinary).ok_or_else(||io::Error::other("source reserved log count overflow"))?;
    let next_bytes=bytes.checked_add(ordinary.checked_mul(charge).ok_or_else(||io::Error::other("source reserved log bytes overflow"))?)
        .ok_or_else(||io::Error::other("source retained log bytes overflow"))?;
    require_hard(next,next_bytes,max_count/2,max_bytes/2)?;
    // One role per selected scope (including a conservative root role
    // refresh), every selected voter grant per scope, original two-slot
    // backup Begin+2*(Start,Admit,ACK,Confirm)+Finish, Stage16 release,
    // one bounded root anchor renewal and one election blank. Additional
    // recovery/elections can consume only remaining signed slack.
    let controls=scope_count_after.checked_mul(voters.checked_add(1).ok_or_else(||io::Error::other("source voter roster overflow"))?)
        .and_then(|n|n.checked_add(13)).ok_or_else(||io::Error::other("source recovery control count overflow"))?;
    require_hard(controls,controls.checked_mul(charge).ok_or_else(||io::Error::other("source recovery control bytes overflow"))?,
        max_count-max_count/2,max_bytes-max_bytes/2)
}
fn entry_charge(max_encoded_entry_bytes:usize)->io::Result<u64>{
    u64::try_from(max_encoded_entry_bytes).map_err(io::Error::other)?.checked_add(8).ok_or_else(||io::Error::other("source log charge overflow"))
}
/// During the explicit pending import, every unrelated command (even
/// normally privileged root control) must leave the remaining *ordinary*
/// source page/qualification budget untouched. A verified next original
/// source step can consume exactly one slot; deterministic rejection keeps
/// the durable progress unchanged and therefore cannot fabricate credit.
/// If signed slack is exhausted, stop admission rather than bypassing it.
pub(crate) fn require_source_pending(
    used:(u64,u64,u64,u64),max_encoded_entry_bytes:usize,remaining:u64,consumes_next:bool,reserved_control:bool,
)->io::Result<()>{
    if remaining==0{
        if consumes_next{return Err(io::Error::other("source import already qualified"))}
        return require_proposal(used,max_encoded_entry_bytes,reserved_control)
    }
    let left=if consumes_next{remaining.checked_sub(1).ok_or_else(||io::Error::other("source reservation underflow"))?}else{remaining};
    let requested=left.checked_add(1).ok_or_else(||io::Error::other("source pending count overflow"))?;
    let(count,bytes,max_count,max_bytes)=used;let charge=entry_charge(max_encoded_entry_bytes)?;
    let next=count.checked_add(requested).ok_or_else(||io::Error::other("source retained log count overflow"))?;
    let next_bytes=bytes.checked_add(requested.checked_mul(charge).ok_or_else(||io::Error::other("source pending log bytes overflow"))?)
        .ok_or_else(||io::Error::other("source retained log bytes overflow"))?;
    require_hard(next,next_bytes,max_count/2,max_bytes/2)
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
 #[test]fn exact_original_source_pages_and_dynamic_reserve(){
  // 5 source pages + provision + catalog qualifier + final qualifier + one renewal = 9;
  // three post-provision scopes x (3 voters+role) +13 recovery controls=25.
  // Each actual encoded 100-byte entry has an eight-byte key.
  assert!(require_source_provision((0,0,50,5400),100,5,3,3).is_ok());
  assert!(require_source_provision((17,0,50,5400),100,5,3,3).is_err());
  assert!(require_source_provision((16,16*108,50,5400),100,5,3,3).is_ok());
  assert!(require_source_provision((16,16*108+1,50,5400),100,5,3,3).is_err());
  assert!(require_source_provision((0,0,48,5400),100,5,3,3).is_err());
  assert!(require_source_provision((0,0,50,5398),100,5,3,3).is_err());
  assert!(require_source_provision((0,0,50,5400),100,0,3,3).is_err());
  // Old ordinary write cannot consume the exact reserved remaining pages.
  assert!(require_source_pending((20,20*108,50,5400),100,5,false,false).is_err());
  assert!(require_source_pending((20,20*108,50,5400),100,5,false,true).is_err());
  // An exact next page consumes its own reserved slot, no privilege.
  assert!(require_source_pending((20,20*108,50,5400),100,5,true,false).is_ok());
  assert!(require_source_pending((21,21*108,50,5400),100,4,true,false).is_ok());
  // Committed rejection without actual progress gives no credit.
  assert!(require_source_pending((21,21*108,50,5400),100,5,true,false).is_err());
  assert!(require_source_pending((25,25*108,50,5400),100,0,false,true).is_ok());
  assert!(require_source_pending((25,25*108,50,5400),100,0,true,false).is_err());
  assert!(require_source_pending((u64::MAX,0,u64::MAX,u64::MAX),100,1,true,false).is_err());
 }

}
