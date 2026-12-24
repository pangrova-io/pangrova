//! Temporary bounded proof bytes, never authority. Every reservation belongs
//! to one independently authenticated current original scope and is dropped
//! with the last open descriptor, including timeout/cancellation.
use std::{collections::BTreeMap,fs::{File,OpenOptions},io::{self,Read,Write},path::{Path,PathBuf},sync::{Arc,Mutex,atomic::{AtomicU64,Ordering}}};
use sha2::{Digest,Sha256};
pub const WITNESS_CHUNK_BYTES:usize=64*1024;
pub const MAX_CANONICAL_WITNESS_BYTES:u64=(meta_protocol::authenticated_index::DEPTH as u64+1)*meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64+34+7*(meta_protocol::authenticated_index::DEPTH as u64+1);
fn invalid(s:&'static str)->io::Error{io::Error::other(s)}
struct Quota{used:u64,by_scope:BTreeMap<Vec<u8>,u64>}
pub struct WitnessSpoolPool{root:PathBuf,maximum:u64,total:u64,per_scope:u64,quota:Mutex<Quota>,sequence:AtomicU64}
impl WitnessSpoolPool{
 pub fn new(root:&Path,maximum:u64,total:u64,per_scope:u64)->io::Result<Arc<Self>>{
  if maximum==0||maximum>MAX_CANONICAL_WITNESS_BYTES||per_scope<maximum||total<per_scope||total>16*MAX_CANONICAL_WITNESS_BYTES||!root.is_absolute()||std::fs::canonicalize(root)?!=root{return Err(invalid("invalid bounded captured witness spool quotas"))}
  let metadata=std::fs::symlink_metadata(root)?;if !metadata.is_dir()||metadata.file_type().is_symlink(){return Err(invalid("captured witness root must be an actual directory"))}
  #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;if metadata.permissions().mode()&0o022!=0{return Err(invalid("captured witness storage root is writable by another principal"))}}
  Ok(Arc::new(Self{root:root.to_owned(),maximum,total,per_scope,quota:Mutex::new(Quota{used:0,by_scope:BTreeMap::new()}),sequence:AtomicU64::new(0)}))
 }
 pub fn max_per_witness(&self)->u64{self.maximum}
 pub fn reserve(self:&Arc<Self>,scope:&[u8],bytes:u64,signed_cap:u64)->io::Result<WitnessSpool>{
  if scope.is_empty()||scope.len()>128||bytes==0||bytes>self.maximum||bytes>signed_cap{return Err(invalid("captured witness exceeds exact signed/local proof bound"))}
  let mut quota=self.quota.lock().map_err(|_|invalid("captured witness quota poisoned"))?;
  let current=quota.by_scope.get(scope).copied().unwrap_or(0);
  let used=quota.used.checked_add(bytes).filter(|v|*v<=self.total).ok_or_else(||invalid("global captured witness spool quota exhausted"))?;
  let scoped=current.checked_add(bytes).filter(|v|*v<=self.per_scope).ok_or_else(||invalid("scope captured witness spool quota exhausted"))?;
  quota.used=used;quota.by_scope.insert(scope.to_vec(),scoped);drop(quota);
  let reservation=Reservation{pool:self.clone(),scope:scope.to_vec(),bytes};
  let seq=self.sequence.fetch_update(Ordering::Relaxed,Ordering::Relaxed,|v|v.checked_add(1)).map_err(|_|invalid("captured witness sequence exhausted"))?;
  let path=self.root.join(format!(".pangrova-witness-{}-{seq}",std::process::id()));
  let mut options=OpenOptions::new();options.create_new(true).read(true).write(true);
  #[cfg(unix)]{use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
  let file=options.open(&path)?;
  // An open anonymous private inode has no provider-visible name, and the
  // kernel releases it after the last descriptor even on a process crash.
  // Never unlink a preexisting filename; create_new above owns this one.
  std::fs::remove_file(&path)?;
  Ok(WitnessSpool{file:Arc::new(file),reservation:Arc::new(reservation),expected:bytes,written:0,hash:Sha256::new()})
 }
}
struct Reservation{pool:Arc<WitnessSpoolPool>,scope:Vec<u8>,bytes:u64}
impl Drop for Reservation{fn drop(&mut self){
 if let Ok(mut q)=self.pool.quota.lock(){if let Some(old)=q.by_scope.get(&self.scope).copied(){if let Some(left)=old.checked_sub(self.bytes){if left==0{q.by_scope.remove(&self.scope);}else{q.by_scope.insert(self.scope.clone(),left);}q.used=q.used.checked_sub(self.bytes).expect("original captured witness quota accounting");}}}
}}
pub struct WitnessSpool{file:Arc<File>,reservation:Arc<Reservation>,expected:u64,written:u64,hash:Sha256}
impl WitnessSpool{
 pub fn append(&mut self,offset:u64,bytes:&[u8])->io::Result<()>{
  if offset!=self.written||bytes.is_empty()||bytes.len()>WITNESS_CHUNK_BYTES||self.written.checked_add(bytes.len() as u64).is_none_or(|v|v>self.expected){return Err(invalid("invalid ordered captured witness frame"))}
  (&*self.file).write_all(bytes)?;self.hash.update(bytes);self.written+=bytes.len() as u64;Ok(())
 }
 pub fn finish(self,expected_sha:[u8;32])->io::Result<Arc<SealedWitness>>{
  let actual:[u8;32]=self.hash.finalize().into();if self.written!=self.expected||actual!=expected_sha{return Err(invalid("captured witness exact length or SHA differs"))}
  Ok(Arc::new(SealedWitness{file:self.file,reservation:self.reservation,len:self.written,sha256:actual}))
 }
}
pub struct SealedWitness{file:Arc<File>,reservation:Arc<Reservation>,len:u64,sha256:[u8;32]}
impl SealedWitness{
 pub fn len(&self)->u64{self.len}
 pub fn sha256(&self)->[u8;32]{self.sha256}
 pub fn reader(&self)->Box<dyn Read+Send>{Box::new(WitnessRead{file:self.file.clone(),_reservation:self.reservation.clone(),position:0,len:self.len})}
}
struct WitnessRead{file:Arc<File>,_reservation:Arc<Reservation>,position:u64,len:u64}
impl Read for WitnessRead{fn read(&mut self,output:&mut[u8])->io::Result<usize>{
 let width=output.len().min(usize::try_from(self.len-self.position).unwrap_or(usize::MAX));if width==0{return Ok(0)}
 #[cfg(unix)]let read={use std::os::unix::fs::FileExt;self.file.read_at(&mut output[..width],self.position)?};
 #[cfg(windows)]let read={use std::os::windows::fs::FileExt;self.file.seek_read(&mut output[..width],self.position)?};
 if read==0{return Err(invalid("truncated sealed captured witness spool"))}self.position+=read as u64;Ok(read)
}}
use meta_protocol::{immutable_index_pages::PathReadLimits,receipt_archive_model::index_pages::{WitnessProofSource,WitnessProofBuilder,ReadNext},storage_model::CodecError};
fn codec(_:io::Error)->CodecError{CodecError::Inconsistent}
impl WitnessProofSource for SealedWitness{
 fn len(&self)->u64{self.len}
 fn sha256(&self)->[u8;32]{self.sha256}
 fn open_reader(&self)->Result<Box<dyn Read+Send>,CodecError>{Ok(self.reader())}
}
/// One append-only original ancestor body. Each immutable prefix source has
/// its own tiny count header and a bounded positional reader, not a cloned
/// list of page bytes. The same proof quota stays charged until every
/// prefix reader closes. One canonical codec writes header/ancestor bytes.
type LocalProofCheck=Arc<dyn Fn()->io::Result<()>+Send+Sync>;
struct PathSpool{body:WitnessSpool,root:[u8;32],budget:PathReadLimits,pages:usize,total:u64,terminal:bool,check:LocalProofCheck}
struct PrefixWitness{header:Vec<u8>,file:Arc<File>,reservation:Arc<Reservation>,body_len:u64,sha256:[u8;32],check:LocalProofCheck}
impl PrefixWitness{fn reader(&self)->Box<dyn Read+Send>{Box::new(CheckedProofReader{reader:Box::new(std::io::Cursor::new(self.header.clone()).chain(WitnessRead{file:self.file.clone(),_reservation:self.reservation.clone(),position:0,len:self.body_len})),check:self.check.clone()})}}
impl WitnessProofSource for PrefixWitness{
 fn len(&self)->u64{self.body_len+self.header.len() as u64}
 fn sha256(&self)->[u8;32]{self.sha256}
 fn open_reader(&self)->Result<Box<dyn Read+Send>,CodecError>{Ok(self.reader())}
}
struct CheckedProofReader{reader:Box<dyn Read+Send>,check:LocalProofCheck}
impl Read for CheckedProofReader{fn read(&mut self,bytes:&mut[u8])->io::Result<usize>{(self.check)()?;let n=self.reader.read(bytes)?;(self.check)()?;Ok(n)}}
struct AppendBody<'a>(&'a mut WitnessSpool);
impl Write for AppendBody<'_>{
 fn write(&mut self,bytes:&[u8])->io::Result<usize>{let width=bytes.len().min(WITNESS_CHUNK_BYTES);if width==0{return Ok(0)}self.0.append(self.0.written,&bytes[..width])?;Ok(width)}
 fn flush(&mut self)->io::Result<()>{Ok(())}
}
impl WitnessSpoolPool{
 pub fn new_path(self:&Arc<Self>,scope:&[u8],root:[u8;32],budget:PathReadLimits,signed_cap:u64,check:LocalProofCheck)->Result<Box<dyn WitnessProofBuilder>,CodecError>{
  check().map_err(codec)?;
  let pages=u64::try_from(budget.max_page_reads).map_err(|_|CodecError::Bounds)?;
  let cap=signed_cap.min(self.maximum).min(MAX_CANONICAL_WITNESS_BYTES);
  let overhead=34u64.checked_add(pages.checked_mul(7).ok_or(CodecError::Bounds)?).ok_or(CodecError::Bounds)?;
  let mut budget=budget;budget.max_total_bytes=budget.max_total_bytes.min(cap.checked_sub(overhead).ok_or(CodecError::Bounds)?);
  let bound=meta_protocol::receipt_archive_model::index_pages::OriginalReadWitness::maximum_stream_bytes(budget)?;
  let body=self.reserve(scope,bound,signed_cap).map_err(codec)?;
  Ok(Box::new(PathSpool{body,root,budget,pages:0,total:0,terminal:false,check}))
 }
}
impl WitnessProofBuilder for PathSpool{
 fn append(&mut self,bytes:&[u8],next:ReadNext)->Result<(),CodecError>{
  (self.check)().map_err(codec)?;let total=self.total.checked_add(bytes.len() as u64).ok_or(CodecError::Bounds)?;
  if self.terminal||self.pages>=self.budget.max_page_reads||total>self.budget.max_total_bytes{return Err(CodecError::Bounds)}
  let terminal=matches!(next,ReadNext::Receipt);
  meta_protocol::receipt_archive_model::index_pages::write_witness_ancestor(bytes,&next,&mut AppendBody(&mut self.body))?;
  self.total=total;self.pages+=1;self.terminal=terminal;(self.check)().map_err(codec)?;Ok(())
 }
 fn source(&self)->Result<Box<dyn WitnessProofSource>,CodecError>{
  let mut header=Vec::with_capacity(34);
  meta_protocol::receipt_archive_model::index_pages::write_witness_header(self.root,self.pages,&mut header)?;
  let mut prefix=PrefixWitness{header,file:self.body.file.clone(),reservation:self.body.reservation.clone(),body_len:self.body.written,sha256:[0;32],check:self.check.clone()};
  let mut reader=prefix.reader();let mut hash=Sha256::new();let mut chunk=[0u8;WITNESS_CHUNK_BYTES];loop{let n=reader.read(&mut chunk).map_err(codec)?;if n==0{break}hash.update(&chunk[..n]);}
  prefix.sha256=hash.finalize().into();Ok(Box::new(prefix))
 }
}
#[cfg(test)]
mod tests{
 use super::*;
 #[test]fn captured_witness_spool_exact_order_sha_quota_and_cleanup(){
  let path=std::env::temp_dir().join(format!("pangrova-witness-spool-test-{}",std::process::id()));std::fs::create_dir(&path).unwrap();
  let pool=WitnessSpoolPool::new(&path,8,16,8).unwrap();let mut a=pool.reserve(b"a",8,8).unwrap();
  assert!(pool.reserve(b"a",1,8).is_err());let b=pool.reserve(b"b",8,8).unwrap();assert!(pool.reserve(b"c",1,8).is_err());
  assert!(a.append(1,b"x").is_err());a.append(0,b"1234").unwrap();a.append(4,b"5678").unwrap();
  assert!(std::fs::read_dir(&path).unwrap().next().is_none());let sealed=a.finish(Sha256::digest(b"12345678").into()).unwrap();
  let mut r=sealed.reader();let mut data=Vec::new();r.read_to_end(&mut data).unwrap();assert_eq!(data,b"12345678");
  drop(sealed);assert!(pool.reserve(b"a",1,8).is_err());drop(r);drop(b);let c=pool.reserve(b"a",8,8).unwrap();assert!(c.finish([0;32]).is_err());assert!(pool.reserve(b"a",8,7).is_err());std::fs::remove_dir(&path).unwrap();
 }
 #[test]fn captured_path_prefix_keeps_original_bytes_and_quota_without_copy(){
  use meta_protocol::receipt_archive_model::index_pages::{OriginalReadWitness,ReadAncestor};
  let path=std::env::temp_dir().join(format!("pangrova-witness-path-test-{}",std::process::id()));std::fs::create_dir(&path).unwrap();
  let budget=PathReadLimits{max_page_reads:3,max_total_bytes:1024};let pool=WitnessSpoolPool::new(&path,2048,4096,2048).unwrap();
  let mut builder=pool.new_path(b"scope",[7;32],budget,2048,Arc::new(||Ok(()))).unwrap();
  builder.append(b"first",ReadNext::Sibling(7)).unwrap();let first=builder.source().unwrap();
  builder.append(b"second",ReadNext::Receipt).unwrap();let second=builder.source().unwrap();assert!(builder.append(b"extra",ReadNext::Receipt).is_err());
  let mut reader=first.open_reader().unwrap();let mut raw=Vec::new();reader.read_to_end(&mut raw).unwrap();
  assert_eq!(OriginalReadWitness::decode(&raw,budget).unwrap(),OriginalReadWitness{root_commitment:[7;32],ancestors:vec![ReadAncestor{bytes:b"first".to_vec(),next:ReadNext::Sibling(7)}]});
  assert_eq!(first.sha256(),<[u8;32]>::from(Sha256::digest(&raw)));
  let mut data=Vec::new();second.open_reader().unwrap().read_to_end(&mut data).unwrap();assert_eq!(OriginalReadWitness::decode(&data,budget).unwrap().ancestors.len(),2);
  drop(builder);drop(first);drop(second);assert!(pool.reserve(b"scope",2048,2048).is_err());drop(reader);
  assert!(pool.reserve(b"scope",2048,2048).is_ok());assert!(std::fs::read_dir(&path).unwrap().next().is_none());std::fs::remove_dir(&path).unwrap();
 }

 #[test]fn expired_path_reader_stops_without_releasing_live_resource(){
  use std::sync::atomic::{AtomicBool,Ordering};
  let path=std::env::temp_dir().join(format!("pangrova-witness-cancel-test-{}",std::process::id()));std::fs::create_dir(&path).unwrap();
  let pool=WitnessSpoolPool::new(&path,128,256,128).unwrap();let live=Arc::new(AtomicBool::new(true));let flag=live.clone();
  let mut builder=pool.new_path(b"scope",[7;32],PathReadLimits{max_page_reads:2,max_total_bytes:64},128,Arc::new(move||if flag.load(Ordering::Acquire){Ok(())}else{Err(io::Error::new(io::ErrorKind::TimedOut,"actual canceled fixture reader"))})).unwrap();
  builder.append(b"ancestor",ReadNext::Sibling(4)).unwrap();let source=builder.source().unwrap();let mut reader=source.open_reader().unwrap();let mut byte=[0];reader.read_exact(&mut byte).unwrap();
  drop(source);drop(builder);live.store(false,Ordering::Release);assert_eq!(reader.read_exact(&mut byte).unwrap_err().kind(),io::ErrorKind::TimedOut);
  assert!(pool.reserve(b"scope",128,128).is_err());drop(reader);assert!(pool.reserve(b"scope",128,128).is_ok());std::fs::remove_dir(&path).unwrap();
 }

}
