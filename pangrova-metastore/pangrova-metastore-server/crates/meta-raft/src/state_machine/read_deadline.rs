//! One hard read deadline, shared between barrier and state-machine observation.
//! Used by qualification; production service must provide authenticated actor
//! and qualified authoritative clock, not a client-supplied sample.
use meta_protocol::command_model::InstantValue;
use std::time::Duration;
use tokio::time::Instant;
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum DeadlineFailure{Exceeded,ClockRegressed}
#[derive(Clone,Copy,Debug)]
pub struct ReadDeadline{pub(crate) start_wall:InstantValue,pub(crate) absolute:InstantValue,pub(crate) end:Instant}
impl ReadDeadline{
 pub fn start(start_wall:InstantValue,absolute:InstantValue)->Result<Self,DeadlineFailure>{
  Self::start_bounded(start_wall,absolute,Duration::from_secs(5))
 }
 /// Explicit local qualified recovery-operation bound. Same one absolute
 /// wall/monotonic deadline, never reset by provider chunks or peer stages.
 pub fn start_recovery(start_wall:InstantValue,absolute:InstantValue,local_cap:Duration)->Result<Self,DeadlineFailure>{
  Self::start_bounded(start_wall,absolute,local_cap)
 }
 /// Explicit finite cache-bootstrap workflow; regular reads remain 5s.
 pub fn start_catalog_workflow(start_wall:InstantValue,absolute:InstantValue,cap_millis:u64)->Result<Self,DeadlineFailure>{
  if cap_millis==0||cap_millis>60_000{return Err(DeadlineFailure::Exceeded)}
  let cap_wall=meta_protocol::state_model::plus_millis(start_wall,cap_millis as i64).map_err(|_|DeadlineFailure::ClockRegressed)?;
  Self::start_bounded(start_wall,absolute.min(cap_wall),Duration::from_millis(cap_millis))
 }
 /// Each fresh actual ReadIndex is at most five seconds and cannot extend
 /// the original catalog workflow's monotonic or wall bound.
 pub fn catalog_read_slice(self,wall:InstantValue)->Result<Self,DeadlineFailure>{
  self.check(wall,None)?;let cap_wall=meta_protocol::state_model::plus_millis(wall,5000).map_err(|_|DeadlineFailure::ClockRegressed)?;
  let absolute=self.absolute.min(cap_wall);let budget=Self::wall_budget(wall,absolute,Duration::from_secs(5).min(self.remaining_monotonic()))?;
  let end=Instant::now().checked_add(budget).ok_or(DeadlineFailure::Exceeded)?.min(self.end);Ok(Self{start_wall:self.start_wall,absolute,end})
 }
 fn wall_budget(wall:InstantValue,absolute:InstantValue,cap:Duration)->Result<Duration,DeadlineFailure>{
  if wall.validate().is_err()||absolute.validate().is_err(){return Err(DeadlineFailure::ClockRegressed)}
  let n=(i128::from(absolute.epoch_second)-i128::from(wall.epoch_second))*1_000_000_000+i128::from(absolute.nano)-i128::from(wall.nano);
  if n<=0||cap.is_zero(){return Err(DeadlineFailure::Exceeded)}
  let n=(n as u128).min(cap.as_nanos());
  let secs=u64::try_from(n/1_000_000_000).map_err(|_|DeadlineFailure::Exceeded)?;
  Ok(Duration::new(secs,(n%1_000_000_000) as u32))
 }
 fn start_bounded(start_wall:InstantValue,absolute:InstantValue,cap:Duration)->Result<Self,DeadlineFailure>{
  let budget=Self::wall_budget(start_wall,absolute,cap)?;
  let end=Instant::now().checked_add(budget).ok_or(DeadlineFailure::Exceeded)?;
  Ok(Self{start_wall,absolute,end})
 }
 pub fn shorten_recovery_to(self,wall:InstantValue,upper:InstantValue)->Result<Self,DeadlineFailure>{
  self.check(wall,None)?;upper.validate().map_err(|_|DeadlineFailure::ClockRegressed)?;
  let absolute=self.absolute.min(upper);
  let budget=Self::wall_budget(wall,absolute,self.end.saturating_duration_since(Instant::now()))?;
  let end=Instant::now().checked_add(budget).ok_or(DeadlineFailure::Exceeded)?.min(self.end);
  Ok(Self{start_wall:self.start_wall,absolute,end})
 }
 pub fn monotonic_end(self)->Instant{self.end}
 pub fn remaining_monotonic(self)->Duration{self.end.saturating_duration_since(Instant::now())}
 pub fn absolute_deadline(self)->InstantValue{self.absolute}
 pub fn shorten_to(self,wall:InstantValue,upper:InstantValue)->Result<Self,DeadlineFailure>{self.check(wall,None)?;upper.validate().map_err(|_|DeadlineFailure::ClockRegressed)?;let cap=InstantValue{epoch_second:self.start_wall.epoch_second.checked_add(5).ok_or(DeadlineFailure::Exceeded)?,nano:self.start_wall.nano};let absolute=self.absolute.min(upper).min(cap);let n=(i128::from(absolute.epoch_second)-i128::from(wall.epoch_second))*1_000_000_000+i128::from(absolute.nano)-i128::from(wall.nano);if n<=0{return Err(DeadlineFailure::Exceeded)}let end=Instant::now().checked_add(Duration::from_nanos(n.min(5_000_000_000) as u64)).ok_or(DeadlineFailure::Exceeded)?.min(self.end);Ok(Self{start_wall:self.start_wall,absolute,end})}
 pub fn check(self,wall:InstantValue,observed:Option<InstantValue>)->Result<(),DeadlineFailure>{
  if wall.validate().is_err(){return Err(DeadlineFailure::ClockRegressed)}
  if Instant::now()>=self.end||wall>=self.absolute{return Err(DeadlineFailure::Exceeded)}
  if wall<self.start_wall||observed.is_some_and(|t|wall<t){return Err(DeadlineFailure::ClockRegressed)}Ok(())
 }
}
#[cfg(test)]
mod tests{
 use super::*;
 #[tokio::test]
 async fn actual_recovery_bound_never_resets_or_widens_ordinary(){
   let start=InstantValue{epoch_second:100,nano:0};let absolute=InstantValue{epoch_second:160,nano:0};
   let ordinary=ReadDeadline::start(start,absolute).unwrap();
   let recovery=ReadDeadline::start_recovery(start,absolute,Duration::from_secs(30)).unwrap();
   assert!(ordinary.remaining_monotonic()<=Duration::from_secs(5));
   assert!(recovery.remaining_monotonic()>Duration::from_secs(20));
   let shortened=recovery.shorten_recovery_to(InstantValue{epoch_second:110,nano:0},InstantValue{epoch_second:120,nano:0}).unwrap();
   assert!(shortened.monotonic_end()<=recovery.monotonic_end());assert!(shortened.remaining_monotonic()<=Duration::from_secs(10));
   assert!(recovery.shorten_recovery_to(InstantValue{epoch_second:99,nano:0},absolute).is_err());
 }
 #[tokio::test]
 async fn actual_late_ready_and_clock_regression_rejected(){
   let start=InstantValue{epoch_second:100,nano:0};
   let absolute=InstantValue{epoch_second:100,nano:1_000_000};
   let guard=ReadDeadline::start(start,absolute).unwrap();
   tokio::time::sleep(Duration::from_millis(10)).await;
   // Real monotonic time elapsed, while the fixture wall sample was held
   // unchanged. Even a ready result after timeout cannot be published.
   let got=tokio::time::timeout_at(guard.end,std::future::ready(7)).await;
   if let Ok(v)=got{assert_eq!(v,7)}
   assert_eq!(guard.check(start,None),Err(DeadlineFailure::Exceeded));
   let guard=ReadDeadline::start(start,InstantValue{epoch_second:105,nano:0}).unwrap();
   assert_eq!(guard.check(InstantValue{epoch_second:99,nano:999_000_000},None),Err(DeadlineFailure::ClockRegressed));
   assert_eq!(guard.check(start,Some(InstantValue{epoch_second:100,nano:1})),Err(DeadlineFailure::ClockRegressed));
   assert_eq!(guard.check(start,Some(start)),Ok(()));
 }
}
