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
  if start_wall.validate().is_err()||absolute.validate().is_err(){return Err(DeadlineFailure::ClockRegressed)}
  let n=(i128::from(absolute.epoch_second)-i128::from(start_wall.epoch_second))*1_000_000_000+i128::from(absolute.nano)-i128::from(start_wall.nano);
  if n<=0{return Err(DeadlineFailure::Exceeded)}
  let bound=Duration::from_nanos(n.min(5_000_000_000) as u64);
  let end=Instant::now().checked_add(bound).ok_or(DeadlineFailure::Exceeded)?;
  Ok(Self{start_wall,absolute,end})
 }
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
