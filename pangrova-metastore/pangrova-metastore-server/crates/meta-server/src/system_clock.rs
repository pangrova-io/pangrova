//! Host trusted wall observation with fail-closed local regression. The
//! selected committed scope floor is still checked by actual typed reads and
//! deterministic apply; this is not a new authority or persisted clock.
use std::{io,sync::Mutex,time::{SystemTime,UNIX_EPOCH}};
use meta_protocol::command_model::InstantValue;
use meta_raft::state_machine::TrustedReadClock;
#[derive(Default)]
pub struct SystemReadClock{last:Mutex<Option<InstantValue>>}
impl SystemReadClock{
    fn observe(&self,value:InstantValue)->io::Result<InstantValue>{
        let mut last=self.last.lock().map_err(|_|io::Error::other("trusted host clock state unavailable"))?;
        value.validate().map_err(io::Error::other)?;
        if last.is_some_and(|v|value<v){return Err(io::Error::other("trusted host wall time regressed"))}
        *last=Some(value);Ok(value)
    }
}
impl TrustedReadClock for SystemReadClock{
    fn now(&self)->io::Result<InstantValue>{
        let now=SystemTime::now().duration_since(UNIX_EPOCH).map_err(io::Error::other)?;
        let value=InstantValue{epoch_second:i64::try_from(now.as_secs()).map_err(io::Error::other)?,
            nano:now.subsec_micros()*1000};
        self.observe(value)
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn trusted_system_clock_rejects_backward_samples_and_recovers_monotonic_state(){
        let clock=SystemReadClock::default();
        let t=|epoch_second,nano|InstantValue{epoch_second,nano};
        assert_eq!(clock.observe(t(100,0)).unwrap(),t(100,0));
        assert_eq!(clock.observe(t(100,0)).unwrap(),t(100,0)); // equal sample is monotonic
        assert_eq!(clock.observe(t(101,0)).unwrap(),t(101,0));
        assert!(clock.observe(t(100,999_999_000)).unwrap_err().to_string().contains("regressed"));
        // A rejected regression does not rewrite the last accepted sample.
        assert_eq!(clock.observe(t(101,0)).unwrap(),t(101,0));
        assert!(clock.observe(t(101,1_000_000_000)).is_err());
        assert_eq!(clock.observe(t(102,0)).unwrap(),t(102,0));
    }
}
