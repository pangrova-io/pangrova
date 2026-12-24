//! Host trusted wall observation with fail-closed local regression. The
//! selected committed scope floor is still checked by actual typed reads and
//! deterministic apply; this is not a new authority or persisted clock.
use std::{io,sync::Mutex,time::{SystemTime,UNIX_EPOCH}};
use meta_protocol::command_model::InstantValue;
use meta_raft::state_machine::TrustedReadClock;
#[derive(Default)]
pub struct SystemReadClock{last:Mutex<Option<InstantValue>>}
impl TrustedReadClock for SystemReadClock{
    fn now(&self)->io::Result<InstantValue>{
        let mut last=self.last.lock().map_err(|_|io::Error::other("trusted host clock state unavailable"))?;
        let now=SystemTime::now().duration_since(UNIX_EPOCH).map_err(io::Error::other)?;
        let value=InstantValue{epoch_second:i64::try_from(now.as_secs()).map_err(io::Error::other)?,
            nano:now.subsec_micros()*1000};
        value.validate().map_err(io::Error::other)?;
        if last.is_some_and(|v|value<v){return Err(io::Error::other("trusted host wall time regressed"))}
        *last=Some(value);Ok(value)
    }
}
