//! Process-local standard Tokio signal registration. Install once before
//! opening listeners or Raft groups. Repeated signals do not submit a second
//! shutdown or bypass the original finite drain deadline.
use std::{future::Future,io};
use tokio::{signal::unix::{signal,Signal,SignalKind},time::{Instant,timeout_at}};

pub struct ShutdownSignals {interrupt:Signal,terminate:Signal}
impl ShutdownSignals{
    pub fn install()->io::Result<Self>{
        Ok(Self{interrupt:signal(SignalKind::interrupt())?,terminate:signal(SignalKind::terminate())?})
    }
    pub async fn wait(&mut self)->io::Result<()>{
        let received=tokio::select!{
            v=self.interrupt.recv()=>v,
            v=self.terminate.recv()=>v,
        };
        received.ok_or_else(||io::Error::other("process shutdown signal stream closed"))
    }
    pub async fn drain(self,shutdown:impl Future<Output=io::Result<()>>,end:Instant)->io::Result<()>{
        let Self{mut interrupt,mut terminate}=self;
        let join=timeout_at(end,shutdown);
        tokio::pin!(join);
        loop{
            tokio::select!{
                biased;
                result=&mut join=>{
                    let result=result.map_err(|_|io::Error::new(io::ErrorKind::TimedOut, "actual process drain not confirmed before absolute deadline"))?;
                    if Instant::now()>=end{return Err(io::Error::new(io::ErrorKind::TimedOut, "actual process drain completed beyond absolute deadline"))}
                    return result;
                }
                Some(())=interrupt.recv()=>{},
                Some(())=terminate.recv()=>{},
            }
        }
    }
}

#[cfg(test)]
mod tests;
