//! Process-local standard Tokio signal registration. Install once before
//! opening listeners or Raft groups. Repeated signals do not submit a second
//! shutdown or bypass the original finite drain deadline.
use std::{future::Future, io};
use tokio::{
    signal::unix::{signal, Signal, SignalKind},
    time::{timeout_at, Instant},
};

pub struct ShutdownSignals {
    interrupt: Signal,
    terminate: Signal,
    metrics: Signal,
}
impl ShutdownSignals {
    pub fn install() -> io::Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
            metrics: signal(SignalKind::user_defined1())?,
        })
    }
    pub async fn wait(&mut self, mut report: impl FnMut()) -> io::Result<()> {
        let received = loop {
            tokio::select! {
                biased;
                v = self.interrupt.recv() => break v,
                v = self.terminate.recv() => break v,
                Some(()) = self.metrics.recv() => report(),
            }
        };
        received.ok_or_else(|| io::Error::other("process shutdown signal stream closed"))
    }
    pub async fn drain(
        self,
        shutdown: impl Future<Output = io::Result<()>>,
        end: Instant,
    ) -> io::Result<()> {
        let Self {
            mut interrupt,
            mut terminate,
            ..
        } = self;
        let join = timeout_at(end, shutdown);
        tokio::pin!(join);
        loop {
            tokio::select! {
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
