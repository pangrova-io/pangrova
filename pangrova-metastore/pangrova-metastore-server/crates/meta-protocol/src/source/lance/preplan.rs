//! One canonical private pre-plan authorization; it is not a SQL task or DATA lease.
use super::Hash;
use crate::worker::WorkerFence;

#[derive(Clone, Debug)]
pub struct Worker {
    pub fence: WorkerFence,
    pub wire_query: Vec<u8>,
    pub wire_fence: Vec<u8>,
    pub pin: Vec<u8>,
    pub command: Hash,
    pub approval: Vec<u8>,
}
impl Worker {
    pub fn quality(&self)->bool{self.pin.len()==125 && self.pin.starts_with(b"LQN1") && matches!(self.pin[4],4|5)}
    pub fn indexed(&self) -> bool {
        self.pin.len() == 125 && self.pin.starts_with(b"LBN1") && self.pin[4] == 5
    }
    pub fn scalar(&self)->bool { self.indexed() || self.pin.len()==125 && self.pin.starts_with(b"LSN1") && self.pin[4]==3 }
    pub fn valid(&self) -> bool {
        self.fence.validate().is_ok()
            && (1..=4096).contains(&self.wire_query.len())
            && (1..=1024).contains(&self.wire_fence.len())
            && self.pin.len() == 125
            && ((self.pin.starts_with(b"LPN1") && matches!(self.pin[4], 1 | 2)) || self.scalar() || self.quality())
            && self.command != [0; 32]
            && (65..=3072).contains(&self.approval.len())
    }
}
