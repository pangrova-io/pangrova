//! Verify a private worker peer against the live root, Coordinator and Worker groups.
use std::sync::Arc;
use crate::node::RunningGroup;
impl RunningGroup{
 pub async fn verify_worker_private(&self,root:&RunningGroup,coordinator:&RunningGroup,request:crate::state_machine::WorkerPrivatePeerRequest,certificate:[u8;32],deadline:crate::state_machine::read::deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::WorkerPeerIdentityObservation,crate::state_machine::ReadFailure>{
  crate::state_machine::worker::peer::verify_worker_private(&root.raft,&coordinator.raft,&self.raft,request,certificate,deadline,clock).await
 }
}
