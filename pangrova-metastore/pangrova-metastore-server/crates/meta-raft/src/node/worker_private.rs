// Apply this narrow original node method and use the common internal identity
// result for the existing separate telemetry method as well.
use std::sync::Arc;
use super::RunningGroup;
impl RunningGroup{
 pub async fn verify_worker_private(&self,root:&RunningGroup,coordinator:&RunningGroup,request:crate::state_machine::WorkerPrivatePeerRequest,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::WorkerPeerIdentityObservation,crate::state_machine::ReadFailure>{
  crate::state_machine::worker_peer_read::verify_worker_private(&root.raft,&coordinator.raft,&self.raft,request,certificate,deadline,clock).await
 }
}
