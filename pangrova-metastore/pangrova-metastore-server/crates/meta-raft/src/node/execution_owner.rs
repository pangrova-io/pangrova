//! Sole generic original execution owner proposals, on the same actual root
//! group and original proposal capacity gate as every co-located domain.
use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},execution_owner_model::{ExecutionOwnerIntent,ExecutionOwnerCommand}};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,execution_owner_read::{self,ExecutionOwnership,ExecutionOperationStatus}};
use super::RunningGroup;
impl RunningGroup{
 pub async fn mutate_execution_owner(&self,route:MetaScopeRoute,intent:ExecutionOwnerIntent,digest:[u8;32],certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  if intent.digest().map_err(|_|ReadFailure::PermissionDenied)?!=digest{return Err(ReadFailure::PermissionDenied)}
  let(enrollment_revision,observed,activation,evidence)=execution_owner_read::prepare(&self.raft,route.clone(),&intent,certificate,deadline,clock.clone()).await?;
  let command=ExecutionOwnerCommand::from_intent(&intent,route,certificate,enrollment_revision,observed,activation,evidence).map_err(|_|ReadFailure::PermissionDenied)?;
  self.submit_root_control_command(TypedCommand::ExecutionOwner(command),deadline,clock).await
 }
 pub async fn resolve_execution_owner(&self,route:MetaScopeRoute,intent:ExecutionOwnerIntent,digest:[u8;32],certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ExecutionOperationStatus,ReadFailure>{execution_owner_read::resolve(&self.raft,route,intent,digest,certificate,deadline,clock).await}
 pub async fn read_execution_ownership(&self,route:MetaScopeRoute,execution_id:String,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ExecutionOwnership,ReadFailure>{execution_owner_read::read_ownership(&self.raft,route,execution_id,certificate,deadline,clock).await}
}
