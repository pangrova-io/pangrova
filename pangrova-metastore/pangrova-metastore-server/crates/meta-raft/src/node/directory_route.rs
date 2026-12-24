use std::sync::Arc;
use meta_protocol::command_model::MetaScopeRoute;
use crate::state_machine::{ResolvedScopeRoute,ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,directory_route_read};
use super::RunningGroup;
impl RunningGroup{
 pub async fn resolve_directory_route(&self,root_route:MetaScopeRoute,scope_id:Vec<u8>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ResolvedScopeRoute,ReadFailure>{directory_route_read::resolve_scope(&self.raft,root_route,scope_id,certificate,deadline,clock).await}
}
