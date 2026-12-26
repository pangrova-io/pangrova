use std::sync::Arc;
use meta_protocol::command::MetaScopeRoute;
use crate::state_machine::{ResolvedScopeRoute,ReadFailure,TrustedReadClock,read::deadline::ReadDeadline,directory::route};
use crate::node::RunningGroup;
impl RunningGroup{
 pub async fn resolve_directory_route(&self,root_route:MetaScopeRoute,scope_id:Vec<u8>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ResolvedScopeRoute,ReadFailure>{route::resolve_scope(&self.raft,root_route,scope_id,certificate,deadline,clock).await}
}
