//! Single actual authenticated root scope resolution. Returned routes are
//! observations only; every consumer operation independently reauthorizes.
use std::sync::Arc;
use meta_protocol::rpc as wire;
use meta_raft::{node::RunningGroup,state_machine::{ReadFailure,TrustedReadClock,read_deadline::{ReadDeadline,DeadlineFailure}}};
use tonic::{Request,Response,Status};
use tokio::sync::Semaphore;
use super::{anchor_service::{required,route,time,wire_route,wire_time},worker_registry_codec as c};
pub struct RootDirectoryReadService{root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>}
impl RootDirectoryReadService{pub fn new(root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>)->Self{Self{root,clock,admission}}}
#[tonic::async_trait]
impl wire::root_directory_read_service_server::RootDirectoryReadService for RootDirectoryReadService{
 async fn resolve_scope_route(&self,request:Request<wire::ResolveScopeRouteRequest>)->Result<Response<wire::ResolveScopeRouteResponse>,Status>{
  use wire::resolve_scope_route_response::Result as W;let certificate=super::peer_service::certificate(&request)?;let w=request.into_inner();let r=route(required(w.root_route,"root route required")?)?;let absolute=time(required(w.absolute_deadline,"route deadline required")?)?;
  let result=async{let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;let now=self.clock.now().map_err(|_|ReadFailure::Unavailable)?;let d=ReadDeadline::start(now,absolute).map_err(|e|match e{DeadlineFailure::Exceeded=>ReadFailure::DeadlineExceeded,DeadlineFailure::ClockRegressed=>ReadFailure::Unavailable})?;
   let v=self.root.resolve_directory_route(r,w.scope_id,certificate,d,self.clock.clone()).await?;Ok(W::Route(wire::ResolvedScopeRoute{route:Some(wire_route(v.route)),root_applied:Some(c::applied(v.root_applied)),group_membership:Some(c::applied(v.group_membership)),observed_at:Some(wire_time(v.observed_at)),expires_at:Some(wire_time(v.expires_at))}))
  }.await.unwrap_or_else(|e|W::Unavailable(c::unavailable(e)));Ok(Response::new(wire::ResolveScopeRouteResponse{result:Some(result)}))
 }
}
