use crate::node::RunningGroup;
use crate::replica::{
    directory::route, read::deadline::ReadDeadline, ReadFailure, ResolvedScopeRoute,
    TrustedReadClock,
};
use meta_protocol::command::MetaScopeRoute;
use std::sync::Arc;
impl RunningGroup {
    pub async fn resolve_directory_route(
        &self,
        root_route: MetaScopeRoute,
        scope_id: Vec<u8>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<ResolvedScopeRoute, ReadFailure> {
        route::resolve_scope(
            &self.raft,
            root_route,
            scope_id,
            certificate,
            deadline,
            clock,
        )
        .await
    }
}
