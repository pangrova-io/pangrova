//! Original current root admin scope recovery observation from one pinned
//! ReadIndex. Provisioning is explicit, never reported as ordinary absence.
use crate::replica::{
    authority::selection::{decode_group, decode_scope, exact_membership},
    read::deadline::ReadDeadline,
    read::{with_verified_view, ReadFailure, TrustedReadClock},
    root::control::load_root_actor,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    root::directory::{self, RootActorRole, RouteState, ROOT_DIRECTORY_SCOPE},
    root::scope::{scope_recovery_pending_key, ScopeRecoveryPending},
    scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    state,
    storage::PersistedLogId,
};
use meta_storage::Family;
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootScopeRecoveryState {
    Pending(ScopeRecoveryPending),
    Active(ScopeRecoveryQualified),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootScopeStatus {
    pub state: RootScopeRecoveryState,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
}
pub(crate) async fn read_scope(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    scope_id: Vec<u8>,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<RootScopeStatus, ReadFailure> {
    if scope_id == ROOT_DIRECTORY_SCOPE || directory::scope_key(1, &scope_id).is_err() {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
                certificate,
                RootActorRole::Administrator,
            )? {
                return Ok(Err(e));
            }
            let Some(scope) = decode_scope(inner, view, selected, &scope_id, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            if scope.home_group_id != group || scope.transfer_id.is_some() {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let Some(raw) = view
                .read(
                    Family::State,
                    &state::route_key(selected.generation, &scope_id).map_err(err)?,
                )
                .map_err(err)?
            else {
                return inner.corrupt("scope recovery missing physical route");
            };
            let (rev, route, activation) = state::decode_route(&raw).map_err(err)?;
            if rev > applied.index || route != scope.binding().map_err(err)? || activation != 1 {
                return inner.corrupt("scope recovery current route mismatch");
            }
            let state = match scope.state {
                RouteState::Provisioning => {
                    let Some(raw) = view
                        .read(
                            Family::State,
                            &scope_recovery_pending_key(selected.generation).map_err(err)?,
                        )
                        .map_err(err)?
                    else {
                        return inner.corrupt("pending scope lacks exact recovery barrier");
                    };
                    let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(
                        pending,
                    ) = meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&raw)
                        .map_err(err)?
                    else {
                        return inner.corrupt(
                            "scope provisioning route lacks exact selected scope recovery kind",
                        );
                    };
                    let Some(descriptor) =
                        decode_group(inner, view, selected, group, cluster, applied)?
                    else {
                        return Ok(Err(ReadFailure::Unavailable));
                    };
                    if let Err(e) = exact_membership(selected, &descriptor, cluster, group, applied)
                    {
                        return Ok(Err(e));
                    }
                    let Some(group_raw) = view
                        .read(
                            Family::State,
                            &directory::group_key(selected.generation, group).map_err(err)?,
                        )
                        .map_err(err)?
                    else {
                        return inner.corrupt("scope recovery missing group descriptor");
                    };
                    if pending
                        .require_route(&scope, &descriptor, &group_raw, applied)
                        .is_err()
                    {
                        return inner.corrupt("scope recovery pending route mismatch");
                    }
                    RootScopeRecoveryState::Pending(pending)
                }
                RouteState::Active => {
                    let Some(raw) = view
                        .read(
                            Family::State,
                            &scope_recovery_qualified_key(selected.generation, &scope_id)
                                .map_err(err)?,
                        )
                        .map_err(err)?
                    else {
                        return inner
                            .corrupt("active original scope missing recovery qualification");
                    };
                    let qualified = ScopeRecoveryQualified::decode(&raw).map_err(err)?;
                    if qualified.require_route(&scope, applied).is_err() {
                        return inner.corrupt("active scope recovery qualification mismatch");
                    }
                    RootScopeRecoveryState::Active(qualified)
                }
                _ => return Ok(Err(ReadFailure::StaleRoute)),
            };
            Ok(Ok(RootScopeStatus {
                state,
                applied,
                observed,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
