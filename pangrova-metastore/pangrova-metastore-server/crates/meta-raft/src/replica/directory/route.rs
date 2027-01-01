//! Strong current root route lookup for the original enrolled TLS process.
//! Dynamic lookup is not a permission or peer redirect. Initial own-registry
//! lookup is allowed before hard membership; other Coordinator scopes use
//! the same actual current membership/role verifier as ordinary reads.
use crate::replica::{
    authority::selection::{
        authorize, decode_group, decode_scope, exact_membership, require_ready_root,
    },
    read::deadline::{DeadlineFailure, ReadDeadline},
    read::{
        check_publication, deadline_check, exact_scope, with_verified_view, ReadFailure,
        TrustedReadClock,
    },
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::COORDINATOR_REGISTRY_SCOPE,
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, RouteState,
        ROOT_DIRECTORY_SCOPE,
    },
    storage::PersistedLogId,
    worker::WORKER_REGISTRY_SCOPE,
};
use meta_storage::Family;
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedScopeRoute {
    pub route: MetaScopeRoute,
    pub root_applied: PersistedLogId,
    pub group_membership: PersistedLogId,
    pub observed_at: InstantValue,
    pub expires_at: InstantValue,
}
pub(crate) async fn resolve_scope(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    scope_id: Vec<u8>,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<ResolvedScopeRoute, ReadFailure> {
    if root_route.scope_id != ROOT_DIRECTORY_SCOPE
        || directory::scope_key(1, &scope_id).is_err()
        || certificate == [0; 32]
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let initial_root = root_route.clone();
    let selected = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = require_ready_root(inner, view, selected, applied)? {
                return Ok(Err(e));
            }
            let Some(root) = decode_scope(
                inner,
                view,
                selected,
                ROOT_DIRECTORY_SCOPE,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            if root.state != RouteState::Active || root.binding().map_err(err)? != root_route {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
            )? {
                return Ok(Err(e));
            }
            let Some(root_group) = decode_group(inner, view, selected, group, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            if let Err(e) = exact_membership(selected, &root_group, cluster, group, applied) {
                return Ok(Err(e));
            }
            let Some(raw) = view
                .read(
                    Family::State,
                    &directory::actor_enrollment_key(selected.generation, certificate)
                        .map_err(err)?,
                )
                .map_err(err)?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
            if rev > applied.index || actor.certificate_sha256 != certificate {
                return inner.corrupt("directory enrollment key/revision mismatch");
            }
            let process = RootActorProcess::for_actor(&actor).map_err(err)?;
            let Some(process_raw) = view
                .read(
                    Family::State,
                    &process.key(selected.generation).map_err(err)?,
                )
                .map_err(err)?
            else {
                return inner.corrupt("directory actor permanent process missing");
            };
            let (pr, index) = RootActorProcess::decode(&process_raw).map_err(err)?;
            if pr > applied.index || index != process {
                return inner.corrupt("directory actor permanent process mismatch");
            }
            if !actor.active
                || actor.cluster_incarnation != cluster
                || actor.root_authority_epoch != root_route.authority_epoch
                || actor.allowed_scopes.binary_search(&scope_id).is_err()
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let own = match actor.role {
                RootActorRole::Coordinator => scope_id == COORDINATOR_REGISTRY_SCOPE,
                RootActorRole::Worker => scope_id == WORKER_REGISTRY_SCOPE,
                RootActorRole::Administrator | RootActorRole::BackupProvider => {
                    scope_id == ROOT_DIRECTORY_SCOPE
                }
                RootActorRole::AuthenticationIssuer
                | RootActorRole::CatalogConfigProvider
                | RootActorRole::SemanticDefinitionProvider
                | RootActorRole::QualityResultProvider => {
                    scope_id == directory::SECURITY_SOURCE_PUBLICATION_SCOPE
                }
                RootActorRole::Shuffle => scope_id == directory::SHUFFLE_CUSTODY_SCOPE,
                RootActorRole::QueryJournalProvider | RootActorRole::TaskWindow => {
                    scope_id == directory::EXECUTION_OWNER_SCOPE
                }
            };
            if !own && actor.role != RootActorRole::Coordinator {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let Some(directory) = decode_scope(inner, view, selected, &scope_id, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            let route = directory.binding().map_err(err)?;
            if !directory.permits_ordinary(&route).map_err(err)? {
                return Ok(Err(ReadFailure::Unavailable));
            }
            // Initial one selected group only. A future physical group relocation
            // requires the real independently authenticated selected target owner.
            if route.group_id != group {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_scope(
                inner, view, selected, cluster, group, applied, observed, &route,
            )? {
                return Ok(Err(e));
            }
            if scope_id != ROOT_DIRECTORY_SCOPE {
                let key = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
                    selected.generation,
                    &scope_id,
                )
                .map_err(err)?;
                let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
                    return inner
                        .corrupt("active directory route missing exact recovery qualification");
                };
                let qualification =
                    meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&raw)
                        .map_err(err)?;
                if qualification.require_route(&directory, applied).is_err() {
                    return Ok(Err(ReadFailure::StaleRoute));
                }
            }
            if own && actor.registry_authority_epoch != route.authority_epoch {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok((route, root_group.membership_log_id, own)))
        },
    )
    .await?;
    let (route, membership, own) = selected.value;
    // The absolute observation limit must also hold on a forward wall jump,
    // even when the monotonic five-second read budget has not yet elapsed.
    let deadline = deadline
        .shorten_to(selected.observed, deadline.absolute_deadline())
        .map_err(|error| match error {
            DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
            DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
        })?;
    if own {
        deadline_check(deadline, clock.as_ref(), Some(selected.observed))?;
        return Ok(ResolvedScopeRoute {
            route,
            root_applied: selected.applied,
            group_membership: membership,
            observed_at: selected.observed,
            expires_at: deadline.absolute_deadline(),
        });
    }
    let current = authorize(
        root,
        root,
        route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    if current.cut.root != initial_root
        || current.cut.target != route
        || current.cut.target_group.membership_log_id != membership
        || !selected.applied.at_or_before(current.root_applied)
        || current.observed < selected.observed
    {
        return Err(ReadFailure::StaleRoute);
    }
    let expiry = deadline
        .absolute_deadline()
        .min(current.authority_expires_at());
    check_publication(deadline, clock.as_ref(), current.observed, expiry)?;
    Ok(ResolvedScopeRoute {
        route,
        root_applied: current.root_applied,
        group_membership: membership,
        observed_at: current.observed,
        expires_at: expiry,
    })
}
