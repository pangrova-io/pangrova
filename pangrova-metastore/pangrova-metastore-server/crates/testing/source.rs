//! Active actor selected from the same root and registry for model and apply tests.
use super::protocol;
use protocol::{command_model::MetaScopeRoute, source_publication_model::SourceIntent};
pub(crate) fn test_transport_actor(
    intent: &SourceIntent,
    target: &MetaScopeRoute,
) -> protocol::source_transport_model::SourceTransportActor {
    use protocol::root_directory_model::{
        ROOT_DIRECTORY_SCOPE, RootActorEnrollment, RootActorProcess, RootActorRole as Role,
    };
    use protocol::storage_model::PersistedLogId;
    let (role, certificate_sha256, revision) = intent.transport_subject();
    let revision = revision.unwrap_or(1);
    let mut root = target.clone();
    root.scope_id = ROOT_DIRECTORY_SCOPE.to_vec();
    let mut registry = target.clone();
    registry.scope_id = protocol::source_transport_model::registry_scope(&role)
        .unwrap()
        .to_vec();
    let mut scopes = match role {
        Role::Administrator => vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        Role::Worker => vec![registry.scope_id.clone()],
        Role::Coordinator => vec![registry.scope_id.clone(), target.scope_id.clone()],
        _ => vec![target.scope_id.clone()],
    };
    scopes.sort();
    scopes.dedup();
    let worker = role == Role::Worker;
    let actor = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: target.cluster_incarnation.clone(),
        certificate_sha256,
        role: role.clone(),
        logical_id: "test-actor".into(),
        process_incarnation: if worker {
            "10000000-0000-0000-0000-000000000001".into()
        } else {
            "test-process".into()
        },
        worker_admission_domain_id: worker.then(|| "10000000-0000-0000-0000-000000000002".into()),
        root_authority_epoch: root.authority_epoch,
        registry_authority_epoch: registry.authority_epoch,
        active: true,
        allowed_scopes: scopes,
    };
    let process = RootActorProcess::for_actor(&actor).unwrap();
    protocol::source_transport_model::SourceTransportActor::from_selected(
        &role,
        root,
        registry,
        target,
        certificate_sha256,
        &actor.encode(revision).unwrap(),
        &process.encode(revision).unwrap(),
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: revision.max(100),
        },
    )
    .unwrap()
}
