//! Real SourceAuthority calls across Coordinator lifecycle changes, using
//! only the caller's TLS channel and the signed fixture's selected source.
use super::{Channel, InstantValue, from_wire_time, wire, wire_route, wire_time};
use meta_protocol::command_model::MetaScopeRoute;
use wire::read_file_registry_response::Result as Registry;
use wire::read_source_catalog_acl_response::Result as Acl;
use wire::source_authority_service_client::SourceAuthorityServiceClient;
use wire::source_authority_unavailable::Reason;

type Client = SourceAuthorityServiceClient<Channel>;

fn current(route: &MetaScopeRoute, deadline: InstantValue) -> wire::ReadSourceCatalogAclRequest {
    wire::ReadSourceCatalogAclRequest {
        route: Some(wire_route(route)),
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        absolute_deadline: Some(wire_time(deadline)),
        expected_authorization_revision: Some(1),
        ..Default::default()
    }
}

async fn read(client: &mut Client, request: wire::ReadSourceCatalogAclRequest) -> Acl {
    client
        .read_source_catalog_acl(request)
        .await
        .unwrap()
        .into_inner()
        .result
        .expect("ACL result")
}

async fn profiles(client: &mut Client, route: &MetaScopeRoute, deadline: InstantValue) -> Registry {
    let response = client
        .read_file_registry(wire::ReadFileRegistryRequest {
            route: Some(wire_route(route)),
            absolute_deadline: Some(wire_time(deadline)),
            query: Some(
                wire::read_file_registry_request::Query::ListStorageProfiles(
                    wire::FileRegistryListStorageProfiles {},
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.route, Some(wire_route(route)));
    response.result.expect("registry result")
}

fn require_denied(result: Acl) {
    match result {
        Acl::Unavailable(u) => assert_eq!(u.reason(), Reason::PermissionDenied),
        other => panic!("unauthorized metadata disclosure: {other:?}"),
    }
}

pub(super) async fn denied(channel: &Channel, route: &MetaScopeRoute, deadline: InstantValue) {
    let mut client = Client::new(channel.clone());
    require_denied(read(&mut client, current(route, deadline)).await);
    match profiles(&mut client, route, deadline).await {
        Registry::Unavailable(u) => assert_eq!(u.reason(), Reason::PermissionDenied),
        other => panic!("unauthorized FILE registry disclosure: {other:?}"),
    }
}

pub(super) async fn ready(
    channel: &Channel,
    route: &MetaScopeRoute,
    deadline: InstantValue,
    member: &wire::CoordinatorMembershipReceipt,
) {
    let mut client = Client::new(channel.clone());
    let request = current(route, deadline);
    let result = read(&mut client, request.clone()).await;
    let Acl::Observation(acl) = result else {
        panic!("expected current ACL: {result:?}")
    };
    assert_eq!(acl.route, request.route);
    assert!(acl.applied.unwrap().index.unwrap() >= member.applied_revision.unwrap());
    let observed = from_wire_time(acl.observed_at.as_ref().unwrap());
    let expires = from_wire_time(acl.observation_expires_at.as_ref().unwrap());
    assert!(observed < expires && expires <= deadline);
    let lease = from_wire_time(member.expires_at.as_ref().unwrap());
    let cap = meta_protocol::state_model::plus_millis(observed, 5000).unwrap();
    // The fixture's clock is frozen for the duration of each RPC.
    assert_eq!(expires, lease.min(deadline).min(cap));
    assert_eq!(acl.authorization_revision, 1);
    assert_eq!(acl.tenant, "tenant-a");
    assert_eq!(acl.principal, "alice");
    assert!(acl.tenant_active && !acl.checked && !acl.authorized);
    assert_eq!(acl.membership_role, "MEMBER");
    assert_eq!(acl.direct_roles, ["reader"]);
    assert_eq!(acl.role_grants.len(), 1);
    assert_eq!(acl.role_grants[0].role, "reader");
    assert_eq!(acl.role_grants[0].grants.len(), 1);
    assert_eq!(
        acl.role_grants[0].grants[0].privilege,
        "VIEW_STORAGE_PROFILE"
    );

    for (name, expected) in [("media", true), ("other", false)] {
        let mut target = request.clone();
        target.resolve_tenant_from_principal = true;
        target.tenant.clear();
        target.file_check = Some(wire::SourceFileAclCheck {
            privilege: "VIEW_STORAGE_PROFILE".into(),
            object: 3,
            name: Some(name.into()),
            ..Default::default()
        });
        match read(&mut client, target).await {
            Acl::Observation(decision) => {
                assert!(decision.checked);
                assert_eq!(decision.tenant, "tenant-a");
                assert_eq!(decision.authorized, expected);
            }
            other => panic!("expected FILE ACL decision for {name}: {other:?}"),
        }
    }
    let mut stale = request.clone();
    stale.expected_authorization_revision = Some(2);
    require_denied(read(&mut client, stale).await);
    let mut foreign = request;
    foreign.tenant = "tenant-b".into();
    require_denied(read(&mut client, foreign).await);
    match profiles(&mut client, route, deadline).await {
        Registry::StorageProfiles(list) => {
            assert!(list.profiles.is_empty());
            assert!(list.cut.is_some());
        }
        other => panic!("expected empty authoritative FILE registry: {other:?}"),
    }
}
