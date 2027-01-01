//! Real SourceAuthority calls across Coordinator lifecycle changes, using
//! only the caller's TLS channel and the signed fixture's selected source.
use super::{from_wire_time, wire, wire_route, wire_time, Channel, InstantValue};
use meta_protocol::command::MetaScopeRoute;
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

fn membership_read(
    mut request: wire::ReadSourceCatalogAclRequest,
) -> wire::ReadSourceCatalogAclRequest {
    request.tenant.clear();
    request.resolve_tenant_from_principal = true;
    request.membership_only = true;
    request
}

fn profile(
    mut request: wire::ReadSourceCatalogAclRequest,
    tenant: Option<&str>,
    name: &str,
) -> wire::ReadSourceCatalogAclRequest {
    request.tenant = tenant.unwrap_or_default().into();
    request.resolve_tenant_from_principal = tenant.is_none();
    request.file_check = Some(wire::SourceFileAclCheck {
        privilege: "VIEW_STORAGE_PROFILE".into(),
        object: wire::SourceFileAclObject::StorageProfile as i32,
        name: Some(name.into()),
        ..Default::default()
    });
    request
}

fn select(
    mut request: wire::ReadSourceCatalogAclRequest,
    principal: &str,
) -> wire::ReadSourceCatalogAclRequest {
    request.principal = principal.into();
    request.catalog = "lake".into();
    request.privilege = wire::SourceMetadataPrivilege::Select as i32;
    request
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
    // Both targets are granted to these principals when the caller is Ready.
    // Losing membership must deny the observation itself on all three paths.
    let request = current(route, deadline);
    for target in [
        request.clone(),
        membership_read(request.clone()),
        select(request.clone(), "lake-owner"),
        profile(request, None, "media"),
    ] {
        require_denied(read(&mut client, target).await);
    }
    match profiles(&mut client, route, deadline).await {
        Registry::Unavailable(u) => assert_eq!(u.reason(), Reason::PermissionDenied),
        other => panic!("unauthorized FILE registry disclosure: {other:?}"),
    }
}

async fn observation(
    client: &mut Client,
    request: wire::ReadSourceCatalogAclRequest,
    deadline: InstantValue,
    member: &wire::CoordinatorMembershipReceipt,
) -> wire::SourceCatalogAclObservation {
    let result = read(client, request.clone()).await;
    let Acl::Observation(acl) = result else {
        panic!("expected current ACL: {result:?}")
    };
    assert_eq!(acl.route, request.route);
    assert!(acl.applied.unwrap().index.unwrap() >= member.applied_revision.unwrap());
    let observed = from_wire_time(acl.observed_at.as_ref().unwrap());
    let expires = from_wire_time(acl.observation_expires_at.as_ref().unwrap());
    assert!(observed < expires && expires <= deadline);
    let lease = from_wire_time(member.expires_at.as_ref().unwrap());
    let cap = meta_protocol::state::plus_millis(observed, 5000).unwrap();
    // The fixture's clock is frozen for the duration of each RPC.
    assert_eq!(expires, lease.min(deadline).min(cap));
    assert_eq!(acl.authorization_revision, 1);
    let expected_tenant = if request.resolve_tenant_from_principal {
        "tenant-a"
    } else {
        &request.tenant
    };
    assert_eq!(acl.tenant, expected_tenant);
    assert_eq!(acl.principal, request.principal);
    assert!(acl.tenant_active);
    acl
}

pub(super) async fn ready(
    channel: &Channel,
    route: &MetaScopeRoute,
    deadline: InstantValue,
    member: &wire::CoordinatorMembershipReceipt,
) {
    let mut client = Client::new(channel.clone());
    let request = current(route, deadline);
    let acl = observation(&mut client, request.clone(), deadline, member).await;
    assert_eq!(acl.principal, "alice");
    assert!(!acl.checked && !acl.authorized);
    assert_eq!(acl.catalogs.len(), 1);
    assert_eq!(acl.catalogs[0].catalog_name, "lake");
    assert_eq!(acl.membership_role, "MEMBER");
    assert_eq!(acl.direct_roles, ["reader"]);
    assert_eq!(acl.role_grants.len(), 1);
    assert_eq!(acl.role_grants[0].role, "reader");
    assert_eq!(acl.role_grants[0].grants.len(), 1);
    assert_eq!(
        acl.role_grants[0].grants[0].privilege,
        "VIEW_STORAGE_PROFILE"
    );

    // The signed lake owner has ALL on the serving catalog. Alice's
    // storage-profile grant must never imply a SQL metadata privilege.
    for (principal, expected) in [("lake-owner", true), ("alice", false)] {
        let target = select(request.clone(), principal);
        let decision = observation(&mut client, target, deadline, member).await;
        assert!(decision.checked);
        assert_eq!(decision.authorized, expected);
        assert_eq!(decision.catalogs.len(), 1);
        assert_eq!(decision.catalogs[0].catalog_name, "lake");
    }
    for (name, expected) in [("media", true), ("other", false)] {
        let target = profile(request.clone(), None, name);
        let decision = observation(&mut client, target, deadline, member).await;
        assert!(decision.checked);
        assert_eq!(decision.authorized, expected);
        assert!(decision.catalogs.is_empty());
    }
    let mut stale = request.clone();
    stale.expected_authorization_revision = Some(2);
    for target in [
        stale.clone(),
        select(stale.clone(), "lake-owner"),
        profile(stale, None, "media"),
    ] {
        require_denied(read(&mut client, target).await);
    }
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

const DUAL: &str = "dual-principal";

/// Grow the signed authority, not the selected ACL read limit. Both tenants
/// of DUAL are active and independently authorize the same profile check.
pub(super) fn extend_signed_memberships(rows: &mut Vec<super::SourceBootstrapCell>) {
    use super::{
        AclCell, DirectRoleAssignments, SourceBootstrapCell as Cell, SqlSessionCell,
        SqlTenantRoster, TenantAuthority, TenantMembership,
    };
    let membership = |tenant: &str, principal: &str| {
        Cell::Acl(AclCell::Membership(TenantMembership {
            tenant: tenant.into(),
            principal: principal.into(),
            role: "MEMBER".into(),
        }))
    };
    rows.extend([
        Cell::Acl(AclCell::Tenant(TenantAuthority {
            tenant: "tenant-b".into(),
            active: true,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
            query_limits: meta_protocol::source::acl::TenantQueryLimits {
                max_concurrent_queries: 32,
                max_queued_queries: 64,
                max_daily_query_count: 10_000,
                max_daily_scan_bytes: 1_099_511_627_776,
            },
        })),
        Cell::Session(SqlSessionCell::TenantRoster(
            SqlTenantRoster::empty("tenant-b").unwrap(),
        )),
        Cell::Acl(AclCell::DirectRoles(DirectRoleAssignments {
            principal: DUAL.into(),
            roles: vec!["reader".into()],
        })),
        membership("tenant-a", DUAL),
        membership("tenant-b", DUAL),
        membership("tenant-a", "ali"),
        membership("tenant-a", "alice-guest"),
    ]);
    let count = |rows: &[Cell]| {
        rows.iter()
            .filter(|v| matches!(v, Cell::Acl(AclCell::Membership(_))))
            .count()
    };
    let existing = count(rows);
    rows.extend((existing..513).map(|i| membership("tenant-a", &format!("member-{i:03}"))));
    assert_eq!(count(rows), 513);
}

pub(super) async fn check_memberships(
    channel: &Channel,
    route: &MetaScopeRoute,
    deadline: InstantValue,
    member: &wire::CoordinatorMembershipReceipt,
) {
    let mut client = Client::new(channel.clone());
    // The signed tenant roster includes entries without any catalog roles.
    // Membership-only reads must not depend on those unrelated privileges.
    let base = membership_read(current(route, deadline));
    for (principal, active) in [("alice", true), ("ali", true), ("alic", false)] {
        let mut request = base.clone();
        request.principal = principal.into();
        let result = read(&mut client, request).await;
        let Acl::Membership(value) = result else {
            panic!("expected selected tenant membership for {principal}: {result:?}");
        };
        assert_eq!(value.principal, principal);
        assert_eq!(value.authorization_revision, 1);
        assert_eq!(value.route, base.route);
        assert!(value.applied.unwrap().index.unwrap() >= member.applied_revision.unwrap());
        let observed = from_wire_time(value.observed_at.as_ref().unwrap());
        let expires = from_wire_time(value.observation_expires_at.as_ref().unwrap());
        assert!(observed < expires && expires <= deadline);
        assert!(expires <= from_wire_time(member.expires_at.as_ref().unwrap()));
        assert_eq!(value.tenant.as_deref(), active.then_some("tenant-a"));
        assert_eq!(value.max_concurrent_queries, active.then_some(32));
        assert_eq!(value.max_queued_queries, active.then_some(64));
        assert_eq!(value.max_daily_query_count, active.then_some(10_000));
        assert_eq!(
            value.max_daily_scan_bytes,
            active.then_some(1_099_511_627_776)
        );
    }
    let mut stale = base.clone();
    stale.expected_authorization_revision = Some(2);
    require_denied(read(&mut client, stale).await);
    let mut duplicate = base.clone();
    duplicate.principal = DUAL.into();
    match read(&mut client, duplicate).await {
        Acl::Unavailable(u) => assert_eq!(u.reason(), Reason::Unavailable),
        other => panic!("ambiguous membership cannot be absent or selected: {other:?}"),
    }
    let mut explicit = base.clone();
    explicit.tenant = "tenant-a".into();
    let mut not_resolved = explicit.clone();
    not_resolved.resolve_tenant_from_principal = false;
    for mixed in [
        explicit,
        not_resolved,
        profile(base.clone(), None, "media"),
        select(base, "alice"),
    ] {
        assert_eq!(
            client
                .read_source_catalog_acl(mixed)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
    let request = |principal: &str, tenant: Option<&str>, name: &str| {
        let mut req = profile(current(route, deadline), tenant, name);
        req.principal = principal.into();
        req
    };
    for tenant in [Some("tenant-a"), None] {
        let result = observation(
            &mut client,
            request("alice", tenant, "media"),
            deadline,
            member,
        )
        .await;
        assert!(result.checked && result.authorized);
    }
    let other = observation(
        &mut client,
        request("alice", None, "other"),
        deadline,
        member,
    )
    .await;
    assert!(other.checked && !other.authorized);
    require_denied(read(&mut client, request("alic", None, "media")).await);
    let ambiguous = read(&mut client, request(DUAL, None, "media")).await;
    match ambiguous {
        Acl::Unavailable(u) => assert_eq!(u.reason(), Reason::Unavailable),
        other => panic!("ambiguous tenant must not be selected: {other:?}"),
    }
    for tenant in ["tenant-a", "tenant-b"] {
        let result = observation(
            &mut client,
            request(DUAL, Some(tenant), "media"),
            deadline,
            member,
        )
        .await;
        assert!(result.checked && result.authorized);
    }
}
