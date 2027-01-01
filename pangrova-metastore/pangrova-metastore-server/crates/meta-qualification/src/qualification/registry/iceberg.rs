//! Exercise the signed catalog and the real SourceAuthority listener. The
//! bootstrap roster contains no managed namespaces or table bindings.
use super::{
    from_wire_time, hex, wire, wire_route, wire_time, AclCell, CatalogConfigProviderPolicy,
    Channel, DirectRoleAssignments, GrantChildren, ImmutableObjectRef, InstantValue, OriginalGrant,
    RoleGrants, SourceBootstrapCell, TenantMembership,
};
use meta_protocol::{
    command::MetaScopeRoute,
    managed::format::ManagedNativeAuthority,
    managed::iceberg::{ManagedIcebergCatalogAction as Action, ManagedIcebergCatalogIntent},
    source::catalog::{CatalogCell, CatalogDescriptor, CatalogState, CatalogType, DeploymentUse},
    source::publication::{SourceAuthorityCommand, SourceIntent},
};
use sha2::{Digest, Sha256};
use wire::{
    read_managed_iceberg_catalog_request::Query,
    read_managed_iceberg_catalog_response::Result as Read,
    source_authority_service_client::SourceAuthorityServiceClient,
    source_authority_unavailable::Reason,
};

const CATALOG: &str = "lake";
const INCARNATION: &str = "iceberg-inc";
const PRINCIPAL: &str = "lake-owner";
const NAMESPACES: [&str; 7] = ["a", "aa", "raw", "z", "é", "éa", "雪"];
type Client = SourceAuthorityServiceClient<Channel>;

pub(super) fn add_catalog(
    rows: &mut Vec<SourceBootstrapCell>,
    provider: &CatalogConfigProviderPolicy,
    granted_at: InstantValue,
) {
    let content_sha256 = [9; 32];
    let descriptor = CatalogDescriptor {
        name: CATALOG.into(),
        catalog_type: CatalogType::Connector,
        provider: "iceberg".into(),
        state: CatalogState::Active,
        deployment_use: DeploymentUse::Serving,
        incarnation: INCARNATION.into(),
        revision: 1,
        allowed_tenants: vec!["tenant-a".into()],
        storage: None,
        native_format_owner: Some(ManagedNativeAuthority::InternalMetaManaged {
            namespace_id: b"managed-iceberg".to_vec(),
        }),
        content: ImmutableObjectRef {
            provider: provider.provider,
            scope_sha256: provider.scope_sha256,
            object_key: format!(
                "{}/{}/{}/1/{}.json",
                provider.key_prefix,
                hex(&Sha256::digest(CATALOG.as_bytes())),
                hex(&Sha256::digest(INCARNATION.as_bytes())),
                hex(&content_sha256),
            ),
            version_id: "v1".into(),
            size_bytes: 10,
            content_sha256,
        },
        configuration_fingerprint_sha256: [1; 32],
        verified_descriptor_receipt: [2; 32],
    };
    provider.require_descriptor(&descriptor).unwrap();
    // Alice keeps only her previously signed storage-profile privilege.
    rows.extend([
        SourceBootstrapCell::Catalog(CatalogCell::Current(descriptor.clone())),
        SourceBootstrapCell::Catalog(CatalogCell::Revision(descriptor)),
        SourceBootstrapCell::Acl(AclCell::Membership(TenantMembership {
            tenant: "tenant-a".into(),
            principal: PRINCIPAL.into(),
            role: "MEMBER".into(),
        })),
        SourceBootstrapCell::Acl(AclCell::DirectRoles(DirectRoleAssignments {
            principal: PRINCIPAL.into(),
            roles: vec!["ddl".into()],
        })),
        SourceBootstrapCell::Acl(AclCell::RoleGrants(RoleGrants {
            role: "ddl".into(),
            grants: vec![OriginalGrant {
                id: 2,
                privilege: "ALL".into(),
                object_type: "CATALOG".into(),
                catalog: Some(CATALOG.into()),
                schema: None,
                table: None,
                column: None,
                with_grant_option: false,
                cascade_revoke: false,
                granted_by: Some("admin".into()),
                granted_at,
                parent_grant_id: None,
            }],
        })),
        SourceBootstrapCell::Acl(AclCell::GrantChildren(GrantChildren {
            parent: 2,
            children: vec![],
        })),
    ]);
}

/// The Java interop host signs these six rows together with the three
/// tenant records below. The physical key includes the generation, whereas
/// the shared import vectors and semantic roster use only the relative key.
#[test]
fn managed_iceberg_bootstrap_matches_java_signed_roster() {
    use super::{
        InitialSourceRoster, ObjectProvider, SqlSessionCell, SqlTenantRoster, TenantAuthority,
    };

    let mut rows = Vec::new();
    add_catalog(
        &mut rows,
        &CatalogConfigProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [12; 32],
            key_prefix: "private/catalog-config".into(),
        },
        InstantValue {
            epoch_second: 1_700_000_000,
            nano: 0,
        },
    );
    let encode = |row: SourceBootstrapCell| row.encode_selected(1, 1).unwrap();
    let mut records: Vec<_> = rows.into_iter().map(encode).collect();
    records.sort_unstable();
    let vectors = include_str!(
        "../../../../../../pangrova-metastore-client/src/test/resources/bootstrap/managed-iceberg.hex"
    );
    assert_eq!(records.len(), 6);
    assert_eq!(vectors.lines().count(), records.len());
    for ((key, raw), expected) in records.iter().zip(vectors.lines()) {
        assert_eq!(format!("{} {}", hex(&key[9..]), hex(raw)), expected);
    }

    records.extend(
        [
            SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(1)),
            SourceBootstrapCell::Acl(AclCell::Tenant(TenantAuthority {
                tenant: "tenant-a".into(),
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
            SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
                SqlTenantRoster::empty("tenant-a").unwrap(),
            )),
        ]
        .map(encode),
    );
    records.sort_unstable();
    let mut roster = InitialSourceRoster::new();
    for (key, raw) in records {
        roster.observe(&key[9..], &raw).unwrap();
    }
    let (digest, count, bytes) = roster.finish();
    assert_eq!((count, bytes), (9, 2192));
    assert_eq!(
        hex(&digest),
        "aa5b8ed7e66ef4b9e0f08e31f081aabb327ce4aea786194f204525e3181c748f"
    );
}

// "aa" ends the 32-record RocksDB page and "z" begins the next one.
fn table_names() -> Vec<String> {
    let mut names = vec!["a".into()];
    names.extend((0..30).map(|i| format!("a{i:02}")));
    names.extend(["aa", "z", "é", "éa", "雪"].map(String::from));
    names
}

pub(super) async fn create_bindings(
    channel: &Channel,
    certificate: [u8; 32],
    route: &MetaScopeRoute,
    deadline: InstantValue,
) -> u64 {
    use wire::{
        resolve_source_authority_response::Result as Resolved,
        source_authority_mutation_receipt::Outcome,
        source_authority_mutation_request::Action as Request,
        source_authority_mutation_response::Result as Submitted,
    };
    let mut client = Client::new(channel.clone());
    let namespaces = NAMESPACES
        .into_iter()
        .rev()
        .map(|name| Action::CreateNamespace {
            permit: None,
            namespace: name.into(),
            properties: vec![],
        });
    let tables = table_names()
        .into_iter()
        .enumerate()
        .rev()
        .map(|(i, table)| {
            let location = format!("/warehouse/lake/raw/{table}");
            Action::CreateTable {
                permit: None,
                namespace: "raw".into(),
                table,
                table_uuid: [(i + 1) as u8; 16],
                metadata_location: format!("{location}/metadata/00000.json"),
                location,
                format_version: 2,
            }
        });
    let mut last = 0;
    for (i, action) in namespaces.chain(tables).enumerate() {
        let operation_id = format!("managed-binding-{i}").into_bytes();
        let intent = SourceIntent::ManagedIcebergCatalog(ManagedIcebergCatalogIntent {
            coordinator_certificate_sha256: certificate,
            tenant: "tenant-a".into(),
            principal: PRINCIPAL.into(),
            catalog: CATALOG.into(),
            catalog_incarnation: INCARNATION.into(),
            catalog_revision: 1,
            action: action.clone(),
        });
        let digest = SourceAuthorityCommand::intent_digest(
            &route.scope_id,
            &operation_id,
            deadline,
            &intent,
        )
        .unwrap();
        let request = wire::SourceAuthorityMutationRequest {
            route: Some(wire_route(route)),
            operation_id,
            absolute_deadline: Some(wire_time(deadline)),
            intent_sha256: digest.to_vec(),
            action: Some(Request::ManagedIceberg(wire::IntentEnvelope::from_body(
                intent.discriminator(),
                intent.encode_body().unwrap(),
            ))),
        };
        let result = client
            .mutate_source_authority(request.clone())
            .await
            .unwrap()
            .into_inner()
            .result;
        let Some(Submitted::Receipt(receipt)) = result else {
            panic!("managed binding {i}: {result:?}");
        };
        assert_eq!(receipt.operation_id, request.operation_id);
        assert_eq!(receipt.intent_sha256, digest);
        assert_eq!(receipt.original_deadline, request.absolute_deadline);
        assert!(receipt.applied_revision.unwrap() > last);
        last = receipt.applied_revision.unwrap();
        let Some(Outcome::ManagedIcebergCatalog(outcome)) = &receipt.outcome else {
            panic!("wrong binding outcome: {receipt:?}");
        };
        assert_eq!(outcome.catalog, CATALOG);
        assert_eq!(outcome.namespace_revision, 1);
        match action {
            Action::CreateNamespace { namespace, .. } => {
                assert_eq!(outcome.action, 1);
                assert_eq!(outcome.namespace, namespace);
                assert!(outcome.table.is_empty());
            }
            Action::CreateTable {
                permit: None,
                table,
                table_uuid,
                metadata_location,
                ..
            } => {
                assert_eq!(outcome.action, 4);
                assert_eq!(outcome.namespace, "raw");
                assert_eq!(outcome.table, table);
                assert_eq!(outcome.table_uuid, table_uuid);
                assert_eq!(outcome.head_revision, 1);
                assert_eq!(outcome.metadata_location, metadata_location);
                if table == "aa" {
                    let resolved = client
                        .resolve_source_authority(wire::ResolveSourceAuthorityRequest {
                            original: Some(request),
                            status_deadline: Some(wire_time(deadline)),
                            ..Default::default()
                        })
                        .await
                        .unwrap()
                        .into_inner()
                        .result;
                    assert_eq!(resolved, Some(Resolved::Receipt(receipt)));
                }
            }
            _ => unreachable!(),
        }
    }
    last
}

async fn query(
    client: &mut Client,
    route: &MetaScopeRoute,
    deadline: InstantValue,
    principal: &str,
    query: Query,
) -> Read {
    client
        .read_managed_iceberg_catalog(wire::ReadManagedIcebergCatalogRequest {
            route: Some(wire_route(route)),
            tenant: "tenant-a".into(),
            principal: principal.into(),
            catalog: CATALOG.into(),
            absolute_deadline: Some(wire_time(deadline)),
            query: Some(query),
        })
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
}

fn list_tables() -> Query {
    Query::ListTables(wire::ManagedIcebergListTables {
        namespace: "raw".into(),
    })
}

fn require_denied(result: Read) {
    let Read::Unavailable(u) = result else {
        panic!("unauthorized managed catalog observation: {result:?}");
    };
    assert_eq!(u.reason(), Reason::PermissionDenied);
}

pub(super) async fn denied(channel: &Channel, route: &MetaScopeRoute, deadline: InstantValue) {
    let mut client = Client::new(channel.clone());
    require_denied(query(&mut client, route, deadline, PRINCIPAL, list_tables()).await);
}

pub(super) async fn verify(
    channel: &Channel,
    route: &MetaScopeRoute,
    deadline: InstantValue,
    member: &wire::CoordinatorMembershipReceipt,
    last: u64,
) {
    let mut client = Client::new(channel.clone());
    let lease = from_wire_time(member.expires_at.as_ref().unwrap());
    let observation = |result| {
        let Read::Observation(cut) = result else {
            panic!("missing managed catalog observation: {result:?}");
        };
        assert_eq!(cut.route, Some(wire_route(route)));
        let index = cut.applied.as_ref().unwrap().index.unwrap();
        assert!(index >= last.max(member.applied_revision.unwrap()));
        let observed = from_wire_time(cut.observed_at.as_ref().unwrap());
        let expires = from_wire_time(cut.observation_expires_at.as_ref().unwrap());
        let cap = meta_protocol::state::plus_millis(observed, 5000).unwrap();
        assert!(observed < expires);
        assert_eq!(expires, lease.min(deadline).min(cap));
        assert_eq!(cut.catalog, CATALOG);
        assert_eq!(cut.catalog_incarnation, INCARNATION);
        assert_eq!(cut.catalog_revision, 1);
        assert!(cut.present);
        cut
    };
    let namespaces = Query::ListNamespaces(wire::ManagedIcebergListNamespaces {});
    let schemas = observation(query(&mut client, route, deadline, PRINCIPAL, namespaces).await);
    assert!(schemas.tables.is_empty());
    assert!(schemas
        .namespaces
        .iter()
        .map(|v| v.namespace.as_str())
        .eq(NAMESPACES));

    require_denied(query(&mut client, route, deadline, "alice", list_tables()).await);
    let tables = observation(query(&mut client, route, deadline, PRINCIPAL, list_tables()).await);
    assert!(tables.namespaces.is_empty());
    let expected = table_names();
    assert_eq!(tables.tables.len(), expected.len());
    for (i, (binding, name)) in tables.tables.iter().zip(expected).enumerate() {
        assert_eq!(binding.namespace, "raw");
        assert_eq!(binding.table, name);
        assert_eq!(binding.table_uuid, [(i + 1) as u8; 16]);
        assert_eq!(binding.head_revision, 1);
        assert_eq!(
            binding.metadata_location,
            format!("/warehouse/lake/raw/{name}/metadata/00000.json")
        );
    }
    let point = Query::Table(wire::ManagedIcebergTableQuery {
        namespace: "raw".into(),
        table: "aa".into(),
    });
    let exact = observation(query(&mut client, route, deadline, PRINCIPAL, point).await);
    assert_eq!(exact.tables, tables.tables[31..32]);
    assert_eq!(tables.tables[32].table, "z");
}
