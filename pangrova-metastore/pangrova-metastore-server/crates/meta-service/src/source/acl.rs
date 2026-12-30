//! Tenant, catalog and FILE authorization on the same selected metadata cut.
use super::codec::failure;
use super::transport::MAX_CATALOG_ACL_RESPONSE_BYTES;
use super::SourceAuthorityService;
use crate::codec::{invalid, required, route, time, wire_route, wire_time};
use meta_protocol::rpc as wire;
use meta_raft::replica::ReadDeadline;
use meta_raft::replica::ReadFailure;
use tonic::{Response, Status};

fn catalog_type_name(v: meta_protocol::source::catalog::CatalogType) -> &'static str {
    match v {
        meta_protocol::source::catalog::CatalogType::Internal => "INTERNAL",
        meta_protocol::source::catalog::CatalogType::Connector => "CONNECTOR",
        meta_protocol::source::catalog::CatalogType::Federation => "FEDERATION",
    }
}
fn catalog_state_name(v: meta_protocol::source::catalog::CatalogState) -> &'static str {
    match v {
        meta_protocol::source::catalog::CatalogState::Creating => "CREATING",
        meta_protocol::source::catalog::CatalogState::Active => "ACTIVE",
        meta_protocol::source::catalog::CatalogState::Degraded => "DEGRADED",
        meta_protocol::source::catalog::CatalogState::Suspended => "SUSPENDED",
        meta_protocol::source::catalog::CatalogState::Dropping => "DROPPING",
    }
}
fn deployment_use_name(v: meta_protocol::source::catalog::DeploymentUse) -> &'static str {
    match v {
        meta_protocol::source::catalog::DeploymentUse::Serving => "SERVING",
        meta_protocol::source::catalog::DeploymentUse::PrivateRetainedMetadata => {
            "PRIVATE_RETAINED_METADATA"
        }
    }
}
pub(super) fn file_acl_check(
    value: &wire::SourceFileAclCheck,
) -> Result<meta_raft::replica::FileAclCheck, Status> {
    let privilege = value.privilege.clone();
    if privilege.is_empty() || privilege.len() > 1024 || privilege.contains('\0') {
        return Err(invalid("exact file ACL privilege"));
    }
    let object = match value.object {
        1 => meta_raft::replica::FileAclObject::Volume,
        2 => meta_raft::replica::FileAclObject::Stage,
        3 => meta_raft::replica::FileAclObject::StorageProfile,
        _ => return Err(invalid("exact file ACL object kind")),
    };
    let check = meta_raft::replica::FileAclCheck {
        privilege,
        object,
        catalog: value.catalog.clone(),
        schema: value.schema.clone(),
        name: value.name.clone(),
    };
    check
        .validate()
        .map_err(|_| invalid("exact file ACL target"))?;
    Ok(check)
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadSourceCatalogAclRequest,
) -> Result<Response<wire::ReadSourceCatalogAclResponse>, Status> {
    use wire::read_source_catalog_acl_response::Result as R;

    let w = request;
    let absolute = time(required(w.absolute_deadline, "exact catalog ACL deadline")?)?;
    let target = route(required(w.route, "exact source route")?)?;
    let resolve_tenant = w.resolve_tenant_from_principal;
    if (resolve_tenant && !w.tenant.is_empty())
        || (!resolve_tenant
            && (w.tenant.is_empty() || w.tenant.len() > 1024 || w.tenant.contains('\0')))
        || w.principal.is_empty()
        || w.principal.len() > 1024
        || w.principal.contains('\0')
    {
        return Err(invalid("exact catalog ACL tenant/principal identity"));
    }
    if w.expected_authorization_revision == Some(0) {
        return Err(invalid("exact catalog ACL authorization revision"));
    }
    let has_metadata_target =
        w.privilege != 0 || !w.catalog.is_empty() || !w.schema.is_empty() || !w.table.is_empty();
    if w.execution_count_tenant.as_ref().is_some_and(|tenant| {
        !w.membership_only || tenant.is_empty() || tenant.len() > 1024 || tenant.contains('\0')
    }) {
        return Err(invalid("tenant execution count requires a membership projection"));
    }
    if w.membership_only && (!resolve_tenant || w.file_check.is_some() || has_metadata_target) {
        return Err(invalid(
            "membership projection requires an unqualified principal",
        ));
    }
    let file_check = if let Some(value) = w.file_check.as_ref() {
        if has_metadata_target {
            return Err(invalid("file ACL check cannot carry metadata target"));
        }
        Some(file_acl_check(value)?)
    } else {
        None
    };
    let privilege = match w.privilege {
        0 => None,
        1 => Some("SELECT"),
        2 => Some("SHOW_SCHEMAS"),
        3 => Some("SHOW_TABLES"),
        4 => Some("SHOW_COLUMNS"),
        _ => return Err(invalid("exact catalog ACL privilege")),
    };
    let metadata_check = match privilege {
        None => {
            if file_check.is_none() && has_metadata_target {
                return Err(invalid("catalog ACL list request carries target"));
            }
            None
        }
        Some(privilege) => {
            if w.catalog.is_empty()
                || w.catalog == "*"
                || w.catalog.len() > 1024
                || w.catalog.contains('\0')
                || w.schema == "*"
                || w.schema.len() > 1024
                || w.schema.contains('\0')
                || w.table == "*"
                || w.table.len() > 1024
                || w.table.contains('\0')
            {
                return Err(invalid("catalog ACL target catalog"));
            }
            let shape_ok = match w.privilege {
                1 => !(!w.table.is_empty() && w.schema.is_empty()),
                2 => w.schema.is_empty() && w.table.is_empty(),
                3 => !w.schema.is_empty() && w.table.is_empty(),
                4 => !w.schema.is_empty() && !w.table.is_empty(),
                _ => false,
            };
            if !shape_ok {
                return Err(invalid("catalog ACL target shape"));
            }
            Some(meta_raft::replica::CatalogAclCheck {
                privilege: privilege.into(),
                catalog: w.catalog.clone(),
                schema: (!w.schema.is_empty()).then(|| w.schema.clone()),
                table: (!w.table.is_empty()).then(|| w.table.clone()),
            })
        }
    };
    let expected = w.expected_authorization_revision;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        if w.membership_only {
            let v = service
                .root
                .read_tenant_membership(
                    target,
                    w.principal.clone(),
                    w.execution_count_tenant,
                    expected,
                    certificate,
                    d,
                    service.clock.clone(),
                )
                .await?;
            let (tenant, limits) = v.value.active.unzip();
            let observation = wire::SourceTenantMembershipObservation {
                route: Some(wire_route(v.route)),
                applied: Some(crate::codec::wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                observation_expires_at: Some(wire_time(v.expires_at)),
                authorization_revision: v.value.authorization_revision,
                principal: w.principal,
                active_execution_count: v.value.active_execution_count,
                tenant,
                max_concurrent_queries: limits.map(|l| l.max_concurrent_queries),
                max_queued_queries: limits.map(|l| l.max_queued_queries),
                max_daily_query_count: limits.map(|l| l.max_daily_query_count),
                max_daily_scan_bytes: limits.map(|l| l.max_daily_scan_bytes),
            };
            return publish(service, R::Membership(observation), v.publication);
        }
        let tenant = (!resolve_tenant).then(|| w.tenant.clone());
        let v = if file_check.is_some() {
            service
                .root
                .read_file_acl(
                    target.clone(),
                    tenant,
                    w.principal.clone(),
                    file_check,
                    expected,
                    certificate,
                    d,
                    service.clock.clone(),
                )
                .await?
        } else {
            service
                .root
                .read_catalog_acl(
                    target.clone(),
                    tenant,
                    w.principal.clone(),
                    metadata_check,
                    expected,
                    certificate,
                    d,
                    service.clock.clone(),
                )
                .await?
        };
        let value = &v.value;
        let role_grants = value
            .role_grants
            .iter()
            .map(|r| wire::SourceCatalogAclRole {
                role: r.role.clone(),
                grants: r
                    .grants
                    .iter()
                    .map(|g| wire::SourceCatalogAclGrant {
                        id: g.id,
                        privilege: g.privilege.clone(),
                        object_type: g.object_type.clone(),
                        catalog: g.catalog.clone(),
                        schema: g.schema.clone(),
                        table: g.table.clone(),
                        column: g.column.clone(),
                        with_grant_option: g.with_grant_option,
                        cascade_revoke: g.cascade_revoke,
                        granted_by: g.granted_by.clone(),
                        granted_at: Some(wire_time(g.granted_at)),
                        parent_grant_id: g.parent_grant_id,
                    })
                    .collect(),
            })
            .collect();
        let catalogs = value
            .catalogs
            .iter()
            .map(|descriptor| {
                Ok(wire::SourceCatalogAclCatalog {
                    catalog_name: descriptor.name.clone(),
                    catalog_incarnation: descriptor.incarnation.clone(),
                    descriptor_revision: descriptor.revision,
                    descriptor_sha256: descriptor
                        .commitment()
                        .map_err(|_| ReadFailure::Unavailable)?
                        .to_vec(),
                    provider: descriptor.provider.clone(),
                    catalog_type: catalog_type_name(descriptor.catalog_type).into(),
                    catalog_state: catalog_state_name(descriptor.state).into(),
                    deployment_use: deployment_use_name(descriptor.deployment_use).into(),
                    allowed_tenants: descriptor.allowed_tenants.clone(),
                })
            })
            .collect::<Result<Vec<_>, ReadFailure>>()?;
        let observation = wire::SourceCatalogAclObservation {
            route: Some(wire_route(v.route)),
            applied: Some(crate::codec::wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            authorization_revision: value.authorization_revision,
            tenant: value.tenant.tenant.clone(),
            principal: value.membership.principal.clone(),
            tenant_active: value.tenant.active,
            allowed_catalogs: value.tenant.allowed_catalogs.clone(),
            allowed_schemas: value.tenant.allowed_schemas.clone(),
            membership_role: value.membership.role.clone(),
            direct_roles: value.direct_roles.roles.clone(),
            role_grants,
            catalogs,
            checked: value.checked,
            authorized: value.authorized,
        };
        publish(service, R::Observation(observation), v.publication)
    }
    .await
    .unwrap_or_else(|e| wire::ReadSourceCatalogAclResponse {
        result: Some(R::Unavailable(failure(e))),
    });
    Ok(Response::new(result))
}

fn publish(
    service: &SourceAuthorityService,
    result: wire::read_source_catalog_acl_response::Result,
    publication: meta_raft::replica::ReadPublication,
) -> Result<wire::ReadSourceCatalogAclResponse, ReadFailure> {
    let response = wire::ReadSourceCatalogAclResponse {
        result: Some(result),
    };
    if prost::Message::encoded_len(&response) > MAX_CATALOG_ACL_RESPONSE_BYTES {
        return Err(ReadFailure::Unavailable);
    }
    publication.check(service.clock.as_ref())?;
    Ok(response)
}
