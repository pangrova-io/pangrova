use crate::source::acl::*;

#[test]
fn complete_parent_rosters_preserve_unselected_grants_and_reject_missing_edges() {
    let actor = "owner";
    let when = InstantValue {
        epoch_second: 1,
        nano: 0,
    };
    let table = TableIdentity {
        tenant: "tenant".into(),
        catalog: "lake".into(),
        schema: "raw".into(),
        table: "data".into(),
    };
    let grant = |id, privilege: &str, parent_grant_id| OriginalGrant {
        id,
        privilege: privilege.into(),
        object_type: "TABLE".into(),
        catalog: Some(table.catalog.clone()),
        schema: Some(table.schema.clone()),
        table: Some(table.table.clone()),
        column: None,
        with_grant_option: false,
        cascade_revoke: false,
        granted_by: Some(actor.into()),
        granted_at: when,
        parent_grant_id,
    };
    let tenant = TenantAuthority {
        tenant: table.tenant.clone(),
        active: true,
        allowed_catalogs: vec![],
        allowed_schemas: vec![],
        query_limits: TenantQueryLimits {
            max_concurrent_queries: 32,
            max_queued_queries: 64,
            max_daily_query_count: 10_000,
            max_daily_scan_bytes: 1_099_511_627_776,
        },
    };
    let membership = TenantMembership {
        tenant: table.tenant.clone(),
        principal: actor.into(),
        role: "member".into(),
    };
    let direct = DirectRoleAssignments {
        principal: actor.into(),
        roles: vec!["owners".into()],
    };
    let owner = RoleGrants {
        role: "owners".into(),
        grants: vec![grant(1, "OWNER", None)],
    };
    let roles = [&owner];
    let acl = CurrentAcl {
        tenant: &tenant,
        membership: &membership,
        direct_roles: &direct,
        role_grants: &roles,
    };
    for (count, parent_count) in [(4_096usize, 1usize), (4_096, 256)] {
        let mut parents: Vec<_> = (0..parent_count)
            .map(|i| GrantChildren {
                parent: i as u64 + 2,
                children: vec![],
            })
            .collect();
        let mut target = RoleGrants {
            role: "readwrite".into(),
            grants: vec![],
        };
        let mut children = vec![];
        let mut expected_role = vec![];
        let mut expected_parents = parents.clone();
        for i in 0..count {
            let id = 10_000 + i as u64;
            let ordinal = i % parent_count;
            let selected = i % 7 != 0;
            let g = grant(
                id,
                if selected { "INSERT" } else { "SELECT" },
                Some(parents[ordinal].parent),
            );
            parents[ordinal].children.push(id);
            if selected {
                children.push(GrantChildren {
                    parent: id,
                    children: vec![],
                });
            } else {
                expected_role.push(g.clone());
                expected_parents[ordinal].children.push(id);
            }
            target.grants.push(g);
        }
        let plan = acl
            .plan_revoke_insert(actor, &table, &target, &children, &parents)
            .unwrap();
        assert_eq!(plan.role.role, target.role);
        assert_eq!(plan.role.grants, expected_role);
        assert_eq!(
            plan.removed_grants,
            children.iter().map(|g| g.parent).collect::<Vec<_>>()
        );
        assert_eq!(plan.parent_updates, expected_parents);
        // A disjoint legitimate sibling must not mask an absent selected edge.
        let pristine = parents.clone();
        let removed = children[children.len() / 2].parent;
        let p = &mut parents[(removed as usize - 10_000) % parent_count].children;
        let pos = p.binary_search(&removed).unwrap();
        p.remove(pos);
        assert!(matches!(
            acl.plan_revoke_insert(actor, &table, &target, &children, &parents),
            Err(CodecError::Inconsistent)
        ));
        // RESTRICT: a selected grant with a child never becomes a terminal grant.
        children[0].children.push(20_000);
        assert!(matches!(
            acl.plan_revoke_insert(actor, &table, &target, &children, &pristine),
            Err(CodecError::Inconsistent)
        ));
    }
}

#[test]
fn metadata_visibility_uses_exact_privilege_hierarchy_wildcards_and_tenant_scope() {
    let when = InstantValue {
        epoch_second: 1,
        nano: 0,
    };
    let grant = |id,
                 privilege: &str,
                 object_type: &str,
                 catalog: Option<&str>,
                 schema: Option<&str>,
                 table: Option<&str>,
                 column: Option<&str>| OriginalGrant {
        id,
        privilege: privilege.into(),
        object_type: object_type.into(),
        catalog: catalog.map(str::to_owned),
        schema: schema.map(str::to_owned),
        table: table.map(str::to_owned),
        column: column.map(str::to_owned),
        with_grant_option: false,
        cascade_revoke: false,
        granted_by: Some("owner".into()),
        granted_at: when,
        parent_grant_id: None,
    };
    let tenant = TenantAuthority {
        tenant: "tenant-a".into(),
        active: true,
        allowed_catalogs: vec!["lake".into()],
        allowed_schemas: vec!["raw".into()],
        query_limits: TenantQueryLimits {
            max_concurrent_queries: 32,
            max_queued_queries: 64,
            max_daily_query_count: 10_000,
            max_daily_scan_bytes: 1_099_511_627_776,
        },
    };
    let membership = TenantMembership {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        role: "member".into(),
    };
    let direct = DirectRoleAssignments {
        principal: "alice".into(),
        roles: vec!["reader".into()],
    };
    let role = RoleGrants {
        role: "reader".into(),
        grants: vec![
            grant(
                1,
                "SELECT",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
            grant(2, "SHOW_SCHEMAS", "CATALOG", Some("lake"), None, None, None),
            grant(
                3,
                "SHOW_TABLES",
                "SCHEMA",
                Some("lake"),
                Some("raw"),
                None,
                None,
            ),
            grant(
                4,
                "SHOW_COLUMNS",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
            grant(
                5,
                "INSERT",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
            grant(
                6,
                "SELECT",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                Some("secret"),
            ),
            grant(
                7,
                "SELECT",
                "STORAGE_PROFILE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
        ],
    };
    let roles = [&role];
    let acl = CurrentAcl {
        tenant: &tenant,
        membership: &membership,
        direct_roles: &direct,
        role_grants: &roles,
    };
    // Table SELECT is exact; catalog/schema SELECT needs wildcard schema/table.
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_ok());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("other"),
            "SELECT"
        )
        .is_err());
    assert!(acl
        .require_metadata("alice", "tenant-a", "lake", Some("raw"), None, "SELECT")
        .is_err());
    assert!(acl
        .require_metadata("alice", "tenant-a", "lake", None, None, "SELECT")
        .is_err());
    // Exact original privileges do not collapse into one another.
    assert!(acl
        .require_metadata("alice", "tenant-a", "lake", None, None, "SHOW_SCHEMAS")
        .is_ok());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            None,
            "SHOW_TABLES"
        )
        .is_ok());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SHOW_COLUMNS"
        )
        .is_ok());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SHOW_TABLES"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SHOW_SCHEMAS"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_ok());
    // INSERT grant, column-scoped SELECT and storage-profile grant never satisfy table metadata visibility.
    let narrow = RoleGrants {
        role: "reader".into(),
        grants: vec![
            grant(
                1,
                "INSERT",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
            grant(
                2,
                "SELECT",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                Some("secret"),
            ),
            grant(
                3,
                "SELECT",
                "STORAGE_PROFILE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
        ],
    };
    let narrow_roles = [&narrow];
    let narrow_acl = CurrentAcl {
        tenant: &tenant,
        membership: &membership,
        direct_roles: &direct,
        role_grants: &narrow_roles,
    };
    assert!(narrow_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    assert!(narrow_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SHOW_COLUMNS"
        )
        .is_err());
    // OWNER and ALL imply every specific metadata privilege; ALL only matches wildcard scope.
    let wildcard = RoleGrants {
        role: "reader".into(),
        grants: vec![grant(1, "ALL", "CATALOG", Some("*"), None, None, None)],
    };
    let wildcard_roles = [&wildcard];
    let all_acl = CurrentAcl {
        tenant: &tenant,
        membership: &membership,
        direct_roles: &direct,
        role_grants: &wildcard_roles,
    };
    assert!(all_acl
        .require_metadata("alice", "tenant-a", "lake", None, None, "SHOW_SCHEMAS")
        .is_ok());
    assert!(all_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            None,
            "SHOW_TABLES"
        )
        .is_ok());
    assert!(all_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SHOW_COLUMNS"
        )
        .is_ok());
    assert!(all_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_ok());
    assert!(all_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SHOW_TABLES"
        )
        .is_err());
    assert!(all_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            None,
            "SHOW_COLUMNS"
        )
        .is_err());
    assert!(all_acl
        .require_metadata("alice", "tenant-a", "lake", None, None, "SELECT")
        .is_ok());
    // Tenant allowlists and active membership are mandatory; foreign targets never default-allow.
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "other",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("private"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-b",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "bob",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    let mut inactive = tenant.clone();
    inactive.active = false;
    let inactive_acl = CurrentAcl {
        tenant: &inactive,
        membership: &membership,
        direct_roles: &direct,
        role_grants: &roles,
    };
    assert!(inactive_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    let missing_grants: Vec<&RoleGrants> = vec![];
    let missing = CurrentAcl {
        tenant: &tenant,
        membership: &membership,
        direct_roles: &direct,
        role_grants: &missing_grants,
    };
    assert!(missing
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    let duplicate = RoleGrants {
        role: "reader".into(),
        grants: vec![
            grant(
                1,
                "SELECT",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
            grant(
                1,
                "SHOW_COLUMNS",
                "TABLE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
        ],
    };
    let duplicate_roles = [&duplicate];
    let duplicate_acl = CurrentAcl {
        tenant: &tenant,
        membership: &membership,
        direct_roles: &direct,
        role_grants: &duplicate_roles,
    };
    assert!(duplicate_acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("events"),
            "INSERT"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "",
            Some("raw"),
            Some("events"),
            "SELECT"
        )
        .is_err());
    assert!(acl
        .require_metadata(
            "alice",
            "tenant-a",
            "lake",
            Some("raw"),
            Some("*"),
            "SELECT"
        )
        .is_err());
}
