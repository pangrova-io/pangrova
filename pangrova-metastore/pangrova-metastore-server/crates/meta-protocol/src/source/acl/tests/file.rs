use crate::source::acl::*;

fn when() -> InstantValue {
    InstantValue {
        epoch_second: 1,
        nano: 0,
    }
}

fn grant(
    id: u64,
    privilege: &str,
    object_type: &str,
    catalog: Option<&str>,
    schema: Option<&str>,
    table: Option<&str>,
    column: Option<&str>,
) -> OriginalGrant {
    OriginalGrant {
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
        granted_at: when(),
        parent_grant_id: None,
    }
}

fn check(
    privilege: &str,
    object: FileAclObject,
    catalog: Option<&str>,
    schema: Option<&str>,
    name: Option<&str>,
) -> FileAclCheck {
    FileAclCheck {
        privilege: privilege.into(),
        object,
        catalog: catalog.map(str::to_owned),
        schema: schema.map(str::to_owned),
        name: name.map(str::to_owned),
    }
}

fn acl<'a>(
    tenant: &'a TenantAuthority,
    membership: &'a TenantMembership,
    roles: &'a DirectRoleAssignments,
    grants: &'a [&'a RoleGrants],
) -> CurrentAcl<'a> {
    CurrentAcl {
        tenant,
        membership,
        direct_roles: roles,
        role_grants: grants,
    }
}

#[test]
fn file_acl_checks_match_original_namespace_and_space_scope_rules() {
    let tenant = TenantAuthority {
        tenant: "tenant-a".into(),
        active: true,
        allowed_catalogs: vec!["lake".into()],
        allowed_schemas: vec!["raw".into()],
        max_concurrent_queries: 32,
    };
    let membership = TenantMembership {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        role: "member".into(),
    };
    let roles = DirectRoleAssignments {
        principal: "alice".into(),
        roles: vec!["reader".into()],
    };
    let role_grants = RoleGrants {
        role: "reader".into(),
        grants: vec![
            grant(
                1,
                "USAGE_STAGE",
                "STAGE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
            grant(
                2,
                "READ_STAGE",
                "SCHEMA",
                Some("lake"),
                Some("raw"),
                None,
                None,
            ),
            grant(
                3,
                "CREATE_STAGE",
                "SCHEMA",
                Some("lake"),
                Some("raw"),
                None,
                None,
            ),
            grant(
                4,
                "READ_VOLUME",
                "VOLUME",
                Some("lake"),
                Some("raw"),
                Some("vol"),
                None,
            ),
            grant(
                5,
                "CREATE_VOLUME",
                "CATALOG",
                Some("lake"),
                None,
                None,
                None,
            ),
            grant(
                6,
                "OWNER",
                "STAGE",
                Some("lake"),
                Some("raw"),
                Some("owned"),
                None,
            ),
            grant(
                7,
                "READ_STAGE",
                "STAGE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                Some("column"),
            ),
            grant(
                8,
                "READ_STAGE",
                "STAGE",
                Some("other"),
                Some("raw"),
                Some("events"),
                None,
            ),
            grant(
                9,
                "READ_STAGE",
                "STORAGE_PROFILE",
                Some("lake"),
                Some("raw"),
                Some("events"),
                None,
            ),
        ],
    };
    let grants = [&role_grants];
    let selected = acl(&tenant, &membership, &roles, &grants);

    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "USAGE_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("events")
            )
        )
        .is_ok());
    // SCHEMA namespace grants cascade to every stage inside that schema.
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("other")
            )
        )
        .is_ok());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "CREATE_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                None
            )
        )
        .is_ok());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_VOLUME",
                FileAclObject::Volume,
                Some("lake"),
                Some("raw"),
                Some("vol")
            )
        )
        .is_ok());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "CREATE_VOLUME",
                FileAclObject::Volume,
                Some("lake"),
                Some("raw"),
                None
            )
        )
        .is_ok());
    // A STAGE grant never authorizes a VOLUME and vice versa; isolate the
    // single segment kind so no namespace cascade can mask the boundary.
    let volume_only = RoleGrants {
        role: "reader".into(),
        grants: vec![grant(
            20,
            "READ_VOLUME",
            "VOLUME",
            Some("lake"),
            Some("raw"),
            Some("vol"),
            None,
        )],
    };
    let volume_grants = [&volume_only];
    let volume_acl = acl(&tenant, &membership, &roles, &volume_grants);
    assert!(volume_acl
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_VOLUME",
                FileAclObject::Volume,
                Some("lake"),
                Some("raw"),
                Some("vol")
            )
        )
        .is_ok());
    assert!(volume_acl
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("vol")
            )
        )
        .is_err());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_VOLUME",
                FileAclObject::Volume,
                Some("lake"),
                Some("raw"),
                Some("events")
            )
        )
        .is_err());
    // Column-scoped, foreign-catalog and storage-profile grants do not satisfy.
    let column_only = RoleGrants {
        role: "reader".into(),
        grants: vec![grant(
            21,
            "READ_STAGE",
            "STAGE",
            Some("lake"),
            Some("raw"),
            Some("events"),
            Some("column"),
        )],
    };
    let column_grants = [&column_only];
    let column_acl = acl(&tenant, &membership, &roles, &column_grants);
    assert!(column_acl
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("events")
            )
        )
        .is_err());
    let profile_only = RoleGrants {
        role: "reader".into(),
        grants: vec![grant(
            22,
            "READ_STAGE",
            "STORAGE_PROFILE",
            Some("lake"),
            Some("raw"),
            Some("events"),
            None,
        )],
    };
    let profile_grants = [&profile_only];
    let profile_acl = acl(&tenant, &membership, &roles, &profile_grants);
    assert!(profile_acl
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("events")
            )
        )
        .is_err());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STAGE",
                FileAclObject::Stage,
                Some("other"),
                Some("raw"),
                Some("events")
            )
        )
        .is_err());
    // OWNER satisfies stage management but explicit non-owner privilege does not.
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "OWNER",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("owned")
            )
        )
        .is_ok());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "OWNER",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("events")
            )
        )
        .is_err());
    // Tenant namespace allowlists remain mandatory.
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("hidden"),
                Some("events")
            )
        )
        .is_err());
    // Inactive tenants and missing membership never grant.
    let mut inactive = tenant.clone();
    inactive.active = false;
    let inactive_acl = acl(&inactive, &membership, &roles, &grants);
    assert!(inactive_acl
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "USAGE_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("events")
            )
        )
        .is_err());
    assert!(selected
        .require_file_acl(
            "bob",
            "tenant-a",
            &check(
                "USAGE_STAGE",
                FileAclObject::Stage,
                Some("lake"),
                Some("raw"),
                Some("events")
            )
        )
        .is_err());
}

#[test]
fn storage_profile_acl_checks_match_original_exact_object_type_and_view_rule() {
    let tenant = TenantAuthority {
        tenant: "tenant-a".into(),
        active: true,
        allowed_catalogs: vec![],
        allowed_schemas: vec![],
        max_concurrent_queries: 32,
    };
    let membership = TenantMembership {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        role: "member".into(),
    };
    let roles = DirectRoleAssignments {
        principal: "alice".into(),
        roles: vec!["reader".into()],
    };
    let role_grants = RoleGrants {
        role: "reader".into(),
        grants: vec![
            grant(
                1,
                "READ_STORAGE_PROFILE",
                "STORAGE_PROFILE",
                Some("media"),
                None,
                None,
                None,
            ),
            grant(
                2,
                "MANAGE_STORAGE_PROFILE",
                "STORAGE_PROFILE",
                Some("*"),
                None,
                None,
                None,
            ),
            grant(
                3,
                "VIEW_STORAGE_PROFILE",
                "STORAGE_PROFILE",
                Some("media"),
                Some("raw"),
                None,
                None,
            ),
            grant(
                4,
                "READ_STORAGE_PROFILE",
                "CATALOG",
                Some("media"),
                None,
                None,
                None,
            ),
        ],
    };
    let grants = [&role_grants];
    let selected = acl(&tenant, &membership, &roles, &grants);
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STORAGE_PROFILE",
                FileAclObject::StorageProfile,
                None,
                None,
                Some("media")
            )
        )
        .is_ok());
    // MANAGE_STORAGE_PROFILE satisfies VIEW_STORAGE_PROFILE exactly as the original provider.
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "VIEW_STORAGE_PROFILE",
                FileAclObject::StorageProfile,
                None,
                None,
                Some("other")
            )
        )
        .is_ok());
    // Invalid profile grant shapes (schema present, wrong object type) never satisfy.
    let malformed_profile = RoleGrants {
        role: "reader".into(),
        grants: vec![grant(
            20,
            "VIEW_STORAGE_PROFILE",
            "STORAGE_PROFILE",
            Some("media"),
            Some("raw"),
            None,
            None,
        )],
    };
    let malformed_grants = [&malformed_profile];
    let malformed_acl = acl(&tenant, &membership, &roles, &malformed_grants);
    assert!(malformed_acl
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "VIEW_STORAGE_PROFILE",
                FileAclObject::StorageProfile,
                None,
                None,
                Some("media")
            )
        )
        .is_err());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "READ_STORAGE_PROFILE",
                FileAclObject::StorageProfile,
                None,
                None,
                Some("other")
            )
        )
        .is_err());
    assert!(selected
        .require_file_acl(
            "alice",
            "tenant-a",
            &check(
                "MANAGE_STORAGE_PROFILE",
                FileAclObject::StorageProfile,
                None,
                None,
                Some("other")
            )
        )
        .is_ok());
}

#[test]
fn file_acl_check_shapes_reject_unbounded_or_mixed_targets() {
    for invalid in [
        check(
            "READ_STAGE",
            FileAclObject::Stage,
            None,
            Some("raw"),
            Some("events"),
        ),
        check(
            "READ_STAGE",
            FileAclObject::Stage,
            Some("lake"),
            None,
            Some("events"),
        ),
        check(
            "CREATE_STAGE",
            FileAclObject::Stage,
            Some("lake"),
            Some("raw"),
            Some("events"),
        ),
        check(
            "READ_STAGE",
            FileAclObject::Stage,
            Some("lake"),
            Some("raw"),
            None,
        ),
        check(
            "SELECT",
            FileAclObject::Stage,
            Some("lake"),
            Some("raw"),
            Some("events"),
        ),
        check(
            "READ_STAGE",
            FileAclObject::Volume,
            Some("lake"),
            Some("raw"),
            Some("events"),
        ),
        check(
            "READ_STORAGE_PROFILE",
            FileAclObject::StorageProfile,
            Some("lake"),
            None,
            Some("media"),
        ),
        check(
            "READ_STORAGE_PROFILE",
            FileAclObject::StorageProfile,
            None,
            None,
            None,
        ),
        check(
            "READ_STORAGE_PROFILE",
            FileAclObject::StorageProfile,
            None,
            None,
            Some("*"),
        ),
        check(
            "SELECT",
            FileAclObject::StorageProfile,
            None,
            None,
            Some("media"),
        ),
    ] {
        assert!(
            invalid.validate().is_err(),
            "unexpected valid file ACL check: {invalid:?}"
        );
    }
}

#[test]
fn membership_prefix_is_framed_and_disjoint_from_all_other_identities() {
    let prefix = source_membership_prefix(1, "ab").unwrap();
    let scope = source_acl_prefix(1).unwrap();
    assert_eq!(&prefix[scope.len()..], &[0, 0, 2, 0, 2, b'a', b'b']);
    let key = |g, principal: &str, tenant: &str| {
        AclIdentity::Membership(tenant.into(), principal.into())
            .key(g)
            .unwrap()
    };
    assert!(key(1, "ab", "c").starts_with(&prefix));
    assert!(key(1, "ab", "tenant-b").starts_with(&prefix));
    for other in [
        key(1, "a", "bc"),
        key(1, "abc", "d"),
        key(2, "ab", "c"),
        key(1, "c", "ab"),
    ] {
        assert!(!other.starts_with(&prefix));
    }
    for name in ["a".to_owned(), "z".repeat(MAX_TEXT)] {
        for identity in [
            AclIdentity::Tenant(name.clone()),
            AclIdentity::DirectRoles(name.clone()),
            AclIdentity::RoleGrants(name.clone()),
            AclIdentity::GrantChildren(1),
            AclIdentity::AuthorizationRevision,
        ] {
            let other = identity.key(1).unwrap();
            let suffix = other.strip_prefix(scope.as_slice()).unwrap();
            assert_ne!(&suffix[..2], &[0, 0]);
            assert_eq!(
                usize::from(u16::from_be_bytes([suffix[0], suffix[1]])),
                suffix.len() - 2
            );
        }
    }
    assert!(source_membership_prefix(0, "ab").is_err());
    for invalid in ["", " ", "a\0b", &"u".repeat(MAX_TEXT + 1)] {
        assert!(source_membership_prefix(1, invalid).is_err());
    }
}

#[test]
fn membership_import_and_snapshot_reconcile_the_same_relative_key() {
    use crate::{
        source::bootstrap::import::SourceBootstrapCell,
        source::policy::InitialSourceRoster,
        source::publication::{validate_source_relative_record, SourceRelativeValue},
    };
    let cell = AclCell::Membership(TenantMembership {
        tenant: "xyz".into(),
        principal: "ab".into(),
        role: "r".into(),
    });
    // The delivered cell stays tenant-first. Only its physical key is principal-first.
    assert_eq!(
        cell.payload().unwrap(),
        b"\x02\x00\x03xyz\x00\x02ab\x00\x01r"
    );
    let row = SourceBootstrapCell::Acl(cell.clone());
    let read = |generation, revision| {
        let (key, value) = row.encode_selected(generation, revision).unwrap();
        assert_eq!(key, cell.identity().key(generation).unwrap());
        assert_eq!(value, cell.encode(revision).unwrap());
        let mut prefix = source_membership_prefix(generation, "ab").unwrap();
        prefix.extend(b"\x00\x03xyz");
        assert_eq!(key, prefix);
        let mut roster = InitialSourceRoster::new();
        roster.observe(&key[9..], &value).unwrap();
        let selected = validate_source_relative_record(false, &key[9..], &value).unwrap();
        assert_eq!(selected.revision, revision);
        assert!(matches!(selected.value, SourceRelativeValue::Acl(v) if v==cell));
        let mut wrong = key[9..].to_vec();
        *wrong.last_mut().unwrap() ^= 1;
        assert!(validate_source_relative_record(false, &wrong, &value).is_err());
        roster.finish()
    };
    assert_eq!(read(1, 1), read(9, 11));
}

#[test]
fn tenant_query_limit_is_required_and_committed_by_the_java_bootstrap_roster() {
    use crate::source::{
        bootstrap::import::SourceBootstrapCell,
        policy::InitialSourceRoster,
        session::{SqlSessionCell, SqlTenantRoster},
    };
    let tenant = |max_concurrent_queries| {
        AclCell::Tenant(TenantAuthority {
            tenant: "tenant-a".into(),
            active: true,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
            max_concurrent_queries,
        })
    };
    for limit in [0, 32, i32::MAX as u32] {
        let cell = tenant(limit);
        assert_eq!(AclCell::decode(&cell.encode(1).unwrap()), Ok((1, cell)));
    }
    let overflow = i32::MAX as u32 + 1;
    assert_eq!(tenant(overflow).encode(1), Err(CodecError::Bounds));
    let envelope = |p: &[u8]| {
        storage::encode(
            Kind::SourceAcl,
            1,
            FEATURE_SOURCE_PUBLICATION,
            p,
            MAX_ACL_CELL_BYTES,
        )
        .unwrap()
    };
    let mut payload = tenant(0).payload().unwrap();
    payload.truncate(payload.len() - 4);
    assert_eq!(
        AclCell::decode(&envelope(&payload)),
        Err(CodecError::Truncated)
    );
    payload.extend(overflow.to_be_bytes());
    assert_eq!(
        AclCell::decode(&envelope(&payload)),
        Err(CodecError::Bounds)
    );

    // SourceBootstrapCodecTest.canonicalSourceBootstrapArtifactsMatchRustGolden
    let mut roster = InitialSourceRoster::new();
    for row in [
        SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(1)),
        SourceBootstrapCell::Acl(tenant(32)),
        SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
            SqlTenantRoster::empty("tenant-a").unwrap(),
        )),
    ] {
        let (key, raw) = row.encode_selected(1, 1).unwrap();
        roster.observe(&key[9..], &raw).unwrap();
    }
    let (hash, records, bytes) = roster.finish();
    assert_eq!((records, bytes), (3, 435));
    assert_eq!(
        meta_common::hex::encode_lower(&hash),
        "213b6edc7e86265ffd3b3c020ed5cbcfea82d4ce079cc42c5d7ddd7749af35ff"
    );
}
