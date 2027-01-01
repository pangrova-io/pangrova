//! The no-JDBC SQL host imports these exact grants alongside the signed catalog ACL rows.
use super::{
    hex, AclCell, GrantChildren, InstantValue, OriginalGrant, RoleGrants, SourceBootstrapCell,
};

#[test]
fn embedding_model_grants_match_java_signed_roster() {
    let mut rows = Vec::new();
    let mut grants = Vec::new();
    for (id, privilege, object_type, name) in [
        (2, "ALL", "CATALOG", "lake"),
        (3, "MANAGE_MODEL", "MODEL", "local_all_minilm"),
        (4, "USAGE_MODEL", "MODEL", "local_all_minilm"),
    ] {
        grants.push(OriginalGrant {
            id,
            privilege: privilege.into(),
            object_type: object_type.into(),
            catalog: Some(name.into()),
            schema: None,
            table: None,
            column: None,
            with_grant_option: false,
            cascade_revoke: false,
            granted_by: Some("admin".into()),
            granted_at: InstantValue {
                epoch_second: 1_700_000_000,
                nano: 0,
            },
            parent_grant_id: None,
        });
        if id != 2 {
            rows.push(AclCell::GrantChildren(GrantChildren {
                parent: id,
                children: Vec::new(),
            }));
        }
    }
    rows.push(AclCell::RoleGrants(RoleGrants {
        role: "ddl".into(),
        grants,
    }));
    let vectors = include_str!(
        "../../../../../../pangrova-metastore-client/src/test/resources/bootstrap/embedding-model.hex"
    );
    assert_eq!(rows.len(), vectors.lines().count());
    for (row, expected) in rows.into_iter().zip(vectors.lines()) {
        let (key, value) = SourceBootstrapCell::Acl(row).encode_selected(1, 1).unwrap();
        assert_eq!(format!("{} {}", hex(&key[9..]), hex(&value)), expected);
    }
}
