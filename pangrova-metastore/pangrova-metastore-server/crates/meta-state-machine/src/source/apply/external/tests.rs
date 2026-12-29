// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    source::{snapshot::SourceSnapshotContext, tests::source_test_db},
    ApplyLimits,
};
use meta_protocol::{
    command::InstantValue,
    source::{
        acl::TableIdentity,
        external::*,
        file::declaration::ExternalSnapshot,
        publication::{validate_source_relative_record, DdlExecutionOwner},
    },
    storage::{PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{BatchLimits, CommitOutcome};

fn original(id: u8) -> Intent {
    let page = Page {
        id: [id; 16],
        ordinal: 0,
        bytes: vec![8; 3],
        next: [0; 32],
    };
    Intent {
        owner: DdlExecutionOwner {
            execution_id: "run".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "process".into(),
            fence: 3,
            coordinator_certificate_sha256: [1; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [2; 32],
        principal: "alice".into(),
        authorization_revision: 5,
        original: Original {
            target: Target {
                table: TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "lake".into(),
                    schema: "raw".into(),
                    table: "orders".into(),
                },
                incarnation: "deployment".into(),
                revision: 4,
            },
            snapshot: ExternalSnapshot {
                tenant: "tenant".into(),
                dataset_uri: "s3://bucket/orders".into(),
                manifest_path: "_versions/7.manifest".into(),
                version: 7,
                manifest_sha256: [3; 32],
                schema_sha256: [4; 32],
            },
            size: 3,
            first: page.digest(RegistrationFormat::Lance).unwrap(),
            id: page.id,
        },
        page: Some(page),
    }
}

const CUT: PersistedLogId = PersistedLogId {
    term: 1,
    node_id: 1,
    index: 10,
};
fn selected<'a, 'b>(view: &'a ReadView<'b>) -> Selected<'a, 'b> {
    Selected::at_prior(
        view,
        2,
        CUT,
        PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: vec![vec![1]],
                nodes: vec![(1, "node:1".into())],
            },
        },
        ApplyLimits {
            max_anchors: 10,
            max_receipt_bytes: 32768,
            scan_records: 64,
            scan_bytes: 1024 * 1024,
        },
    )
}
fn batch(view: &ReadView<'_>, limits: BatchLimits, intent: &Intent, cut: u64) -> AtomicBatch {
    let mut select = selected(view);
    let changes = plan(&mut select, intent, cut).ok().unwrap();
    let mut batch = AtomicBatch::new(limits);
    select.compare(&mut batch).unwrap();
    for change in changes {
        match change {
            Change::Put(key, value) => batch.put(Family::State, &key, &value).unwrap(),
            Change::Delete(key) => batch.delete(Family::State, &key).unwrap(),
        }
    }
    batch
}
#[test]
fn external_registration_statement_and_page_chain_bind_every_original() {
    let first = original(6);
    let intent = SourceIntent::External(Box::new(first.clone()));
    assert_eq!(
        SourceIntent::decode_body(57, &intent.encode_body().unwrap()).unwrap(),
        intent
    );
    intent
        .require_outcome(&SourceOutcome::External(first.outcome().unwrap()))
        .unwrap();
    assert!(intent
        .require_outcome(&SourceOutcome::External([8; 32]))
        .is_err());
    assert_eq!(
        published::hex(&first.statement_sha256().unwrap()),
        "3a45919ac435111a6f7af73e904a711faa4d4d30e821141d6b9f013d269c8f4a"
    );
    assert_eq!(
        published::hex(&first.original.digest().unwrap()),
        "ec811a81e1be5ba8361d9309053f82175c343efe85468b9087444b3a0adff2cd"
    );
    let mut forged = first.clone();
    forged.original.target.table.tenant = "other".into();
    assert!(forged.statement_sha256().is_err());
    let mut next = first.clone();
    next.page.as_mut().unwrap().ordinal = 1;
    let mut p = next.page.clone().unwrap();
    p.ordinal = 0;
    p.bytes = vec![9; PAGE_BYTES];
    p.next = next
        .page
        .as_ref()
        .unwrap()
        .digest(RegistrationFormat::Lance)
        .unwrap();
    next.original.size += PAGE_BYTES as u32;
    next.original.first = p.digest(RegistrationFormat::Lance).unwrap();
    let start = Intent {
        page: Some(p),
        ..next.clone()
    };
    assert_eq!(
        next.statement_sha256().unwrap(),
        start.statement_sha256().unwrap()
    );
    assert_ne!(next.operation_id().unwrap(), start.operation_id().unwrap());
    assert!(Header::advance(None, &next).is_err());
    let pending = Header::advance(None, &start).unwrap();
    assert!(!pending.active());
    let mut wrong = next.clone();
    wrong.principal = "mallory".into();
    assert!(Header::advance(Some(&pending), &wrong).is_err());
    let mut wrong = next.clone();
    wrong.page.as_mut().unwrap().bytes[0] ^= 1;
    assert!(Header::advance(Some(&pending), &wrong).is_err());
    let active = Header::advance(Some(&pending), &next).unwrap();
    assert!(active.active());
    assert!(Header::advance(Some(&active), &next).is_err());
}

#[test]
fn external_registration_unique_name_snapshot_links_and_stale_retirement() {
    let (root, db, limits) = source_test_db("external-registration");
    let a = original(1);
    let b = original(2);
    let binding = a.original.target.binding(2).unwrap();
    let header = record_key(2, &a.original.id, None).unwrap();
    let page = record_key(2, &a.original.id, Some(0)).unwrap();
    {
        let before = db.read_view().unwrap();
        let one = batch(&before, limits, &a, 6);
        let two = batch(&before, limits, &b, 6);
        assert_eq!(db.commit(one).unwrap(), CommitOutcome::Applied);
        assert_eq!(db.commit(two).unwrap(), CommitOutcome::CompareFailed);
        let view = db.read_view().unwrap();
        assert!(view
            .read(Family::State, &record_key(2, &b.original.id, None).unwrap())
            .unwrap()
            .is_none());
        let crypto = rustls::crypto::aws_lc_rs::default_provider();
        let mut snapshot = SourceSnapshotContext::new(
            &view,
            2,
            CUT,
            InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            &crypto,
            64,
            1024 * 1024,
        )
        .unwrap();
        for key in [&binding, &page] {
            let raw = view.read(Family::State, key).unwrap().unwrap();
            snapshot
                .check(&validate_source_relative_record(false, &key[9..], &raw).unwrap())
                .unwrap();
        }
        let original_binding = view.read(Family::State, &binding).unwrap().unwrap();
        let mut remove = a.clone();
        remove.page = None;
        assert_eq!(
            db.commit(batch(&view, limits, &remove, 7)).unwrap(),
            CommitOutcome::Applied
        );
        let view = db.read_view().unwrap();
        assert!(view.read(Family::State, &binding).unwrap().is_none());
        assert!(view.read(Family::State, &header).unwrap().is_some());
        assert!(plan(&mut selected(&view), &a, 8).is_err());
        assert_eq!(
            db.commit(batch(&view, limits, &b, 8)).unwrap(),
            CommitOutcome::Applied
        );
        let view = db.read_view().unwrap();
        assert!(plan(&mut selected(&view), &remove, 9).is_err());
        let mut snapshot = SourceSnapshotContext::new(
            &view,
            2,
            CUT,
            InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            &crypto,
            64,
            1024 * 1024,
        )
        .unwrap();
        assert!(snapshot
            .check(
                &validate_source_relative_record(false, &binding[9..], &original_binding).unwrap()
            )
            .is_err());
        let fresh = view.read(Family::State, &binding).unwrap().unwrap();
        assert_ne!(fresh, original_binding);
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn external_registration_read_grants_do_not_follow_new_registration_or_survive_revoke() {
    use crate::source::external::has_read_grant;
    use meta_protocol::source::acl::{
        Delegations, DirectRoleAssignments, OriginalGrant, RoleGrants,
    };
    let (root, db, limits) = source_test_db("external-registration-grants");
    let original = original(1);
    let mut replacement = original.clone();
    replacement.original.id = [2; 16];
    let mut role = Delegations::new("tenant", "reader");
    role.issued.push(OriginalGrant {
        id: 80,
        privilege: "SELECT".into(),
        object_type: "TABLE".into(),
        catalog: Some("lake".into()),
        schema: Some("raw".into()),
        table: Some("orders".into()),
        column: None,
        with_grant_option: false,
        cascade_revoke: false,
        granted_by: Some("manager".into()),
        granted_at: InstantValue {
            epoch_second: 1,
            nano: 0,
        },
        parent_grant_id: Some(1),
    });
    let local = AclCell::Delegations(role.clone());
    let mut first = batch(&db.read_view().unwrap(), limits, &original, 5);
    for cell in [
        AclCell::RoleGrants(RoleGrants {
            role: "reader".into(),
            grants: vec![],
        }),
        AclCell::DirectRoles(DirectRoleAssignments {
            principal: "alice".into(),
            roles: vec!["reader".into()],
        }),
        local.clone(),
    ] {
        first
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(6).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(db.commit(first).unwrap(), CommitOutcome::Applied);
    let observe = |principal: &str, intent: &Intent| {
        has_read_grant(
            &mut selected(&db.read_view().unwrap()),
            principal,
            &intent.original,
        )
        .unwrap()
    };
    assert!(!observe("alice", &original));
    role.external_reads.insert(
        80,
        (original.original.id, original.original.digest().unwrap()),
    );
    let key = local.identity().key(2).unwrap();
    let mut grant = AtomicBatch::new(limits);
    let applied = AclCell::Delegations(role);
    let encoded = applied.encode(7).unwrap();
    assert_eq!(AclCell::decode(&encoded).unwrap().1, applied);
    grant.put(Family::State, &key, &encoded).unwrap();
    assert_eq!(db.commit(grant).unwrap(), CommitOutcome::Applied);
    assert!(observe("alice", &original));
    assert!(!observe("mallory", &original));
    assert!(!observe("alice", &replacement));
    replacement.original.id = original.original.id;
    replacement.original.first[0] ^= 1;
    assert!(!observe("alice", &replacement));
    let mut retire = original.clone();
    retire.page = None;
    let change = batch(&db.read_view().unwrap(), limits, &retire, 8);
    assert_eq!(db.commit(change).unwrap(), CommitOutcome::Applied);
    let visible = selected(&db.read_view().unwrap())
        .effective_role("tenant", "reader")
        .unwrap()
        .unwrap();
    assert!(visible.grants.is_empty());
    let mut revoke = AtomicBatch::new(limits);
    revoke.delete(Family::State, &key).unwrap();
    assert_eq!(db.commit(revoke).unwrap(), CommitOutcome::Applied);
    assert!(!observe("alice", &original));
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

fn external_catalog(provider: &str) -> meta_protocol::source::catalog::CatalogDescriptor {
    use meta_protocol::{
        managed::format::ManagedNativeAuthority,
        object::{ImmutableObjectRef, ObjectProvider},
        source::catalog::{
            CatalogDescriptor, CatalogState, CatalogStorageContract, CatalogType, DeploymentUse,
            RoutePolicy,
        },
    };
    CatalogDescriptor {
        native_format_owner: Some(ManagedNativeAuthority::ExternalProvider),
        name: "lake".into(),
        catalog_type: CatalogType::Connector,
        provider: provider.into(),
        state: CatalogState::Active,
        deployment_use: DeploymentUse::Serving,
        incarnation: "deployment".into(),
        revision: 4,
        allowed_tenants: vec!["tenant".into()],
        storage: Some(CatalogStorageContract {
            provider: provider.into(),
            revision: 1,
            s3: RoutePolicy::RequireStandardBinding,
            oss: RoutePolicy::RequireStandardBinding,
            other: RoutePolicy::ValidateOnly,
        }),
        content: ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [0x22; 32],
            object_key: "private/config/descriptor".into(),
            version_id: "immutable-version".into(),
            size_bytes: 42,
            content_sha256: [0x33; 32],
        },
        configuration_fingerprint_sha256: [0x44; 32],
        verified_descriptor_receipt: [0x55; 32],
    }
}

#[test]
fn external_registration_native_format_binds_path_owner_pages_and_receipt() {
    use meta_protocol::managed::format::ManagedNativeAuthority;
    let lance = original(6);
    for (provider, path, other) in [
        ("iceberg", "metadata/v1.metadata.json", "paimon"),
        ("paimon", "snapshot/snapshot-7", "iceberg"),
    ] {
        let mut intent = lance.clone();
        intent.original.snapshot.manifest_path = path.into();
        let format = intent.original.format().unwrap();
        let page = intent.page.as_ref().unwrap();
        assert!(page
            .require(&intent.original, intent.original.first)
            .is_err());
        intent.original.first = page.digest(format).unwrap();
        let catalog = external_catalog(provider);
        intent.original.require_catalog(&catalog).unwrap();
        assert!(lance.original.require_catalog(&catalog).is_err());
        assert!(intent
            .original
            .require_catalog(&external_catalog(other))
            .is_err());
        let mut invalid = catalog.clone();
        invalid.native_format_owner = Some(ManagedNativeAuthority::InternalMetaManaged {
            namespace_id: b"owned".to_vec(),
        });
        assert!(intent.original.require_catalog(&invalid).is_err());
        invalid = catalog.clone();
        invalid.storage.as_mut().unwrap().s3 =
            meta_protocol::source::catalog::RoutePolicy::ValidateOnly;
        assert!(intent.original.require_catalog(&invalid).is_err());
        invalid = catalog.clone();
        invalid.allowed_tenants = vec!["other".into()];
        assert!(intent.original.require_catalog(&invalid).is_err());
        invalid = catalog.clone();
        invalid.revision += 1;
        assert!(intent.original.require_catalog(&invalid).is_err());
        let source = SourceIntent::External(Box::new(intent.clone()));
        assert_eq!(
            SourceIntent::decode_body(57, &source.encode_body().unwrap()).unwrap(),
            source
        );
        assert!(source
            .require_outcome(&SourceOutcome::External(lance.outcome().unwrap()))
            .is_err());
        let header = Header::advance(None, &intent).unwrap();
        assert!(header.active());
        let mut retired = intent.clone();
        retired.page = None;
        retired.original.id[0] ^= 1;
        assert!(Header::advance(Some(&header), &retired).is_err());
        retired.original.id = intent.original.id;
        assert!(!Header::advance(Some(&header), &retired).unwrap().active());
        let expected = if provider == "iceberg" {
            "5953830218f17388bb71c8123f496c751fb5536ae527b0ad5eef6ac28e0dbcce"
        } else {
            "9ea9517423483d469b9d22bb40e57161c87e10ecc8e69be5fa9cfa4dc6ed8b27"
        };
        assert_eq!(
            published::hex(&intent.statement_sha256().unwrap()),
            expected
        );
    }
}

#[test]
fn external_registration_rejects_aliases_and_wrong_snapshot_versions() {
    let mut intent = original(6);
    for path in [
        "snapshot/snapshot-8",
        "snapshot/snapshot-07",
        "snapshot/LATEST",
        "branch/main/snapshot/snapshot-7",
        "metadata/.metadata.json",
        "v1.metadata.json",
        "metadata/v1.metadata.json?key",
        "metadata/../v1.metadata.json",
        "metadata/sub/v1.metadata.json",
        "metadata/%2fescaped.metadata.json",
        "_versions/8.manifest",
        "_versions/07.manifest",
    ] {
        intent.original.snapshot.manifest_path = path.into();
        assert!(intent.original.encode().is_err(), "{path}");
    }
    intent.original.snapshot.manifest_path = "snapshot/snapshot-7".into();
    for root in [
        "file:///path",
        "s3://bucket/root/",
        "oss://bucket/..",
        "s3://bucket/root%20",
    ] {
        intent.original.snapshot.dataset_uri = root.into();
        assert!(intent.original.encode().is_err(), "{root}");
    }
}
