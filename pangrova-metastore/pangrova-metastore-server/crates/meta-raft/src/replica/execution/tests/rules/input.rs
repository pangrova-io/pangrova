// SPDX-License-Identifier: Apache-2.0
//! One signed metadata object is not a native file-membership proof.
use super::*;
use meta_protocol::{
    managed::iceberg::{
        IcebergInput, IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose,
    },
    object::ImmutableObjectRef,
    source::acl::{IcebergReadPolicy, ReadColumn, TableIdentity},
};
use meta_state_machine::source::{read_iceberg_input, IcebergInputContext};

pub(super) fn sign_policy(page: &mut SourceBootstrapImportPage) {
    let roles = page
        .rows
        .iter()
        .find_map(|row| match row {
            Cell::Acl(AclCell::DirectRoles(r)) if r.principal == "alice" => Some(r.roles.clone()),
            _ => None,
        })
        .unwrap();
    let rev = page
        .rows
        .iter()
        .find_map(|row| match row {
            Cell::Acl(AclCell::AuthorizationRevision(r)) => Some(*r),
            _ => None,
        })
        .unwrap();
    let original = IcebergReadPolicy {
        table: TableIdentity {
            tenant: "tenant-a".into(),
            catalog: "warehouse".into(),
            schema: "raw".into(),
            table: "events".into(),
        },
        catalog_incarnation: "iceberg-inc".into(),
        table_uuid: [17; 16],
        principal: "alice".into(),
        authorization_revision: rev,
        direct_roles: roles,
        head_revision: 1,
        metadata_location: "s3://bucket/warehouse/17/metadata/1.json".into(),
        snapshot_id: 91,
        metadata: ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [23; 32],
            object_key: "warehouse/17/metadata/1.json".into(),
            version_id: "metadata-17".into(),
            size_bytes: 380,
            content_sha256: [27; 32],
        },
        row_filter: None,
        columns: vec![ReadColumn {
            field_id: 1,
            name: "id".into(),
            readable: true,
            mask: None,
        }],
    };
    page.rows
        .push(Cell::Acl(AclCell::IcebergRead(Box::new(original))));
}

pub(super) struct Discovery<'a> {
    pub db: &'a GroupDb,
    pub route: &'a MetaScopeRoute,
    pub member: MembershipLimits,
    pub limits: ApplyLimits,
}

impl Discovery<'_> {
    fn observe(
        &self,
        f: &QualifiedExecutionFixture,
        request: &IcebergInputRequest,
    ) -> Option<IcebergInput> {
        let db = self.db;
        let transport =
            transport_for_fixture(db, f, RootActorRole::Coordinator, self.route, f.certificate);
        let applied =
            PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let membership = PersistedStoredMembership::decode(
            &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            self.member,
        )
        .unwrap();
        read_iceberg_input(
            &db.read_view().unwrap(),
            generation(db),
            applied,
            membership,
            self.limits,
            &IcebergInputContext {
                source_route: self.route,
                transport: &transport,
                now: time(&f.root, 5),
                provider: &rustls::crypto::aws_lc_rs::default_provider(),
            },
            request,
        )
        .unwrap()
    }

    pub(super) fn inspect(
        &self,
        f: &QualifiedExecutionFixture,
        scope: &QualityScope,
        denied: bool,
    ) -> Option<IcebergInputRequest> {
        let t = &scope.target;
        let mut request = IcebergInputRequest {
            tenant: t.tenant.clone(),
            principal: scope.principal.clone(),
            authorization_revision: scope.authorization_revision,
            catalog: t.catalog.clone(),
            catalog_incarnation: t.catalog_incarnation.clone(),
            catalog_revision: scope.catalog_revision,
            schema: t.schema.clone(),
            table: t.table.clone(),
            table_uuid: None,
            snapshot: None,
            purpose: IcebergReadPurpose::Select,
        };
        let read = self.observe(f, &request);
        if denied {
            assert_eq!(read, None);
            return None;
        }
        let found = read.unwrap();
        assert_eq!(found.provenance, IcebergInputProvenance::SignedMetadata);
        assert_eq!(found.table.table_uuid, t.table_uuid);
        assert_eq!(found.policy.metadata.version_id, "metadata-17");
        assert_eq!(found.snapshot.snapshot_id, 91);
        assert_eq!(found.policy.columns[0].name, "id");
        request.table_uuid = Some(found.table.table_uuid);
        request.snapshot = Some(found.snapshot.clone());
        assert_eq!(self.observe(f, &request), Some(found));
        for change in 0..8 {
            let mut stale = request.clone();
            match change {
                0 => stale.table_uuid = Some([18; 16]),
                1 => stale.snapshot.as_mut().unwrap().head_sha256[0] ^= 1,
                2 => stale.snapshot.as_mut().unwrap().head_revision += 1,
                3 => stale.snapshot.as_mut().unwrap().snapshot_id += 1,
                4 => stale.catalog_revision += 1,
                5 => stale.authorization_revision += 1,
                6 => stale.catalog_incarnation.push('x'),
                _ => stale.principal = "bob".into(),
            }
            assert!(self.observe(f, &stale).is_none());
        }
        Some(request)
    }

    pub(super) async fn borrow(
        &self,
        sm: &mut RaftReplica,
        f: &mut QualifiedExecutionFixture,
        run: &QualityResultRequest,
        mut request: IcebergInputRequest,
    ) {
        let action = ExecutionAction::AcquireQualityRead {
            parent_execution_id: run.owner.execution_id.clone(),
            parent_fencing_token: run.owner.fence,
            tenant_id: request.tenant.clone(),
            lease_millis: 10_000,
        };
        let response = f
            .operation(self.db, sm, b"read-metadata", "read-child", action, 5, 12)
            .await;
        let TypedResponse::ExecutionOwner(receipt) = response else {
            panic!("{response:?}")
        };
        let ExecutionOwnerOutcome::Anchor { anchor, .. } = receipt.outcome else {
            panic!()
        };
        request.purpose = IcebergReadPurpose::Quality {
            parent: run.owner.clone(),
            acceptance_sha256: run.acceptance_sha256,
            child_execution_id: anchor.execution_id,
            child_token: anchor.fencing_token,
            rule_id: run.rule_id,
            rule_revision: run.rule_id,
        };
        let found = self.observe(f, &request).unwrap();
        assert_eq!(Some(found.snapshot.clone()), request.snapshot);
        assert!(found.valid_through <= anchor.expires_at);
        snapshot(sm, f).await;
        assert_eq!(self.observe(f, &request), Some(found));
        for change in 0..6 {
            let mut stale = request.clone();
            let IcebergReadPurpose::Quality {
                child_execution_id,
                child_token,
                acceptance_sha256,
                parent,
                rule_id,
                rule_revision,
            } = &mut stale.purpose
            else {
                unreachable!()
            };
            match change {
                0 => child_execution_id.push('x'),
                1 => *child_token += 1,
                2 => acceptance_sha256[0] ^= 1,
                3 => parent.fence -= 1,
                4 => *rule_id -= 1,
                _ => *rule_revision += 1,
            }
            assert!(self.observe(f, &stale).is_none());
        }
    }
}
