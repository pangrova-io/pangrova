// SPDX-License-Identifier: Apache-2.0
//! One signed metadata object is not a native file-membership proof.
use super::*;
use meta_protocol::{
    managed::iceberg::{
        IcebergInput, IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose,
    },
    object::ImmutableObjectRef,
    source::acl::{
        IcebergReadMember, IcebergReadPolicy, IcebergReadRole, ReadColumn, TableIdentity,
    },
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
        members: [
            (IcebergReadRole::Data, "data/a.parquet"),
            (IcebergReadRole::ManifestList, "metadata/list.avro"),
            (IcebergReadRole::Manifest, "metadata/part.avro"),
        ]
        .into_iter()
        .map(|(role, key)| IcebergReadMember {
            role,
            revision: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [23; 32],
                object_key: format!("warehouse/17/{key}"),
                version_id: format!("file-{}", role as u8),
                size_bytes: 380,
                content_sha256: [role as u8; 32],
            },
        })
        .collect(),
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
        assert_eq!(found.policy.members.len(), 3);
        verify_read_task(&found, &request);
        let mut changed = found.policy.clone();
        changed.members[0].revision.version_id.push('x');
        assert_ne!(
            changed.roster_sha256().unwrap(),
            found.policy.roster_sha256().unwrap()
        );
        for mut policy in [changed, found.policy.clone()] {
            if policy == found.policy {
                policy.members.clear();
            }
            let header = meta_protocol::managed::iceberg::IcebergSnapshot::signed_metadata(
                &found.table,
                &policy,
            )
            .unwrap();
            assert_ne!(header, found.snapshot);
            let mut stale = request.clone();
            stale.snapshot = Some(header);
            assert!(self.observe(f, &stale).is_none());
        }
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
        let (op, child) = if run.scheduled_issuer.is_some() {
            ("scheduled-metadata", "scheduled-child")
        } else {
            ("read-metadata", "read-child")
        };
        let response = f
            .operation(self.db, sm, op.as_bytes(), child, action, 5, 12)
            .await;
        let TypedResponse::ExecutionOwner(receipt) = response else {
            panic!("{response:?}")
        };
        let ExecutionOwnerOutcome::Anchor { anchor, .. } = receipt.outcome else {
            panic!()
        };
        request.purpose = IcebergReadPurpose::Quality {
            parent: run.owner.clone(),
            write_commit_fingerprint: run.write_gate.as_ref().map(|v| v.commit_fingerprint),
            acceptance_sha256: run.acceptance_sha256,
            child_execution_id: anchor.execution_id,
            child_token: anchor.fencing_token,
            rule_id: run.rule_ids[0],
            rule_revision: run.rule_revision,
        };
        let found = self.observe(f, &request).unwrap();
        assert_eq!(Some(found.snapshot.clone()), request.snapshot);
        assert!(found.valid_through <= anchor.expires_at);
        snapshot(sm, f).await;
        assert_eq!(self.observe(f, &request), Some(found));
        for change in 0..7 {
            let mut stale = request.clone();
            let IcebergReadPurpose::Quality {
                child_execution_id,
                child_token,
                acceptance_sha256,
                parent,
                rule_id,
                rule_revision,
                write_commit_fingerprint,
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
                5 => *rule_revision += 1,
                _ => *write_commit_fingerprint = Some([99; 32]),
            }
            assert!(self.observe(f, &stale).is_none());
        }
    }
}

// Shared with IcebergReadTaskContractTest. The exact object selected by the Worker
// is only admissible when its complete signed roster has one data file and no deletes.
fn verify_read_task(found: &IcebergInput, request: &IcebergInputRequest) {
    use meta_protocol::managed::iceberg::IcebergTaskSelection;
    let task = IcebergTaskSelection {
        catalog: request.catalog.clone(),
        catalog_revision: request.catalog_revision,
        catalog_incarnation: request.catalog_incarnation.clone(),
        authorization_revision: request.authorization_revision,
        schema: request.schema.clone(),
        table: request.table.clone(),
        table_uuid: found.table.table_uuid,
        snapshot: found.snapshot.clone(),
        data_sha256: hex("e776416e434d3de1d4bd8b22dd4ec618cfcd235cab2614e2d85f69e529b2b7d0")
            .try_into()
            .unwrap(),
        roster_sha256: found.policy.roster_sha256().unwrap(),
    };
    assert!(task.admits(found));
    let replay = task
        .request(&request.tenant, &request.principal, false)
        .unwrap();
    assert_eq!(replay.table_uuid, Some(found.table.table_uuid));
    assert_eq!(replay.snapshot.as_ref(), Some(&found.snapshot));
    for change in 0..10 {
        let mut other = found.clone();
        let mut supplied = task.clone();
        match change {
            0 => other.policy.members[0].revision.version_id.push('x'),
            1 => other.policy.members.clear(),
            2 => other.policy.members[1].revision.content_sha256[0] ^= 1,
            3 => other.policy.row_filter = Some("id > 0".into()),
            4 => other.policy.columns[0].mask = Some("0".into()),
            5 => other.policy.columns[0].readable = false,
            6 => supplied.data_sha256[0] ^= 1,
            7 => supplied.roster_sha256[0] ^= 1,
            _ => {
                let mut another = other.policy.members[0].clone();
                another.revision.object_key.push('b');
                if change == 9 {
                    another.role = IcebergReadRole::Delete;
                }
                other.policy.members.insert(1, another);
                supplied.roster_sha256 = other.policy.roster_sha256().unwrap();
            }
        }
        assert!(!supplied.admits(&other));
    }
}
