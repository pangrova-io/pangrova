use meta_protocol as protocol;
#[path = "../../../../testing/source_actor.rs"]
mod source_actor;
use super::*;
use meta_protocol::command::AnchorReceipt;
use meta_protocol::source::acl::{
    DirectRoleAssignments, OriginalGrant, TenantAuthority, TenantMembership,
};
use meta_protocol::{
    object::{ImmutableObjectRef, ObjectProvider},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::acl::TableIdentity,
    source::publication::*,
};
use meta_protocol::{
    source::catalog::CatalogMutationIntent, source::policy::CatalogConfigProviderPolicy,
    source::session::SqlProperties,
};
use source_actor::test_transport_actor;
fn at(s: i64) -> InstantValue {
    InstantValue {
        epoch_second: s,
        nano: 0,
    }
}
fn route() -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 2,
    }
}
fn execution_route() -> MetaScopeRoute {
    let mut r = route();
    r.scope_id = meta_protocol::root::directory::EXECUTION_OWNER_SCOPE.to_vec();
    r
}
fn ddl_owner(query: &str) -> DdlExecutionOwner {
    DdlExecutionOwner {
        execution_id: query.into(),
        owner_id: "coord".into(),
        owner_incarnation: "inc".into(),
        fence: 3,
        coordinator_certificate_sha256: [25; 32],
        coordinator_enrollment_revision: 1,
    }
}
fn ddl_anchor(owner: &DdlExecutionOwner) -> AnchorState {
    AnchorState {
        shuffle_sealed: false,
        publication_revision: None,
        anchor: AnchorReceipt {
            execution_id: owner.execution_id.clone(),
            owner_id: owner.owner_id.clone(),
            owner_incarnation: owner.owner_incarnation.clone(),
            fencing_token: owner.fence,
            acquired_at: at(1),
            expires_at: at(200),
        },
        version: 1,
        recovery_drain_state: 0,
        retired: false,
        query_tenant: None,
        coordinator_work: None,
        quality_parent: None,
    }
}
fn table() -> TableIdentity {
    TableIdentity {
        tenant: "tenant".into(),
        catalog: "lake".into(),
        schema: "raw".into(),
        table: "events".into(),
    }
}
fn source() -> SourceIdentity {
    SourceIdentity {
        table: table(),
        table_id: "source-one".into(),
        dataset_uri: "s3://bucket/events".into(),
        generation: 1,
        deployment_incarnation: "catalog-inc".into(),
        deployment_revision: 2,
        exact_storage_scope_sha256: [7; 32],
    }
}
fn grant(id: u64, p: &str, parent: Option<u64>, by: &str) -> OriginalGrant {
    OriginalGrant {
        id,
        privilege: p.into(),
        object_type: "TABLE".into(),
        catalog: Some("lake".into()),
        schema: Some("raw".into()),
        table: Some("events".into()),
        column: None,
        with_grant_option: p == "OWNER",
        cascade_revoke: false,
        granted_by: Some(by.into()),
        granted_at: at(1),
        parent_grant_id: parent,
    }
}
struct OriginalSecurity {
    tenant: TenantAuthority,
    writer: TenantMembership,
    admin: TenantMembership,
    writer_roles: DirectRoleAssignments,
    admin_roles: DirectRoleAssignments,
    writer_grants: RoleGrants,
    admin_grants: RoleGrants,
    writer_children: GrantChildren,
    owner_children: GrantChildren,
}
impl OriginalSecurity {
    fn new() -> Self {
        Self {
            tenant: TenantAuthority {
                tenant: "tenant".into(),
                active: true,
                allowed_catalogs: vec!["lake".into()],
                allowed_schemas: vec!["raw".into()],
                query_limits: meta_protocol::source::acl::TenantQueryLimits {
                    max_concurrent_queries: 32,
                    max_queued_queries: 64,
                    max_daily_query_count: 10_000,
                    max_daily_scan_bytes: 1_099_511_627_776,
                },
            },
            writer: TenantMembership {
                tenant: "tenant".into(),
                principal: "writer".into(),
                role: "MEMBER".into(),
            },
            admin: TenantMembership {
                tenant: "tenant".into(),
                principal: "grant-owner".into(),
                role: "MEMBER".into(),
            },
            writer_roles: DirectRoleAssignments {
                principal: "writer".into(),
                roles: vec!["writer-role".into()],
            },
            admin_roles: DirectRoleAssignments {
                principal: "grant-owner".into(),
                roles: vec!["owner-role".into()],
            },
            writer_grants: RoleGrants {
                role: "writer-role".into(),
                grants: vec![grant(2, "INSERT", Some(1), "grant-owner")],
            },
            admin_grants: RoleGrants {
                role: "owner-role".into(),
                grants: vec![grant(1, "OWNER", None, "bootstrap")],
            },
            writer_children: GrantChildren {
                parent: 2,
                children: vec![],
            },
            owner_children: GrantChildren {
                parent: 1,
                children: vec![2],
            },
        }
    }
    fn writer_acl<'a>(&'a self, roles: &'a [&'a RoleGrants]) -> CurrentAcl<'a> {
        CurrentAcl {
            tenant: &self.tenant,
            membership: &self.writer,
            direct_roles: &self.writer_roles,
            role_grants: roles,
        }
    }
    fn admin_acl<'a>(&'a self, roles: &'a [&'a RoleGrants]) -> CurrentAcl<'a> {
        CurrentAcl {
            tenant: &self.tenant,
            membership: &self.admin,
            direct_roles: &self.admin_roles,
            role_grants: roles,
        }
    }
    fn revoke(&mut self, cmd: &SourceAuthorityCommand) -> SourceAuthorityReceipt {
        let owner = [&self.admin_grants];
        let children = [self.writer_children.clone()];
        let parents = [self.owner_children.clone()];
        let s = subject();
        let enrolled = issuer_enrollment();
        let root_route = issuer_root_route();
        let ddl = ddl_owner("revoke");
        let anchor = ddl_anchor(&ddl);
        let execution = execution_route();
        let actual = CurrentSourceRevoke {
            ddl_owner: CurrentDdlOwner {
                identity: &ddl,
                anchor: &anchor,
                execution_route: &execution,
            },
            route: &cmd.route,
            effective_at: at(10),
            activation_version: 1,
            subject: &s,
            current_issuer: issuer(&cmd.route, &s, &enrolled, &root_route),
            authorization_revision: 1,
            acl: self.admin_acl(&owner),
            target_role: &self.writer_grants,
            selected_children: &children,
            selected_parent_children: &parents,
        };
        let result = plan_revoke(&cmd, &actual, None, 10).unwrap();
        assert_eq!(result.removed_grant_child_cells, vec![2]);
        for v in result.acl_changes {
            match v {
                AclCell::RoleGrants(r) => self.writer_grants = r,
                AclCell::GrantChildren(c) => self.owner_children = c,
                AclCell::AuthorizationRevision(n) => assert_eq!(n, 2),
                _ => panic!("wrong original ACL mutation"),
            }
        }
        assert!(self.writer_grants.grants.is_empty());
        assert!(self.owner_children.children.is_empty());
        result.receipt
    }
}
fn command(intent: SourceIntent, operation: &[u8]) -> SourceAuthorityCommand {
    let route = route();
    let transport_actor = test_transport_actor(&intent, &route);
    let mut cmd = SourceAuthorityCommand {
        transport_actor,
        route,
        operation_id: operation.to_vec(),
        absolute_deadline: at(100),
        intent,
        intent_sha256: [0; 32],
        observed_at: at(10),
        activation_version: 1,
        archive_evidence: None,
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    cmd
}
struct OriginalSource {
    catalog: CatalogDescriptor,
    head: SourceHead,
    reservation: OriginalPublicationReservation,
    journal: OriginalWriteJournal,
    anchor: AnchorState,
    execution_route: MetaScopeRoute,
}
impl OriginalSource {
    fn new() -> Self {
        let source = source();
        let fp = [8; 32];
        let path = format!("_pangrova/prepared/{}.manifest", hex(&fp));
        let candidate = NativeAcceptedRoot {
            membership_id: fp,
            manifest_relative_path: path.clone(),
            manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [7; 32],
                object_key: format!("events/{path}"),
                version_id: "manifest-version-1".into(),
                size_bytes: 128,
                content_sha256: [9; 32],
            },
            extent_pack: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [7; 32],
                object_key: format!(
                    "events/_pangrova/blob-extents/{}/{}.bin",
                    hex(&fp),
                    hex(&[10; 32])
                ),
                version_id: "pack-version".into(),
                size_bytes: 256,
                content_sha256: [10; 32],
            },
            extent_root_sha256: [11; 32],
            extent_member_count: 4,
            extent_row_root_sha256: [41; 32],
            extent_data_bytes: 128,
            blob_field_id: 1,
            pack_index_sha256: [42; 32],
            pack_index_bytes: 32,
            parent_pack_sha256: None,
            version: 1,
            rows: 2,
            schema_sha256: [12; 32],
            semantic_schema_sha256: [43; 32],
            native_metadata_sha256: [13; 32],
        };
        Self {
            catalog: CatalogDescriptor {
                native_format_owner: None,
                name: "lake".into(),
                catalog_type: meta_protocol::source::catalog::CatalogType::Connector,
                provider: "lance".into(),
                state: meta_protocol::source::catalog::CatalogState::Active,
                deployment_use: meta_protocol::source::catalog::DeploymentUse::Serving,
                incarnation: "catalog-inc".into(),
                revision: 2,
                allowed_tenants: vec!["tenant".into()],
                storage: Some(meta_protocol::source::catalog::CatalogStorageContract {
                    provider: "lance".into(),
                    revision: 1,
                    s3: meta_protocol::source::catalog::RoutePolicy::RequireStandardBinding,
                    oss: meta_protocol::source::catalog::RoutePolicy::RequireStandardBinding,
                    other: meta_protocol::source::catalog::RoutePolicy::RequireStandardBinding,
                }),
                content: ImmutableObjectRef {
                    provider: ObjectProvider::S3,
                    scope_sha256: [20; 32],
                    object_key: "catalog/config".into(),
                    version_id: "config-version".into(),
                    size_bytes: 32,
                    content_sha256: [21; 32],
                },
                configuration_fingerprint_sha256: [44; 32],
                verified_descriptor_receipt: [22; 32],
            },
            head: SourceHead {
                source: source.clone(),
                head_revision: 1,
                version: 0,
                rows: 0,
                schema_sha256: [12; 32],
                ordinary: None,
                accepted: None,
            },
            reservation: OriginalPublicationReservation {
                source: source.clone(),
                execution_id: "write".into(),
                fingerprint: fp,
                base_head_revision: 1,
                base_version: 0,
                candidate,
                original_allocation_sha256: [23; 32],
                seal_receipt_sha256: [14; 32],
                elected_objects_sha256: [15; 32],
                original_preparation_sha256: [16; 32],
                original_source_hold_sha256: None,
                state: WriteState::Pending,
            },
            journal: OriginalWriteJournal {
                source,
                execution_id: "write".into(),
                principal: "writer".into(),
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fence: 3,
                fingerprint: fp,
                authorization_receipt_sha256: [17; 32],
                elected_fragments_sha256: [18; 32],
                elected_cohort_sha256: [33; 32],
                elected_rows: 2,
                source_hold_sha256: None,
                source_hold_released: false,
                state: WriteState::Pending,
                finalization: None,
            },
            execution_route: execution_route(),
            anchor: AnchorState {
                shuffle_sealed: false,
                publication_revision: None,
                anchor: AnchorReceipt {
                    execution_id: "write".into(),
                    owner_id: "coord".into(),
                    owner_incarnation: "inc".into(),
                    fencing_token: 3,
                    acquired_at: at(1),
                    expires_at: at(200),
                },
                version: 1,
                recovery_drain_state: 0,
                retired: false,
                query_tenant: None,
                coordinator_work: None,
                quality_parent: None,
            },
        }
    }
    fn intent(&self) -> SourceAcceptIntent {
        SourceAcceptIntent {
            source: self.head.source.clone(),
            execution_scope_id: execution_route().scope_id,
            execution_id: "write".into(),
            principal: "writer".into(),
            owner_id: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 3,
            coordinator_certificate_sha256: [25; 32],
            coordinator_enrollment_revision: 1,
            fingerprint: self.reservation.fingerprint,
            authorization_receipt_sha256: self.journal.authorization_receipt_sha256,
            elected_fragments_sha256: self.journal.elected_fragments_sha256,
            seal_receipt_sha256: self.reservation.seal_receipt_sha256,
            candidate_sha256: self
                .reservation
                .candidate
                .commitment(&self.head.source)
                .unwrap(),
            expected_base_head_revision: self.reservation.base_head_revision,
            expected_base_version: self.reservation.base_version,
            genesis_sql: None,
        }
    }
    fn current<'a>(
        &'a self,
        cmd: &'a SourceAuthorityCommand,
        security: &'a OriginalSecurity,
        roles: &'a [&'a RoleGrants],
    ) -> CurrentSourceAccept<'a> {
        CurrentSourceAccept {
            route: &cmd.route,
            effective_at: at(10),
            activation_version: 1,
            acl: security.writer_acl(roles),
            anchor: &self.anchor,
            execution_route: &self.execution_route,
            catalog: &self.catalog,
            head: &self.head,
            reservation: &self.reservation,
            journal: &self.journal,
            exact_eager_insert_authorization_sha256: self.journal.authorization_receipt_sha256,
            current_coordinator_certificate_sha256: [25; 32],
            current_coordinator_enrollment_revision: 1,
        }
    }
    fn commit(&mut self, plan: SourceAcceptPlan) -> SourceAuthorityReceipt {
        for v in plan.source_changes {
            let bytes = v.encode(plan.receipt.applied_revision).unwrap();
            assert_eq!(SourceCell::decode(&bytes).unwrap().1, v);
            match v {
                SourceCell::Head(h) => self.head = h,
                SourceCell::Reservation(r) => self.reservation = r,
                SourceCell::Journal(j) => self.journal = j,
                SourceCell::BlobRetentionOrigin(origin) => {
                    assert!(origin.matches(&self.reservation).unwrap());
                    assert_eq!(origin.accepted_revision, plan.receipt.applied_revision);
                }
                SourceCell::BlobRetentionLive(live) => {
                    assert_eq!(live.accepted_revision,plan.receipt.applied_revision);
                    assert_eq!(live.fingerprint,self.reservation.fingerprint);
                    assert_eq!(live.manifest,self.reservation.candidate.manifest.content_sha256);
                }
                _ => panic!("unexpected accept change"),
            }
        }
        plan.receipt
    }
}
pub(in crate::source) fn lance_fixture() -> (CatalogDescriptor, SourceHead, Vec<AclCell>) {
    let source = OriginalSource::new();
    let mut security = OriginalSecurity::new();
    let mut owner = grant(1, "OWNER", None, "bootstrap");
    owner.table = Some("*".into());
    security.writer_grants.grants = vec![owner];
    (
        source.catalog,
        source.head,
        vec![
            AclCell::Tenant(security.tenant),
            AclCell::Membership(security.writer),
            AclCell::DirectRoles(security.writer_roles),
            AclCell::RoleGrants(security.writer_grants),
            AclCell::AuthorizationRevision(1),
        ],
    )
}

fn subject() -> SourceSubjectAttestation {
    let intent = RevokeSourceIntent {
        owner: ddl_owner("revoke"),
        table: table(),
        actor_principal: "grant-owner".into(),
        target_role: "writer-role".into(),
        subject_attestation_sha256: [0; 32],
    };
    SourceSubjectAttestation {
        issuer_certificate_sha256: [19; 32],
        issuer_enrollment_revision: 1,
        query_operation_id: b"revoke".to_vec(),
        tenant: "tenant".into(),
        principal: "grant-owner".into(),
        session_id: [20; 16],
        session_revision: 0,
        original_query_admission_sha256: [21; 32],
        authenticated_at: at(1),
        admitted_at: at(2),
        expires_at: at(100),
        statement_sha256: intent.statement_sha256(b"revoke").unwrap(),
    }
}
fn issuer_enrollment() -> meta_protocol::root::directory::RootActorEnrollment {
    meta_protocol::root::directory::RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: b"cluster".to_vec(),
        certificate_sha256: [19; 32],
        role: meta_protocol::root::directory::RootActorRole::AuthenticationIssuer,
        logical_id: "issuer".into(),
        process_incarnation: "issuer-inc".into(),
        worker_admission_domain_id: None,
        root_authority_epoch: 2,
        registry_authority_epoch: 1,
        active: true,
        allowed_scopes: vec![SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()],
    }
}
fn issuer_root_route() -> MetaScopeRoute {
    let mut r = route();
    r.scope_id = meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE.to_vec();
    r
}
fn issuer<'a>(
    route: &'a MetaScopeRoute,
    s: &'a SourceSubjectAttestation,
    enrollment: &'a meta_protocol::root::directory::RootActorEnrollment,
    root: &'a MetaScopeRoute,
) -> CurrentSubjectIssuer<'a> {
    CurrentSubjectIssuer {
        route,
        root_route: root,
        enrollment,
        enrollment_revision: s.issuer_enrollment_revision,
        current_at: at(10),
        original_admission: meta_protocol::source::subject::OriginalSqlAdmissionEvidence {
            query_operation_id: &s.query_operation_id,
            tenant: &s.tenant,
            principal: &s.principal,
            session_id: s.session_id,
            session_revision: s.session_revision,
            admitted_at: s.admitted_at,
            expires_at: s.expires_at,
            original_query_admission_sha256: s.original_query_admission_sha256,
        },
    }
}
#[test]
fn a_lance_dataset_is_a_concrete_physical_child_not_the_bucket() {
    let owner = OriginalSource::new().head.source;
    for provider in ["s3", "oss"] {
        let mut valid = owner.clone();
        valid.dataset_uri = format!("{provider}://fixture-bucket/warehouse/table.lance");
        assert!(valid.stable_scope(&[7; 32]).is_ok());
        assert_eq!(
            valid.source_object_key("data/one.lance").unwrap(),
            "warehouse/table.lance/data/one.lance"
        );
        for invalid in [
            "fixture-bucket",
            "fixture-bucket/",
            "fixture-bucket//",
            "fixture-bucket/a/../b",
            "fixture-bucket/a//b",
        ] {
            let mut broken = valid.clone();
            broken.dataset_uri = format!("{provider}://{invalid}");
            assert!(
                broken.source_object_key("data/one.lance").is_err(),
                "not a table root: {invalid}"
            );
            assert!(
                broken.stable_scope(&[7; 32]).is_err(),
                "cannot certify a nonexistent table root: {invalid}"
            );
        }
    }
}
mod catalog;
mod task;
#[test]
fn non_microsecond_accepted_source_clock_is_never_encoded() {
    let mut c = revoke_command();
    c.observed_at.nano = 1;
    assert!(c.validate().is_err());
    assert!(c.encode_payload(MAX_SOURCE_COMMAND_BYTES).is_err());
}
mod stage;
mod task_registration;
fn revoke_command() -> SourceAuthorityCommand {
    command(
        SourceIntent::RevokeInsertRestrict(RevokeSourceIntent {
            owner: ddl_owner("revoke"),
            table: table(),
            actor_principal: "grant-owner".into(),
            target_role: "writer-role".into(),
            subject_attestation_sha256: subject().commitment().unwrap(),
        }),
        b"revoke",
    )
}
mod authorization;
mod session;
#[test]
fn source_intent_preimage_keeps_exact_original_digest_and_stable_session_projection() {
    use meta_protocol::source::session::{
        SessionActor, SqlOwner, SqlProperties, SqlSessionIntent, SqlSessionMutation,
    };
    let route = route();
    let owner = SqlOwner {
        tenant: "tenant".into(),
        principal: "alice".into(),
    };
    let intent = SourceIntent::SqlSession(SqlSessionIntent {
        actor: SessionActor {
            owner,
            issuer_certificate_sha256: [1; 32],
            enrollment_revision: 1,
        },
        mutation: SqlSessionMutation::Open {
            session_id: [9; 16],
            open_key_sha256: [2; 32],
            properties: SqlProperties(vec![]),
            lifetime_ms: 1_000,
        },
    });
    let preimage = SourceIntentPreimage {
        scope_id: route.scope_id.clone(),
        operation_id: b"source-op".to_vec(),
        absolute_deadline: at(10),
        intent: intent.clone(),
    };
    let command = SourceAuthorityCommand {
        transport_actor: test_transport_actor(&intent, &route),
        route,
        operation_id: b"source-op".to_vec(),
        absolute_deadline: at(10),
        intent: intent.clone(),
        intent_sha256: preimage.digest().unwrap(),
        observed_at: at(5),
        activation_version: 1,
        archive_evidence: None,
    };
    assert_eq!(preimage.digest().unwrap(), command.digest().unwrap());
    let canonical = preimage.encode().unwrap();
    assert_eq!(SourceIntentPreimage::decode(&canonical).unwrap(), preimage);
    let mut changed = intent.clone();
    if let SourceIntent::SqlSession(i) = &mut changed {
        if let SqlSessionMutation::Open { session_id, .. } = &mut i.mutation {
            *session_id = [8; 16];
        }
    }
    assert_eq!(
        SourceIntentPreimage {
            intent: changed,
            ..preimage.clone()
        }
        .digest()
        .unwrap(),
        preimage.digest().unwrap()
    );
    let mut corrupt = canonical;
    corrupt.push(0);
    assert!(SourceIntentPreimage::decode(&corrupt).is_err());
}
