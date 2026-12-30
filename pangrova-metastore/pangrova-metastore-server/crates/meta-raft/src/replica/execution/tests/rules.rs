// SPDX-License-Identifier: Apache-2.0
//! Real foreground journal, signed issuer and managed Iceberg catalog in one group.
mod gate;
mod input;
mod result;
mod schedule;

#[derive(Debug, Clone, Copy)]
pub(super) enum Case {
    Named,
    Relocate,
    Gate,
    PublishGate,
    WarnGate,
    Manual,
    Scheduled,
}

#[tokio::test]
async fn rename_and_name_reuse_preserve_only_the_original_tables_rule_and_owner() {
    Box::pin(run_original_query_journal(JournalScenario::Rules(
        Case::Relocate,
    )))
    .await;
}

#[tokio::test]
async fn quality_write_gate_requires_the_live_foreground_admission_and_original_commit() {
    Box::pin(run_original_query_journal(JournalScenario::Rules(
        Case::Gate,
    )))
    .await;
}

#[tokio::test]
async fn quality_write_gate_keeps_cross_owner_original_private_through_snapshot_and_replay() {
    Box::pin(run_original_query_journal(JournalScenario::Rules(
        Case::PublishGate,
    )))
    .await;
}

#[tokio::test]
async fn quality_warning_permits_one_guarded_head_change_and_replay() {
    Box::pin(run_original_query_journal(JournalScenario::Rules(
        Case::WarnGate,
    )))
    .await;
}

#[tokio::test]
async fn quality_scheduled_occurrence_rechecks_original_holder_and_never_reuses_a_session() {
    Box::pin(run_original_query_journal(JournalScenario::Rules(
        Case::Scheduled,
    )))
    .await;
}
pub(super) const RESULT_CERT: [u8; 32] = [75; 32];
use super::{ddl::*, *};
use meta_protocol::{
    journal::acceptance::JournalProviderActor,
    managed::{
        format::ManagedNativeAuthority,
        iceberg::{ManagedIcebergCatalogAction as Action, ManagedIcebergCatalogIntent},
    },
    source::{
        acl::{AclCell, AclIdentity, GrantChildren},
        bootstrap::import::SourceBootstrapCell as Cell,
        catalog::CatalogCell,
        publication::{hex as digest, DdlExecutionOwner},
        quality::*,
        query::OriginalQueryAdmission,
        session::SessionActor,
    },
    storage::PersistedStoredMembership,
};
use sha2::{Digest, Sha256};

pub(super) fn configure(
    policy: &mut SourceScopePolicy,
    page: &mut SourceBootstrapImportPage,
    named: bool,
) {
    policy.frame_provider.purpose_mask |= RESULT_PURPOSE;
    let mut catalog = page
        .rows
        .iter()
        .find_map(|r| match r {
            Cell::Catalog(CatalogCell::Current(c)) => Some(c.clone()),
            _ => None,
        })
        .unwrap();
    catalog.name = "warehouse".into();
    catalog.incarnation = "iceberg-inc".into();
    catalog.provider = "iceberg".into();
    catalog.storage = None;
    catalog.native_format_owner = Some(ManagedNativeAuthority::InternalMetaManaged {
        namespace_id: b"warehouse".to_vec(),
    });
    catalog.content.content_sha256 = Sha256::digest(b"controlled quality catalog").into();
    catalog.content.object_key = format!(
        "{}/{}/{}/{}/{}.json",
        policy.catalog_config_provider.key_prefix,
        digest(&Sha256::digest(catalog.name.as_bytes()).into()),
        digest(&Sha256::digest(catalog.incarnation.as_bytes()).into()),
        catalog.revision,
        digest(&catalog.content.content_sha256)
    );
    page.rows
        .push(Cell::Catalog(CatalogCell::Revision(catalog.clone())));
    page.rows.push(Cell::Catalog(CatalogCell::Current(catalog)));
    let mut ids = vec![];
    for row in &mut page.rows {
        match row {
            Cell::Acl(AclCell::Tenant(t)) => t.allowed_catalogs.push("warehouse".into()),
            Cell::Acl(AclCell::RoleGrants(g)) => {
                for privilege in [
                    "CREATE_SCHEMA",
                    "CREATE_TABLE",
                    "RENAME_TABLE",
                    "DROP",
                    "SELECT",
                    "ALTER",
                ] {
                    let mut grant = g.grants[0].clone();
                    grant.id += g.grants.len() as u64;
                    grant.catalog = Some("warehouse".into());
                    grant.privilege = privilege.into();
                    grant.object_type = "SCHEMA".into();
                    grant.table = None;
                    if privilege == "CREATE_SCHEMA" {
                        grant.schema = None;
                        grant.object_type = "CATALOG".into();
                    }
                    if named && matches!(privilege, "SELECT" | "ALTER") {
                        grant.table = Some("events".into());
                        grant.object_type = "TABLE".into();
                    }
                    ids.push(grant.id);
                    g.grants.push(grant);
                }
            }
            _ => {}
        }
    }
    for parent in ids {
        page.rows
            .push(Cell::Acl(AclCell::GrantChildren(GrantChildren {
                parent,
                children: vec![],
            })))
    }
    input::sign_policy(page);
    rebuild_source_roster(policy, page);
}

#[tokio::test]
async fn quality_requires_the_live_table_and_retains_the_definition_owner_after_drop() {
    Box::pin(run_original_query_journal(JournalScenario::Rules(
        Case::Manual,
    )))
    .await;
}

#[tokio::test]
async fn quality_rejects_grants_on_a_name_without_a_stable_uuid() {
    Box::pin(run_original_query_journal(JournalScenario::Rules(
        Case::Named,
    )))
    .await;
}

fn command(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    intent: SourceIntent,
    operation_id: Vec<u8>,
) -> SourceAuthorityCommand {
    let mut cmd = SourceAuthorityCommand {
        transport_actor: transport_for_fixture(
            db,
            f,
            RootActorRole::Coordinator,
            route,
            f.certificate,
        ),
        route: route.clone(),
        operation_id,
        absolute_deadline: time(&f.root, 15),
        intent,
        intent_sha256: [0; 32],
        observed_at: time(&f.root, 5),
        activation_version: 1,
        archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    cmd
}

fn read(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    scope: &QualityScope,
    member: MembershipLimits,
    limits: ApplyLimits,
) -> Option<QualityRead> {
    let transport = transport_for_fixture(db, f, RootActorRole::Coordinator, route, f.certificate);
    let applied =
        PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    let membership = PersistedStoredMembership::decode(
        &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
        member,
    )
    .unwrap();
    meta_state_machine::source::read_quality_rules(
        &db.read_view().unwrap(),
        generation(db),
        applied,
        route,
        &QualitySelector::Page(
            scope.clone(),
            QualityPageQuery {
                exact_name: None,
                after_name: None,
                expected_rule_revision: None,
                limit: 64,
            },
        ),
        &transport,
        time(&f.root, 5),
        membership,
        limits,
    )
    .unwrap()
}

pub(super) async fn exercise(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    owner: DdlExecutionOwner,
    admission: OriginalQueryAdmission,
    issuer: SessionActor,
    journal_actor: JournalProviderActor,
    member: MembershipLimits,
    limits: ApplyLimits,
    case: Case,
    result_provider: Option<u64>,
) {
    let named = matches!(case, Case::Named);
    let (_, AclCell::AuthorizationRevision(authorization_revision)) = AclCell::decode(&value(
        db,
        Family::State,
        &AclIdentity::AuthorizationRevision
            .key(generation(db))
            .unwrap(),
    ))
    .unwrap() else {
        panic!("ACL missing")
    };
    let target = QualityTarget {
        tenant: admission.owner.tenant.clone(),
        catalog: "warehouse".into(),
        catalog_incarnation: "iceberg-inc".into(),
        schema: "raw".into(),
        table: "events".into(),
        table_uuid: [17; 16],
    };
    let scope = QualityScope {
        target: target.clone(),
        principal: admission.owner.principal.clone(),
        authorization_revision,
        catalog_revision: 1,
    };
    let managed = |f: &QualifiedExecutionFixture, action, op: &str| {
        command(
            db,
            f,
            route,
            SourceIntent::ManagedIcebergCatalog(ManagedIcebergCatalogIntent {
                coordinator_certificate_sha256: f.certificate,
                tenant: target.tenant.clone(),
                principal: scope.principal.clone(),
                catalog: target.catalog.clone(),
                catalog_incarnation: target.catalog_incarnation.clone(),
                catalog_revision: 1,
                action,
            }),
            op.as_bytes().to_vec(),
        )
    };
    let create_table = |uuid| Action::CreateTable {
        permit: None,
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [uuid; 16],
        location: format!("s3://bucket/warehouse/{uuid}"),
        metadata_location: format!("s3://bucket/warehouse/{uuid}/metadata/1.json"),
        format_version: 2,
    };
    for cmd in [
        managed(
            f,
            Action::CreateNamespace {
                permit: None,
                namespace: "raw".into(),
                properties: vec![],
            },
            "raw",
        ),
        managed(f, create_table(17), "table-17"),
    ] {
        receipt(Box::pin(submit(sm, f, &cmd)).await);
    }
    let input = input::Discovery {
        db,
        route,
        member,
        limits,
    };
    let selection = input.inspect(f, &scope, named);
    let quality = |f: &QualifiedExecutionFixture, i: &QualityIntent| {
        command(
            db,
            f,
            route,
            SourceIntent::Quality(Box::new(i.clone())),
            i.operation_id().unwrap(),
        )
    };
    let intent = QualityIntent {
        owner,
        acceptance_sha256: [29; 32],
        principal: scope.principal.clone(),
        authorization_revision,
        target: target.clone(),
        mutation: QualityMutation::Create(QualityDefinition {
            name: "positive".into(),
            expression: "id > 0".into(),
            severity: if matches!(case, Case::WarnGate) {
                QualitySeverity::Warning
            } else {
                QualitySeverity::Error
            },
            message: None,
            schedule: Some("0 0 1 * * ?".into()),
        }),
    };
    let create = quality(f, &intent);
    denied(Box::pin(submit(sm, f, &create)).await);
    attest(
        db,
        sm,
        f,
        route,
        &admission,
        &issuer,
        intent.statement_sha256().unwrap(),
    )
    .await;
    denied(Box::pin(submit(sm, f, &create)).await);
    work(db, sm, f, &intent.owner).await;
    let observed =
        |f: &QualifiedExecutionFixture, s: &QualityScope| read(db, f, route, s, member, limits);
    if named {
        denied(Box::pin(submit(sm, f, &create)).await);
        assert!(observed(f, &scope).is_none());
        return;
    }
    let created = receipt(Box::pin(submit(sm, f, &create)).await);
    assert_eq!(receipt(Box::pin(submit(sm, f, &create)).await), created);
    let rule_id = created.applied_revision;
    let rows = observed(f, &scope).unwrap();
    assert_eq!(rows.rule_revision, rule_id);
    assert_eq!(rows.rows.len(), 1);
    let saved = &rows.rows[0];
    assert_eq!(saved.owner.rule_id, rule_id);
    assert_eq!(saved.owner.tenant, target.tenant);
    assert_eq!(saved.owner.table_uuid, target.table_uuid);
    assert_eq!(saved.owner.catalog, target.catalog);
    assert_eq!(saved.owner.catalog_incarnation, target.catalog_incarnation);
    assert_eq!(saved.principal, scope.principal);
    assert_eq!(
        QualityMutation::Create(saved.definition.clone()),
        intent.mutation
    );
    // No lookup may resolve a tenant, deployment or object by a coincident name.
    for candidate in [
        QualityScope {
            authorization_revision: authorization_revision + 1,
            ..scope.clone()
        },
        QualityScope {
            principal: "unadmitted-owner".into(),
            ..scope.clone()
        },
        QualityScope {
            target: QualityTarget {
                tenant: "foreign-tenant".into(),
                ..target.clone()
            },
            ..scope.clone()
        },
        QualityScope {
            target: QualityTarget {
                table_uuid: [18; 16],
                ..target.clone()
            },
            ..scope.clone()
        },
        QualityScope {
            target: QualityTarget {
                catalog_incarnation: "new-deployment".into(),
                ..target.clone()
            },
            ..scope.clone()
        },
    ] {
        assert!(observed(f, &candidate).is_none());
    }
    if matches!(case, Case::Relocate) {
        let rename = managed(
            f,
            Action::RenameTable {
                permit: None,
                namespace: target.schema.clone(),
                table: target.table.clone(),
                table_uuid: target.table_uuid,
                expected_head_revision: 1,
                expected_metadata_location: "s3://bucket/warehouse/17/metadata/1.json".into(),
                new_namespace: target.schema.clone(),
                new_table: "renamed".into(),
            },
            "rename-with-rules",
        );
        receipt(Box::pin(submit(sm, f, &rename)).await);
        assert!(observed(f, &scope).is_none());
        let replacement = managed(f, create_table(18), "same-name-different-uuid");
        receipt(Box::pin(submit(sm, f, &replacement)).await);
        Box::pin(snapshot(sm, f)).await;
        assert!(observed(f, &scope).is_none());
        let mut renamed = scope.clone();
        renamed.target.table = "renamed".into();
        let original = observed(f, &renamed).unwrap();
        assert_eq!(original.rows, rows.rows);
        assert_eq!(original.rule_revision, rule_id);
        let mut recreated = scope.clone();
        recreated.target.table_uuid = [18; 16];
        let fresh = observed(f, &recreated).unwrap();
        assert!(fresh.rows.is_empty());
        assert_eq!(fresh.rule_revision, 0);
        return;
    }
    let discovery = schedule::Discovery {
        db,
        route,
        member,
        limits,
    };
    let page = Box::pin(discovery.acquire(sm, f, &scope, &rows.rows[0])).await;
    Box::pin(snapshot(sm, f)).await;
    assert_eq!(observed(f, &scope).unwrap(), rows);
    let session = Foreground {
        db,
        route,
        issuer: &issuer,
        journal_actor,
    };
    if matches!(case, Case::Gate) {
        Box::pin(gate::exercise(sm, f, &session, &input, &scope, rule_id)).await;
        return;
    }
    if matches!(case, Case::PublishGate | Case::WarnGate) {
        let result = Box::pin(result::exercise(
            sm,
            f,
            &session,
            &scope,
            &[rule_id],
            result_provider.unwrap(),
            &input,
            selection,
            result::Mode::Write,
        ))
        .await;
        Box::pin(gate::publish(
            sm, f, case, &session, &result, &target, &managed,
        ))
        .await;
        return;
    }
    if matches!(case, Case::Scheduled) {
        let run = meta_protocol::source::query::ScheduledRun {
            epoch: page.epoch,
            holder_generation: page.holder.generation,
            holder_token: page.holder.token,
            rule_id,
            rule_revision: rule_id,
            authorization_revision,
            scheduled_epoch_second: time(&f.root, 5).epoch_second,
        };
        Box::pin(result::refuse_altered(sm, f, &session, run, None)).await;
        let scheduled = Box::pin(result::exercise(
            sm,
            f,
            &session,
            &scope,
            &[rule_id],
            result_provider.unwrap(),
            &input,
            selection,
            result::Mode::Schedule(run),
        ))
        .await;
        let audit = Box::pin(result::audit(sm, f, &session, &scope, run)).await;
        let page = Box::pin(discovery.takeover(sm, f, page)).await;
        Box::pin(snapshot(sm, f)).await;
        denied(Box::pin(submit(sm, f, &audit)).await);
        Box::pin(scheduled.after_takeover(&input, sm, f)).await;
        Box::pin(result::refuse_altered(
            sm,
            f,
            &session,
            run,
            Some(page.epoch),
        ))
        .await;
        return;
    }
    let page = Box::pin(discovery.takeover(sm, f, page)).await;
    let check = Box::pin(result::exercise(
        sm,
        f,
        &session,
        &scope,
        &[rule_id],
        result_provider.unwrap(),
        &input,
        Some(selection.unwrap()),
        result::Mode::Manual,
    ))
    .await;
    let batch = Box::pin(result::batch(
        sm,
        f,
        &session,
        &scope,
        rule_id,
        result_provider.unwrap(),
        &input,
    ))
    .await;
    let (owner, original, acceptance_sha256) =
        session.begin(sm, f, 88, "quality-drop".into()).await;
    let drop = QualityIntent {
        owner,
        acceptance_sha256,
        mutation: QualityMutation::Drop {
            name: "positive".into(),
            rule_id,
        },
        ..intent.clone()
    };
    attest(
        db,
        sm,
        f,
        route,
        &original,
        &issuer,
        drop.statement_sha256().unwrap(),
    )
    .await;
    work(db, sm, f, &drop.owner).await;
    let remove = quality(f, &drop);
    let removed = receipt(Box::pin(submit(sm, f, &remove)).await);
    assert_eq!(receipt(Box::pin(submit(sm, f, &remove)).await), removed);
    check.after_drop(&input, sm, f).await;
    let empty = observed(f, &scope).unwrap();
    assert_eq!(empty.rule_revision, removed.applied_revision);
    assert!(empty.rows.is_empty());
    discovery.removed(f, &page);
    let erase = managed(
        f,
        Action::DropTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [17; 16],
            expected_head_revision: 1,
            expected_metadata_location: "s3://bucket/warehouse/17/metadata/1.json".into(),
        },
        "drop-table",
    );
    receipt(Box::pin(submit(sm, f, &erase)).await);
    let replace = managed(f, create_table(18), "replaced-table");
    receipt(Box::pin(submit(sm, f, &replace)).await);
    Box::pin(snapshot(sm, f)).await;
    assert!(observed(f, &scope).is_none());
    input.inspect(f, &scope, true);
    denied(Box::pin(submit(sm, f, &create)).await);
    check.after_drop(&input, sm, f).await;
    batch.after_drop(&input, sm, f).await;
    let mut current = scope.clone();
    current.target.table_uuid = [18; 16];
    assert_eq!(observed(f, &current).unwrap().rule_revision, 0);
    let (at, retired) = QualityCell::decode(&value(
        db,
        Family::State,
        &quality_retired_key(generation(db), rule_id).unwrap(),
    ))
    .unwrap();
    assert_eq!(at, removed.applied_revision);
    assert_eq!(retired, QualityCell::Retired(rows.rows[0].owner.clone()));
}
