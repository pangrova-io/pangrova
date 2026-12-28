//! Real signed bootstrap, selected Coordinator credentials and a pinned storage read.
use super::*;
use meta_protocol::{
    object::{transfer::OriginalTransferCuts, ImmutableObjectRef, ObjectProvider},
    source::{
        acl::TableIdentity,
        semantic::{
            semantic_digest_key, SemanticCell, SemanticPublication, SemanticPurpose, SemanticQuery,
            SemanticRead, SemanticResult, SemanticStatus, SemanticValidation, SemanticVersion,
            SemanticViewId,
        },
        session::SqlOwner,
    },
};
use meta_state_machine::source::read_semantic_view;
use meta_storage::ReadView;

struct Statement {
    generation: u64,
    applied: PersistedLogId,
    source: MetaScopeRoute,
    actor: SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: ApplyLimits,
    tenant: String,
    revision: u64,
}

impl Statement {
    fn current(db: &GroupDb, fixture: &Fixture, execution: &QualifiedExecutionFixture) -> Self {
        let (source, _) = source_route(db);
        Self {
            generation: generation(db),
            applied: PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY))
                .unwrap(),
            actor: coordinator_transport(db, execution, &source),
            source,
            now: state::plus_millis(execution.root.base, 5000).unwrap(),
            membership: PersistedStoredMembership::decode(
                &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
                fixture.entry.membership,
            )
            .unwrap(),
            limits: fixture.apply,
            tenant: "tenant-a".into(),
            revision: 5,
        }
    }

    fn read(
        &self,
        view: &ReadView<'_>,
        query: &SemanticQuery,
    ) -> std::io::Result<Option<SemanticRead>> {
        read_semantic_view(
            view,
            self.generation,
            self.applied,
            &self.source,
            &self.tenant,
            "alice",
            "lake",
            "raw",
            self.revision,
            query,
            &self.actor,
            self.now,
            self.membership.clone(),
            self.limits,
        )
    }

    fn result(&self, view: &ReadView<'_>, query: &SemanticQuery) -> Option<SemanticResult> {
        self.read(view, query).unwrap().map(|v| {
            assert_eq!(v.authorization_revision, self.revision);
            assert!(v.valid_through > self.now);
            v.result
        })
    }

    fn version(&self, name: &str, version: u64) -> SemanticVersion {
        let id = SemanticViewId {
            tenant: self.tenant.clone(),
            catalog: "lake".into(),
            schema: "raw".into(),
            view: name.to_owned(),
        };
        let body =
            br#"{"logicalTables":[{"source":"lake.raw.events"},{"source":"lake.raw.orders"}]}"#;
        let hash = sha(body);
        let cut = |delta| PersistedLogId {
            index: self.applied.index - delta,
            ..self.applied
        };
        SemanticVersion {
            id,
            version,
            owner: SqlOwner {
                tenant: self.tenant.clone(),
                principal: "creator".into(),
            },
            created_at: self.now,
            definition: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [1; 32],
                object_key: format!("definitions/{name}/{version}"),
                version_id: format!("exact-{version}"),
                size_bytes: body.len() as i64,
                content_sha256: hash,
            },
            definition_sha256: hash,
            sources: ["events", "orders"]
                .map(|name| TableIdentity {
                    tenant: self.tenant.clone(),
                    catalog: "lake".into(),
                    schema: "raw".into(),
                    table: name.into(),
                })
                .to_vec(),
            validation: SemanticValidation::Validated,
            reserved_at: cut(5),
            transfer: OriginalTransferCuts::reserved()
                .started(cut(4))
                .unwrap()
                .acknowledged(cut(3))
                .unwrap()
                .verified(cut(2))
                .unwrap(),
        }
    }

    fn seed(
        &self,
        db: &GroupDb,
        fixture: &Fixture,
        versions: &[SemanticVersion],
        head: &SemanticPublication,
    ) {
        let mut batch = AtomicBatch::new(fixture.batch);
        let key = source_domain_budget_key(self.generation).unwrap();
        let (_, budget) = SourceDomainBudget::decode(&value(db, Family::State, &key)).unwrap();
        let mut charges = Vec::new();
        let mut put = |cell: SemanticCell, revision| {
            let cell_key = cell.key(self.generation).unwrap();
            let bytes = cell.encode(revision).unwrap();
            charges.push((None, Some((cell_key.len() + bytes.len()) as u64), false));
            batch.put(Family::State, &cell_key, &bytes).unwrap();
        };
        for version in versions {
            put(
                SemanticCell::Version(Box::new(version.clone())),
                self.applied.index - 1,
            );
            put(
                SemanticCell::Digest(version.digest_index()),
                self.applied.index - 1,
            );
        }
        put(SemanticCell::Publication(head.clone()), self.applied.index);
        let updated = budget.apply(&charges).unwrap().unwrap();
        batch
            .put(
                Family::State,
                &key,
                &updated.encode(self.applied.index).unwrap(),
            )
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    }

    fn grant(&self, db: &GroupDb, fixture: &Fixture, grants: Vec<OriginalGrant>) {
        let value = AclCell::RoleGrants(RoleGrants {
            role: "writer".into(),
            grants,
        });
        put_cell(db, fixture, &value, self.applied.index);
    }
}

fn point(purpose: SemanticPurpose, version: u64) -> SemanticQuery {
    SemanticQuery::Version {
        view: "revenue".into(),
        version,
        purpose,
    }
}

fn publication(version: &SemanticVersion) -> SemanticPublication {
    SemanticPublication {
        id: version.id.clone(),
        active_version: version.version,
        epoch: 1,
        publisher: version.owner.clone(),
        published_at: version.created_at,
    }
}

#[tokio::test]
async fn exact_version_and_head_recheck_each_source_at_the_authorized_cut() {
    let fixture = Fixture::new();
    let (db, _sm, execution) = fixture.qualified().await;
    let mut sql = Statement::current(&db, &fixture, &execution);
    let version = sql.version("revenue", 7);
    let head = publication(&version);
    sql.seed(&db, &fixture, std::slice::from_ref(&version), &head);
    let query = point(SemanticPurpose::Create, 7);
    let missing = point(SemanticPurpose::Create, 8);
    let publish = point(SemanticPurpose::Publish, 7);
    let current = SemanticQuery::Publication {
        view: "revenue".into(),
    };
    let read = |s: &Statement, q| s.result(&db.read_view().unwrap(), q);
    assert_eq!(read(&sql, &query), None);
    assert_eq!(read(&sql, &missing), None);
    let mut grants = vec![
        original_grant(
            1,
            "CREATE_TABLE",
            "TABLE",
            "lake",
            Some("raw"),
            Some("revenue"),
        ),
        original_grant(2, "SELECT", "TABLE", "lake", Some("raw"), Some("events")),
    ];
    sql.grant(&db, &fixture, grants.clone());
    assert_eq!(read(&sql, &missing), Some(SemanticResult::Version(None)));
    assert_eq!(read(&sql, &query), None);
    grants.push(original_grant(
        3,
        "SELECT",
        "TABLE",
        "lake",
        Some("raw"),
        Some("orders"),
    ));
    sql.grant(&db, &fixture, grants.clone());
    let expected = SemanticResult::Version(Some(Box::new(version.clone())));
    assert_eq!(read(&sql, &query), Some(expected.clone()));
    assert_eq!(read(&sql, &publish), None);
    assert_eq!(read(&sql, &current), None);
    grants.push(original_grant(
        4,
        "ALTER",
        "TABLE",
        "lake",
        Some("raw"),
        Some("revenue"),
    ));
    sql.grant(&db, &fixture, grants.clone());
    let pin = db.read_view().unwrap();
    let observation = sql.read(&pin, &publish).unwrap().unwrap();
    assert_eq!(observation.result, expected);
    assert_eq!(
        read(&sql, &current),
        Some(SemanticResult::Publication(Some(head)))
    );
    let now = sql.now;
    sql.now = observation.valid_through;
    assert_eq!(read(&sql, &publish), None);
    sql.now = now;
    sql.actor.enrollment_revision += 1;
    assert_eq!(read(&sql, &publish), None);
    sql.actor.enrollment_revision -= 1;
    sql.tenant = "tenant-b".into();
    assert_eq!(read(&sql, &publish), None);
    sql.tenant = "tenant-a".into();
    sql.revision += 1;
    assert_eq!(read(&sql, &publish), None);
    sql.revision -= 1;
    grants.remove(2);
    sql.grant(&db, &fixture, grants);
    assert_eq!(read(&sql, &publish), None);
    assert_eq!(read(&sql, &current), None);
    assert_eq!(sql.result(&pin, &publish), Some(expected));
}

#[tokio::test]
async fn show_joins_active_version_without_definition_and_never_returns_a_partial_page() {
    let fixture = Fixture::new();
    let (db, _sm, execution) = fixture.qualified().await;
    let sql = Statement::current(&db, &fixture, &execution);
    let v = sql.version("revenue", 7);
    let head = publication(&v);
    let mut invalid = sql.version("revenue", 9);
    let body = br#"{"format":"invalid"}"#;
    invalid.definition_sha256 = sha(body);
    invalid.definition.content_sha256 = invalid.definition_sha256;
    invalid.definition.size_bytes = body.len() as i64;
    invalid.validation = SemanticValidation::Invalid("diagnostic withheld".into());
    let next = sql.version("z", 4);
    let mut foreign = sql.version("off-scope", 1);
    foreign.id.schema = "raw_2".into();
    let show = SemanticQuery::Statuses { limit: 3 };
    let mut grants = vec![original_grant(
        1,
        "SHOW_TABLES",
        "SCHEMA",
        "lake",
        Some("raw"),
        None,
    )];
    sql.grant(&db, &fixture, grants.clone());
    assert_eq!(sql.result(&db.read_view().unwrap(), &show), None);
    grants.push(original_grant(
        2,
        "SELECT",
        "SCHEMA",
        "lake",
        Some("raw"),
        None,
    ));
    sql.grant(&db, &fixture, grants);
    let old = db.read_view().unwrap();
    sql.seed(&db, &fixture, &[v.clone(), invalid, next, foreign], &head);
    assert_eq!(
        sql.result(&old, &show),
        Some(SemanticResult::Statuses(vec![]))
    );
    let view = db.read_view().unwrap();
    assert_eq!(
        sql.result(&view, &SemanticQuery::Statuses { limit: 0 }),
        None
    );
    assert_eq!(
        sql.result(&view, &SemanticQuery::Statuses { limit: 2 }),
        Some(SemanticResult::TooMany)
    );
    let status = |view: &str, version, validated, active_version| SemanticStatus {
        view: view.into(),
        version,
        validated,
        active_version,
        publication_epoch: u64::from(active_version.is_some()),
        owner_principal: "creator".into(),
        created_at: sql.now,
    };
    assert_eq!(
        sql.result(&view, &show),
        Some(SemanticResult::Statuses(vec![
            status("revenue", 9, false, Some(7)),
            status("revenue", 7, true, Some(7)),
            status("z", 4, true, None),
        ]))
    );
    let mut batch = AtomicBatch::new(fixture.batch);
    let key = semantic_digest_key(sql.generation, &v.id, &v.definition_sha256).unwrap();
    batch.delete(Family::State, &key).unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert!(sql.read(&db.read_view().unwrap(), &show).is_err());
    assert!(matches!(
        sql.result(&view, &show),
        Some(SemanticResult::Statuses(_))
    ));
}
