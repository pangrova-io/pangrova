//! Physical pending imports must be eligible for the same catalog checks
//! that a subsequent page or receipt encounters after restart.
use super::*;
use crate::replica::execution::tests::fixture_sign;
use meta_protocol::{
    command::InstantValue,
    group::floor::advance::GroupRecoveryPending,
    root::directory::CoverageRange,
    snapshot::SnapshotContent,
    source::{
        acl::{AclCell, AclIdentity},
        bootstrap::{import::SourceBootstrapImportPage, receipt::SourceBootstrapEvidence},
        publication::validate_source_relative_record,
    },
    storage::{CodecError, PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity,
};
#[path = "../../../../../testing/source_bootstrap.rs"]
mod source_vectors;
use source_vectors::{hex, CONFIG, PAGE, POLICY};

const GENERATION: u64 = 7;
const PAGE_REVISION: u64 = 10;
const APPLIED: PersistedLogId = PersistedLogId {
    term: 1,
    node_id: 1,
    index: 15,
};

fn provisioning(pending: &ScopeRecoveryPending) -> (ScopeRoute, SnapshotManifest) {
    let route = ScopeRoute {
        cluster_incarnation: pending.route.cluster_incarnation.clone(),
        stable_scope_id: S.to_vec(),
        parent_id: None,
        coverage: CoverageRange::SingletonSystem,
        home_group_id: pending.route.group_id.clone(),
        owner_epoch: pending.route.owner_epoch,
        directory_revision: pending.route.directory_revision,
        authority_epoch: pending.route.authority_epoch,
        state: RouteState::Provisioning,
        transfer_id: None,
    };
    assert_eq!(route.binding().unwrap(), pending.route);
    let manifest = SnapshotManifest {
        cluster_incarnation: route.cluster_incarnation.clone(),
        group_id: route.home_group_id.clone(),
        last_applied: Some(APPLIED),
        membership: PersistedStoredMembership {
            log_id: Some(pending.membership),
            membership: PersistedMembership {
                configs: vec![vec![1]],
                nodes: vec![(1, "https://node-1".into())],
            },
        },
        content: SnapshotContent {
            records: 0,
            bytes: 0,
            sha256: [0; 32],
            required_features: 0,
        },
    };
    (route, manifest)
}

fn append_page(
    batch: &mut AtomicBatch,
    policy: &SourceScopePolicy,
    page: &SourceBootstrapImportPage,
    previous: SourceDomainBudget,
    revision: u64,
) -> (Vec<Vec<u8>>, SourceDomainBudget) {
    let mut keys = Vec::new();
    let mut changes = Vec::new();
    for row in &page.rows {
        let (key, value) = row.encode_selected(GENERATION, revision).unwrap();
        changes.push((
            None,
            Some((key.len() + value.len()) as u64),
            row.is_current_catalog(),
        ));
        batch.put(Family::State, &key, &value).unwrap();
        keys.push(key);
    }
    let used = previous.apply(&changes).unwrap().unwrap();
    let progress = SourceBootstrapImportProgress {
        pending_sha256: SourceBootstrapImportProgress::pending_sha256(&page.pending).unwrap(),
        policy_sha256: page.policy_sha256,
        next_ordinal: page.ordinal + 1,
        records: used.used_records,
        bytes: used.used_bytes,
        last_relative_key: keys.last().unwrap()[9..].to_vec(),
        last_page_sha256: page.commitment().unwrap(),
    };
    assert_eq!(
        progress.complete(&page.pending, policy).unwrap(),
        progress.next_ordinal == policy.initial_authority.pages
    );
    batch
        .put(
            Family::State,
            &import::source_bootstrap_import_progress_key(GENERATION).unwrap(),
            &progress.encode(revision).unwrap(),
        )
        .unwrap();
    batch
        .put(
            Family::State,
            &budget::source_domain_budget_key(GENERATION).unwrap(),
            &used.encode(revision).unwrap(),
        )
        .unwrap();
    (keys, used)
}

#[test]
fn pending_reopen_requires_catalog_qualification_at_or_after_policy() {
    exercise_pending_reopen(1);
}

#[test]
fn pending_reopen_checks_qualification_before_first_of_two_signed_pages() {
    exercise_pending_reopen(2);
}

// Recompute the storage checksum so these fail on the tenant codec itself.
fn invalid_tenant_limits(original: &[u8]) -> [(Vec<u8>, CodecError); 2] {
    use sha2::{Digest, Sha256};
    const HEADER: usize = 24;
    const CHECKSUM: usize = 32;
    let seal = |mut raw: Vec<u8>| {
        let length = u32::try_from(raw.len() - HEADER).unwrap();
        raw[20..HEADER].copy_from_slice(&length.to_be_bytes());
        let mut hash = Sha256::new();
        hash.update(b"PANGROVA-META-STORAGE-V1\0");
        hash.update(&raw);
        raw.extend(hash.finalize());
        raw
    };
    let end = original.len() - CHECKSUM;
    let legacy = seal(original[..end - 20].to_vec());
    let mut overflow = original[..end].to_vec();
    overflow[end - 8] |= 0x80;
    [
        (legacy, CodecError::Truncated),
        (seal(overflow), CodecError::Bounds),
    ]
}

fn exercise_pending_reopen(page_count: u32) {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let (_, mut policy) = SourceScopePolicy::decode(&hex(POLICY)).unwrap();
    let mut page = SourceBootstrapImportPage::decode(&hex(PAGE)).unwrap();
    let (_, mut config) = InstallCatalogConfigQualification::decode(&hex(CONFIG)).unwrap();
    page.verify(&page.pending, &policy, APPLIED, &provider)
        .unwrap();
    let mut roster = policy::InitialSourceRoster::new();
    for cell in &page.rows {
        let (key, raw) = cell.encode_selected(GENERATION, PAGE_REVISION).unwrap();
        roster.observe(&key[9..], &raw).unwrap();
    }
    let initial_rows_sha256 = roster.initial_rows_sha256();
    assert_eq!(
        roster.finish().0,
        policy.initial_authority.semantic_roster_sha256
    );
    let first = if page_count == 2 {
        use meta_protocol::source::bootstrap::import::SourceBootstrapCell;
        policy.initial_authority.pages = page_count;
        config.scope_policy_sha256 = policy.commitment().unwrap();
        let mut first = page.clone();
        let split = first
            .rows
            .iter()
            .position(|row| {
                matches!(
                    row,
                    SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(_))
                )
            })
            .unwrap()
            + 1;
        page.rows = first.rows.split_off(split);
        page.ordinal = 1;
        for part in [&mut first, &mut page] {
            part.verified_original_authority = policy.initial_authority.clone();
            part.policy_sha256 = policy.commitment().unwrap();
            part.signature = fixture_sign(&provider, &part.canonical_signed_body().unwrap());
            part.verify(&part.pending, &policy, APPLIED, &provider)
                .unwrap();
        }
        Some(first)
    } else {
        None
    };
    config.verify(&policy, &provider).unwrap();
    let (route, manifest) = provisioning(&page.pending);
    let root = std::env::temp_dir().join(format!(
        "meta-source-catalog-reopen-{page_count}-{}",
        std::process::id()
    ));
    let mut dir = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir.mode(0o700);
    }
    dir.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("pending")).unwrap();
    let limits = BatchLimits::new(2048, 16 * 1024, 2 * 1024 * 1024, 32 * 1024 * 1024).unwrap();
    let identity = StorageIdentity::new(b"source-reopen", b"test-format", 128).unwrap();
    let open = || GroupDb::open_existing(&path, &identity, limits).unwrap();
    let g = GENERATION;
    let mut batch = AtomicBatch::new(limits);
    let budget_key = budget::source_domain_budget_key(g).unwrap();
    let config_key = qualification::catalog_config_qualification_key(g).unwrap();
    let clock = InstantValue {
        epoch_second: 2,
        nano: 0,
    };
    for (key, value) in [
        (directory::scope_key(g, S).unwrap(), route.encode().unwrap()),
        (
            scope::scope_recovery_pending_key(g).unwrap(),
            GroupRecoveryPending::ScopeProvision(page.pending.clone())
                .encode()
                .unwrap(),
        ),
        (
            policy::source_scope_policy_key(g).unwrap(),
            policy.encode(2).unwrap(),
        ),
        (
            state::clock_key(g, S).unwrap(),
            state::encode_clock(clock, APPLIED.index).unwrap(),
        ),
        (
            budget_key.clone(),
            policy.domain_budget().unwrap().encode(2).unwrap(),
        ),
    ] {
        batch.put(Family::State, &key, &value).unwrap();
    }
    let db = GroupDb::create_new(&path, &identity, limits).unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    drop(db);

    let scan = |keys: &[Vec<u8>], reopen: bool| -> io::Result<(u64, u64)> {
        let db = open();
        let view = db.read_view().unwrap();
        let mut generation =
            SourceGeneration::load(&view, g, &manifest, &provider, reopen)?.unwrap();
        let mut watch = WatchClosure::new(S, policy.initial_watch().unwrap()).unwrap();
        // The real snapshot scanner closes the empty watch replay before
        // observing initial catalog rows, even for an unmodified baseline.
        watch.finish_events().map_err(err)?;
        for key in keys.iter().chain([&budget_key]) {
            let raw = view.read(Family::State, key).unwrap().unwrap();
            let record = validate_source_relative_record(false, &key[9..], &raw).map_err(err)?;
            generation.observe(&record, &key[9..], &raw, &mut watch)?;
        }
        watch.finish().map_err(err)?;
        generation.finish()
    };
    let bounds = (policy.maximum_records, policy.maximum_bytes);
    let store = |key: &[u8], value: &[u8]| {
        let mut batch = AtomicBatch::new(limits);
        batch.put(Family::State, key, value).unwrap();
        assert_eq!(open().commit(batch).unwrap(), CommitOutcome::Applied);
    };

    // Waiting for qualification and waiting for the first page are both
    // legitimate. Neither can have charged the source domain budget yet.
    assert_eq!(scan(&[], true).unwrap(), bounds);
    store(&config_key, &config.encode(3).unwrap());
    assert_eq!(scan(&[], true).unwrap(), bounds);
    let initial_budget = policy.domain_budget().unwrap();
    // Even an empty budget paired with the same valid policy must belong
    // to the selected provisioning revision, not another one.
    let policy_key = policy::source_scope_policy_key(g).unwrap();
    store(&policy_key, &policy.encode(1).unwrap());
    store(&budget_key, &initial_budget.encode(1).unwrap());
    let displaced_policy = scan(&[], true).is_ok();
    store(&policy_key, &policy.encode(2).unwrap());
    store(&budget_key, &initial_budget.encode(3).unwrap());
    let unearned_budget = scan(&[], true).is_ok();
    store(&budget_key, &initial_budget.encode(2).unwrap());

    let mut keys = Vec::new();
    let mut used = initial_budget;
    let first_revision = 6;
    if let Some(first) = &first {
        let mut batch = AtomicBatch::new(limits);
        (keys, used) = append_page(&mut batch, &policy, first, used, first_revision);
        assert_eq!(open().commit(batch).unwrap(), CommitOutcome::Applied);
        assert_eq!(scan(&keys, true).unwrap(), bounds);
        assert!(scan(&keys, false).is_err());
    }
    let mut page_batch = AtomicBatch::new(limits);
    let (last, used) = append_page(&mut page_batch, &policy, &page, used, PAGE_REVISION);
    keys.extend(last);
    assert_eq!(open().commit(page_batch).unwrap(), CommitOutcome::Applied);
    assert_eq!(scan(&keys, true).unwrap(), bounds);
    assert!(
        scan(&keys, false).is_err(),
        "missing receipt must prevent publication"
    );

    let tenant_key = AclIdentity::Tenant("tenant-a".into()).key(g).unwrap();
    let original = open().read(Family::State, &tenant_key).unwrap().unwrap();
    let (revision, AclCell::Tenant(mut tenant)) = AclCell::decode(&original).unwrap() else {
        panic!("signed tenant missing");
    };
    assert_eq!(revision, PAGE_REVISION);
    // A valid same-sized row with the same revision still changes the signed roster.
    tenant.query_limits.max_daily_scan_bytes += 1;
    let changed = AclCell::Tenant(tenant).encode(revision).unwrap();
    assert_eq!(changed.len(), original.len());
    store(&tenant_key, &changed);
    assert!(scan(&keys, true).is_err());
    store(&tenant_key, &original);
    assert_eq!(scan(&keys, true).unwrap(), bounds);

    if first.is_some() {
        // The latest progress is still greater than each of these revisions.
        // Qualification must also predate the first physical page.
        let accepted = [first_revision - 1, first_revision, first_revision + 1].map(|revision| {
            store(&config_key, &config.encode(revision).unwrap());
            scan(&keys, true).is_ok()
        });
        std::fs::remove_dir_all(root).unwrap();
        assert_eq!(accepted, [true, false, false]);
        return;
    }
    // Change only the presence and revision of the original signed qualification.
    let qualifications = [
        None,
        Some(1),
        Some(APPLIED.index + 1),
        Some(2),
        Some(PAGE_REVISION - 1),
        Some(PAGE_REVISION),
        Some(PAGE_REVISION + 1),
    ]
    .map(|revision| {
        let mut batch = AtomicBatch::new(limits);
        match revision {
            Some(r) => batch
                .put(Family::State, &config_key, &config.encode(r).unwrap())
                .unwrap(),
            None => batch.delete(Family::State, &config_key).unwrap(),
        }
        assert_eq!(open().commit(batch).unwrap(), CommitOutcome::Applied);
        scan(&keys, true).is_ok()
    });
    store(&config_key, &config.encode(3).unwrap());
    let budgets = [PAGE_REVISION - 1, PAGE_REVISION + 1, PAGE_REVISION].map(|revision| {
        store(&budget_key, &used.encode(revision).unwrap());
        scan(&keys, true).is_ok()
    });

    // The semantic manifest omits the storage revision. Re-encoding a row
    // must not invent a second page or place it outside this import.
    let rows = [3, PAGE_REVISION - 1, PAGE_REVISION + 1, PAGE_REVISION].map(|revision| {
        let (key, raw) = page.rows[0].encode_selected(g, revision).unwrap();
        store(&key, &raw);
        scan(&keys, true).is_ok()
    });
    let mut evidence = SourceBootstrapEvidence {
        pending: page.pending.clone(),
        observed_cut: page.pending.created,
        policy_sha256: page.policy_sha256,
        verified_original_authority: page.verified_original_authority.clone(),
        signer_key: page.signer_key,
        signature: [0; 64],
    };
    evidence.signature = fixture_sign(&provider, &evidence.canonical_signed_body().unwrap());
    evidence
        .verify(&page.pending, &policy, APPLIED, &provider)
        .unwrap();
    let receipt_key = receipt::source_bootstrap_receipt_key(g).unwrap();
    let receipts = [PAGE_REVISION - 1, PAGE_REVISION, PAGE_REVISION + 1].map(|index| {
        let receipt = SourceBootstrapReceipt {
            initial_rows_sha256,
            evidence: evidence.clone(),
            admitted: PersistedLogId { index, ..APPLIED },
        };
        store(&receipt_key, &receipt.encode().unwrap());
        scan(&keys, false).is_ok()
    });

    // After activation, ordinary source writes may advance the budget without
    // changing the immutable import progress or its original signed receipt.
    let active = ScopeRoute {
        state: RouteState::Active,
        ..route
    };
    let qualified = ScopeRecoveryQualified {
        route: page.pending.route.clone(),
        created: page.pending.created,
        activated: PersistedLogId {
            index: PAGE_REVISION + 2,
            ..APPLIED
        },
        floor_applied: PersistedLogId {
            index: PAGE_REVISION + 1,
            ..APPLIED
        },
        membership: page.pending.membership,
        stable_route_sha256: ScopeRecoveryQualified::stable_route_sha256(&active).unwrap(),
        proof_sha256: [1; 32],
        retained_through: clock,
        authorization_valid_through: clock,
    };
    let mut batch = AtomicBatch::new(limits);
    batch
        .put(
            Family::State,
            &directory::scope_key(g, S).unwrap(),
            &active.encode().unwrap(),
        )
        .unwrap();
    batch
        .delete(
            Family::State,
            &scope::scope_recovery_pending_key(g).unwrap(),
        )
        .unwrap();
    batch
        .put(
            Family::State,
            &release::scope_recovery_qualified_key(g, S).unwrap(),
            &qualified.encode().unwrap(),
        )
        .unwrap();
    batch
        .put(
            Family::State,
            &budget_key,
            &used.encode(APPLIED.index).unwrap(),
        )
        .unwrap();
    assert_eq!(open().commit(batch).unwrap(), CommitOutcome::Applied);
    let active_budget = scan(&keys, true);
    let reject_active_substitution = || {
        for reopen in [true, false] {
            let error = scan(&keys, reopen).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("active tenant roster differs from signed import"),
                "{error}"
            );
        }
    };
    let signed = open().read(Family::State, &receipt_key).unwrap().unwrap();
    let mut foreign = SourceBootstrapReceipt::decode(&signed).unwrap();
    foreign.initial_rows_sha256[0] ^= 1;
    store(&receipt_key, &foreign.encode().unwrap());
    reject_active_substitution();
    store(&receipt_key, &signed);
    // Canonical, same size and revision, fresh storage checksum. Even
    // recomputing the entire witness cannot replace the signed root.
    store(&tenant_key, &changed);
    reject_active_substitution();
    let substituted = {
        let db = open();
        let view = db.read_view().unwrap();
        let mut roster = policy::InitialSourceRoster::new();
        for key in &keys {
            let raw = view.read(Family::State, key).unwrap().unwrap();
            roster.observe(&key[9..], &raw).unwrap();
        }
        roster.initial_rows_sha256()
    };
    assert_ne!(substituted, initial_rows_sha256);
    foreign.initial_rows_sha256 = substituted;
    store(&receipt_key, &foreign.encode().unwrap());
    reject_active_substitution();
    store(&receipt_key, &signed);
    store(&tenant_key, &original);
    assert_eq!(scan(&keys, true).unwrap(), bounds);
    assert_eq!(scan(&keys, false).unwrap(), bounds);
    let (_, cell) = AclCell::decode(&original).unwrap();
    for revision in [3, PAGE_REVISION + 1, APPLIED.index] {
        store(&tenant_key, &cell.encode(revision).unwrap());
        let error = scan(&keys, false).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("tenant authority revision outside signed import"),
            "{error}"
        );
    }
    for (invalid, expected) in invalid_tenant_limits(&original) {
        assert_eq!(AclCell::decode(&invalid), Err(expected));
        store(&tenant_key, &invalid);
        for reopen in [false, true] {
            assert!(scan(&keys, reopen).is_err());
        }
    }
    store(&tenant_key, &original);
    assert_eq!(scan(&keys, false).unwrap(), bounds);
    let active_budgets = [
        PAGE_REVISION - 1,
        PAGE_REVISION,
        PAGE_REVISION + 1,
        qualified.activated.index,
        qualified.activated.index + 1,
    ]
    .map(|revision| {
        store(&budget_key, &used.encode(revision).unwrap());
        scan(&keys, false).is_ok()
    });
    store(
        &receipt_key,
        &SourceBootstrapReceipt {
            initial_rows_sha256,
            evidence,
            admitted: qualified.activated,
        }
        .encode()
        .unwrap(),
    );
    let coincident_activation = scan(&keys, false).is_ok();

    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(active_budget.unwrap(), bounds);
    assert_eq!(
        qualifications,
        [false, false, false, true, true, false, false],
        "absent, pre-policy, future, policy, preceding page, at page, after page"
    );
    assert!(
        !displaced_policy,
        "policy must match its scope creation revision"
    );
    assert_eq!(
        active_budgets,
        [false, true, false, false, true],
        "active domain budget must be unchanged or charged after activation"
    );
    assert!(!coincident_activation, "activation must follow the receipt");
    assert!(!unearned_budget, "domain budget advanced before any page");
    assert_eq!(
        budgets,
        [false, false, true],
        "budget and progress must be atomic"
    );
    assert_eq!(
        rows,
        [false, false, false, true],
        "single-page row revisions"
    );
    assert_eq!(
        receipts,
        [false, false, true],
        "receipt must follow the final page"
    );
}
