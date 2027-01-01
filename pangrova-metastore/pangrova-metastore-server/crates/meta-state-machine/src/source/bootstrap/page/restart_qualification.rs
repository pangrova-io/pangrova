use super::*;
use meta_protocol::source::policy::source_scope_policy_key;
use meta_protocol::{
    command::InstantValue,
    source::acl::AclCell,
    source::bootstrap::receipt::{
        SourceBootstrapEvidence, SourceBootstrapReceipt, VerifiedSourceBootstrap,
    },
    source::policy::SourceScopePolicy,
};
use meta_storage::{BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity};
#[path = "../../../../../testing/source_bootstrap.rs"]
mod source_vectors;
use source_vectors::{hex as decode, CONFIG, PAGE, POLICY};

// Independent signed completion fixture for the original manifest.
const COMPLETE:&str=concat!(
  "00d80035000000000000000000400000000000000002000000a0000c746573742d636c757374657200010100257379737465",
  "6d2f73656375726974792d736f757263652d7075626c69636174696f6e2f7631000000000000000100000000000000020000",
  "0000000000010000000000000001000000000000000100000000000000020000000000000001000000000000000100000000",
  "000000010a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0ac07a19ae4a767205a205b696caea",
  "5b8209ef30b4460417f00866f967614f9e9700000000000000010000000000000001000000000000000a77491c87a422f0da",
  "9481868c44de8e578e0549009b18f5a12c50d93946eff8600106060606060606060606060606060606060606060606060606",
  "06060606060606005a707269766174652f696d706f72742f666978747572652f646136386336636132613633316462356333",
  "313434323966666633393532316136376333396334623737336664633865346562623565353936653735633061632e706200",
  "48666978747572652d6461363863366361326136333164623563333134343239666666333935323161363763333963346237",
  "373366646338653465626235653539366537356330616300000000000008d9da68c6ca2a631db5c314429fff39521a67c39c",
  "4b773fdc8e4ebb5e596e75c0ac90be355a7605bfbc65c4e6596951e8afa924039502b684b099f32368564a5afd0909090909",
  "090909090909090909090909090909090909090909090909090909000000000000000900000000000008aa00000000000000",
  "05000000000000005700000000000001f40000000000000100000000000001000000000001d75a980182b10ab7d54bfed3c9",
  "64073a0ee172f3daa62325af021a68f707511a51ae95e72982e0cd1892f8b063c4cc428ddc103e791c3712624660bdcd8d69",
  "0b649818f09357c1925123a1cde21ad6527edf9878c3eb23c5d78a6831fa38420f",
);

#[test]
fn signed_original_initial_roster_same_after_two_independent_physical_generations_and_reopen() {
    let (_, policy) = SourceScopePolicy::decode(&decode(POLICY)).unwrap();
    let page = SourceBootstrapImportPage::decode(&decode(PAGE)).unwrap();
    let evidence = SourceBootstrapEvidence::decode(&decode(COMPLETE)).unwrap();
    let config = meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(
        &decode(CONFIG),
    )
    .unwrap()
    .1;
    let pending = &page.pending;
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let id = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    let clock = InstantValue {
        epoch_second: 2,
        nano: 0,
    };
    let root = std::env::temp_dir().join(format!(
        "meta-source-bootstrap-restart-{}",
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
    let limits = BatchLimits::new(2048, 16 * 1024, 2 * 1024 * 1024, 32 * 1024 * 1024).unwrap();
    let mut receipts = Vec::new();
    for generation in [7, 19] {
        let name = format!("db-{generation}");
        let path = GroupDirectory::new(&root, std::ffi::OsStr::new(&name)).unwrap();
        let identity = StorageIdentity::new(b"test-source-bootstrap", b"test-format", 128).unwrap();
        let db = GroupDb::create_new(&path, &identity, limits).unwrap();
        let mut b = AtomicBatch::new(limits);
        b.put(
            Family::State,
            &source_scope_policy_key(generation).unwrap(),
            &policy.encode(2).unwrap(),
        )
        .unwrap();
        b.put(
            Family::State,
            &source_domain_budget_key(generation).unwrap(),
            &policy.domain_budget().unwrap().encode(2).unwrap(),
        )
        .unwrap();
        assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
        {
            let view = db.read_view().unwrap();
            assert!(crate::source::activation::prepare_source_bootstrap_receipt(
                &view,
                generation,
                id(10),
                id(11),
                clock,
                &policy,
                pending,
                &evidence,
                &provider
            )
            .is_err());
            assert!((SourceImportView {
                view: &view,
                generation,
                previous: id(9),
                clock,
                policy: &policy,
                pending,
                provider: &provider
            })
            .prepare_page(id(10), &page)
            .is_err());
            config.verify(&policy, &provider).unwrap();
            let mut b = AtomicBatch::new(limits);
            b.put(
                Family::State,
                &meta_protocol::source::qualification::catalog_config_qualification_key(generation)
                    .unwrap(),
                &config.encode(3).unwrap(),
            )
            .unwrap();
            drop(view);
            assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
            let view = db.read_view().unwrap();
            let mut wrong = page.clone();
            wrong.signature[0] ^= 1;
            assert!(matches!(
                (SourceImportView {
                    view: &view,
                    generation,
                    previous: id(9),
                    clock,
                    policy: &policy,
                    pending,
                    provider: &provider
                })
                .prepare_page(id(10), &wrong)
                .unwrap(),
                Err(RootActorRejection::PermissionDenied)
            ));
            let plan = (SourceImportView {
                view: &view,
                generation,
                previous: id(9),
                clock,
                policy: &policy,
                pending,
                provider: &provider,
            })
            .prepare_page(id(10), &page)
            .unwrap()
            .unwrap();
            assert_eq!(plan.progress.records, policy.initial_authority.records);
            let mut b = AtomicBatch::new(limits);
            plan.append_to(&mut b).unwrap();
            drop(view);
            assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
        }
        // The complete selected tenant roster is positive original signed material.
        // Physical loss, cross-tenant substitution, and unmatched active custody
        // must not be treated as a new empty SQL session population.
        {
            use meta_protocol::source::session::{
                sql_roster_principal_commitment, sql_tenant_roster_key, SqlActiveMember,
                SqlSessionCell, SqlTenantRoster,
            };
            let key = sql_tenant_roster_key(generation, "tenant-a").unwrap();
            let raw = db
                .read_view()
                .unwrap()
                .read(Family::State, &key)
                .unwrap()
                .unwrap();
            assert!(
                matches!(SqlSessionCell::decode(&raw).unwrap().1,SqlSessionCell::TenantRoster(r) if r.require_tenant("tenant-a").is_ok() && r.active.is_empty())
            );
            let foreign = SqlSessionCell::TenantRoster(SqlTenantRoster::empty("tenant-b").unwrap())
                .encode(10)
                .unwrap();
            let unknown = SqlSessionCell::TenantRoster(SqlTenantRoster {
                active: vec![SqlActiveMember {
                    principal_sha256: sql_roster_principal_commitment("alice").unwrap(),
                    session_id: [23; 16],
                    expires_at: InstantValue {
                        epoch_second: 20,
                        nano: 0,
                    },
                }],
                ..SqlTenantRoster::empty("tenant-a").unwrap()
            })
            .encode(10)
            .unwrap();
            for replacement in [None, Some(foreign), Some(unknown)] {
                let mut b = AtomicBatch::new(limits);
                match replacement {
                    Some(ref cell) => b.put(Family::State, &key, cell).unwrap(),
                    None => b.delete(Family::State, &key).unwrap(),
                };
                assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
                {
                    let view = db.read_view().unwrap();
                    assert!(crate::source::activation::prepare_source_bootstrap_receipt(
                        &view,
                        generation,
                        id(10),
                        id(11),
                        clock,
                        &policy,
                        pending,
                        &evidence,
                        &provider
                    )
                    .is_err());
                }
                let mut b = AtomicBatch::new(limits);
                b.put(Family::State, &key, &raw).unwrap();
                assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
            }
        }
        drop(db);
        let db = GroupDb::open_existing(&path, &identity, limits).unwrap();
        {
            let view = db.read_view().unwrap();
            let exact = (SourceImportView {
                view: &view,
                generation,
                previous: id(10),
                clock,
                policy: &policy,
                pending,
                provider: &provider,
            })
            .prepare_page(id(11), &page)
            .unwrap()
            .unwrap();
            assert!(exact.writes.is_empty());
            let completed = crate::source::activation::prepare_source_bootstrap_receipt(
                &view,
                generation,
                id(10),
                id(11),
                clock,
                &policy,
                pending,
                &evidence,
                &provider,
            )
            .unwrap();
            receipts.push(completed.receipt.encode().unwrap());
            let mut b = AtomicBatch::new(limits);
            completed.append_to(&mut b).unwrap();
            drop(view);
            assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
        }
        drop(db);
        let db = GroupDb::open_existing(&path, &identity, limits).unwrap();
        {
            let view = db.read_view().unwrap();
            let raw = view
                .read(
                    Family::State,
                    &source_bootstrap_receipt_key(generation).unwrap(),
                )
                .unwrap()
                .unwrap();
            let receipt = SourceBootstrapReceipt::decode(&raw).unwrap();
            let proof =
                VerifiedSourceBootstrap::qualify(receipt, pending, &policy, id(11), &provider)
                    .unwrap();
            let plan = crate::source::activation::prepare_source_scope_activation(
                &view,
                generation,
                id(11),
                clock,
                &policy,
                pending,
                &proof,
                &provider,
            )
            .unwrap();
            let mut b = AtomicBatch::new(limits);
            plan.compare_selected(&mut b).unwrap();
            // Test-only idempotent physical write forces native CAS evaluation;
            // real root promotion owns its own same-batch directory mutations.
            b.put(
                Family::State,
                &source_scope_policy_key(generation).unwrap(),
                &policy.encode(2).unwrap(),
            )
            .unwrap();
            drop(view);
            assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
            // Same receipt, same physical byte occupancy, altered original ACL
            // logical revision must deny activation despite valid original signature.
            let changed = AclCell::AuthorizationRevision(6);
            let mut b = AtomicBatch::new(limits);
            b.put(
                Family::State,
                &changed.identity().key(generation).unwrap(),
                &changed.encode(12).unwrap(),
            )
            .unwrap();
            assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
            let view = db.read_view().unwrap();
            assert!(crate::source::activation::prepare_source_scope_activation(
                &view,
                generation,
                id(12),
                clock,
                &policy,
                pending,
                &proof,
                &provider
            )
            .is_err());
        }
        drop(db);
    }
    assert_eq!(receipts[0], receipts[1]);
    std::fs::remove_dir_all(root).unwrap();
}

fn fixture_signer(provider: &rustls::crypto::CryptoProvider) -> Box<dyn rustls::sign::Signer> {
    let key=rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(decode("302e020100300506032b6570042204209d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")));
    provider
        .key_provider
        .load_private_key(key)
        .unwrap()
        .choose_scheme(&[rustls::SignatureScheme::ED25519])
        .unwrap()
}

#[test]
fn two_signed_pages_share_preflight_and_exact_catalog_capacity() {
    use meta_protocol::source::qualification::{
        catalog_config_qualification_key, InstallCatalogConfigQualification,
    };
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let signing = fixture_signer(&provider);
    let id = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    let clock = InstantValue {
        epoch_second: 2,
        nano: 0,
    };
    let g = 7;
    let original = SourceBootstrapImportPage::decode(&decode(PAGE)).unwrap();
    let pending = &original.pending;
    let catalog = original
        .rows
        .iter()
        .find(|row| row.is_current_catalog())
        .unwrap();
    let (key, raw) = catalog.encode_selected(g, 11).unwrap();
    let catalog_bytes = (key.len() + raw.len()) as u64;
    let root = std::env::temp_dir().join(format!("meta-source-two-pages-{}", std::process::id()));
    let mut dir = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir.mode(0o700);
    }
    dir.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let limits = BatchLimits::new(2048, 16 * 1024, 2 * 1024 * 1024, 32 * 1024 * 1024).unwrap();
    // The four actual related-row reads are membership -> tenant, tenant
    // -> roster, direct roles -> grants and current catalog -> revision.
    for (limit, refs) in [
        (catalog_bytes - 1, 4),
        (catalog_bytes, 3),
        (catalog_bytes, 4),
    ] {
        let mut policy = SourceScopePolicy::decode(&decode(POLICY)).unwrap().1;
        policy.initial_authority.pages = 2;
        policy.catalog_baseline_max_bytes = limit;
        policy.initial_authority.reference_records = refs;
        let mut config = InstallCatalogConfigQualification::decode(&decode(CONFIG))
            .unwrap()
            .1;
        config.scope_policy_sha256 = policy.commitment().unwrap();
        config.verify(&policy, &provider).unwrap();
        let path = GroupDirectory::new(&root, std::ffi::OsStr::new(&format!("db-{limit}-{refs}")))
            .unwrap();
        let identity = StorageIdentity::new(b"source-two-pages", b"test-format", 128).unwrap();
        let db = GroupDb::create_new(&path, &identity, limits).unwrap();
        let mut b = AtomicBatch::new(limits);
        for (key, raw) in [
            (
                source_scope_policy_key(g).unwrap(),
                policy.encode(2).unwrap(),
            ),
            (
                source_domain_budget_key(g).unwrap(),
                policy.domain_budget().unwrap().encode(2).unwrap(),
            ),
            (
                catalog_config_qualification_key(g).unwrap(),
                config.encode(3).unwrap(),
            ),
        ] {
            b.put(Family::State, &key, &raw).unwrap();
        }
        assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
        let mut first = original.clone();
        let mut last = original.clone();
        use meta_protocol::source::bootstrap::import::SourceBootstrapCell;
        let version_at = first
            .rows
            .iter()
            .position(|r| {
                matches!(
                    r,
                    SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(_))
                )
            })
            .unwrap();
        last.rows = first.rows.split_off(version_at + 1);
        last.ordinal = 1;
        assert!(last.rows.iter().any(|row| row.is_current_catalog()));
        for page in [&mut first, &mut last] {
            page.verified_original_authority = policy.initial_authority.clone();
            page.policy_sha256 = policy.commitment().unwrap();
            page.signature = signing
                .sign(&page.canonical_signed_body().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
        }
        let view = db.read_view().unwrap();
        let import = SourceImportView {
            view: &view,
            generation: g,
            previous: id(9),
            clock,
            policy: &policy,
            pending,
            provider: &provider,
        };
        // Neither a wrong signed revision nor a prefix that skips its key
        // can be repaired by any later strictly increasing page.
        let mut changed = first.clone();
        changed.rows[version_at] = SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(
            policy.initial_authority.authorization_revision + 1,
        ));
        let mut omitted = first.clone();
        omitted.rows[version_at] = last.rows[0].clone();
        let mut reversed = first.clone();
        reversed.rows.push(SourceBootstrapCell::Subject(
            meta_protocol::source::subject::SourceSubjectAttestation {
                issuer_certificate_sha256: [19; 32],
                issuer_enrollment_revision: 1,
                query_operation_id: b"query".to_vec(),
                tenant: "tenant-a".into(),
                principal: "owner".into(),
                authority: meta_protocol::source::subject::SubjectAuthority::Session { id: [20; 16], revision: 0 },
                original_query_admission_sha256: [21; 32],
                authenticated_at: clock,
                admitted_at: clock,
                expires_at: InstantValue {
                    epoch_second: 100,
                    nano: 0,
                },
                statement_sha256: [22; 32],
            },
        ));
        for mut invalid in [reversed, changed, omitted] {
            invalid.signature = signing
                .sign(&invalid.canonical_signed_body().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
            invalid.verify(pending, &policy, id(9), &provider).unwrap();
            assert_eq!(
                invalid.operation_id().unwrap(),
                first.operation_id().unwrap()
            );
            assert_eq!(
                import.check_page(&invalid).unwrap(),
                Err(RootActorRejection::Conflict)
            );
            assert!(matches!(
                import.prepare_page(id(10), &invalid).unwrap(),
                Err(RootActorRejection::Conflict)
            ));
        }
        import.check_page(&first).unwrap().unwrap();
        let first_plan = import.prepare_page(id(10), &first).unwrap().unwrap();
        let mut batch = AtomicBatch::new(limits);
        first_plan.append_to(&mut batch).unwrap();
        drop(view);
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        drop(db);
        let db = GroupDb::open_existing(&path, &identity, limits).unwrap();
        let view = db.read_view().unwrap();
        let preview = (SourceImportView {
            view: &view,
            generation: g,
            previous: id(10),
            clock,
            policy: &policy,
            pending,
            provider: &provider,
        })
        .check_page(&last)
        .unwrap();
        let plan = (SourceImportView {
            view: &view,
            generation: g,
            previous: id(10),
            clock,
            policy: &policy,
            pending,
            provider: &provider,
        })
        .prepare_page(id(11), &last)
        .unwrap();
        if limit < catalog_bytes || refs < 4 {
            let rejection = if limit < catalog_bytes {
                RootActorRejection::Capacity
            } else {
                RootActorRejection::Conflict
            };
            assert_eq!(preview, Err(rejection));
            assert_eq!(plan.err(), Some(rejection));
            let progress_key = source_bootstrap_import_progress_key(g).unwrap();
            let progress = view.read(Family::State, &progress_key).unwrap().unwrap();
            assert_eq!(
                SourceBootstrapImportProgress::decode(&progress)
                    .unwrap()
                    .1
                    .next_ordinal,
                1
            );
            assert!(view.read(Family::State, &key).unwrap().is_none());
        } else {
            preview.unwrap();
            let plan = plan.unwrap();
            assert!(plan.progress.complete(pending, &policy).unwrap());
            let mut batch = AtomicBatch::new(limits);
            plan.append_to(&mut batch).unwrap();
            drop(view);
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
            assert_eq!(db.read(Family::State, &key).unwrap(), Some(raw.clone()));
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn correctly_signed_and_charged_foreign_empty_roster_cannot_complete_activation() {
    use meta_protocol::{
        source::bootstrap::import::SourceBootstrapCell,
        source::policy::InitialSourceRoster,
        source::session::{SqlSessionCell, SqlTenantRoster},
    };
    use sha2::{Digest, Sha256};
    let mut policy = SourceScopePolicy::decode(&decode(POLICY)).unwrap().1;
    let mut page = SourceBootstrapImportPage::decode(&decode(PAGE)).unwrap();
    page.rows
        .push(SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
            SqlTenantRoster::empty("tenant-b").unwrap(),
        )));
    page.rows
        .sort_by_key(|r| r.encode_selected(1, 1).unwrap().0);
    let mut roster = InitialSourceRoster::new();
    let (mut max_key, mut max_value) = (0, 0);
    let mut manifest = b"PANGROVA-CONTROLLED-ORIGINAL-SOURCE-FIXTURE-V17\0".to_vec();
    manifest.extend((page.rows.len() as u64).to_be_bytes());
    for row in &page.rows {
        let (key, raw) = row.encode_selected(1, 1).unwrap();
        let relative = &key[9..];
        roster.observe(relative, &raw).unwrap();
        max_key = max_key.max(key.len());
        max_value = max_value.max(raw.len());
        manifest.extend((relative.len() as u32).to_be_bytes());
        manifest.extend(relative);
        manifest.extend((raw.len() as u32).to_be_bytes());
        manifest.extend(raw);
    }
    let (hash, records, bytes) = roster.finish();
    let sha: [u8; 32] = Sha256::digest(&manifest).into();
    let hex = sha.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let a = &mut policy.initial_authority;
    a.semantic_roster_sha256 = hash;
    a.records = records;
    a.bytes = bytes;
    a.max_key_bytes = max_key as u64;
    a.max_value_bytes = max_value as u64;
    a.exact_manifest.object_key = format!("private/import/fixture/{hex}.pb");
    a.exact_manifest.version_id = format!("fixture-{hex}");
    a.exact_manifest.size_bytes = i64::try_from(manifest.len()).unwrap();
    a.exact_manifest.content_sha256 = sha;
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let signing = fixture_signer(&provider);
    page.verified_original_authority = policy.initial_authority.clone();
    page.policy_sha256 = policy.commitment().unwrap();
    page.signature = signing
        .sign(&page.canonical_signed_body().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    let mut evidence = SourceBootstrapEvidence::decode(&decode(COMPLETE)).unwrap();
    evidence.policy_sha256 = page.policy_sha256;
    evidence.verified_original_authority = page.verified_original_authority.clone();
    evidence.signature = signing
        .sign(&evidence.canonical_signed_body().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    let mut config =
        meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(&decode(
            CONFIG,
        ))
        .unwrap()
        .1;
    config.scope_policy_sha256 = page.policy_sha256;
    config.verify(&policy, &provider).unwrap();
    let pending = &page.pending;
    let id = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    page.verify(pending, &policy, id(10), &provider).unwrap();
    evidence
        .verify(pending, &policy, id(10), &provider)
        .unwrap();
    let root = std::env::temp_dir().join(format!(
        "meta-source-bootstrap-orphan-roster-{}",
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
    let limits = BatchLimits::new(2048, 16 * 1024, 2 * 1024 * 1024, 32 * 1024 * 1024).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let identity = StorageIdentity::new(b"test-source-orphan", b"test-format", 128).unwrap();
    let generation = 7;
    let db = GroupDb::create_new(&path, &identity, limits).unwrap();
    let mut batch = AtomicBatch::new(limits);
    batch
        .put(
            Family::State,
            &source_scope_policy_key(generation).unwrap(),
            &policy.encode(2).unwrap(),
        )
        .unwrap();
    batch
        .put(
            Family::State,
            &source_domain_budget_key(generation).unwrap(),
            &policy.domain_budget().unwrap().encode(2).unwrap(),
        )
        .unwrap();
    batch
        .put(
            Family::State,
            &meta_protocol::source::qualification::catalog_config_qualification_key(generation)
                .unwrap(),
            &config.encode(3).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    {
        let view = db.read_view().unwrap();
        let clock = InstantValue {
            epoch_second: 2,
            nano: 0,
        };
        assert!(matches!(
            (SourceImportView {
                view: &view,
                generation,
                previous: id(9),
                clock,
                policy: &policy,
                pending,
                provider: &provider
            })
            .check_page(&page)
            .unwrap(),
            Err(RootActorRejection::Conflict)
        ));
        assert!(matches!(
            (SourceImportView {
                view: &view,
                generation,
                previous: id(9),
                clock,
                policy: &policy,
                pending,
                provider: &provider
            })
            .prepare_page(id(10), &page)
            .unwrap(),
            Err(RootActorRejection::Conflict)
        ));
        let progress_key = source_bootstrap_import_progress_key(generation).unwrap();
        assert!(view.read(Family::State, &progress_key).unwrap().is_none());

        // Seed an independently malformed database to retain the restart
        // check. No production admission path can now create these rows.
        let projected = project_page(&page, &policy, None, generation, 10).unwrap();
        let budget = policy
            .domain_budget()
            .unwrap()
            .apply(&projected.deltas)
            .unwrap()
            .unwrap();
        assert_eq!(budget.used_records, records);
        let progress = SourceBootstrapImportProgress {
            pending_sha256: SourceBootstrapImportProgress::pending_sha256(pending).unwrap(),
            policy_sha256: page.policy_sha256,
            next_ordinal: 1,
            records,
            bytes,
            last_relative_key: projected.last_relative_key,
            last_page_sha256: page.commitment().unwrap(),
        };
        let mut b = AtomicBatch::new(limits);
        for (key, raw) in projected.rows {
            b.put(Family::State, &key, &raw).unwrap();
        }
        b.put(
            Family::State,
            &source_domain_budget_key(generation).unwrap(),
            &budget.encode(10).unwrap(),
        )
        .unwrap();
        b.put(Family::State, &progress_key, &progress.encode(10).unwrap())
            .unwrap();
        drop(view);
        assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    }
    {
        let view = db.read_view().unwrap();
        let result = crate::source::activation::prepare_source_bootstrap_receipt(
            &view,
            generation,
            id(10),
            id(11),
            InstantValue {
                epoch_second: 2,
                nano: 0,
            },
            &policy,
            pending,
            &evidence,
            &provider,
        );
        let error = result
            .err()
            .expect("otherwise canonical signed foreign roster must not qualify");
        assert!(
            error
                .to_string()
                .contains("source tenant/SQL session roster set mismatch"),
            "{error}"
        );
        assert!(view
            .read(
                Family::State,
                &source_bootstrap_receipt_key(generation).unwrap()
            )
            .unwrap()
            .is_none());
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
