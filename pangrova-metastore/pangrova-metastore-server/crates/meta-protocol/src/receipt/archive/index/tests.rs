use super::traversal::{
    read_admission_evidence, read_historical_admission_evidence, read_original_path,
};
use super::*;
use crate::authenticated_index::test_support::Tree;
use std::collections::BTreeMap;
fn reads() -> PathReadLimits {
    PathReadLimits {
        max_page_reads: DEPTH + 1,
        max_total_bytes: (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64,
    }
}
fn limits() -> ArchiveLimits {
    ArchiveLimits {
        max_object_bytes: 1024 * 1024,
        max_receipt_payload: 32768,
        max_roster_anchors: 16,
        max_leaf_bytes: 8192,
    }
}
fn object(key: &str, bytes: &[u8]) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [1; 32],
        object_key: key.into(),
        version_id: format!("v-{}", key.replace('/', "-")),
        size_bytes: bytes.len() as i64,
        content_sha256: sha(bytes),
    }
}
fn namespace() -> super::super::transfer::ArchiveNamespace {
    super::super::transfer::ArchiveNamespace {
        provider: ObjectProvider::S3,
        scope_sha256: [1; 32],
        key_prefix: "archive".into(),
    }
}
fn transfer(highwater: u64) -> ArchiveTransferState {
    ArchiveTransferState {
        cluster_incarnation: b"cluster".to_vec(),
        scope_id: crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),
        namespace: namespace(),
        highwater,
        active: crate::receipt::archive::transfer::ArchiveActiveTransfer::Idle,
    }
}
fn key(sequence: u64, kind: super::super::transfer::SlotKind) -> String {
    namespace()
        .key(
            b"cluster",
            crate::root_directory_model::EXECUTION_OWNER_SCOPE,
            sequence,
            kind,
        )
        .unwrap()
}
fn leaf(op: &[u8], sequence: u64) -> (ArchiveLeaf, Vec<u8>) {
    let receipt = crate::execution_owner_model::fixture_bulk_capacity(
        op.to_vec(),
        [3; 32],
        8,
        InstantValue {
            epoch_second: 100,
            nano: 0,
        },
    );
    let bytes = receipt.encode(limits().max_receipt_payload).unwrap();
    let leaf = ArchiveLeaf {
        scope_id: crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),
        operation_id: op.to_vec(),
        kind: ReceiptKind::ExecutionOwner,
        intent_sha256: [3; 32],
        absolute_deadline: receipt.absolute_deadline().unwrap(),
        applied_revision: 8,
        object: object(
            &key(sequence, super::super::transfer::SlotKind::Receipt),
            &bytes,
        ),
        offset: 0,
        length: bytes.len() as u64,
        receipt_sha256: sha(&bytes),
    };
    (leaf, bytes)
}
#[derive(Default)]
struct Fixture {
    pages: BTreeMap<String, (ImmutableObjectRef, Vec<u8>)>,
    reads: usize,
}
impl OriginalIndexReader for Fixture {
    fn read_original(&mut self, object: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        self.reads += 1;
        let (exact, bytes) = self
            .pages
            .get(&object.object_key)
            .ok_or(CodecError::Inconsistent)?;
        if exact != object {
            return Err(CodecError::Inconsistent);
        }
        Ok(bytes.clone())
    }
}
fn insert(root: &ArchiveRoot, fixture: &mut Fixture, op: &[u8], i: usize) -> ArchiveRoot {
    let (leaf, raw) = leaf(op, i as u64 + 1);
    let path = read_path(
        root,
        &transfer(i as u64),
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        op,
        fixture,
        limits(),
        reads(),
    )
    .unwrap();
    assert!(path.leaf.is_none());
    let bytes = prepare_page(root, &path, &leaf, limits()).unwrap();
    let object = object(
        &key(i as u64 + 1, super::super::transfer::SlotKind::Index),
        &bytes,
    );
    let candidate = verify_page_insert(
        root,
        &path,
        &leaf,
        &raw,
        object.clone(),
        &bytes,
        fixture_coverage(&leaf.object, &object, limits()),
        limits(),
    )
    .unwrap();
    fixture
        .pages
        .insert(object.object_key.clone(), (object, bytes));
    candidate.next
}
#[test]
fn persistent_one_page_insert_and_exact_bounded_lookup() {
    let mut fixture = Fixture::default();
    let mut root =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    let mut tree = Tree::new(DOMAIN);
    for i in 0..16 {
        let op = format!("op-{i}");
        root = insert(&root, &mut fixture, op.as_bytes(), i);
        let (leaf, _) = leaf(op.as_bytes(), i as u64 + 1);
        tree.set(
            operation_key(
                crate::root_directory_model::EXECUTION_OWNER_SCOPE,
                op.as_bytes(),
            )
            .unwrap(),
            Some(leaf.index_leaf(limits()).unwrap()),
        )
        .unwrap();
        assert_eq!(root.tree_sha256, tree.root());
    }
    assert_eq!(fixture.pages.len(), 16);
    assert_eq!(root.count, 16);
    fixture.reads = 0;
    assert!(read_path(
        &root,
        &transfer(16),
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"op-0",
        &mut fixture,
        limits(),
        PathReadLimits {
            max_page_reads: 1,
            max_total_bytes: 1
        }
    )
    .is_err());
    assert_eq!(fixture.reads, 0);
    for i in 0..16 {
        let op = format!("op-{i}");
        fixture.reads = 0;
        let path = read_path(
            &root,
            &transfer(16),
            crate::root_directory_model::EXECUTION_OWNER_SCOPE,
            op.as_bytes(),
            &mut fixture,
            limits(),
            reads(),
        )
        .unwrap();
        let canonical = path.encode(limits()).unwrap();
        let path = OriginalPath::decode(&canonical, limits()).unwrap();
        assert_eq!(path.encode(limits()).unwrap(), canonical);
        assert_eq!(path.leaf.as_ref().unwrap().operation_id, op.as_bytes());
        assert!(fixture.reads <= DEPTH + 1);
        let p = path.proof().unwrap();
        assert!(matches!(
            lookup(
                &root,
                crate::root_directory_model::EXECUTION_OWNER_SCOPE,
                op.as_bytes(),
                ReceiptKind::ExecutionOwner,
                [3; 32],
                Some(&p),
                limits()
            )
            .unwrap(),
            LookupDecision::Historical(_)
        ));
    }
    let absent = read_path(
        &root,
        &transfer(16),
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"not-present",
        &mut fixture,
        limits(),
        reads(),
    )
    .unwrap();
    assert!(absent.leaf.is_none());
    assert_eq!(
        lookup(
            &root,
            crate::root_directory_model::EXECUTION_OWNER_SCOPE,
            b"not-present",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            Some(&absent.proof().unwrap()),
            limits()
        )
        .unwrap(),
        LookupDecision::ProvenNonmembership
    );
}
#[test]
fn full_reachable_retention_exact_multi_step_and_missing_original_denies() {
    use coverage::{CoverageBudget, CoverageCursor, CoverageStep, OriginalCoverageReader};
    struct Retained {
        fixture: Fixture,
        receipts: BTreeMap<String, Vec<u8>>,
        fail_receipt: bool,
        retention_calls: usize,
    }
    impl OriginalIndexReader for Retained {
        fn read_original(&mut self, o: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            self.fixture.read_original(o)
        }
    }
    impl WitnessedArchiveReader for Retained {
        fn new_witness(
            &mut self,
            r: Hash,
            b: PathReadLimits,
        ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
            Ok(FixtureWitnessBuilder::new(r, b))
        }
        fn read_exact(
            &mut self,
            o: &ImmutableObjectRef,
            usage: OriginalReadUse,
            _: &dyn WitnessProofSource,
        ) -> Result<Vec<u8>, CodecError> {
            if !matches!(usage,OriginalReadUse::Range{offset:0,length} if length==o.size_bytes as u64)
            {
                return Err(CodecError::Inconsistent);
            }
            if let Some(v) = self.receipts.get(&o.object_key) {
                if sha(v) != o.content_sha256 {
                    return Err(CodecError::Checksum);
                }
                Ok(v.clone())
            } else {
                self.read_original(o)
            }
        }
    }
    impl OriginalCoverageReader for Retained {
        fn fixed_retention_witnessed(
            &mut self,
            o: &ImmutableObjectRef,
            required: InstantValue,
            _: &dyn WitnessProofSource,
        ) -> Result<super::super::safety::FixedRetentionEvidence, CodecError> {
            self.retention_calls += 1;
            if self.fail_receipt && o.object_key.ends_with("/receipt") {
                return Err(CodecError::Inconsistent);
            }
            let retained = if o.object_key == key(1, super::super::transfer::SlotKind::Index) {
                InstantValue {
                    epoch_second: 400,
                    nano: 0,
                }
            } else {
                InstantValue {
                    epoch_second: 500,
                    nano: 0,
                }
            };
            super::super::safety::FixedRetentionEvidence::from_provider_observation(
                o,
                InstantValue {
                    epoch_second: 210,
                    nano: 0,
                },
                required,
                retained,
                limits().max_object_bytes,
            )
        }
        fn read_known_custody(
            &mut self,
            _: &super::super::captured_roster::CapturedArchiveScope,
            _: u64,
            _: super::super::transfer::SlotKind,
            _: &ImmutableObjectRef,
        ) -> Result<Vec<u8>, CodecError> {
            Err(CodecError::Inconsistent)
        }
        fn fixed_retention_known_custody(
            &mut self,
            _: &super::super::captured_roster::CapturedArchiveScope,
            _: u64,
            _: super::super::transfer::SlotKind,
            _: &ImmutableObjectRef,
            _: InstantValue,
        ) -> Result<super::super::safety::FixedRetentionEvidence, CodecError> {
            Err(CodecError::Inconsistent)
        }
    }
    let mut fixture = Fixture::default();
    let mut root =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    for i in 0..16 {
        root = insert(&root, &mut fixture, format!("cover-{i}").as_bytes(), i);
    }
    assert_eq!(
        root.min_retained_through,
        Some(InstantValue {
            epoch_second: 300,
            nano: 0
        })
    );
    let receipts = (0..16)
        .map(|i| {
            let (l, raw) = leaf(format!("cover-{i}").as_bytes(), i + 1);
            (l.object.object_key, raw)
        })
        .collect();
    let mut reader = Retained {
        fixture,
        receipts,
        fail_receipt: false,
        retention_calls: 0,
    };
    let required = InstantValue {
        epoch_second: 350,
        nano: 0,
    };
    let now = InstantValue {
        epoch_second: 210,
        nano: 0,
    };
    let transfer = ArchiveTransferState {
        cluster_incarnation: b"cluster".to_vec(),
        scope_id: crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),
        namespace: namespace(),
        highwater: 16,
        active: crate::receipt::archive::transfer::ArchiveActiveTransfer::Idle,
    };
    let mut cursor = CoverageCursor::begin(&root, &transfer, required, limits()).unwrap();
    let budget = CoverageBudget {
        max_pages: DEPTH + 1,
        max_page_bytes: (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64,
        max_retention_calls: 4,
        max_logical_receipt_bytes: 2 * MAX_PAGE_BYTES as u64,
    };
    let mut steps = 0;
    loop {
        steps += 1;
        match cursor
            .step(
                &root,
                &transfer,
                &mut reader,
                now,
                limits(),
                budget,
                &mut || Ok(now),
            )
            .unwrap()
        {
            CoverageStep::More {
                cursor: next,
                usage,
            } => {
                assert!(usage.pages_read <= DEPTH + 1 && usage.retention_calls <= 4);
                let checkpoint = next.checkpoint_bytes(&transfer, limits()).unwrap();
                let reference = object("archive/checkpoint", &checkpoint);
                cursor = CoverageCursor::restore_selected_checkpoint(
                    &root,
                    &transfer,
                    &reference,
                    &checkpoint,
                    limits(),
                )
                .unwrap();
            }
            CoverageStep::Complete { coverage, usage } => {
                assert!(usage.pages_read <= DEPTH + 1 && usage.retention_calls <= 4);
                assert_eq!(coverage.exact_count(), 16);
                assert_eq!(
                    coverage.minimum(),
                    InstantValue {
                        epoch_second: 400,
                        nano: 0
                    }
                );
                assert_eq!(coverage.expected_root(), root.commitment(limits()).unwrap());
                let renewed = coverage.candidate_root(&root, &transfer, limits()).unwrap();
                assert_eq!(renewed.tree_sha256, root.tree_sha256);
                assert_eq!(renewed.version, root.version);
                assert_ne!(
                    renewed.commitment(limits()).unwrap(),
                    root.commitment(limits()).unwrap()
                );
                break;
            }
        }
    }
    assert!(steps >= 8);
    assert_eq!(reader.retention_calls, 32);
    let mut changed = transfer.clone();
    changed.highwater += 1;
    let prior_reads = reader.fixture.reads;
    assert!(cursor
        .step(
            &root,
            &changed,
            &mut reader,
            now,
            limits(),
            budget,
            &mut || Ok(now)
        )
        .is_err());
    assert_eq!(reader.fixture.reads, prior_reads);
    changed = transfer.clone();
    changed.namespace.scope_sha256 = [2; 32];
    assert!(CoverageCursor::begin(&root, &changed, required, limits()).is_err());
    let before_bad = reader.fixture.reads;
    assert!(read_path(
        &root,
        &changed,
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"new",
        &mut reader,
        limits(),
        reads()
    )
    .is_err());
    assert_eq!(reader.fixture.reads, before_bad);
    let selected_path = read_path(
        &root,
        &transfer,
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"new",
        &mut reader,
        limits(),
        reads(),
    )
    .unwrap();
    selected_path
        .require_original_namespace(&transfer, limits())
        .unwrap();
    assert!(selected_path
        .require_original_namespace(&changed, limits())
        .is_err());

    let mut wrong = root.clone();
    wrong.min_retained_through = Some(InstantValue {
        epoch_second: 301,
        nano: 0,
    });
    assert!(cursor
        .step(
            &wrong,
            &transfer,
            &mut reader,
            now,
            limits(),
            budget,
            &mut || Ok(now)
        )
        .is_err());
    reader.fail_receipt = true;
    let cursor = CoverageCursor::begin(&root, &transfer, required, limits()).unwrap();
    assert!(cursor
        .step(
            &root,
            &transfer,
            &mut reader,
            now,
            limits(),
            budget,
            &mut || Ok(now)
        )
        .is_err());
}
#[test]
fn durable_coverage_one_page_cas_resume_and_exact_retention_renewal() {
    use super::super::{
        safety::{ArchiveSafetyBarrier, FixedRetentionEvidence},
        transfer::ProviderIdentity,
        transfer::{ArchiveActor, ArchiveAuthority},
    };
    use crate::{command_model::MetaScopeRoute, storage_model::PersistedLogId};
    use coverage::{CoverageIdentity, CoveragePageEvidence, CoverageProgress, DurableCoverage};
    let t = |epoch_second| InstantValue {
        epoch_second,
        nano: 0,
    };
    let id = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    let mut fixture = Fixture::default();
    let mut root =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    let mut receipts = BTreeMap::new();
    for i in 0..16 {
        let op = format!("durable-{i}");
        root = insert(&root, &mut fixture, op.as_bytes(), i);
        let (l, raw) = leaf(op.as_bytes(), i as u64 + 1);
        receipts.insert(l.object.object_key.clone(), (l.object, raw));
    }
    let transfer = transfer(16);
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: root.scope_id.clone(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    };
    let actor = ArchiveAuthority {
        actor: ArchiveActor {
            execution_id: "execution".into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fencing_token: 1,
        },
        credential_sha256: [7; 32],
        scoped_role_sha256: [8; 32],
    };
    let provider = ProviderIdentity {
        certificate_sha256: [9; 32],
        enrollment_revision: 1,
        enrollment_sha256: [10; 32],
        process_sha256: [11; 32],
    };
    let policy = [12; 32];
    let identity = CoverageIdentity::new(
        route.clone(),
        &root,
        &transfer,
        policy,
        id(20),
        t(210),
        t(350),
        actor.clone(),
        provider.clone(),
        limits(),
    )
    .unwrap();
    let mut progress = CoverageProgress::begin(identity, &root, &transfer, limits()).unwrap();
    assert!(progress
        .complete(
            progress.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(20),
            id(21),
            t(220),
            limits()
        )
        .is_err());
    // Walk the exact pending target via the common rooted parser in the same
    // order as production traversal; fixed one-entry checkpoint round trip.
    for i in 0..16u64 {
        let assembled = progress
            .require_selected(&root, &transfer, id(20 + i), limits())
            .unwrap();
        let target = assembled.next_object().unwrap();
        let page_bytes = fixture.pages.get(&target.object_key).unwrap().1.clone();
        let domain = ArchiveDomain {
            scope: &root.scope_id,
            limits: limits(),
            transfer: Some(&transfer),
        };
        let body = physical::verify_subtree_bytes(
            &domain,
            &assembled.next_node().unwrap(),
            Some(assembled.next_prefix().unwrap()),
            &page_bytes,
            MAX_PAGE_BYTES as u64,
        )
        .unwrap();
        let leaf = ArchiveLeaf::decode(body.body().unwrap(), limits()).unwrap();
        let raw = receipts.get(&leaf.object.object_key).unwrap().1.clone();
        let evidence = CoveragePageEvidence {
            page: page_bytes,
            receipt: raw,
            page_retention: FixedRetentionEvidence::from_provider_observation(
                &target,
                t(215),
                t(350),
                t(400),
                limits().max_object_bytes,
            )
            .unwrap(),
            receipt_retention: FixedRetentionEvidence::from_provider_observation(
                &leaf.object,
                t(216),
                t(350),
                t(410),
                limits().max_object_bytes,
            )
            .unwrap(),
        };
        let digest = progress.commitment().unwrap();
        assert!(progress
            .advance(
                [0; 32],
                &route,
                &root,
                &transfer,
                policy,
                &actor,
                &provider,
                id(20 + i),
                id(21 + i),
                t(220),
                &evidence,
                limits()
            )
            .is_err());
        let mut bad = evidence.clone();
        bad.receipt[0] ^= 1;
        assert!(progress
            .advance(
                digest,
                &route,
                &root,
                &transfer,
                policy,
                &actor,
                &provider,
                id(20 + i),
                id(21 + i),
                t(220),
                &bad,
                limits()
            )
            .is_err());
        progress = progress
            .advance(
                digest,
                &route,
                &root,
                &transfer,
                policy,
                &actor,
                &provider,
                id(20 + i),
                id(21 + i),
                t(220),
                &evidence,
                limits(),
            )
            .unwrap();
        let barrier = ArchiveSafetyBarrier {
            scope_id: root.scope_id.clone(),
            epoch: 0,
            verified: None,
            coverage: DurableCoverage {
                progress: Some(progress.clone()),
                completed: None,
                last_cancelled: None,
            },
        };
        let raw = barrier.encode(21 + i, limits().max_object_bytes).unwrap();
        let (_, restored) = ArchiveSafetyBarrier::decode(&raw, limits().max_object_bytes).unwrap();
        let Some(restored) = restored.coverage.progress else {
            panic!("progress lost")
        };
        assert_eq!(restored, progress);
        progress = restored;
        assert!(raw.len() <= super::super::safety::MAX_BARRIER_BYTES + 56);
    }
    let mut complete = progress
        .complete(
            progress.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(36),
            id(37),
            t(220),
            limits(),
        )
        .unwrap();
    assert_eq!(complete.count, 16);
    assert_eq!(complete.minimum, t(400));
    let renewed = complete
        .renew_idle_root(&root, &transfer, limits())
        .unwrap();
    assert_eq!(renewed.tree_sha256, root.tree_sha256);
    assert_eq!(renewed.version, root.version);
    assert_ne!(
        renewed.commitment(limits()).unwrap(),
        root.commitment(limits()).unwrap()
    );
    assert!(complete
        .require_selected(
            &route,
            &root,
            &transfer,
            policy,
            id(37),
            t(350),
            t(220),
            limits()
        )
        .is_err());
    assert_eq!(
        complete
            .require_selected(
                &route,
                &renewed,
                &transfer,
                policy,
                id(37),
                t(350),
                t(220),
                limits()
            )
            .unwrap(),
        t(400)
    );
    let mut changed = transfer.clone();
    changed.highwater += 1;
    assert!(complete
        .require_selected(
            &route,
            &renewed,
            &changed,
            policy,
            id(37),
            t(350),
            t(220),
            limits()
        )
        .is_err());
    assert!(complete
        .require_selected(
            &route,
            &renewed,
            &transfer,
            policy,
            id(37),
            t(401),
            t(220),
            limits()
        )
        .is_err());
    let later = CoverageIdentity::new(
        route.clone(),
        &renewed,
        &transfer,
        policy,
        id(38),
        t(221),
        t(450),
        actor.clone(),
        provider.clone(),
        limits(),
    )
    .unwrap();
    let progress = CoverageProgress::begin(later, &renewed, &transfer, limits()).unwrap();
    let mut barrier = ArchiveSafetyBarrier {
        scope_id: root.scope_id.clone(),
        epoch: 0,
        verified: None,
        coverage: DurableCoverage {
            completed: Some(complete.clone()),
            progress: Some(progress.clone()),
            last_cancelled: None,
        },
    };
    let encoded = barrier.encode(38, limits().max_object_bytes).unwrap();
    let (_, decoded) = ArchiveSafetyBarrier::decode(&encoded, limits().max_object_bytes).unwrap();
    assert_eq!(decoded, barrier);
    assert!(progress
        .complete(
            progress.commitment().unwrap(),
            &route,
            &renewed,
            &transfer,
            policy,
            &actor,
            &provider,
            id(38),
            id(39),
            t(222),
            limits()
        )
        .is_err());
    assert_eq!(
        decoded
            .coverage
            .completed
            .as_ref()
            .unwrap()
            .require_selected(
                &route,
                &renewed,
                &transfer,
                policy,
                id(38),
                t(350),
                t(221),
                limits()
            )
            .unwrap(),
        t(400)
    );
    barrier
        .coverage
        .cancel_progress(progress.commitment().unwrap(), id(39), t(222))
        .unwrap();
    assert_eq!(barrier.coverage.completed, Some(complete));
    assert_eq!(
        barrier
            .coverage
            .last_cancelled
            .as_ref()
            .unwrap()
            .cancelled_at,
        id(39)
    );
}
#[test]
fn exact_version_retention_extension_never_reissues_unknown_and_reconciles_observed_state() {
    use super::super::{
        safety::{ArchiveSafetyBarrier, FixedRetentionEvidence},
        transfer::ProviderIdentity,
        transfer::{ArchiveActor, ArchiveAuthority, RecoveryVerifiedEvidence},
    };
    use crate::{command_model::MetaScopeRoute, storage_model::PersistedLogId};
    use coverage::{
        extension::{CoverageExtensionKind as K, ExtensionObservation as O},
        CoverageIdentity, CoveragePageEvidence, CoverageProgress, DurableCoverage,
    };
    let t = |epoch_second| InstantValue {
        epoch_second,
        nano: 0,
    };
    let id = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    let mut fixture = Fixture::default();
    let empty =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    let root = insert(&empty, &mut fixture, b"extend", 0);
    let transfer = transfer(1);
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: root.scope_id.clone(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    };
    let actor = ArchiveAuthority {
        actor: ArchiveActor {
            execution_id: "execution".into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fencing_token: 1,
        },
        credential_sha256: [7; 32],
        scoped_role_sha256: [8; 32],
    };
    let provider = ProviderIdentity {
        certificate_sha256: [9; 32],
        enrollment_revision: 1,
        enrollment_sha256: [10; 32],
        process_sha256: [11; 32],
    };
    let policy = [12; 32];
    let identity = CoverageIdentity::new(
        route.clone(),
        &root,
        &transfer,
        policy,
        id(20),
        t(210),
        t(350),
        actor.clone(),
        provider.clone(),
        limits(),
    )
    .unwrap();
    let progress = CoverageProgress::begin(identity, &root, &transfer, limits()).unwrap();
    let page_ref = root.index.as_ref().unwrap().object.clone();
    let page_bytes = fixture.pages.get(&page_ref.object_key).unwrap().1.clone();
    let (leaf, receipt) = leaf(b"extend", 1);
    let proof = |o: &ImmutableObjectRef, observed, required, retained| {
        FixedRetentionEvidence::from_provider_observation(
            o,
            t(observed),
            t(required),
            t(retained),
            limits().max_object_bytes,
        )
        .unwrap()
    };
    let before = CoveragePageEvidence {
        page: page_bytes.clone(),
        receipt: receipt.clone(),
        page_retention: proof(&page_ref, 211, 220, 300),
        receipt_retention: proof(&leaf.object, 211, 220, 300),
    };
    let prepared = progress
        .prepare_extension(
            progress.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(20),
            id(21),
            t(211),
            &before,
            limits(),
        )
        .unwrap();
    assert!(prepared.can_cancel_at(t(211)));
    assert!(prepared
        .advance(
            prepared.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(21),
            id(22),
            t(212),
            &before,
            limits()
        )
        .is_err());
    let p = prepared
        .start_extension(
            prepared.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(21),
            id(22),
            t(212),
            K::Page,
            t(250),
            limits(),
        )
        .unwrap();
    assert!(!p.can_cancel_at(t(212)));
    assert!(p
        .start_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(22),
            id(23),
            t(213),
            K::Page,
            t(250),
            limits()
        )
        .is_err());
    let page_claim = p.extension_claim(K::Page, &provider).unwrap();
    assert!(p.can_cancel_at(t(250)));
    assert!(p
        .admit_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(22),
            id(23),
            t(250),
            K::Page,
            id(22),
            page_claim,
            limits()
        )
        .is_err());
    assert!(p
        .admit_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(22),
            id(23),
            t(213),
            K::Page,
            id(22),
            [20; 32],
            limits()
        )
        .is_err());
    let p = p
        .admit_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(22),
            id(23),
            t(213),
            K::Page,
            id(22),
            page_claim,
            limits(),
        )
        .unwrap();
    assert!(!p.can_cancel_at(t(250)));
    assert!(p
        .admit_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(23),
            id(24),
            t(214),
            K::Page,
            id(22),
            page_claim,
            limits()
        )
        .is_err());
    let p = p
        .start_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(23),
            id(24),
            t(214),
            K::Receipt,
            t(250),
            limits(),
        )
        .unwrap();
    let receipt_claim = p.extension_claim(K::Receipt, &provider).unwrap();
    assert!(p
        .admit_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(24),
            id(25),
            t(215),
            K::Receipt,
            id(24),
            page_claim,
            limits()
        )
        .is_err());
    let p = p
        .admit_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(24),
            id(25),
            t(215),
            K::Receipt,
            id(24),
            receipt_claim,
            limits(),
        )
        .unwrap();
    let final_page = proof(&page_ref, 216, 350, 400);
    let final_receipt = proof(&leaf.object, 260, 350, 410);
    let witnessed = |o: &ImmutableObjectRef, e: FixedRetentionEvidence| RecoveryVerifiedEvidence {
        original: o.clone(),
        observed_sha256: o.content_sha256,
        retention: e,
    };
    let p = p
        .observe_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(25),
            id(26),
            t(216),
            K::Page,
            page_claim,
            O::OriginalAckReadback,
            witnessed(&page_ref, final_page.clone()),
            limits(),
        )
        .unwrap();
    // A valid checksummed envelope cannot invent a late direct original ACK.
    let before_bad = ArchiveSafetyBarrier {
        scope_id: root.scope_id.clone(),
        epoch: 0,
        verified: None,
        coverage: DurableCoverage {
            progress: Some(p.clone()),
            completed: None,
            last_cancelled: None,
        },
    };
    let valid = before_bad.encode(26, limits().max_object_bytes).unwrap();
    let (revision, feature, raw) = crate::storage_model::decode(
        crate::storage_model::Kind::ArchiveSafetyBarrier,
        &valid,
        super::super::retention::FEATURE_ARCHIVE,
        super::super::safety::MAX_BARRIER_BYTES,
    )
    .unwrap();
    let mut raw = raw.to_vec();
    let mut exact = Vec::new();
    final_page.append(&mut exact).unwrap();
    let pos = raw.windows(exact.len()).position(|w| w == exact).unwrap();
    raw[pos + 32..pos + 40].copy_from_slice(&250i64.to_be_bytes());
    let malformed = crate::storage_model::encode(
        crate::storage_model::Kind::ArchiveSafetyBarrier,
        revision,
        feature,
        &raw,
        super::super::safety::MAX_BARRIER_BYTES,
    )
    .unwrap();
    assert!(ArchiveSafetyBarrier::decode(&malformed, limits().max_object_bytes).is_err());

    let mut foreign = leaf.object.clone();
    foreign.version_id = "foreign".into();
    assert!(p
        .observe_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(26),
            id(27),
            t(260),
            K::Receipt,
            receipt_claim,
            O::ReconciledReadOnly,
            witnessed(&foreign, proof(&foreign, 260, 350, 410)),
            limits()
        )
        .is_err());
    assert!(p
        .observe_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(26),
            id(27),
            t(260),
            K::Receipt,
            receipt_claim,
            O::OriginalAckReadback,
            witnessed(&leaf.object, final_receipt.clone()),
            limits()
        )
        .is_err());
    let p = p
        .observe_extension(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(26),
            id(27),
            t(260),
            K::Receipt,
            receipt_claim,
            O::ReconciledReadOnly,
            witnessed(&leaf.object, final_receipt.clone()),
            limits(),
        )
        .unwrap();
    assert!(p.can_cancel_at(t(260)));
    let barrier = ArchiveSafetyBarrier {
        scope_id: root.scope_id.clone(),
        epoch: 0,
        verified: None,
        coverage: DurableCoverage {
            progress: Some(p.clone()),
            completed: None,
            last_cancelled: None,
        },
    };
    let bytes = barrier.encode(27, limits().max_object_bytes).unwrap();
    assert_eq!(
        ArchiveSafetyBarrier::decode(&bytes, limits().max_object_bytes)
            .unwrap()
            .1,
        barrier
    );
    let after = CoveragePageEvidence {
        page: page_bytes,
        receipt,
        page_retention: final_page,
        receipt_retention: final_receipt,
    };
    let p = p
        .advance(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(27),
            id(28),
            t(261),
            &after,
            limits(),
        )
        .unwrap();
    assert!(p.extension.is_none());
    let complete = p
        .complete(
            p.commitment().unwrap(),
            &route,
            &root,
            &transfer,
            policy,
            &actor,
            &provider,
            id(28),
            id(29),
            t(261),
            limits(),
        )
        .unwrap();
    assert_eq!(complete.minimum, t(400));
    assert_eq!(complete.count, 1);
}
#[test]
fn captured_page_witness_produces_only_exact_typed_child_or_receipt_edges() {
    let mut fixture = Fixture::default();
    let mut root =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    for i in 0..8 {
        root = insert(&root, &mut fixture, format!("proof-{i}").as_bytes(), i);
    }
    let transfer = transfer(8);
    let node = node(&root).unwrap();
    let raw = fixture.read_original(&node.object).unwrap();
    let bounds = PathReadLimits {
        max_page_reads: DEPTH + 1,
        max_total_bytes: 2 * 1024 * 1024,
    };
    let direct = OriginalReadWitness {
        root_commitment: root.commitment(limits()).unwrap(),
        ancestors: vec![],
    };
    let edges = direct
        .discover_edges(&root, &transfer, &node.object, &raw, limits(), bounds)
        .unwrap();
    assert!(edges.iter().any(|e| e.next == ReadNext::Receipt));
    for edge in edges {
        let proof = OriginalReadWitness {
            root_commitment: direct.root_commitment,
            ancestors: vec![ReadAncestor {
                bytes: raw.clone(),
                next: edge.next.clone(),
            }],
        };
        proof
            .require_target(
                &root,
                &transfer,
                &edge.object,
                OriginalReadUse::Range {
                    offset: edge.offset,
                    length: edge.length,
                },
                limits(),
                bounds,
            )
            .unwrap();
        let mut wrong = edge.object.clone();
        wrong.version_id = "different".into();
        assert!(proof
            .require_target(
                &root,
                &transfer,
                &wrong,
                OriginalReadUse::FixedRetention,
                limits(),
                bounds
            )
            .is_err());
    }
    // A current receipt-index path purpose is narrower than a general
    // captured witness: exact reachable page along the selected operation
    // key only, no receipt bytes, partial range or retention stat.
    let direct_source = FixtureWitnessSource(direct.encode(bounds).unwrap());
    let root_usage = OriginalReadUse::Range {
        offset: 0,
        length: node.object.size_bytes as u64,
    };
    OriginalReadWitness::require_index_operation_source(
        &direct_source,
        &root,
        &transfer,
        b"new",
        &node.object,
        root_usage,
        limits(),
        bounds,
    )
    .unwrap();
    assert!(OriginalReadWitness::require_index_operation_source(
        &direct_source,
        &root,
        &transfer,
        b"new",
        &node.object,
        OriginalReadUse::FixedRetention,
        limits(),
        bounds
    )
    .is_err());
    assert!(OriginalReadWitness::require_index_operation_source(
        &direct_source,
        &root,
        &transfer,
        b"new",
        &node.object,
        OriginalReadUse::Range {
            offset: 0,
            length: 1
        },
        limits(),
        bounds
    )
    .is_err());
    let mut sibling_checked = false;
    let domain = ArchiveDomain {
        scope: &root.scope_id,
        limits: limits(),
        transfer: Some(&transfer),
    };
    for edge in direct
        .discover_edges(&root, &transfer, &node.object, &raw, limits(), bounds)
        .unwrap()
    {
        let proof = OriginalReadWitness {
            root_commitment: direct.root_commitment,
            ancestors: vec![ReadAncestor {
                bytes: raw.clone(),
                next: edge.next.clone(),
            }],
        };
        let source = FixtureWitnessSource(proof.encode(bounds).unwrap());
        let usage = OriginalReadUse::Range {
            offset: edge.offset,
            length: edge.length,
        };
        match OriginalReadWitness::follow(
            &domain,
            &node,
            [0; 32],
            &raw,
            edge.next,
            bounds.max_total_bytes,
        )
        .unwrap()
        {
            ResolvedArchiveRead::Receipt(leaf) => {
                assert!(OriginalReadWitness::require_index_operation_source(
                    &source,
                    &root,
                    &transfer,
                    b"new",
                    &edge.object,
                    usage,
                    limits(),
                    bounds
                )
                .is_err());
                OriginalReadWitness::require_receipt_admission_source(
                    &source,
                    &root,
                    &transfer,
                    &leaf.operation_id,
                    leaf.kind,
                    leaf.intent_sha256,
                    &edge.object,
                    usage,
                    limits(),
                    bounds,
                )
                .unwrap();
                assert!(OriginalReadWitness::require_receipt_admission_source(
                    &source,
                    &root,
                    &transfer,
                    b"foreign",
                    leaf.kind,
                    leaf.intent_sha256,
                    &edge.object,
                    usage,
                    limits(),
                    bounds
                )
                .is_err());
                assert!(OriginalReadWitness::require_receipt_admission_source(
                    &source,
                    &root,
                    &transfer,
                    &leaf.operation_id,
                    leaf.kind,
                    [99; 32],
                    &edge.object,
                    usage,
                    limits(),
                    bounds
                )
                .is_err());
                assert!(OriginalReadWitness::require_receipt_admission_source(
                    &source,
                    &root,
                    &transfer,
                    &leaf.operation_id,
                    leaf.kind,
                    leaf.intent_sha256,
                    &edge.object,
                    OriginalReadUse::FixedRetention,
                    limits(),
                    bounds
                )
                .is_err());
                OriginalReadWitness::require_historical_receipt_source(
                    &source,
                    &root,
                    &transfer,
                    &leaf.operation_id,
                    leaf.kind,
                    &edge.object,
                    usage,
                    limits(),
                    bounds,
                )
                .unwrap();
                assert!(OriginalReadWitness::require_historical_receipt_source(
                    &source,
                    &root,
                    &transfer,
                    b"foreign",
                    leaf.kind,
                    &edge.object,
                    usage,
                    limits(),
                    bounds
                )
                .is_err());
                assert!(OriginalReadWitness::require_historical_receipt_source(
                    &source,
                    &root,
                    &transfer,
                    &leaf.operation_id,
                    leaf.kind,
                    &edge.object,
                    OriginalReadUse::FixedRetention,
                    limits(),
                    bounds
                )
                .is_err());
            }
            ResolvedArchiveRead::Page(child, prefix) => {
                let bits = DEPTH - usize::from(child.height);
                let matches = |op: &[u8]| {
                    let key = operation_key(&root.scope_id, op).unwrap().path();
                    (0..bits).all(|i| {
                        prefix[i / 8] & (0x80 >> (i % 8)) == key[i / 8] & (0x80 >> (i % 8))
                    })
                };
                let operations = (0..8).map(|i| format!("proof-{i}")).collect::<Vec<_>>();
                let good = operations.iter().find(|op| matches(op.as_bytes())).unwrap();
                let bad = operations
                    .iter()
                    .find(|op| !matches(op.as_bytes()))
                    .unwrap();
                OriginalReadWitness::require_index_operation_source(
                    &source,
                    &root,
                    &transfer,
                    good.as_bytes(),
                    &edge.object,
                    usage,
                    limits(),
                    bounds,
                )
                .unwrap();
                assert!(OriginalReadWitness::require_index_operation_source(
                    &source,
                    &root,
                    &transfer,
                    bad.as_bytes(),
                    &edge.object,
                    usage,
                    limits(),
                    bounds
                )
                .is_err());
                OriginalReadWitness::require_receipt_admission_source(
                    &source,
                    &root,
                    &transfer,
                    good.as_bytes(),
                    ReceiptKind::ExecutionOwner,
                    [3; 32],
                    &edge.object,
                    usage,
                    limits(),
                    bounds,
                )
                .unwrap();
                assert!(OriginalReadWitness::require_receipt_admission_source(
                    &source,
                    &root,
                    &transfer,
                    bad.as_bytes(),
                    ReceiptKind::ExecutionOwner,
                    [3; 32],
                    &edge.object,
                    usage,
                    limits(),
                    bounds
                )
                .is_err());
                sibling_checked = true;
            }
        }
    }
    assert!(sibling_checked);
    // Stream the same canonical physical proof over tiny fragments; never
    // request/materialize the complete ancestor stream.
    struct Fragments {
        bytes: std::io::Cursor<Vec<u8>>,
        max_request: usize,
    }
    impl std::io::Read for Fragments {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            self.max_request = self.max_request.max(out.len());
            let n = out.len().min(7);
            std::io::Read::read(&mut self.bytes, &mut out[..n])
        }
    }
    let edge = direct
        .discover_edges(&root, &transfer, &node.object, &raw, limits(), bounds)
        .unwrap()
        .into_iter()
        .find(|e| e.next == ReadNext::Receipt)
        .unwrap();
    let proof = OriginalReadWitness {
        root_commitment: direct.root_commitment,
        ancestors: vec![ReadAncestor {
            bytes: raw.clone(),
            next: edge.next,
        }],
    };
    let canonical = proof.encode(bounds).unwrap();
    let expected = sha(&canonical);
    let usage = OriginalReadUse::Range {
        offset: edge.offset,
        length: edge.length,
    };
    let mut stream = Fragments {
        bytes: std::io::Cursor::new(canonical.clone()),
        max_request: 0,
    };
    OriginalReadWitness::require_target_stream(
        &mut stream,
        canonical.len() as u64,
        expected,
        &root,
        &transfer,
        &edge.object,
        usage,
        limits(),
        bounds,
    )
    .unwrap();
    assert!(stream.max_request <= MAX_PAGE_BYTES);
    let mut trailing = canonical.clone();
    trailing.push(0);
    assert!(OriginalReadWitness::require_target_stream(
        &mut trailing.as_slice(),
        canonical.len() as u64,
        expected,
        &root,
        &transfer,
        &edge.object,
        usage,
        limits(),
        bounds
    )
    .is_err());
    assert!(OriginalReadWitness::require_target_stream(
        &mut &canonical[..canonical.len() - 1],
        canonical.len() as u64,
        expected,
        &root,
        &transfer,
        &edge.object,
        usage,
        limits(),
        bounds
    )
    .is_err());
    let mut altered = canonical.clone();
    altered[38] ^= 1;
    assert!(OriginalReadWitness::require_target_stream(
        &mut altered.as_slice(),
        altered.len() as u64,
        sha(&altered),
        &root,
        &transfer,
        &edge.object,
        usage,
        limits(),
        bounds
    )
    .is_err());
    assert!(OriginalReadWitness::require_target_stream(
        &mut canonical.as_slice(),
        canonical.len() as u64,
        [99; 32],
        &root,
        &transfer,
        &edge.object,
        usage,
        limits(),
        bounds
    )
    .is_err());
    let mut corrupt = raw;
    corrupt[0] ^= 1;
    assert!(direct
        .discover_edges(&root, &transfer, &node.object, &corrupt, limits(), bounds)
        .is_err());
}

#[test]
fn witnessed_actual_multi_page_hot_miss_receipt_range_and_fail_closed() {
    struct Provider<'a> {
        root: &'a ArchiveRoot,
        transfer: &'a ArchiveTransferState,
        objects: &'a BTreeMap<String, (ImmutableObjectRef, Vec<u8>)>,
        pages: usize,
        receipts: usize,
        corrupt_receipt: bool,
        deny: bool,
    }
    impl WitnessedArchiveReader for Provider<'_> {
        fn new_witness(
            &mut self,
            r: Hash,
            b: PathReadLimits,
        ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
            Ok(FixtureWitnessBuilder::new(r, b))
        }
        fn read_exact(
            &mut self,
            object: &ImmutableObjectRef,
            usage: OriginalReadUse,
            witness: &dyn WitnessProofSource,
        ) -> Result<Vec<u8>, CodecError> {
            if self.deny {
                return Err(CodecError::Inconsistent);
            }
            OriginalReadWitness::require_source(
                witness,
                self.root,
                self.transfer,
                object,
                usage,
                limits(),
                reads(),
            )?;
            let OriginalReadUse::Range { offset, length } = usage else {
                return Err(CodecError::Inconsistent);
            };
            let (exact, bytes) = self
                .objects
                .get(&object.object_key)
                .ok_or(CodecError::Inconsistent)?;
            if exact != object || sha(bytes) != object.content_sha256 {
                return Err(CodecError::Checksum);
            }
            let start = usize::try_from(offset).map_err(|_| CodecError::Bounds)?;
            let end = start
                .checked_add(usize::try_from(length).map_err(|_| CodecError::Bounds)?)
                .ok_or(CodecError::Bounds)?;
            let mut out = bytes.get(start..end).ok_or(CodecError::Bounds)?.to_vec();
            if object.object_key.ends_with("/receipt") {
                self.receipts += 1;
                if self.corrupt_receipt {
                    out[0] ^= 1;
                }
            } else {
                self.pages += 1;
            }
            Ok(out)
        }
    }
    let scope = crate::root_directory_model::EXECUTION_OWNER_SCOPE;
    let mut fixture = Fixture::default();
    let mut root = ArchiveRoot::empty(scope.to_vec()).unwrap();
    let zero = transfer(0);
    let mut nothing = Provider {
        root: &root,
        transfer: &zero,
        objects: &fixture.pages,
        pages: 0,
        receipts: 0,
        corrupt_receipt: false,
        deny: true,
    };
    let proof = read_admission_evidence(
        &root,
        &zero,
        scope,
        b"empty",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        &mut nothing,
        limits(),
        reads(),
    )
    .unwrap();
    assert_eq!(
        retention::resolve_admission(
            &root,
            scope,
            b"empty",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            None,
            Some(&proof.decode_for_policy(limits()).unwrap()),
            limits()
        )
        .unwrap(),
        retention::AdmissionDecision::ProvenNewOperation
    );
    for i in 0..16usize {
        let op = format!("witness-{i}");
        let (mut leaf, raw) = leaf(op.as_bytes(), i as u64 + 1);
        let mut chunk = b"immutable prefix".to_vec();
        leaf.offset = chunk.len() as u64;
        chunk.extend(&raw);
        chunk.extend(b"immutable suffix");
        leaf.object = object(
            &key(i as u64 + 1, super::super::transfer::SlotKind::Receipt),
            &chunk,
        );
        let path = read_path(
            &root,
            &transfer(i as u64),
            scope,
            op.as_bytes(),
            &mut fixture,
            limits(),
            reads(),
        )
        .unwrap();
        let page = prepare_page(&root, &path, &leaf, limits()).unwrap();
        let index = object(
            &key(i as u64 + 1, super::super::transfer::SlotKind::Index),
            &page,
        );
        root = verify_page_insert(
            &root,
            &path,
            &leaf,
            &raw,
            index.clone(),
            &page,
            fixture_coverage(&leaf.object, &index, limits()),
            limits(),
        )
        .unwrap()
        .next;
        fixture
            .pages
            .insert(index.object_key.clone(), (index, page));
        fixture
            .pages
            .insert(leaf.object.object_key.clone(), (leaf.object, chunk));
    }
    let t = transfer(16);
    let mut p = Provider {
        root: &root,
        transfer: &t,
        objects: &fixture.pages,
        pages: 0,
        receipts: 0,
        corrupt_receipt: false,
        deny: false,
    };
    let e = read_admission_evidence(
        &root,
        &t,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        &mut p,
        limits(),
        reads(),
    )
    .unwrap();
    assert!(p.pages > 1);
    assert_eq!(p.receipts, 1);
    let decision = retention::resolve_admission(
        &root,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        None,
        Some(&e.decode_for_policy(limits()).unwrap()),
        limits(),
    )
    .unwrap();
    assert!(
        matches!(decision,retention::AdmissionDecision::ExactReplay(r) if r.operation_id().unwrap()==b"witness-0")
    );
    let e = read_admission_evidence(
        &root,
        &t,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        [4; 32],
        &mut p,
        limits(),
        reads(),
    )
    .unwrap();
    assert_eq!(p.receipts, 1);
    assert_eq!(
        retention::resolve_admission(
            &root,
            scope,
            b"witness-0",
            ReceiptKind::ExecutionOwner,
            [4; 32],
            None,
            Some(&e.decode_for_policy(limits()).unwrap()),
            limits()
        )
        .unwrap(),
        retention::AdmissionDecision::Conflict
    );
    let e = read_admission_evidence(
        &root,
        &t,
        scope,
        b"new-operation",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        &mut p,
        limits(),
        reads(),
    )
    .unwrap();
    assert_eq!(
        retention::resolve_admission(
            &root,
            scope,
            b"new-operation",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            None,
            Some(&e.decode_for_policy(limits()).unwrap()),
            limits()
        )
        .unwrap(),
        retention::AdmissionDecision::ProvenNewOperation
    );
    assert_eq!(p.receipts, 1);
    assert!(read_original_path(
        &root,
        &t,
        scope,
        b"new-operation",
        &mut p,
        limits(),
        reads()
    )
    .unwrap()
    .leaf
    .is_none());
    let count = p.pages;
    assert!(read_admission_evidence(
        &root,
        &t,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        &mut p,
        limits(),
        PathReadLimits {
            max_page_reads: 1,
            max_total_bytes: 1
        }
    )
    .is_err());
    assert_eq!(p.pages, count);
    p.corrupt_receipt = true;
    assert!(read_admission_evidence(
        &root,
        &t,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        &mut p,
        limits(),
        reads()
    )
    .is_err());
    p.deny = true;
    assert!(read_admission_evidence(
        &root,
        &t,
        scope,
        b"new-operation",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        &mut p,
        limits(),
        reads()
    )
    .is_err());
    drop(p);
    let removed = fixture
        .pages
        .remove(&key(1, super::super::transfer::SlotKind::Receipt))
        .unwrap();
    let mut p = Provider {
        root: &root,
        transfer: &t,
        objects: &fixture.pages,
        pages: 0,
        receipts: 0,
        corrupt_receipt: false,
        deny: false,
    };
    assert!(read_admission_evidence(
        &root,
        &t,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        [3; 32],
        &mut p,
        limits(),
        reads()
    )
    .is_err());
    drop(p);
    fixture.pages.insert(removed.0.object_key.clone(), removed);
    let mut historical_provider = Provider {
        root: &root,
        transfer: &t,
        objects: &fixture.pages,
        pages: 0,
        receipts: 0,
        corrupt_receipt: false,
        deny: false,
    };
    let historical = read_historical_admission_evidence(
        &root,
        &t,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        &mut historical_provider,
        limits(),
        reads(),
    )
    .unwrap();
    assert_eq!(historical_provider.receipts, 1);
    let historical_proof = historical.decode_for_policy(limits()).unwrap();
    assert!(
        matches!(retention::resolve_historical_admission(&root,scope,b"witness-0",ReceiptKind::ExecutionOwner,Some(&historical_proof),limits()).unwrap(),retention::AdmissionDecision::ExactReplay(r) if r.operation_id().unwrap()==b"witness-0")
    );
    assert_eq!(
        retention::resolve_admission(
            &root,
            scope,
            b"witness-0",
            ReceiptKind::ExecutionOwner,
            [4; 32],
            None,
            Some(&historical_proof),
            limits()
        )
        .unwrap(),
        retention::AdmissionDecision::Conflict
    );
    let missing = read_historical_admission_evidence(
        &root,
        &t,
        scope,
        b"new-operation",
        ReceiptKind::ExecutionOwner,
        &mut historical_provider,
        limits(),
        reads(),
    )
    .unwrap();
    assert_eq!(
        retention::resolve_historical_admission(
            &root,
            scope,
            b"new-operation",
            ReceiptKind::ExecutionOwner,
            Some(&missing.decode_for_policy(limits()).unwrap()),
            limits()
        )
        .unwrap(),
        retention::AdmissionDecision::NotAdmittedUnavailable
    );
    let mut stale = root.clone();
    stale.min_retained_through = Some(InstantValue {
        epoch_second: 301,
        nano: 0,
    });
    assert_eq!(
        retention::resolve_historical_admission(
            &stale,
            scope,
            b"witness-0",
            ReceiptKind::ExecutionOwner,
            Some(&historical_proof),
            limits()
        )
        .unwrap(),
        retention::AdmissionDecision::NotAdmittedUnavailable
    );
    let mut stale_provider = Provider {
        root: &stale,
        transfer: &t,
        objects: &fixture.pages,
        pages: 0,
        receipts: 0,
        corrupt_receipt: false,
        deny: false,
    };
    assert!(read_historical_admission_evidence(
        &root,
        &t,
        scope,
        b"witness-0",
        ReceiptKind::ExecutionOwner,
        &mut stale_provider,
        limits(),
        reads()
    )
    .is_err());
    assert_eq!(stale_provider.pages, 0);
}
#[test]
fn missing_corrupt_old_page_and_stale_evidence_never_admit() {
    let mut fixture = Fixture::default();
    let empty =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    let stale = read_path(
        &empty,
        &transfer(0),
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"new",
        &mut fixture,
        limits(),
        reads(),
    )
    .unwrap();
    let first = insert(&empty, &mut fixture, b"first", 0);
    let second = insert(&first, &mut fixture, b"second", 1);
    let (new, raw) = leaf(b"new", 3);
    assert!(prepare_page(&second, &stale, &new, limits()).is_err());
    let path = read_path(
        &second,
        &transfer(2),
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"new",
        &mut fixture,
        limits(),
        reads(),
    )
    .unwrap();
    let page = prepare_page(&second, &path, &new, limits()).unwrap();
    let mut wrong = object("archive/new", &page);
    wrong.content_sha256[0] ^= 1;
    assert!(verify_page_insert(
        &second,
        &path,
        &new,
        &raw,
        wrong.clone(),
        &page,
        fixture_coverage(&new.object, &wrong, limits()),
        limits()
    )
    .is_err());
    let old = fixture
        .pages
        .remove(&key(1, super::super::transfer::SlotKind::Index))
        .unwrap();
    assert!(read_path(
        &second,
        &transfer(2),
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"first",
        &mut fixture,
        limits(),
        reads()
    )
    .is_err());
    fixture
        .pages
        .insert(key(1, super::super::transfer::SlotKind::Index), old); // exact fixture key only
    let root_object = &second.index.as_ref().unwrap().object;
    fixture.pages.get_mut(&root_object.object_key).unwrap().1[0] ^= 1;
    assert!(read_path(
        &second,
        &transfer(2),
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"second",
        &mut fixture,
        limits(),
        reads()
    )
    .is_err());
}

#[test]
fn admission_moves_the_verified_proof_without_rebuilding_its_siblings() {
    let scope = crate::root_directory_model::EXECUTION_OWNER_SCOPE;
    let mut fixture = Fixture::default();
    let root = insert(
        &ArchiveRoot::empty(scope.to_vec()).unwrap(),
        &mut fixture,
        b"selected",
        0,
    );
    for op in [b"selected".as_slice(), b"absent".as_slice()] {
        let path = read_path(
            &root,
            &transfer(1),
            scope,
            op,
            &mut fixture,
            limits(),
            reads(),
        )
        .unwrap();
        let expected = path.proof().unwrap();
        let moved = path.into_proof();
        assert_eq!(moved, expected);
        assert_eq!(moved.leaf.is_some(), op == b"selected");
    }
}
