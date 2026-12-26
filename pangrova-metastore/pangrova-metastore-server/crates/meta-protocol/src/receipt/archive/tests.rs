use super::*;
use crate::authenticated_index::test_support::Tree;
fn limits() -> ArchiveLimits {
    ArchiveLimits {
        max_object_bytes: 8 * 1024 * 1024,
        max_receipt_payload: 32768,
        max_roster_anchors: 16,
        max_leaf_bytes: 8192,
    }
}
fn object(key: &str, version: &str, size: i64) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [1; 32],
        object_key: key.into(),
        version_id: version.into(),
        size_bytes: size,
        content_sha256: [2; 32],
    }
}
fn original(op: &[u8], digest: Hash) -> (ArchiveLeaf, Vec<u8>) {
    let receipt = crate::execution_owner_model::fixture_bulk_capacity(
        op.to_vec(),
        digest,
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
        intent_sha256: digest,
        absolute_deadline: receipt.absolute_deadline().unwrap(),
        applied_revision: 8,
        object: object("archive/receipts", "version-a", 4096),
        offset: 17,
        length: bytes.len() as u64,
        receipt_sha256: sha(&bytes),
    };
    (leaf, bytes)
}
fn proof(
    root: &ArchiveRoot,
    tree: &Tree,
    scope: &[u8],
    op: &[u8],
    leaf: Option<ArchiveLeaf>,
) -> ArchiveLookupProof {
    ArchiveLookupProof {
        expected_root: root.commitment(limits()).unwrap(),
        path: tree.proof(operation_key(scope, op).unwrap()).unwrap(),
        leaf,
    }
}
#[test]
fn exact_archive_root_and_original_receipt_roundtrip() {
    let (leaf, raw) = original(b"op", [3; 32]);
    let known = leaf.encode(limits()).unwrap();
    assert_eq!(ArchiveLeaf::decode(&known, limits()).unwrap(), leaf);
    leaf.verify_receipt_bytes(&raw, limits()).unwrap();
    let empty =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    let p = ArchiveLookupProof {
        expected_root: empty.commitment(limits()).unwrap(),
        path: Proof::for_empty_tree(DOMAIN),
        leaf: None,
    };
    let candidate = candidate_insert(
        &empty,
        &p,
        &leaf,
        &raw,
        object("archive/index", "version-one", 128),
        fixture_coverage(
            &leaf.object,
            &object("archive/index", "version-one", 128),
            limits(),
        ),
        limits(),
    )
    .unwrap();
    assert_eq!(candidate.next.version, 1);
    assert_eq!(candidate.next.count, 1);
    let encoded = candidate.next.encode(9, limits()).unwrap();
    assert_eq!(
        ArchiveRoot::decode(&encoded, limits()).unwrap(),
        (9, candidate.next.clone())
    );
    let mut bad = encoded;
    let n = bad.len();
    bad[n - 1] ^= 1;
    assert!(ArchiveRoot::decode(&bad, limits()).is_err());
    let actual = decode_operation_receipt(&raw, 32768, 16).unwrap();
    assert_eq!(
        candidate.exact_hot_bytes,
        operation_receipt_storage_bytes(
            crate::root_directory_model::EXECUTION_OWNER_SCOPE,
            &actual,
            32768
        )
        .unwrap()
    );
}
#[test]
fn explicit_nonmembership_then_historical_conflict_and_stale_proof() {
    let (mut leaf, raw) = original(b"op", [3; 32]);
    let scope = crate::root_directory_model::EXECUTION_OWNER_SCOPE;
    leaf.scope_id = scope.to_vec();
    let empty = ArchiveRoot::empty(scope.to_vec()).unwrap();
    let mut tree = Tree::new(DOMAIN);
    let p = proof(&empty, &tree, scope, b"op", None);
    assert_eq!(
        lookup(
            &empty,
            scope,
            b"op",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            None,
            limits()
        )
        .unwrap(),
        LookupDecision::Unavailable
    );
    assert_eq!(
        lookup(
            &empty,
            scope,
            b"op",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            Some(&p),
            limits()
        )
        .unwrap(),
        LookupDecision::ProvenNonmembership
    );
    let root = candidate_insert(
        &empty,
        &p,
        &leaf,
        &raw,
        object("archive/index", "version-one", 128),
        fixture_coverage(
            &leaf.object,
            &object("archive/index", "version-one", 128),
            limits(),
        ),
        limits(),
    )
    .unwrap()
    .next;
    tree.set(
        operation_key(scope, b"op").unwrap(),
        Some(leaf.index_leaf(limits()).unwrap()),
    )
    .unwrap();
    assert_eq!(tree.root(), root.tree_sha256);
    let p_member = proof(&root, &tree, scope, b"op", Some(leaf.clone()));
    assert_eq!(
        lookup(
            &root,
            scope,
            b"op",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            Some(&p_member),
            limits()
        )
        .unwrap(),
        LookupDecision::Historical(leaf.clone())
    );
    assert_eq!(
        lookup(
            &root,
            scope,
            b"op",
            ReceiptKind::ExecutionOwner,
            [4; 32],
            Some(&p_member),
            limits()
        )
        .unwrap(),
        LookupDecision::Conflict
    );
    assert!(lookup(
        &root,
        scope,
        b"op",
        ReceiptKind::Worker,
        [4; 32],
        Some(&p_member),
        limits()
    )
    .is_err());
    assert!(lookup(
        &root,
        scope,
        b"op",
        ReceiptKind::Worker,
        [3; 32],
        Some(&p_member),
        limits()
    )
    .is_err());
    assert_eq!(
        lookup(
            &root,
            scope,
            b"op",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            Some(&p),
            limits()
        )
        .unwrap(),
        LookupDecision::Unavailable
    );
    let mut replaced_pointer = root.clone();
    replaced_pointer.index.as_mut().unwrap().object.version_id = "changed-version".into();
    assert_eq!(
        lookup(
            &replaced_pointer,
            scope,
            b"op",
            ReceiptKind::ExecutionOwner,
            [3; 32],
            Some(&p_member),
            limits()
        )
        .unwrap(),
        LookupDecision::Unavailable
    );
    let absent = proof(&root, &tree, scope, b"new-op", None);
    assert_eq!(
        lookup(
            &root,
            scope,
            b"new-op",
            ReceiptKind::ExecutionOwner,
            [5; 32],
            Some(&absent),
            limits()
        )
        .unwrap(),
        LookupDecision::ProvenNonmembership
    );
    assert!(candidate_insert(
        &root,
        &p_member,
        &leaf,
        &raw,
        object("archive/index", "version-two", 128),
        fixture_coverage(
            &leaf.object,
            &object("archive/index", "version-two", 128),
            limits()
        ),
        limits()
    )
    .is_err());
    let (mut second, raw2) = original(b"new-op", [5; 32]);
    second.scope_id = scope.to_vec();
    let next = candidate_insert(
        &root,
        &absent,
        &second,
        &raw2,
        object("archive/index", "version-two", 128),
        fixture_coverage(
            &second.object,
            &object("archive/index", "version-two", 128),
            limits(),
        ),
        limits(),
    )
    .unwrap()
    .next;
    tree.set(
        operation_key(scope, b"new-op").unwrap(),
        Some(second.index_leaf(limits()).unwrap()),
    )
    .unwrap();
    assert_eq!(next.tree_sha256, tree.root());
    assert_eq!(next.count, 2);
}
#[test]
fn correctly_checksummed_worker_receipt_cannot_cross_original_singleton_scope() {
    use crate::worker_model::{
        WorkerOutcome, WorkerReceipt, WorkerRejection, WORKER_REGISTRY_SCOPE,
    };
    let receipt = OperationReceipt::Worker(WorkerReceipt {
        identity: crate::worker_model::WorkerIdentity {
            worker_id: "worker".into(),
            admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
            incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
        },
        operation_id: b"op".to_vec(),
        intent_sha256: [9; 32],
        applied_revision: 8,
        absolute_deadline: InstantValue {
            epoch_second: 100,
            nano: 0,
        },
        outcome: WorkerOutcome::Rejected(WorkerRejection::Capacity),
    });
    let bytes = receipt.encode(limits().max_receipt_payload).unwrap();
    let mut leaf = ArchiveLeaf {
        scope_id: b"wrong-scope".to_vec(),
        operation_id: b"op".to_vec(),
        kind: ReceiptKind::Worker,
        intent_sha256: [9; 32],
        absolute_deadline: receipt.absolute_deadline().unwrap(),
        applied_revision: 8,
        object: object("archive/receipts", "exact", 4096),
        offset: 0,
        length: bytes.len() as u64,
        receipt_sha256: sha(&bytes),
    };
    assert!(leaf.encode(limits()).is_err());
    assert!(leaf.verify_receipt_bytes(&bytes, limits()).is_err());
    let foreign = ArchiveRoot::empty(leaf.scope_id.clone()).unwrap();
    let p = ArchiveLookupProof {
        expected_root: foreign.commitment(limits()).unwrap(),
        path: Proof::for_empty_tree(DOMAIN),
        leaf: None,
    };
    assert!(lookup(
        &foreign,
        &leaf.scope_id,
        b"op",
        ReceiptKind::Worker,
        [9; 32],
        Some(&p),
        limits()
    )
    .is_err());
    assert!(candidate_insert(
        &foreign,
        &p,
        &leaf,
        &bytes,
        object("archive/index", "exact", 128),
        fixture_coverage(
            &leaf.object,
            &object("archive/index", "exact", 128),
            limits()
        ),
        limits()
    )
    .is_err());
    leaf.scope_id = WORKER_REGISTRY_SCOPE.to_vec();
    leaf.verify_receipt_bytes(&bytes, limits()).unwrap();
    let canonical = leaf.encode(limits()).unwrap();
    assert_eq!(ArchiveLeaf::decode(&canonical, limits()).unwrap(), leaf);
}
#[test]
fn malformed_identity_version_range_receipt_and_proof_never_admit() {
    let (leaf, mut raw) = original(b"op", [7; 32]);
    let empty =
        ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
    let p = ArchiveLookupProof {
        expected_root: empty.commitment(limits()).unwrap(),
        path: Proof::for_empty_tree(DOMAIN),
        leaf: None,
    };
    let end = raw.len() - 1;
    raw[end] ^= 1;
    assert!(candidate_insert(
        &empty,
        &p,
        &leaf,
        &raw,
        object("archive/index", "v", 128),
        fixture_coverage(&leaf.object, &object("archive/index", "v", 128), limits()),
        limits()
    )
    .is_err());
    let mut bad = leaf.clone();
    bad.object.version_id = "null".into();
    assert!(bad.encode(limits()).is_err());
    let mut bad = leaf.clone();
    bad.object.object_key = "archive/../escape".into();
    assert!(bad.encode(limits()).is_err());
    let mut bad = leaf.clone();
    bad.offset = u64::MAX;
    assert!(bad.encode(limits()).is_err());
    let mut bad = p.clone();
    bad.expected_root[0] ^= 1;
    assert_eq!(
        lookup(
            &empty,
            crate::root_directory_model::EXECUTION_OWNER_SCOPE,
            b"op",
            ReceiptKind::ExecutionOwner,
            [7; 32],
            Some(&bad),
            limits()
        )
        .unwrap(),
        LookupDecision::Unavailable
    );
    let mut bytes = p.path.encode();
    bytes[0] ^= 1;
    bad = p.clone();
    bad.path = Proof::decode(&bytes).unwrap();
    assert!(lookup(
        &empty,
        crate::root_directory_model::EXECUTION_OWNER_SCOPE,
        b"op",
        ReceiptKind::ExecutionOwner,
        [7; 32],
        Some(&bad),
        limits()
    )
    .is_err());
    assert!(lookup(
        &empty,
        b"scope-B",
        b"op",
        ReceiptKind::ExecutionOwner,
        [7; 32],
        Some(&p),
        limits()
    )
    .is_err());
}
