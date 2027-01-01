// SPDX-License-Identifier: Apache-2.0
//! The four small, synthetic interop frames were produced and revalidated by the existing
//! JDK17 LanceScalarIndexEvidence.request / prepared / observe / observed implementations.
//! They are not provider bytes from an actual qualified deployment, and never grant authority.
use super::*;
use crate::source::acl::TableIdentity;
use base64::{engine::general_purpose::STANDARD, Engine};
const ROOT: &str = "oss://bucket/warehouse/table.lance";
fn bytes(p: &str) -> ImmutableObjectRef {
    let (size, version, content) = match p {
        "data/first.lance" => (71, "version-first", digest(p.as_bytes())),
        "data/second.lance" => (89, "version-second", digest(p.as_bytes())),
        x if x.starts_with("_indices/") => (17, "real-shape-INDEX", digest(b"unit BTree member")),
        x if x.starts_with("_transactions/") => (
            30,
            "real-shape-TRANSACTION",
            digest(b"unit official-type transaction"),
        ),
        x if x.starts_with("_pangrova/prepared/5511") => (
            27,
            "real-shape-MANIFEST",
            digest(b"unit official-type manifest"),
        ),
        _ => (17, "version-manifest", digest(p.as_bytes())),
    };
    ImmutableObjectRef {
        provider: ObjectProvider::Oss,
        scope_sha256: [0xaa; 32],
        object_key: format!("warehouse/table.lance/{p}"),
        version_id: version.into(),
        size_bytes: size,
        content_sha256: content,
    }
}
#[test]
fn independent_java_oss_btree_originals_require_distinct_joined_workers_complete_members_and_exact_versions(
) {
    let a = include_str!("oss-single-base64.txt")
        .lines()
        .map(|v| STANDARD.decode(v).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(a.len(), 4);
    let base = "_pangrova/prepared/".to_owned() + &"bb".repeat(32) + ".manifest";
    let physical = SourceIdentity {
        table: TableIdentity {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "db".into(),
            table: "docs".into(),
        },
        table_id: "table-id".into(),
        dataset_uri: ROOT.into(),
        generation: 1,
        deployment_incarnation: "deployment".into(),
        deployment_revision: 1,
        exact_storage_scope_sha256: [0xaa; 32],
    };
    let owner = DdlExecutionOwner {
        execution_id: "query".into(),
        owner_id: "owner".into(),
        owner_incarnation: "incarnation".into(),
        fence: 1,
        coordinator_certificate_sha256: [7; 32],
        coordinator_enrollment_revision: 1,
    };
    let b = WorkerExecutionIdentity {
        admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
        incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
    };
    let o = WorkerExecutionIdentity {
        admission_domain_id: b.admission_domain_id.clone(),
        incarnation_id: "00000000-0000-0000-0000-000000000003".into(),
    };
    let data = BTreeMap::from_iter(
        ["data/first.lance", "data/second.lance"]
            .into_iter()
            .map(|p| (p.to_owned(), bytes(p))),
    );
    let manifest = bytes(&base);
    let checksum = membership(&physical, &data).unwrap();
    assert_eq!(
        hex(&checksum),
        "1dfd56e83258ab6bf9e11d9cd8674643980c5af67a3f0df2f0f8ca087f9a1bd0"
    );
    let picked = Issuance {
        source: &physical,
        catalog_fingerprint: digest(&[17]),
        owner: &owner,
        principal: "alice",
        index_name: "id_idx",
        field_id: 17,
        version: 4,
        rows: 32,
        schema: digest(&[17]),
        fingerprint: [0xbb; 32],
        complete_members: checksum,
        base_revision: 5,
        origin_catalog_revision: 1,
        before_payload: digest(&[4, 5, 32]),
        target_payload: digest(&[5, 6, 32]),
        source_bytes: 256,
        index_bytes: 512,
        max_members: 4,
        metadata_bytes: 4096,
        manifest_path: &base,
        manifest: &manifest,
        data: &data,
        builder: "builder",
        builder_identity: &b,
        epoch: 2,
        absolute_deadline_ms: 1000,
    };
    let q = picked.prepare(&a[0]).unwrap();
    assert_eq!(
        q.proposal_fingerprint,
        "5511f299fa9d20495e769552a5db469fe61fdbc1fafe6d5a1a6e208adcc438d1"
    );
    assert_eq!(q.index_uuid, "e2b1a198-c66c-4de1-a7d1-56cf5a5d620b");
    let items = [
        format!("_indices/{}/pages.lance", q.index_uuid),
        format!("_transactions/4-{}.txn", q.transaction_uuid),
        format!("_pangrova/prepared/{}.manifest", q.proposal_fingerprint),
    ];
    let issued = BTreeMap::from_iter(items.into_iter().map(|p| {
        let x = bytes(&p);
        (p, x)
    }));
    let check = |frames: &[Vec<u8>],
                 worker: &WorkerExecutionIdentity,
                 versions: &BTreeMap<String, ImmutableObjectRef>| {
        picked.joined(
            &frames[0], &frames[1], &frames[2], &frames[3], "observer", worker, 2, 1000, 1024,
            versions,
        )
    };
    let real = check(&a, &o, &issued).expect("positive independent Java corpus");
    assert_eq!(real.segment_members.len(), 1);
    for budget in [1, 9000] {
        let mut observe = Observe::decode(a[2].as_slice()).unwrap();
        observe.object_read_budget_bytes = budget;
        let changed = observe.encode_to_vec();
        let mut observed = Observed::decode(a[3].as_slice()).unwrap();
        observed.observe_request_sha256.as_mut().unwrap().digest = digest(&changed).to_vec();
        assert!(picked
            .joined(
                &a[0],
                &a[1],
                &changed,
                &observed.encode_to_vec(),
                "observer",
                &o,
                2,
                1000,
                budget,
                &issued
            )
            .is_none());
    }
    let mut wrong = issued.clone();
    wrong.values_mut().next().unwrap().version_id = "replacement".into();
    assert!(check(&a, &o, &wrong).is_none());
    assert!(check(&a, &b, &issued).is_none());
    let mut swapped = a.clone();
    swapped.swap(1, 3);
    assert!(check(&swapped, &o, &issued).is_none());
    let mut q = q.clone();
    q.exact_receipts.as_mut().unwrap().objects.pop();
    assert!(picked.prepare(&q.encode_to_vec()).is_none());
    for mutation in 0..4 {
        let mut y = Observed::decode(a[3].as_slice()).unwrap();
        match mutation {
            0 => y.sdk_joined = false,
            1 => y.original_data_members.clear(),
            2 => y.complete_coverage = false,
            _ => y.index_members.clear(),
        }
        let mut bad = a.clone();
        bad[3] = y.encode_to_vec();
        assert!(check(&bad, &o, &issued).is_none());
    }
}
