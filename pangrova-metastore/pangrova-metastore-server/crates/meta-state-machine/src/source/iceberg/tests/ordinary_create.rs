// SPDX-License-Identifier: Apache-2.0
//! Exercise the actual selected RocksDB primary and indexes; a name or matching
//! byte digest alone cannot activate an empty remote table.
use super::*;
use meta_protocol::{
    managed::iceberg::{IcebergDdlPermit, OrdinaryCreateSeed, OrdinaryInitial, OrdinarySeedSlot},
    object::{
        transfer::{OriginalAction, OriginalProof, OriginalTransferCuts},
        ImmutableObjectRef, ObjectProvider,
    },
    source::{input::FrameTransferPhase, publication::DdlExecutionOwner},
};

fn create() -> ManagedIcebergCatalogIntent {
    ManagedIcebergCatalogIntent {
        coordinator_certificate_sha256: [5; 32],
        tenant: "tenant".into(),
        principal: "writer".into(),
        catalog: "lake".into(),
        catalog_incarnation: "lake-1".into(),
        catalog_revision: 2,
        action: CreateTable {
            namespace: "raw".into(),
            table: "ordinary".into(),
            table_uuid: [8; 16],
            location: "oss://bucket/ordinary".into(),
            metadata_location: "oss://bucket/ordinary/metadata/00000.json".into(),
            format_version: 2,
            permit: Some(Box::new(IcebergDdlPermit {
                generated: None,
                ordinary: Some(Box::new(OrdinaryInitial {
                    metadata: ImmutableObjectRef {
                        provider: ObjectProvider::Oss,
                        scope_sha256: [2; 32],
                        object_key: "ordinary/metadata/00000.json".into(),
                        version_id: "the-ack".into(),
                        size_bytes: 42,
                        content_sha256: [3; 32],
                    },
                    fields: [(1, "id".into())].into(),
                })),
                owner: DdlExecutionOwner {
                    execution_id: "query-1".into(),
                    owner_id: "coordinator".into(),
                    owner_incarnation: "owner-1".into(),
                    fence: 1,
                    coordinator_certificate_sha256: [5; 32],
                    coordinator_enrollment_revision: 2,
                },
                acceptance_sha256: [1; 32],
                authorization_revision: 3,
            })),
        },
    }
}

fn put_at(db: &GroupDb, limits: BatchLimits, cell: SourceCell, revision: u64) {
    let mut tx = AtomicBatch::new(limits);
    tx.put(
        Family::State,
        &cell.key(1).unwrap(),
        &cell.encode(revision).unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(tx).unwrap(), CommitOutcome::Applied);
}

#[test]
fn ordinary_create_requires_the_complete_exclusive_verified_original_and_consumes_all_claims() {
    with_db("ordinary-first-cas", |db, limits| {
        use meta_protocol::source::acl::{AclCell, OrdinaryReadPolicy, ReadColumn};
        let original = create();
        let mut read = OrdinaryReadPolicy {
            table: original.table_identity("raw", "ordinary"),
            catalog_incarnation: original.catalog_incarnation.clone(),
            catalog_revision: original.catalog_revision,
            principal: "separate_reader".into(),
            authorization_revision: 3,
            direct_roles: vec!["auditor".into()],
            columns: vec![ReadColumn {
                field_id: 1,
                name: "id".into(),
                readable: true,
                mask: None,
            }],
            claimed: None,
        };
        let unclaimed = AclCell::OrdinaryRead(Box::new(read.clone()));
        let read_key = unclaimed.identity().key(1).unwrap();
        let mut batch = AtomicBatch::new(limits);
        batch.put(Family::State, &read_key, &unclaimed.encode(1).unwrap()).unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let seed = OrdinaryCreateSeed::from_create(&original).unwrap();
        let cut = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        let mut slot = OrdinarySeedSlot {
            seed: seed.clone(),
            reserved: cut(1),
            phase: FrameTransferPhase::Reserved,
            cuts: OriginalTransferCuts::reserved(),
        };
        put(db, limits, namespace(2, vec![]));
        // No route may publish a bare final permit without its current PUT.
        assert!(matches!(
            decide(db, original.action.clone()).unwrap(),
            PlanDecision::Conflict
        ));
        let p = original.ddl_permit().unwrap();
        let proof = OriginalProof {
            start_sha256: [7; 32],
            revision: p.ordinary.as_ref().unwrap().metadata.clone(),
        };
        let mut claims = seed.claims().unwrap().into_iter();
        put_at(
            db,
            limits,
            SourceCell::IcebergCreateSeedClaim(Box::new(claims.next().unwrap())),
            1,
        );
        put_at(
            db,
            limits,
            SourceCell::IcebergCreateSeedClaim(Box::new(claims.next().unwrap())),
            1,
        );
        let last = claims.next().unwrap();
        slot.advance(&OriginalAction::Start, [7; 32], cut(2))
            .unwrap();
        slot.advance(&OriginalAction::Ack(proof.clone()), [8; 32], cut(3))
            .unwrap();
        put_at(
            db,
            limits,
            SourceCell::IcebergCreateSeedSlot(Box::new(slot.clone())),
            3,
        );
        assert!(matches!(
            decide(db, original.action.clone()).unwrap(),
            PlanDecision::Conflict
        ));
        // Even if an ACK is persisted, no namespace drop or alternative creation may jump the claim.
        assert!(matches!(
            decide(
                db,
                DropNamespace {
                    namespace: "raw".into(),
                    expected_revision: 2
                }
            )
            .unwrap(),
            PlanDecision::Conflict
        ));
        let mut other = original.action.clone();
        let CreateTable { permit, .. } = &mut other else {
            unreachable!()
        };
        *permit = None;
        assert!(matches!(decide(db, other).unwrap(), PlanDecision::Conflict));
        slot.advance(&OriginalAction::Verify(proof), [9; 32], cut(4))
            .unwrap();
        put_at(
            db,
            limits,
            SourceCell::IcebergCreateSeedSlot(Box::new(slot)),
            4,
        );
        // A verified slot missing its physical claim cannot be consumed.
        assert!(matches!(
            decide(db, original.action.clone()).unwrap(),
            PlanDecision::Conflict
        ));
        put_at(
            db,
            limits,
            SourceCell::IcebergCreateSeedClaim(Box::new(last)),
            1,
        );
        let mut sibling = original.action.clone();
        let CreateTable {
            permit: Some(p), ..
        } = &mut sibling
        else {
            unreachable!()
        };
        p.ordinary.as_mut().unwrap().metadata.version_id = "same-key-other-version".into();
        assert!(matches!(
            decide(db, sibling).unwrap(),
            PlanDecision::Conflict
        ));
        let PlanDecision::Applied { changes, outcome } = decide(db, original.action).unwrap()
        else {
            panic!("expected one verified CREATE")
        };
        assert_eq!(outcome.head_revision, 1);
        read.claimed = Some(outcome.table_uuid);
        let expected = AclCell::OrdinaryRead(Box::new(read)).encode(11).unwrap();
        assert_eq!(
            changes.iter().filter(|change| matches!(change, Change::Put(k, v)
                if k == &read_key && v == &expected)).count(),
            1
        );
        let keys = seed.slots(1).unwrap();
        for key in [keys.execution, keys.name, keys.uuid, keys.root] {
            assert_eq!(
                changes
                    .iter()
                    .filter(|c| matches!(c,Change::Delete(k) if *k==key))
                    .count(),
                1
            );
        }
        assert!(changes.iter().any(|c|matches!(c,Change::Put(_,raw) if matches!(SourceCell::decode(raw),
            Ok((11,SourceCell::ManagedIcebergTable(t))) if t.ordinary.is_some() && t.generated.is_none() && t.previous_metadata_location.is_none()))));
    });
}
