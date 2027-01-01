// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    coordinator::CoordinatorIdentity,
    object::ObjectProvider,
    source::publication::{
        validate_source_relative_record, DdlExecutionOwner, SourceCell, SourceIntent,
    },
};

fn cut(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    }
}

fn manifest() -> Manifest {
    Manifest {
        query: "q1".into(),
        proposal: [3; 32],
        build: [4; 32],
        target: ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [5; 32],
            object_key: format!(
                "private/generated/{}/{}/{}.manifest",
                "03".repeat(32),
                "04".repeat(32),
                "06".repeat(32)
            ),
            size_bytes: 12,
            content_sha256: [6; 32],
        },
    }
}

#[test]
fn publication_is_single_use_and_requires_the_exact_verified_manifest_after_replay() {
    let manifest = manifest();
    let target = &manifest.target;
    let proof = OriginalProof {
        start_sha256: [7; 32],
        revision: ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: "v1".into(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
        },
    };
    let mut slot = Publication {
        work: GeneratedWork {
            tenant: "tenant".into(),
            table_uuid: [9; 16],
            head_revision: 2,
            owner: DdlExecutionOwner {
                execution_id: manifest.query.clone(),
                owner_id: "sql".into(),
                owner_incarnation: "old".into(),
                fence: 1,
                coordinator_certificate_sha256: [2; 32],
                coordinator_enrollment_revision: 3,
            },
            proposal_sha256: manifest.proposal,
        },
        manifest,
        reserved: cut(5),
        phase: FrameTransferPhase::Reserved,
        cuts: OriginalTransferCuts::reserved(),
        published: None,
    };
    let commit = OriginalAction::Commit(proof.clone());
    let mut other = proof.clone();
    other.revision.version_id = "v2".into();
    assert!(slot.advance(&commit, [7; 32], cut(6)).is_err());
    slot.advance(&OriginalAction::Start, [7; 32], cut(6))
        .unwrap();
    assert!(slot
        .advance(&OriginalAction::Start, [7; 32], cut(7))
        .is_err());
    assert!(slot
        .advance(&OriginalAction::Ack(proof.clone()), [8; 32], cut(6))
        .is_err());
    slot.advance(&OriginalAction::Ack(proof.clone()), [8; 32], cut(7))
        .unwrap();
    assert!(slot
        .advance(&OriginalAction::Verify(other.clone()), [8; 32], cut(8))
        .is_err());
    assert!(slot.advance(&commit, [8; 32], cut(8)).is_err());
    slot.advance(&OriginalAction::Verify(proof), [8; 32], cut(8))
        .unwrap();
    assert!(slot
        .advance(&OriginalAction::Commit(other), [9; 32], cut(9))
        .is_err());
    slot.advance(&commit, [9; 32], cut(9)).unwrap();
    let cell = SourceCell::GeneratedPublication(Box::new(slot.clone()));
    let bytes = cell.encode(9).unwrap();
    assert!(cell.encode(10).is_err());
    let index = key(2, &slot.work).unwrap();
    validate_source_relative_record(false, &index[9..], &bytes).unwrap();
    slot.work.table_uuid[0] ^= 1;
    let other = key(2, &slot.work).unwrap();
    assert!(validate_source_relative_record(false, &other[9..], &bytes).is_err());
    let (_, SourceCell::GeneratedPublication(mut recovered)) = SourceCell::decode(&bytes).unwrap()
    else {
        panic!("missing publication")
    };
    assert!(recovered.advance(&commit, [9; 32], cut(10)).is_err());
    assert!(recovered
        .advance(&OriginalAction::Start, [7; 32], cut(10))
        .is_err());
    recovered.work.proposal_sha256[1] ^= 1;
    assert!(SourceCell::GeneratedPublication(recovered)
        .encode(9)
        .is_err());
}

#[test]
fn publication_command_binds_holder_operation_and_output() {
    let mut intent = Intent {
        certificate: [1; 32],
        enrollment: 2,
        holder: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "coord".into(),
                incarnation: "proc".into(),
            },
            generation: 3,
            token: 4,
        },
        term: 5,
        revision: 6,
        manifest: manifest(),
        action: OriginalAction::Start,
        definitions: None,
    };
    let op = intent.operation_id().unwrap();
    assert_eq!(
        meta_common::hex::encode_lower(&op),
        "f77b537f1f7fbb71fc9952f04f229b0bb5e4f5b2830e78d75ee05553e0bf9fbe"
    );
    let command = SourceIntent::GeneratedPublication(Box::new(intent.clone()));
    let encoded = command.encode_body().unwrap();
    assert_eq!(SourceIntent::decode_body(69, &encoded).unwrap(), command);
    intent.term += 1;
    assert_ne!(intent.operation_id().unwrap(), op);
    intent.term -= 1;
    intent.action = OriginalAction::Reserve;
    assert_ne!(intent.operation_id().unwrap(), op);
    intent.manifest.build[0] ^= 1;
    assert!(intent.operation_id().is_err());
}

#[test]
fn publication_requires_a_separately_authorized_namespace() {
    let draft = manifest();
    let mut policy = FrameProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: draft.target.scope_sha256,
        key_prefix: "private".into(),
        purpose_mask: PURPOSE | 15,
    };
    draft.require_policy(&policy).unwrap();
    policy.purpose_mask = 511;
    assert!(draft.require_policy(&policy).is_err());
    policy.purpose_mask |= PURPOSE;
    draft.require_policy(&policy).unwrap();
    policy.scope_sha256[3] ^= 1;
    assert!(draft.require_policy(&policy).is_err());
    policy.scope_sha256[3] ^= 1;
    policy.key_prefix.push_str("/other");
    assert!(draft.require_policy(&policy).is_err());
}
