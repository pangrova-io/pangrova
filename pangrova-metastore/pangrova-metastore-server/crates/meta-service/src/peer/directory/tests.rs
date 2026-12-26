mod connection;

use super::transport_fixture::{descriptor, log, node, place};
use super::*;

#[test]
fn discovery_preserves_later_seed_time_and_original_expiry() {
    let wall = |sec, nano| InstantValue {
        epoch_second: sec,
        nano,
    };
    let now = wall(100, 900_000_000);
    let original = ReadDeadline::start(now, wall(104, 900_000_000)).unwrap();
    let long = Duration::from_secs(10);
    let first = seed_deadline(original, now, long, 2).unwrap();
    assert!(first.absolute_deadline() <= wall(102, 900_000_000));
    assert!(first.monotonic_end() < original.monotonic_end());
    let next = seed_deadline(original, now, long, 1).unwrap();
    assert!(next.absolute_deadline() > first.absolute_deadline());
    assert!(next.monotonic_end() <= original.monotonic_end());
    let cap = seed_deadline(original, now, Duration::from_millis(250), 2).unwrap();
    assert!(cap.absolute_deadline() <= wall(101, 150_000_000));
    let later = seed_deadline(original, wall(104, 0), long, 3).unwrap();
    assert!(later.absolute_deadline() <= wall(104, 300_000_000));
    assert!(seed_deadline(original, now, long, 0).is_err());
    assert!(seed_deadline(original, wall(100, 0), long, 1).is_err());
    assert!(seed_deadline(original, original.absolute_deadline(), long, 1).is_err());
}

#[test]
fn actual_remote_directory_reply_full_identity_and_monotonic_cut() {
    let seed = RootDirectorySeed {
        placement: place(b"root", 1),
        process_incarnation: b"root-process".to_vec(),
        certificate_sha256: [1; 32],
        https: "https://localhost:9001".into(),
        dns_name: "localhost".into(),
    };
    let requester = place(b"group", 2);
    let process = b"group-process";
    let cert = [2; 32];
    let root = descriptor(b"root", node(b"root", 1, 1, b"root-process"), log(1, 1, 3));
    // Group membership uses its OWN independent LogId coordinates. Its
    // root-directory record revision alone is compared to root applied.
    let remote = descriptor(b"group", node(b"group", 2, 2, process), log(0, 0, 0));
    let original = wire::PeerDirectoryPlacementRequest {
        cluster_incarnation: b"cluster".to_vec(),
        root_group_id: b"root".to_vec(),
        root_node_id: Some(1),
        root_storage_generation: Some(1),
        requester_group_id: b"group".to_vec(),
        requester_node_id: Some(2),
        requester_storage_generation: Some(1),
        requester_process_incarnation: process.to_vec(),
        absolute_deadline: Some(wire_time(InstantValue {
            epoch_second: 100,
            nano: 0,
        })),
    };
    use meta_protocol::group::provision::{GroupProvisionWitness, QualifiedGroupProvision};
    use sha2::{Digest, Sha256};
    let qualification = QualifiedGroupProvision {
        group_id: b"group".to_vec(),
        created: log(1, 1, 2),
        activated: log(1, 1, 4),
        initial_membership: remote.membership_log_id,
        bootstrap_committed: log(9, 2, 40),
        manifest_sha256: [3; 32],
        body_sha256: [4; 32],
        descriptor_sha256: Sha256::digest(remote.encode(1).unwrap()).into(),
        proof_sha256: [5; 32],
    };
    let response = wire::PeerDirectoryPlacementResponse {
        original: Some(original.clone()),
        canonical_root_descriptor: root.encode(3).unwrap(),
        canonical_requester_group_descriptor: remote.encode(4).unwrap(),
        canonical_qualified_group_witness: GroupProvisionWitness::Qualified(qualification.clone())
            .encode()
            .unwrap(),
        root_applied: Some(wire::RaftLogId {
            term: Some(1),
            node_id: Some(1),
            index: Some(5),
        }),
        responder_process_incarnation: seed.process_incarnation.clone(),
        responder_certificate_sha256: seed.certificate_sha256.to_vec(),
    };
    let check = |v| validate_response(&seed, &requester, process, cert, &original, v);
    assert_eq!(
        check(response.clone()).unwrap(),
        VerifiedActivePlacement {
            root_applied: log(1, 1, 5),
            descriptor: remote.clone(),
            qualified: qualification
        }
    );
    let mut wrong = response.clone();
    wrong.canonical_qualified_group_witness.clear();
    assert!(check(wrong).is_err());
    let mut wrong = response.clone();
    wrong.responder_certificate_sha256 = [9; 32].to_vec();
    assert!(check(wrong).is_err());
    let mut wrong = response.clone();
    wrong.responder_process_incarnation = b"old-root".to_vec();
    assert!(check(wrong).is_err());
    let mut wrong = response.clone();
    let mut moved = root.clone();
    moved.replica_nodes[0].peer_endpoint = "https://localhost:9999".into();
    wrong.canonical_root_descriptor = moved.encode(3).unwrap();
    assert!(check(wrong).is_err());
    let mut wrong = response.clone();
    let mut old = remote.clone();
    old.replica_nodes[0].process_incarnation = b"revoked".to_vec();
    wrong.canonical_requester_group_descriptor = old.encode(4).unwrap();
    assert!(check(wrong).is_err());
    // This exact descriptor cannot appear in the root directory before
    // activation at index 4, even when its signed content hash matches.
    let mut stale = response.clone();
    stale.canonical_requester_group_descriptor = remote.encode(3).unwrap();
    assert_eq!(
        check(stale).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    let mut later = response.clone();
    later.canonical_requester_group_descriptor = remote.encode(5).unwrap();
    assert_eq!(check(later).unwrap(), check(response.clone()).unwrap());
    let mut wrong = response.clone();
    wrong.canonical_requester_group_descriptor = remote.encode(6).unwrap();
    assert!(check(wrong).is_err());
    let mut wrong = response.clone();
    wrong
        .original
        .as_mut()
        .unwrap()
        .requester_storage_generation = Some(2);
    assert!(check(wrong).is_err());
    let mut wrong = response.clone();
    wrong.root_applied.as_mut().unwrap().index = Some(2);
    assert!(check(wrong).is_err());
    let mut last = None;
    observe_current(&mut last, log(1, 1, 5)).unwrap();
    observe_current(&mut last, log(2, 1, 6)).unwrap();
    assert!(observe_current(&mut last, log(1, 1, 5)).is_err());
    assert!(observe_current(&mut last, log(2, 2, 6)).is_err());
    assert_eq!(last, Some(log(2, 1, 6)));
}
