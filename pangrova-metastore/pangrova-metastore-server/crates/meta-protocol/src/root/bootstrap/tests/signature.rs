//! Actual final sole AWS-LC provider signed bootstrap qualification,
//! using an ephemeral AWS-LC-generated test key and exact canonical signed body.
use crate::root::bootstrap::{
    tests::{fixture, instant},
    RootBootstrapManifest, VerifiedRootBootstrap,
};
use crate::storage::MembershipLimits;
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair},
};
use sha2::{Digest, Sha256};
#[test]
fn actual_signed_root_bootstrap_nonzero_initializer_and_rejections() {
    let original = fixture();
    let body = original.canonical_bytes().unwrap();
    assert_eq!(RootBootstrapManifest::decode(&body).unwrap(), original);
    let limits = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 16,
        max_nodes: 32,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    };
    assert_eq!(
        original
            .expected_membership(limits)
            .unwrap()
            .log_id
            .unwrap()
            .node_id,
        7
    );
    let mut wrong_genesis = original.clone();
    wrong_genesis.descriptor.membership_log_id.node_id = 0;
    assert!(wrong_genesis.canonical_bytes().is_err());
    let mut missing_commit = original.clone();
    missing_commit.root_genesis_sha256 = [0; 32];
    assert!(missing_commit.canonical_bytes().is_err());
    let key = Ed25519KeyPair::generate_pkcs8v1(&SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    let raw: [u8; 32] = pair.public_key().as_ref().try_into().unwrap();
    let pin = Sha256::digest(raw).into();
    let signature = pair.sign(&body);
    let sig = signature.as_ref().to_vec();
    assert_eq!(sig.len(), 64);
    let mut signed = body.clone();
    signed.extend(&sig);
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let verified =
        VerifiedRootBootstrap::verify(&signed, &raw, pin, &provider, instant(120)).unwrap();
    assert_eq!(verified.manifest(), &original);
    assert!(verified
        .require_local(&original.descriptor.replica_nodes[0].placement, [7; 32])
        .is_ok());
    assert!(verified
        .require_local(&original.descriptor.replica_nodes[0].placement, [8; 32])
        .is_err());
    let enrolled = &original.descriptor.replica_nodes[0];
    assert!(verified
        .require_process(&enrolled.placement, [7; 32], &enrolled.process_incarnation)
        .is_ok());
    assert!(verified
        .require_process(&enrolled.placement, [7; 32], b"wrong process")
        .is_err());
    assert!(verified
        .require_process(&enrolled.placement, [7; 32], b"")
        .is_err());
    for time in [99, 200] {
        assert!(
            VerifiedRootBootstrap::verify(&signed, &raw, pin, &provider, instant(time)).is_err()
        );
    }
    let mut bad_pin = pin;
    bad_pin[0] ^= 1;
    assert!(
        VerifiedRootBootstrap::verify(&signed, &raw, bad_pin, &provider, instant(120)).is_err()
    );
    let mut bad = signed.clone();
    *bad.last_mut().unwrap() ^= 1;
    assert!(VerifiedRootBootstrap::verify(&bad, &raw, pin, &provider, instant(120)).is_err());
    let mut changed = original.clone();
    changed.descriptor.replica_nodes[0]
        .process_incarnation
        .push(1);
    let mut different_valid = changed.canonical_bytes().unwrap();
    different_valid.extend(&sig);
    assert!(
        VerifiedRootBootstrap::verify(&different_valid, &raw, pin, &provider, instant(120))
            .is_err()
    );
    let mut changed = original.clone();
    changed.unreleased_max_log_bytes -= 1;
    let mut different_valid = changed.canonical_bytes().unwrap();
    different_valid.extend(&sig);
    assert!(
        VerifiedRootBootstrap::verify(&different_valid, &raw, pin, &provider, instant(120))
            .is_err()
    );
    let mut changed = original.clone();
    changed.root_genesis_sha256[0] ^= 1;
    let mut different_valid = changed.canonical_bytes().unwrap();
    different_valid.extend(&sig);
    assert!(
        VerifiedRootBootstrap::verify(&different_valid, &raw, pin, &provider, instant(120))
            .is_err()
    );
    assert!(VerifiedRootBootstrap::verify(
        &signed[..signed.len() - 1],
        &raw,
        pin,
        &provider,
        instant(120)
    )
    .is_err());
}
