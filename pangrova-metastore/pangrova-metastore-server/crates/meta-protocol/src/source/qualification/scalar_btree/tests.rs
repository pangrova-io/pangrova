// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::worker::{WorkerIdentity, WorkerRegistration};
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair},
};

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
fn member(name: &str, n: u8) -> WorkerMember {
    let identity = WorkerIdentity {
        worker_id: name.into(),
        admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
        incarnation_id: format!("00000000-0000-0000-0000-0000000000{n:02}"),
    };
    WorkerMember {
        registration: WorkerRegistration {
            identity: identity.clone(),
            host: "worker.example".into(),
            http_port: 8010,
            transport_port: 8011,
            protocol_version: 2,
            rack_id: None,
            data_locality: vec![],
            result_port: 0,
            capability_inventory: vec![8, 2],
            copy_tls_port: 0,
            shuffle: None,
            cdc_ingest_supported: false,
            stage: None,
        },
        qualified_worker_pool_id: None,
        fence: WorkerFence {
            identity,
            generation: 1,
            token: i64::from(n),
        },
        lifecycle: WorkerLifecycle::Ready,
        registered_at: at(1),
        expires_at: at(9),
        revision: 4,
        registration_revision: 2,
    }
}
#[test]
fn signed_oss_btree_publication_and_read_require_original_roles_inventory_and_distinct_process() {
    let k = Ed25519KeyPair::from_pkcs8(
        Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .unwrap()
            .as_ref(),
    )
    .unwrap();
    let public: Hash = k.public_key().as_ref().try_into().unwrap();
    let mut policy = crate::source::policy::tests::policy();
    policy.native_release_signer_sha256 = Sha256::digest(public).into();
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let sign = |role: Role, m: &WorkerMember, report: Hash| {
        let claim = OriginalRoleAcceptance {
            role: role.name().into(),
            source_commit: "a".repeat(40),
            release_tag: "v17".into(),
            classifier: "linux-x86_64".into(),
            ci_run_id: "49".into(),
            ci_run_attempt: "1".into(),
            coordinator: [3; 32],
            worker: [4; 32],
            native: [5; 32],
            inventory: Sha256::digest(&m.registration.capability_inventory).into(),
            name: "original-acceptance".into(),
            acceptance: report,
            cohort: role.cohort(&m.fence.identity.worker_id),
        };
        let body = claim.canonical().unwrap();
        SignedOriginalReleaseRole {
            signer_key: public,
            signature: k.sign(&body).as_ref().try_into().unwrap(),
            body,
        }
    };
    let build = member("one", 1);
    let observe = member("two", 2);
    let reader = member("one", 3);
    let base = [7; 32];
    let published = [8; 32];
    let producer = sign(Role::Build, &build, base);
    let observer = sign(Role::IndependentObserve, &observe, base);
    let select = sign(Role::SelectedRead, &reader, published);
    let check = |r, p: &SignedOriginalReleaseRole, m: &WorkerMember, h| {
        verify(r, p, m, at(6), h, &policy, &provider)
    };
    let b = check(Role::Build, &producer, &build, base).unwrap();
    let o = check(Role::IndependentObserve, &observer, &observe, base).unwrap();
    let q = check(Role::SelectedRead, &select, &reader, published).unwrap();
    assert!(original_pair(&b, &o));
    assert!(selected_reader(&q, &b, &o));
    // Same logical ID may have a fresh incarnation, but neither publishing process may read.
    let same = check(Role::SelectedRead, &select, &build, published).unwrap();
    assert!(!selected_reader(&same, &b, &o));
    assert!(!original_pair(&b, &b));
    assert!(check(Role::SelectedRead, &producer, &reader, published).is_err());
    assert!(check(Role::IndependentObserve, &observer, &build, base).is_err());
    assert!(check(Role::Build, &producer, &build, published).is_err());
    let mut newer = build.clone();
    newer.registration.capability_inventory.push(1);
    assert!(check(Role::Build, &producer, &newer, base).is_err());
    let mut stale = build.clone();
    stale.expires_at = at(6);
    assert!(check(Role::Build, &producer, &stale, base).is_err());
    let mut drain = observe.clone();
    drain.lifecycle = WorkerLifecycle::Draining;
    assert!(check(Role::IndependentObserve, &observer, &drain, base).is_err());
    let mut wrong = select.clone();
    wrong.signature[3] ^= 1;
    assert!(check(Role::SelectedRead, &wrong, &reader, published).is_err());
    assert!(producer.append(&mut Vec::new()).is_err()); // Not a generic Native/source-frame role.
}
