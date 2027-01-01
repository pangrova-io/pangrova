//! S12 physical clock uncertainty/skew qualification at the real MetaServer
//! runtime and pinned mTLS service surface. It uses the actual production
//! runtime, RocksDB groups, peer/user listeners and typed services with only
//! the injected `TrustedReadClock` controlled by the qualification fixture.
//! Production `meta-server` uses `SystemReadClock`, which rejects local wall
//! regression; this fixture covers bounded forward steps, regression errors
//! and a restart whose fresh clock starts behind the persisted committed
//! clock floor.
use meta_protocol::{
    command::InstantValue,
    object::ObjectProvider,
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    rpc as wire,
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_raft::replica::TrustedReadClock;
use meta_server::{
    authority::LocalRootAuthority,
    clock::SystemReadClock,
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use super::{hex, private, shift, wire::wire_time, Fixture};
use crate::pki;

const CLUSTER: &[u8] = b"actual-clock-uncertainty-root";
const GROUP: &[u8] = b"root";

mod support;
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn actual_clock_forward_backward_skew_and_restart_floor_are_fail_closed() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let base = SystemReadClock::default().now().unwrap();
    let path = std::env::temp_dir().join(format!(
        "pangrova-clock-uncertainty-{}-{}",
        std::process::id(),
        base.epoch_second
    ));
    private(&path);
    let fixture = Fixture(fs::canonicalize(path).unwrap());
    let dir = &fixture.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    pki::issue_cert(dir, "backup-admin");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let sockets: Vec<TcpListener> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addrs: Vec<SocketAddr> = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
    let (peer_addr, user_addr, provider_addr) = (addrs[0], addrs[1], addrs[2]);
    drop(sockets);
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let clock = ControlledClock::new(base);
    let started = start_fresh_root(
        dir,
        admin_leaf,
        peer_addr,
        user_addr,
        provider_addr,
        provider_leaf,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect(dir, started.user_addr, "admin").await,
        );

    // Resolve the initial root directory revision from the real actor read.
    let mut route = None;
    for revision in 1..=32u64 {
        let candidate = wire::ReadRoute {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: GROUP.to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: Some(1),
            directory_revision: Some(revision),
            authority_epoch: Some(1),
        };
        if let wire::read_root_recovery_actor_response::Result::Actor(actor) =
            read_actor(&mut client, &candidate, shift(base, 10)).await
        {
            assert_eq!(actor.certificate_sha256, admin_leaf.to_vec());
            route = Some((candidate, actor.enrollment_revision.unwrap()));
            break;
        }
    }
    let (route, admin_revision) = route.expect("actual root directory route revision");

    // Baseline committed at wall time T0.
    let baseline_cert = pki::issue_cert(dir, "clock-baseline");
    let baseline_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        baseline_cert,
        b"clock-baseline",
        "clock-baseline",
        "clock-baseline-inc",
        shift(base, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(baseline_receipt) =
        mutate(&mut client, baseline_request.clone()).await
    else {
        panic!("baseline actor enrollment did not commit");
    };
    assert!(baseline_receipt.applied_revision.unwrap() > 0);

    // Bounded forward wall step (+60s): an old-deadline request is rejected,
    // fresh bounded work still commits, and previously committed receipts stay
    // exact and readable.
    let forward = clock.advance(60);
    let stale_cert = pki::issue_cert(dir, "clock-stale");
    let stale_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        stale_cert,
        b"clock-stale-deadline",
        "clock-stale",
        "clock-stale-inc",
        shift(base, 30),
    );
    match mutate(&mut client, stale_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(
                unavailable.reason, 4,
                "client clock behind server skew must fail as deadline"
            );
        }
        other => panic!("stale deadline accepted under forward skew: {other:?}"),
    }
    assert!(matches!(
        resolve(&mut client, &stale_request, shift(forward, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Missing(_)
    ));
    assert!(matches!(
        resolve(&mut client, &baseline_request, shift(forward, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Actor(r) if r == baseline_receipt
    ));
    let forward_cert = pki::issue_cert(dir, "clock-forward");
    let forward_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        forward_cert,
        b"clock-forward-ok",
        "clock-forward",
        "clock-forward-inc",
        shift(forward, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(forward_receipt) =
        mutate(&mut client, forward_request.clone()).await
    else {
        panic!("fresh deadline under bounded forward skew did not commit");
    };
    assert!(forward_receipt.applied_revision.unwrap() > baseline_receipt.applied_revision.unwrap());

    // A real bounded root-recovery lease expires at T_forward + 1s. Exact
    // replay of the original acquire receipt remains idempotent after expiry;
    // a new renewal must fail closed and never extend the lease.
    let acquire_request = anchor_request(
        &route,
        admin_leaf,
        admin_revision,
        b"clock-anchor-acquire",
        wire::root_recovery_mutation_request::Action::Acquire(wire::RootAcquireRecoveryAnchor {
            lease_millis: Some(1000),
        }),
        shift(forward, 30),
    );
    let wire::root_recovery_mutation_response::Result::Anchor(anchor_receipt) =
        mutate(&mut client, acquire_request.clone()).await
    else {
        panic!("root recovery anchor acquire did not commit");
    };
    let anchor = anchor_receipt.anchor.clone().expect("anchor presence");
    assert_eq!(anchor.expires_at, Some(wire_time(shift(forward, 1))));
    let expired = clock.advance(5);
    assert_eq!(expired, shift(forward, 5));
    let expired_acquire = mutate(&mut client, acquire_request.clone()).await;
    let wire::root_recovery_mutation_response::Result::Anchor(replayed_anchor) = expired_acquire
    else {
        panic!("exact original anchor receipt did not replay after expiry");
    };
    assert_eq!(replayed_anchor, anchor_receipt);
    let renew_request = anchor_request(
        &route,
        admin_leaf,
        admin_revision,
        b"clock-anchor-renew",
        wire::root_recovery_mutation_request::Action::Renew(wire::RootRenewRecoveryAnchor {
            expected_fencing_token: anchor.fencing_token,
            lease_millis: Some(1000),
        }),
        shift(expired, 30),
    );
    match mutate(&mut client, renew_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(
                unavailable.reason, 5,
                "expired root recovery anchor conflict expected"
            );
        }
        other => panic!("expired anchor renewal was admitted: {other:?}"),
    }
    assert!(matches!(
        resolve(&mut client, &acquire_request, shift(expired, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Anchor(r) if r == anchor_receipt
    ));

    // A trusted clock source that steps backward returns a regression error;
    // every deadline-dependent service observation is unavailable, no
    // mutation is admitted and no receipt changes. Returning to the last
    // accepted wall sample resumes service without unsafe state.
    clock.set_to(shift(expired, -30));
    let failed_cert = pki::issue_cert(dir, "clock-regressed");
    let failed_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        failed_cert,
        b"clock-regressed-write",
        "clock-regressed",
        "clock-regressed-inc",
        shift(expired, 30),
    );
    match mutate(&mut client, failed_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("clock regression admitted a mutation: {other:?}"),
    }
    match read_actor(&mut client, &route, shift(expired, 10)).await {
        wire::read_root_recovery_actor_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("clock regression admitted a read observation: {other:?}"),
    }
    clock.set_to(expired);
    assert!(matches!(
        resolve(&mut client, &baseline_request, shift(expired, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Actor(r) if r == baseline_receipt
    ));
    let recovered_cert = pki::issue_cert(dir, "clock-recovered");
    let recovered_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        recovered_cert,
        b"clock-recovered-write",
        "clock-recovered",
        "clock-recovered-inc",
        shift(expired, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(recovered_receipt) =
        mutate(&mut client, recovered_request.clone()).await
    else {
        panic!("write after clock recovery did not commit");
    };
    assert!(
        recovered_receipt.applied_revision.unwrap() > forward_receipt.applied_revision.unwrap()
    );
    let committed_floor = expired;

    // Restart with a fresh clock object behind the persisted committed clock
    // floor (so in-memory monotonic regression state is empty). Reads and
    // writes must fail closed until the clock is at or ahead of that floor.
    drop(client);
    started.serving.shutdown().await.unwrap();
    let behind = shift(committed_floor, -120);
    let behind_clock = ControlledClock::new(behind);
    let restarted = start_existing_root(
        dir,
        peer_addr,
        user_addr,
        provider_addr,
        provider_leaf,
        behind_clock.clone(),
        crypto.clone(),
    )
    .await;
    let mut behind_client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect(dir, restarted.user_addr, "admin").await,
        );
    match read_actor(&mut behind_client, &route, shift(behind, 10)).await {
        wire::read_root_recovery_actor_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("restart with clock behind persisted floor admitted read: {other:?}"),
    }
    let behind_cert = pki::issue_cert(dir, "clock-behind");
    let behind_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        behind_cert,
        b"clock-behind-write",
        "clock-behind",
        "clock-behind-inc",
        shift(behind, 30),
    );
    match mutate(&mut behind_client, behind_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("restart with clock behind persisted floor admitted mutation: {other:?}"),
    }
    // Move the restarted clock ahead of the persisted floor: prior committed
    // state is exact and new work commits.
    let restored = shift(committed_floor, 10);
    behind_clock.set_to(restored);
    assert!(matches!(
        resolve(&mut behind_client, &baseline_request, shift(restored, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Actor(r) if r == baseline_receipt
    ));
    let restored_cert = pki::issue_cert(dir, "clock-restored");
    let restored_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        restored_cert,
        b"clock-restored-write",
        "clock-restored",
        "clock-restored-inc",
        shift(restored, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(restored_receipt) =
        mutate(&mut behind_client, restored_request).await
    else {
        panic!("write after clock exceeded persisted floor did not commit");
    };
    assert!(
        restored_receipt.applied_revision.unwrap() > recovered_receipt.applied_revision.unwrap()
    );
    drop(behind_client);
    restarted.serving.shutdown().await.unwrap();
}
