//! Actual three durable root replicas, signed initial enrollment and real
//! pinned mTLS peer listeners. No provider enrollment/backup is fabricated:
//! the test stops at Ready, restarts every node without signed input, proves
//! a new root quorum and confirms the unreleased floor remains unavailable.
use super::{hex, mtls_channel, pem_leaf, private, private_file, shift, Fixture};
use crate::pki;
use crate::{
    authority::LocalRootAuthority,
    clock::SystemReadClock,
    config::OperatorConfig,
    runtime::{self, RootStart, RunningHost},
};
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
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_raft::replica::{ReadDeadline, RootBackupRecoveryStatus, TrustedReadClock};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::Path,
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};
mod peer;
// Explicit directed host-clock fixture, never production. It delegates
// to actual UTC and advances once, monotonically, after every owner stopped.
#[derive(Default)]
struct AdvancingClock {
    base: SystemReadClock,
    offset: AtomicI64,
}
impl TrustedReadClock for AdvancingClock {
    fn now(&self) -> std::io::Result<InstantValue> {
        let t = self.base.now()?;
        Ok(InstantValue {
            epoch_second: t
                .epoch_second
                .checked_add(self.offset.load(Ordering::Acquire))
                .ok_or_else(|| std::io::Error::other("qualification clock overflow"))?,
            nano: t.nano,
        })
    }
}
fn port() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").unwrap()
}
fn config(
    root: &Path,
    node: u64,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_cert: [u8; 32],
) -> OperatorConfig {
    let mut j = crate::config::input::tests::fixture();
    let work = root.join(format!("node-{node}"));
    j["storage_root"] = serde_json::json!(work);
    j["cluster_incarnation_hex"] = serde_json::json!(hex(b"actual-signed-root"));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({"ca_pem":root.join("ca.pem"),"certificate_pem":root.join(format!("peer-{node}.pem")),"private_key_pem":root.join(format!("peer-{node}.key"))});
    j["authority"]["user_listener"]["bind"] = serde_json::json!(user.to_string());
    j["authority"]["user_listener"]["tls"] = serde_json::json!({"ca_pem":root.join("ca.pem"),"certificate_pem":root.join(format!("user-{node}.pem")),"private_key_pem":root.join(format!("user-{node}.key"))});
    j["authority"]["backup_provider"] = serde_json::json!({"https_uri":format!("https://{provider}"),"dns_name":"127.0.0.1","certificate_sha256_hex":hex(&provider_cert),
  "ca_pem":root.join("ca.pem"),"admin_certificate_pem":root.join("admin.pem"),"admin_private_key_pem":root.join("admin.key"),"max_captured_witness_bytes":269485865,"captured_witness_spool_bytes":1094851748,"captured_witness_scope_bytes":1094851748});
    j["groups"][0]["group_id_hex"] = serde_json::json!(hex(b"root"));
    j["groups"][0]["node_id"] = serde_json::json!(node);
    let st = &mut j["groups"][0]["storage"];
    // Canonical complete root backup/floor envelopes include the bounded
    // captured scope roster; the original 1 MiB local value cap is too small.
    let value = meta_protocol::receipt::archive::backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state::max_state_value_bytes().unwrap());
    assert!(value > 1024 * 1024);
    let key = meta_protocol::state::max_state_key_bytes();
    let record = key.checked_add(value).unwrap();
    let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
    st["supported_features"] = serde_json::json!(201);
    st["batch_value_bytes"] = serde_json::json!(value.max(4 * 1024 * 1024));
    st["batch_total_bytes"] = serde_json::json!(64 * 1024 * 1024);
    st["snapshot"]["max_records"] = serde_json::json!(512);
    st["snapshot"]["max_stream_bytes"] = serde_json::json!(16 * 1024 * 1024);
    st["snapshot"]["max_value_bytes"] = serde_json::json!(value);
    st["apply"]["scan_bytes"] = serde_json::json!(record.max(2 * 1024 * 1024));
    st["artifact"]["stage_bytes"] = serde_json::json!(mutation.max(2 * 1024 * 1024));
    st["artifact"]["gc_bytes"] = serde_json::json!(mutation.max(2 * 1024 * 1024));
    st["artifact"]["artifact_bytes"] = serde_json::json!(64 * 1024 * 1024);
    st["artifact"]["max_inactive_records"] = serde_json::json!(1024);
    st["artifact"]["max_inactive_bytes"] = serde_json::json!(32 * 1024 * 1024);
    st["artifact"]["uniqueness_records"] = serde_json::json!(512);
    st["artifact"]["uniqueness_bytes"] = serde_json::json!(16 * 1024 * 1024);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}
fn operator_key(root: &Path) -> [u8; 32] {
    pki::operator_key(root)
}
fn signed(
    root: &Path,
    key: [u8; 32],
    body: &[u8],
    provider: &rustls::crypto::CryptoProvider,
    now: InstantValue,
) -> Arc<VerifiedRootBootstrap> {
    let mut signed = body.to_vec();
    signed.extend(pki::sign_operator(root, body));
    Arc::new(
        VerifiedRootBootstrap::verify(&signed, &key, Sha256::digest(key).into(), provider, now)
            .unwrap(),
    )
}
async fn current_leader(
    hosts: &[RunningHost],
    clock: Arc<dyn TrustedReadClock>,
    admin: [u8; 32],
) -> Arc<meta_raft::node::RunningGroup> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            for host in hosts {
                let group = host.group(b"root").unwrap();
                if group.is_local_leader().await {
                    let now = clock.now().unwrap();
                    let deadline = ReadDeadline::start(now, shift(now, 1)).unwrap();
                    if matches!(
                        group
                            .root_backup_recovery_status(admin, clock.clone(), deadline)
                            .await,
                        Ok(RootBackupRecoveryStatus::Idle)
                    ) {
                        return group;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("actual root peer quorum leader")
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn actual_signed_three_root_voters_ready_restart_before_release() {
    let path = std::env::temp_dir().join(format!(
        "pangrova-signed-root-restart-{}",
        std::process::id()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let sockets = (0..7).map(|_| port()).collect::<Vec<_>>();
    let addrs = sockets
        .iter()
        .map(|s| s.local_addr().unwrap())
        .collect::<Vec<_>>();
    let admin_cert = pki::issue_cert(dir, "admin");
    let recovery_admin = pki::issue_cert(dir, "recovery-admin");
    let provider_cert = pki::issue_cert(dir, "provider");
    let mut nodes = Vec::new();
    for n in 0..3u64 {
        private(&dir.join(format!("node-{n}")));
        let leaf = pki::issue_cert(dir, &format!("peer-{n}"));
        pki::issue_cert(dir, &format!("user-{n}"));
        nodes.push(ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: b"actual-signed-root".to_vec(),
                group_id: b"root".to_vec(),
                node_id: n,
                storage_generation: 1,
            },
            voter: true,
            failure_domain: format!("zone-{n}"),
            peer_endpoint: format!("https://{}", addrs[n as usize]),
            peer_certificate_sha256: leaf,
            process_incarnation: format!("process-{n}").into_bytes(),
        });
    }
    // The actual sole product Cargo feature selects AWS-LC, as the formal
    // lock/source qualification independently proves. No fallback provider.
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let advancing = Arc::new(AdvancingClock::default());
    let clock: Arc<dyn TrustedReadClock> = advancing.clone();
    let now = clock.now().unwrap();
    let descriptor = GroupDescriptor {
        cluster_incarnation: b"actual-signed-root".to_vec(),
        group_id: b"root".to_vec(),
        replica_nodes: nodes,
        voter_configs: vec![vec![0, 1, 2]],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: 3,
        capability_set: 201,
    };
    let key = operator_key(dir);
    let body = RootGenesisBody {
        operator_signer_sha256: Sha256::digest(key).into(),
        group: descriptor.clone(),
        admin: RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: descriptor.cluster_incarnation.clone(),
            certificate_sha256: admin_cert,
            role: RootActorRole::Administrator,
            logical_id: "admin".into(),
            process_incarnation: "admin-inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        },
        directory_budget: DirectoryBudget {
            max_groups: 1,
            max_scopes: 1,
            max_transfers: 1,
            max_actors: 3,
            max_bytes: 128 * 1024,
            groups: 0,
            scopes: 0,
            transfers: 0,
            actors: 0,
            bytes: 0,
            reserved_group_bytes: 0,
        },
        receipt_budget: ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 8,
            max_bytes: 64 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        max_group_records: 512,
        max_group_bytes: 16 * 1024 * 1024,
        unreleased_max_log_entries: 128,
        unreleased_max_log_bytes: 256 * 1024 * 1024,
        clock: now,
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            key_prefix: "actual/root".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    // Archive receipts/index have the canonical 8 MiB object cap. The
    // independent sealed snapshot stream retains its original 16 MiB cap.
    let mut unsupported = body.clone();
    unsupported.max_object_bytes = 16 * 1024 * 1024;
    assert_eq!(
        RootGenesisCommand::from_body(&unsupported),
        Err(meta_protocol::storage::CodecError::Bounds)
    );
    let command = RootGenesisCommand::from_body(&body).unwrap();
    let manifest = RootBootstrapManifest {
        descriptor: descriptor.clone(),
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(now, -1),
        expires_at: shift(now, 180),
    };
    let verified = signed(
        dir,
        key,
        &manifest.canonical_bytes().unwrap(),
        crypto.as_ref(),
        now,
    );
    // Keep provider port reserved and deliberately no provider service. Ready
    // requires actual three root peers, not a fabricated provider or floor.
    let mut sockets = sockets;
    let provider_socket = sockets.pop().unwrap();
    let provider = provider_socket.local_addr().unwrap();
    drop(sockets);
    // Preserve the formerly insufficient local physical limit as a genuine
    // negative through the same real signed root startup preflight. No group
    // directory may be created by this failed preflight.
    let mut insufficient = config(dir, 0, addrs[0], addrs[3], provider, provider_cert)
        .validate()
        .unwrap();
    insufficient.groups[0].storage.snapshot.max_value_bytes = 1024 * 1024;
    let denied = runtime::start_root(
        insufficient,
        RootStart::Fresh,
        verified.clone(),
        command.clone(),
        b"process-0",
        Arc::new(LocalRootAuthority::new(clock.clone())),
        clock.clone(),
        crypto.clone(),
    )
    .await;
    match denied {
        Err(e) => assert_eq!(
            e.to_string(),
            "snapshot configuration cannot cover canonical admitted state and complete uniqueness proof"
        ),
        Ok(_) => panic!("undersized local root snapshot unexpectedly started"),
    }
    assert!(!dir.join("node-0").join("group-zero").exists());
    let first_authority = Arc::new(LocalRootAuthority::new(clock.clone()));
    let mut starts = tokio::task::JoinSet::new();
    for n in 0..3u64 {
        let c = config(
            dir,
            n,
            addrs[n as usize],
            addrs[3 + n as usize],
            provider,
            provider_cert,
        )
        .validate()
        .unwrap();
        let v = verified.clone();
        let cmd = command.clone();
        let crypto = crypto.clone();
        let clock = clock.clone();
        let authority = if n == 0 {
            first_authority.clone()
        } else {
            Arc::new(LocalRootAuthority::new(clock.clone()))
        };
        starts.spawn(async move {
            runtime::start_root(
                c,
                RootStart::Fresh,
                v,
                cmd,
                format!("process-{n}").as_bytes(),
                authority,
                clock,
                crypto,
            )
            .await
        });
    }
    let mut boots = Vec::new();
    while let Some(r) = starts.join_next().await {
        boots.push(r.unwrap().unwrap());
    }
    // A valid signed roster alone cannot admit traffic before its physical
    // owner and durable marker have been bound to this exact transition,
    // even if the supplied resolver is already bound by a different one.
    for authority in [
        Arc::new(LocalRootAuthority::new(clock.clone())),
        first_authority.clone(),
    ] {
        use meta_service::peer::{CommittedPeerResolver, PeerEndpointResolver};
        let local = &descriptor.replica_nodes[0];
        let peer = &descriptor.replica_nodes[1];
        let unbound = crate::authority::RootPeerTransition::new(
            verified.clone(),
            local.placement.clone(),
            local.peer_certificate_sha256,
            &local.process_incarnation,
            authority,
            clock.clone(),
        )
        .unwrap();
        assert!(PeerEndpointResolver::resolve_endpoint(
            &unbound,
            &local.placement,
            peer.placement.node_id
        )
        .await
        .is_err());
        assert!(CommittedPeerResolver::resolve_peer(
            &unbound,
            peer.peer_certificate_sha256,
            &local.placement
        )
        .await
        .is_err());
    }
    // Actual Genesis only, not Ready. Try only the explicit known
    // not-local-leader result; any submitted unknown is a real test failure.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            for bootstrap in &mut boots {
                match bootstrap.propose_genesis().await {
                    Ok(meta_protocol::command::TypedResponse::ControlApplied { .. }) => return,
                    Ok(other) => panic!("unexpected actual root Genesis result: {other:?}"),
                    Err(e)
                        if e.to_string()
                            == "root peer listener inactive or not current local leader" =>
                    {
                        ()
                    }
                    Err(e) => panic!("actual root Genesis outcome unavailable: {e}"),
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("actual elected root Genesis proposal");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let mut all = true;
            for b in &boots {
                all &= matches!(
                    b.status().await.unwrap(),
                    meta_raft::node::RootBootstrapStatus::Committed(_)
                );
                assert!(!b.is_ready().await.unwrap());
            }
            if all {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("all actual original voters committed Genesis before Ready");
    let meta_raft::node::RootBootstrapStatus::Committed(genesis) = boots[0].status().await.unwrap()
    else {
        panic!("actual committed root genesis boundary")
    };

    let prior_owners = boots
        .iter()
        .map(|b| b.weak_owner_for_test())
        .collect::<Vec<_>>();
    let mut closing = tokio::task::JoinSet::new();
    for b in boots {
        closing.spawn(b.shutdown());
    }
    while let Some(r) = closing.join_next().await {
        r.unwrap().unwrap();
    }
    assert!(
        prior_owners.iter().all(|owner| owner.upgrade().is_none()),
        "stopped root bootstrap retained a physical owner"
    );
    // Ordinary existing-root startup must not disguise actual pending Genesis
    // as Ready. Same original files are then reopened only by explicit signed
    // pending recovery using the still-current original enrollment.
    let denied = config(dir, 0, addrs[0], addrs[3], provider, provider_cert)
        .validate()
        .unwrap();
    match runtime::start_existing_root(
        denied,
        b"root",
        b"process-0",
        Arc::new(LocalRootAuthority::new(clock.clone())),
        crypto.clone(),
        clock.clone(),
    )
    .await
    {
        Err(e) => assert_eq!(e.to_string(), "initial root all-voter readiness pending"),
        Ok(_) => panic!("ordinary startup incorrectly accepted pending root"),
    };
    // A process-local authority is one-use. Rebinding it fails after the actual
    // Raft owner starts. The unused proposal handles must release that owner
    // before the normal signed resume below opens the very same RocksDB path.
    let resumed = config(dir, 0, addrs[0], addrs[3], provider, provider_cert)
        .validate()
        .unwrap();
    let failed = tokio::time::timeout(
        resumed.shutdown_timeout() / 2,
        runtime::start_root(
            resumed,
            RootStart::ResumePending,
            verified.clone(),
            command.clone(),
            b"process-0",
            first_authority,
            clock.clone(),
            crypto.clone(),
        ),
    )
    .await
    .expect("failed startup retained its own physical owner");
    match failed {
        Err(error) => assert_eq!(
            error.to_string(),
            "exact current root directory authority denied"
        ),
        Ok(_) => panic!("already-bound root authority admitted"),
    }
    let mut resumes = tokio::task::JoinSet::new();
    for n in 0..3u64 {
        let c = config(
            dir,
            n,
            addrs[n as usize],
            addrs[3 + n as usize],
            provider,
            provider_cert,
        )
        .validate()
        .unwrap();
        let v = verified.clone();
        let cmd = command.clone();
        let crypto = crypto.clone();
        let clock = clock.clone();
        resumes.spawn(async move {
            runtime::start_root(
                c,
                RootStart::ResumePending,
                v,
                cmd,
                format!("process-{n}").as_bytes(),
                Arc::new(LocalRootAuthority::new(clock.clone())),
                clock,
                crypto,
            )
            .await
        });
    }
    let mut boots = Vec::new();
    while let Some(r) = resumes.join_next().await {
        boots.push(r.unwrap().unwrap());
    }
    let mut ready = tokio::task::JoinSet::new();
    for mut b in boots {
        ready.spawn(async move {
            b.await_initial_ready(Duration::from_secs(45))
                .await
                .unwrap();
            b.into_committed().await
        });
    }
    let mut hosts = Vec::new();
    while let Some(r) = ready.join_next().await {
        hosts.push(r.unwrap().unwrap());
    }
    assert_eq!(hosts.len(), 3);
    let leader = current_leader(&hosts, clock.clone(), admin_cert).await;
    let deadline = ReadDeadline::start_recovery(
        clock.now().unwrap(),
        shift(clock.now().unwrap(), 10),
        Duration::from_secs(10),
    )
    .unwrap();
    assert!(matches!(
        leader
            .root_backup_recovery_status(admin_cert, clock.clone(), deadline)
            .await
            .unwrap(),
        RootBackupRecoveryStatus::Idle
    ));
    assert!(!leader
        .hydrate_current_recovery_floor(deadline)
        .await
        .unwrap());
    drop(leader);
    let prior_owners = hosts
        .iter()
        .map(|h| Arc::downgrade(&h.group(b"root").unwrap()))
        .collect::<Vec<_>>();
    let mut closing = tokio::task::JoinSet::new();
    for h in hosts {
        closing.spawn(h.shutdown());
    }
    while let Some(r) = closing.join_next().await {
        r.unwrap().unwrap();
    }
    assert!(
        prior_owners.iter().all(|owner| owner.upgrade().is_none()),
        "stopped Ready root retained a physical owner"
    );
    advancing.offset.store(181, Ordering::Release);
    assert!(verified.require_current(clock.now().unwrap()).is_err());
    // Actual Ready committed, signed bootstrap now expired, every process stopped, same original local
    // cert/process enrollment reopened WITHOUT signed input. No genesis replay.
    let mut reopened = tokio::task::JoinSet::new();
    let mut authorities = Vec::new();
    for n in 0..3u64 {
        let c = config(
            dir,
            n,
            addrs[n as usize],
            addrs[3 + n as usize],
            provider,
            provider_cert,
        )
        .validate()
        .unwrap();
        let clock = clock.clone();
        let crypto = crypto.clone();
        let authority = Arc::new(LocalRootAuthority::new(clock.clone()));
        authorities.push(authority.clone());
        reopened.spawn(async move {
            runtime::start_existing_root(
                c,
                b"root",
                format!("process-{n}").as_bytes(),
                authority,
                crypto,
                clock,
            )
            .await
        });
    }
    let mut hosts = Vec::new();
    while let Some(r) = reopened.join_next().await {
        hosts.push(r.unwrap().unwrap());
    }
    assert_eq!(hosts.len(), 3);
    let leader = current_leader(&hosts, clock.clone(), admin_cert).await;
    let deadline = ReadDeadline::start_recovery(
        clock.now().unwrap(),
        shift(clock.now().unwrap(), 10),
        Duration::from_secs(10),
    )
    .unwrap();
    assert!(matches!(
        leader
            .root_backup_recovery_status(admin_cert, clock.clone(), deadline)
            .await
            .unwrap(),
        RootBackupRecoveryStatus::Idle
    ));
    assert_eq!(
        leader.local_root_peer_descriptor().await.unwrap(),
        descriptor
    );
    assert!(!leader
        .hydrate_current_recovery_floor(deadline)
        .await
        .unwrap());
    let sender = leader.placement().node_id as usize;
    let peer_settings = config(
        dir,
        sender as u64,
        addrs[sender],
        addrs[3 + sender],
        provider,
        provider_cert,
    )
    .validate()
    .unwrap();
    peer::verify(
        dir,
        &hosts,
        &leader,
        authorities[sender].clone(),
        peer_settings,
        genesis,
    )
    .await;
    drop(authorities);
    // Real dedicated mTLS emergency ingress on the same peer quorum after
    // the original signed bootstrap expired. The newly presented leaf has
    // no ordinary root role until the actual signed durable transition.
    use meta_protocol::{
        receipt::archive::backup::RootBackupTransfer,
        root::directory::RootActorProcess,
        root::emergency::{RootEmergencyIntent, RootEmergencyReceipt},
        rpc as wire,
    };
    let route = body.route(genesis.index).unwrap().binding().unwrap();
    let now = clock.now().unwrap();
    let status_deadline = ReadDeadline::start(now, shift(now, 10)).unwrap();
    let actor = leader
        .read_root_recovery_actor(route.clone(), admin_cert, status_deadline, clock.clone())
        .await
        .unwrap();
    assert_eq!(actor.identity.enrollment_revision, genesis.index);
    let old = body.admin.encode(genesis.index).unwrap();
    let old_process = RootActorProcess::for_actor(&body.admin)
        .unwrap()
        .encode(genesis.index)
        .unwrap();
    let a = body.archive().unwrap();
    let archive_limits = a.retention.limits(&body.receipt_budget).unwrap();
    let replacement = RootActorEnrollment {
        certificate_sha256: recovery_admin,
        logical_id: "recovery-admin".into(),
        process_incarnation: "recovery-inc".into(),
        ..body.admin.clone()
    };
    let emergency = RootEmergencyIntent {
        route: route.clone(),
        operation_id: b"original-emergency".to_vec(),
        root_genesis_sha256: command.digest().unwrap(),
        signed_manifest_sha256: verified.body_sha256(),
        old_certificate: admin_cert,
        old_enrollment_revision: genesis.index,
        old_enrollment_sha256: Sha256::digest(old).into(),
        old_process_sha256: Sha256::digest(old_process).into(),
        old_anchor: None,
        old_scope_role_sha256: None,
        transfer_sha256: Sha256::digest(
            a.transfer
                .encode(genesis.index, archive_limits.max_object_bytes)
                .unwrap(),
        )
        .into(),
        backup_transfer_sha256: Sha256::digest(
            RootBackupTransfer::empty().encode(genesis.index).unwrap(),
        )
        .into(),
        post_release: None,
        new_administrator: replacement,
        not_before: shift(now, -1),
        absolute_deadline: shift(now, 30),
        lease_millis: 60_000,
    };
    let canonical = emergency.canonical_bytes().unwrap();
    private_file(&dir.join("emergency.bin"), &canonical);
    private_file(
        &dir.join("emergency.sig"),
        &pki::sign_operator(dir, &canonical),
    );
    let original = wire::SignedRootEmergencyIntent {
        canonical_body: canonical,
        operator_public_key: key.to_vec(),
        detached_signature: fs::read(dir.join("emergency.sig")).unwrap(),
    };
    let node = leader.placement().node_id;
    let idx = hosts
        .iter()
        .position(|h| h.group(b"root").unwrap().placement().node_id == node)
        .unwrap();
    let final_owners = hosts
        .iter()
        .map(|h| Arc::downgrade(&h.group(b"root").unwrap()))
        .collect::<Vec<_>>();
    let host = hosts.swap_remove(idx);
    let mut cfg = config(
        dir,
        node,
        addrs[node as usize],
        addrs[3 + node as usize],
        provider,
        provider_cert,
    )
    .validate()
    .unwrap();
    let serving = host
        .start_user_listener(
            b"root",
            cfg.take_user_listener().unwrap(),
            clock.clone(),
            crypto.clone(),
        )
        .await
        .unwrap();
    use wire::root_recovery_control_service_client::RootRecoveryControlServiceClient;
    let address = addrs[3 + node as usize];
    let mut wrong =
        RootRecoveryControlServiceClient::new(mtls_channel(dir, address, "admin").await);
    use wire::root_emergency_recovery_response::Result as Response;
    assert!(matches!(
        wrong
            .recover_root_administrator(wire::RecoverRootAdministratorRequest {
                original: Some(original.clone())
            })
            .await
            .unwrap()
            .into_inner()
            .result,
        Some(Response::Unavailable(_))
    ));
    let mut fresh =
        RootRecoveryControlServiceClient::new(mtls_channel(dir, address, "recovery-admin").await);
    let mut tampered = original.clone();
    tampered.detached_signature[0] ^= 1;
    assert!(matches!(
        fresh
            .recover_root_administrator(wire::RecoverRootAdministratorRequest {
                original: Some(tampered)
            })
            .await
            .unwrap()
            .into_inner()
            .result,
        Some(Response::Unavailable(_))
    ));
    let first_result = fresh
        .recover_root_administrator(wire::RecoverRootAdministratorRequest {
            original: Some(original.clone()),
        })
        .await
        .unwrap()
        .into_inner()
        .result;
    let Some(Response::Receipt(first)) = first_result else {
        panic!("actual original signed emergency did not commit: {first_result:?}")
    };
    let receipt = RootEmergencyReceipt::decode(
        &first.canonical_receipt,
        RootEmergencyReceipt::MAX_PAYLOAD_BYTES,
    )
    .unwrap();
    assert_eq!(receipt.new_certificate, recovery_admin);
    assert_eq!(receipt.previous_certificate, admin_cert);
    assert_eq!(receipt.intent_sha256, emergency.digest().unwrap());
    let replay_result = fresh
        .recover_root_administrator(wire::RecoverRootAdministratorRequest {
            original: Some(original.clone()),
        })
        .await
        .unwrap()
        .into_inner()
        .result;
    let Some(Response::Receipt(replayed)) = replay_result else {
        panic!("exact original recovery replay unavailable: {replay_result:?}")
    };
    assert_eq!(replayed.canonical_receipt, first.canonical_receipt);
    let at = shift(clock.now().unwrap(), 10);
    let resolve_result = fresh
        .resolve_root_administrator_recovery(wire::ResolveRootAdministratorRecoveryRequest {
            original: Some(original),
            absolute_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(at.epoch_second),
                nano: Some(at.nano),
            }),
        })
        .await
        .unwrap()
        .into_inner()
        .result;
    let Some(Response::Receipt(resolved)) = resolve_result else {
        panic!("exact original current administrator receipt unavailable: {resolve_result:?}")
    };
    assert_eq!(resolved.canonical_receipt, first.canonical_receipt);
    // Exercise the actual operator transport with the same original signed bytes
    // and new/old TLS leaf, without opening another host or generating a new intent.
    private_file(&dir.join("operator.raw"), &key);
    let args_for = |mode: &str, leaf: &str| {
        vec![
            mode.to_string(),
            format!("https://{address}"),
            "127.0.0.1".into(),
            hex(&pem_leaf(&dir.join(format!("user-{node}.pem")))),
            dir.join("ca.pem").display().to_string(),
            dir.join(format!("{leaf}.pem")).display().to_string(),
            dir.join(format!("{leaf}.key")).display().to_string(),
            dir.join("emergency.bin").display().to_string(),
            dir.join("operator.raw").display().to_string(),
            dir.join("emergency.sig").display().to_string(),
            "5000".into(),
        ]
    };
    assert_eq!(
        crate::operator::emergency::run_with_clock(
            &args_for("submit-root-emergency", "recovery-admin"),
            clock.as_ref()
        )
        .await
        .unwrap(),
        first.canonical_receipt
    );
    assert_eq!(
        crate::operator::emergency::run_with_clock(
            &args_for("resolve-root-emergency", "recovery-admin"),
            clock.as_ref()
        )
        .await
        .unwrap(),
        first.canonical_receipt
    );
    let denied = crate::operator::emergency::run_with_clock(
        &args_for("resolve-root-emergency", "admin"),
        clock.as_ref(),
    )
    .await
    .unwrap_err();
    assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied);
    // An expired submission cannot authorize another mutation. The original
    // signed bytes can still resolve the committed receipt over the same mTLS endpoint.
    struct ExpiredClient(InstantValue);
    impl TrustedReadClock for ExpiredClient {
        fn now(&self) -> std::io::Result<InstantValue> {
            Ok(self.0)
        }
    }
    let expired = ExpiredClient(emergency.absolute_deadline);
    let late = crate::operator::emergency::run_with_clock(
        &args_for("submit-root-emergency", "recovery-admin"),
        &expired,
    )
    .await
    .unwrap_err();
    assert_eq!(late.kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(
        crate::operator::emergency::run_with_clock(
            &args_for("resolve-root-emergency", "recovery-admin"),
            &expired
        )
        .await
        .unwrap(),
        first.canonical_receipt
    );
    let mut forged = receipt.clone();
    forged.anchor.owner_id = "foreign-owner".into();
    let substituted = wire::RootEmergencyRecoveryReceipt {
        canonical_receipt: forged
            .encode(RootEmergencyReceipt::MAX_PAYLOAD_BYTES)
            .unwrap(),
        observed_applied: first.observed_applied.clone(),
    };
    assert!(crate::operator::emergency::receipt_result(
        &emergency,
        wire::RootEmergencyRecoveryResponse {
            result: Some(Response::Receipt(substituted))
        }
    )
    .is_err());
    let mut wrong_pin = args_for("resolve-root-emergency", "recovery-admin");
    wrong_pin[3] = hex(&admin_cert);
    assert!(
        crate::operator::emergency::run_with_clock(&wrong_pin, clock.as_ref())
            .await
            .is_err()
    );

    let d = ReadDeadline::start(clock.now().unwrap(), shift(clock.now().unwrap(), 10)).unwrap();
    assert!(leader
        .read_root_recovery_actor(route.clone(), admin_cert, d, clock.clone())
        .await
        .is_err());
    assert!(leader
        .read_root_recovery_actor(route.clone(), recovery_admin, d, clock.clone())
        .await
        .is_ok());
    // Verify QueryJournalService is live on the sole production mTLS user listener:
    // oversized ordinary requests fail pre-decode and unauthorized roles fail closed
    // with typed unavailable (never UNIMPLEMENTED).
    {
        let channel = mtls_channel(dir, address, "recovery-admin").await;
        let mut journal =
            wire::query_journal_service_client::QueryJournalServiceClient::new(channel)
                .max_encoding_message_size(64 * 1024);
        let oversized = wire::ReadCurrentJournalProviderActorRequest {
            execution_route: Some(wire::ReadRoute {
                scope_id: vec![1; 16 * 1024 + 1],
                ..Default::default()
            }),
            ..Default::default()
        };
        let status = journal
            .read_current_journal_provider_actor(oversized)
            .await
            .unwrap_err();
        assert!(
            matches!(
                status.code(),
                tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
            ),
            "{status:?}"
        );
        let at = shift(clock.now().unwrap(), 10);
        let wire_route = wire::ReadRoute {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            scope_id: route.scope_id.clone(),
            owner_epoch: Some(route.owner_epoch),
            directory_revision: Some(route.directory_revision),
            authority_epoch: Some(route.authority_epoch),
        };
        let reply = journal
            .read_current_journal_provider_actor(wire::ReadCurrentJournalProviderActorRequest {
                execution_route: Some(wire_route),
                absolute_deadline: Some(wire::AnchorInstant {
                    epoch_second: Some(at.epoch_second),
                    nano: Some(at.nano),
                }),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            matches!(
                reply.result,
                Some(wire::read_current_source_actor_response::Result::Unavailable(_))
            ),
            "{reply:?}"
        );
    }
    drop(fresh);
    drop(wrong);
    drop(leader);
    serving.shutdown().await.unwrap();
    let mut closing = tokio::task::JoinSet::new();
    for h in hosts {
        closing.spawn(h.shutdown());
    }
    while let Some(r) = closing.join_next().await {
        r.unwrap().unwrap();
    }
    assert!(
        final_owners.iter().all(|owner| owner.upgrade().is_none()),
        "stopped emergency serving host retained a physical owner"
    );
    drop(provider_socket);
}
