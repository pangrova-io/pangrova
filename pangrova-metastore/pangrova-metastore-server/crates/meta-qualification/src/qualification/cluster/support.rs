//! Own the three voters' durable paths, operator signature, peer identities
//! and test clock across all host lifetimes.
use super::{
    Fixture, PersistedLogId, RootGenesisBody, RootGenesisCommand, RunningHost, SignedRootCluster,
    VerifiedRootBootstrap,
};
use crate::{
    pki,
    qualification::{hex, private, shift},
};
use meta_protocol::{
    command::InstantValue,
    object::ObjectProvider,
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::RootBootstrapManifest,
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    state::{GroupPlacementIdentity, ReceiptBudget},
};
use meta_raft::replica::{ReadDeadline, RootBackupRecoveryStatus, TrustedReadClock};
use meta_server::{
    clock::SystemReadClock,
    config::{OperatorConfig, ValidatedHost},
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::TcpListener,
    path::Path,
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};

// Explicit directed host-clock fixture, never production. It delegates
// to actual UTC and advances once, monotonically, after every owner stopped.
#[derive(Default)]
pub(super) struct AdvancingClock {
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

impl SignedRootCluster {
    pub(super) fn new() -> Self {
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
        let key = pki::operator_key(dir);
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
        Self {
            root,
            addrs,
            provider_socket,
            provider,
            provider_cert,
            admin_cert,
            recovery_admin,
            crypto,
            advancing,
            key,
            body,
            command,
            verified,
        }
    }

    pub(super) fn clock(&self) -> Arc<dyn TrustedReadClock> {
        self.advancing.clone()
    }

    pub(super) fn expire_bootstrap(&self) {
        self.advancing.offset.store(181, Ordering::Release);
        assert!(self
            .verified
            .require_current(self.clock().now().unwrap())
            .is_err());
    }

    pub(super) fn validated_host(&self, node: u64) -> ValidatedHost {
        OperatorConfig::parse(&serde_json::to_vec(&self.config_json(node)).unwrap())
            .unwrap()
            .validate()
            .unwrap()
    }

    pub(super) fn config_json(&self, node: u64) -> serde_json::Value {
        let root = &self.root.0;
        let peer = self.addrs[node as usize];
        let user = self.addrs[3 + node as usize];
        let provider = self.provider;
        let provider_cert = self.provider_cert;
        let mut j = crate::config_fixture::fixture();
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
        j
    }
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
pub(super) async fn current_leader(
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
