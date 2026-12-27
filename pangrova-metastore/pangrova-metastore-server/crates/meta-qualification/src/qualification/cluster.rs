//! Three durable root voters, from signed enrollment through ordinary restart
//! and emergency recovery. The provider port stays reserved without a service
//! so that no recovery floor can be released by this scenario.
use super::{mtls_channel, Fixture};
use meta_protocol::{
    root::bootstrap::VerifiedRootBootstrap,
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    storage::PersistedLogId,
};
use meta_server::{authority::LocalRootAuthority, runtime::RunningHost};
use std::{
    net::{SocketAddr, TcpListener},
    sync::Arc,
};

mod emergency_and_cleanup;
mod peer;
mod ready_restart;
mod support;

struct SignedRootCluster {
    root: Fixture,
    addrs: Vec<SocketAddr>,
    provider_socket: TcpListener,
    provider: SocketAddr,
    provider_cert: [u8; 32],
    admin_cert: [u8; 32],
    recovery_admin: [u8; 32],
    crypto: Arc<rustls::crypto::CryptoProvider>,
    advancing: Arc<support::AdvancingClock>,
    key: [u8; 32],
    body: RootGenesisBody,
    command: RootGenesisCommand,
    verified: Arc<VerifiedRootBootstrap>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn actual_signed_three_root_voters_ready_restart_before_release() {
    let cluster = SignedRootCluster::new();
    cluster.reject_undersized_snapshot().await;
    let (genesis, first_authority) = cluster.commit_genesis_and_stop().await;
    cluster.reject_pending_restarts(first_authority).await;
    cluster.resume_to_ready_and_stop().await;
    cluster.expire_bootstrap();
    let (hosts, leader) = cluster.reopen_and_verify_peers(genesis).await;
    cluster
        .recover_administrator_and_stop(genesis, hosts, leader)
        .await;
    drop(cluster.provider_socket);
}
