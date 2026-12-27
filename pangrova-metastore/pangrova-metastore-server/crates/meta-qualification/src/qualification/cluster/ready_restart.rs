//! Each phase polls only its own startup and shutdown futures. The signed
//! inputs and durable paths stay with the cluster across process lifetimes.
use super::{
    peer, support::current_leader, LocalRootAuthority, PersistedLogId, RunningHost,
    SignedRootCluster,
};
use crate::qualification::shift;
use meta_raft::{
    node::RunningGroup,
    replica::{ReadDeadline, RootBackupRecoveryStatus},
};
use meta_server::{
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use std::{sync::Arc, time::Duration};

impl SignedRootCluster {
    pub(super) async fn reject_undersized_snapshot(&self) {
        let clock = self.clock();
        // Preserve the formerly insufficient local physical limit as a genuine
        // negative through the same real signed root startup preflight. No group
        // directory may be created by this failed preflight.
        let mut insufficient = self.config_json(0);
        insufficient["groups"][0]["storage"]["snapshot"]["max_value_bytes"] =
            serde_json::json!(1024 * 1024);
        let insufficient = OperatorConfig::parse(&serde_json::to_vec(&insufficient).unwrap())
            .unwrap()
            .validate()
            .unwrap();
        let denied = runtime::start_root(
            insufficient,
            RootStart::Fresh,
            self.verified.clone(),
            self.command.clone(),
            b"process-0",
            Arc::new(LocalRootAuthority::new(clock.clone())),
            clock.clone(),
            self.crypto.clone(),
        )
        .await;
        match denied {
            Err(e) => assert_eq!(
                e.to_string(),
                "snapshot configuration cannot cover canonical admitted state and complete uniqueness proof"
            ),
            Ok(_) => panic!("undersized local root snapshot unexpectedly started"),
        }
        assert!(!self.root.0.join("node-0").join("group-zero").exists());
    }

    pub(super) async fn commit_genesis_and_stop(
        &self,
    ) -> (PersistedLogId, Arc<LocalRootAuthority>) {
        let clock = self.clock();
        let first_authority = Arc::new(LocalRootAuthority::new(clock.clone()));
        let mut starts = tokio::task::JoinSet::new();
        for n in 0..3u64 {
            let c = self.validated_host(n);
            let v = self.verified.clone();
            let cmd = self.command.clone();
            let crypto = self.crypto.clone();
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
            let local = &self.body.group.replica_nodes[0];
            let peer = &self.body.group.replica_nodes[1];
            let unbound = meta_server::authority::RootPeerTransition::new(
                self.verified.clone(),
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
                    match meta_server::qualification_support::propose_genesis(bootstrap).await {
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
        let meta_raft::node::RootBootstrapStatus::Committed(genesis) =
            boots[0].status().await.unwrap()
        else {
            panic!("actual committed root genesis boundary")
        };

        let prior_owners = boots
            .iter()
            .map(|b| meta_server::qualification_support::root_weak_owner(b))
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
        (genesis, first_authority)
    }

    pub(super) async fn reject_pending_restarts(&self, first_authority: Arc<LocalRootAuthority>) {
        let clock = self.clock();
        // Ordinary existing-root startup must not disguise actual pending Genesis
        // as Ready. Same original files are then reopened only by explicit signed
        // pending recovery using the still-current original enrollment.
        let denied = self.validated_host(0);
        match runtime::start_existing_root(
            denied,
            b"root",
            b"process-0",
            Arc::new(LocalRootAuthority::new(clock.clone())),
            self.crypto.clone(),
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
        let resumed = self.validated_host(0);
        let failed = tokio::time::timeout(
            resumed.shutdown_timeout() / 2,
            runtime::start_root(
                resumed,
                RootStart::ResumePending,
                self.verified.clone(),
                self.command.clone(),
                b"process-0",
                first_authority,
                clock.clone(),
                self.crypto.clone(),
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
    }

    pub(super) async fn resume_to_ready_and_stop(&self) {
        let clock = self.clock();
        let admin_cert = self.admin_cert;
        let mut resumes = tokio::task::JoinSet::new();
        for n in 0..3u64 {
            let c = self.validated_host(n);
            let v = self.verified.clone();
            let cmd = self.command.clone();
            let crypto = self.crypto.clone();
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
    }

    pub(super) async fn reopen_and_verify_peers(
        &self,
        genesis: PersistedLogId,
    ) -> (Vec<RunningHost>, Arc<RunningGroup>) {
        let clock = self.clock();
        let admin_cert = self.admin_cert;
        // Actual Ready committed, signed bootstrap now expired, every process stopped, same original local
        // cert/process enrollment reopened WITHOUT signed input. No genesis replay.
        let mut reopened = tokio::task::JoinSet::new();
        let mut authorities = Vec::new();
        for n in 0..3u64 {
            let c = self.validated_host(n);
            let clock = clock.clone();
            let crypto = self.crypto.clone();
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
            self.body.group
        );
        assert!(!leader
            .hydrate_current_recovery_floor(deadline)
            .await
            .unwrap());
        let sender = leader.placement().node_id as usize;
        let peer_settings = self.validated_host(sender as u64);
        peer::verify(
            &self.root.0,
            &hosts,
            &leader,
            authorities[sender].clone(),
            peer_settings,
            genesis,
        )
        .await;
        drop(authorities);
        (hosts, leader)
    }
}
