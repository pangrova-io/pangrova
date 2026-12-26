//! Independent client ledger for the real three- and five-process campaigns.
//! All restarts use ordinary serve. Inspect physical state only after shutdown.
use super::*;
use meta_protocol::{
    command_model::TypedCommand,
    entry_model::{EntryBody, EntryLimits, PersistedEntry},
    root_actor_command::{RootActorChange, RootActorIntent, RootActorReceipt},
    root_directory_model::{actor_enrollment_key, RootActorProcess},
    root_genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    snapshot_model::{SnapshotLimits, SnapshotManifest},
    state_model,
    storage_model::{self, MembershipLimits, PersistedStoredMembership, STORAGE_FORMAT},
};
use meta_storage::{BatchLimits, Family, GroupDb, GroupDirectory, StorageIdentity};
use wire::{
    resolve_root_recovery_operation_response::Result as Status,
    root_directory_read_service_client::RootDirectoryReadServiceClient as Directory,
    root_recovery_control_service_client::RootRecoveryControlServiceClient,
    root_recovery_mutation_response::Result as Mutation, RootActorMutationReceipt as Receipt,
    RootRecoveryMutationRequest as Request,
};

type Client = RootRecoveryControlServiceClient<tonic::transport::Channel>;

fn label(voters: usize) -> &'static str {
    match voters {
        3 => "S1_THREE_VOTER",
        5 => "S1_FIVE_VOTER",
        _ => unreachable!(),
    }
}

/// An exact voter run skips the single-voter provenance test.
pub(super) fn verify_release(voters: usize) {
    let (_, digest, version) = release_identity();
    let version = version.trim().strip_prefix("meta-server ").unwrap();
    eprintln!(
        "{}_RELEASE_IDENTITY schema=2 sha256={digest} version={version}",
        label(voters)
    );
}

fn deadline() -> wire::AnchorInstant {
    let d = shift(now_utc(), 3);
    wire::AnchorInstant {
        epoch_second: Some(d.epoch_second),
        nano: Some(d.nano),
    }
}

fn instant(time: Option<wire::AnchorInstant>) -> InstantValue {
    let time = time.unwrap();
    InstantValue {
        epoch_second: time.epoch_second.unwrap(),
        nano: time.nano.unwrap(),
    }
}

fn log_id(id: Option<wire::RaftLogId>) -> PersistedLogId {
    let id = id.unwrap();
    PersistedLogId {
        term: id.term.unwrap(),
        node_id: id.node_id.unwrap(),
        index: id.index.unwrap(),
    }
}

async fn status(client: &mut Client, req: &Request) -> Status {
    // The immutable original deadline belongs to the digest. Only the status
    // deadline is renewed. The original request is never resubmitted.
    client
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(req.clone()),
            status_deadline: Some(deadline()),
        })
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
}

pub(super) struct Campaign<'a> {
    dir: &'a Path,
    cluster: &'a [u8],
    genesis: u64,
    admin: [u8; 32],
    users: &'a [SocketAddr],
    leaves: &'a [[u8; 32]],
    acknowledged: Vec<(Request, Receipt)>,
    uncertain: Vec<Request>,
    resolved: Vec<(Request, Option<Receipt>)>,
    cut: Option<PersistedLogId>,
    soak_seconds: Option<u64>,
}

impl<'a> Campaign<'a> {
    pub(super) fn new(
        dir: &'a Path,
        cluster: &'a [u8],
        genesis: u64,
        admin: [u8; 32],
        users: &'a [SocketAddr],
        leaves: &'a [[u8; 32]],
    ) -> Self {
        let soak_seconds = std::env::var_os("PANGROVA_META_VOTER_SOAK_SECONDS").map(|value| {
            value
                .to_str()
                .and_then(|s| s.parse().ok())
                .filter(|n| (1..=604_800).contains(n))
                .expect("PANGROVA_META_VOTER_SOAK_SECONDS must be 1..=604800 per topology")
        });
        Self {
            dir,
            cluster,
            genesis,
            admin,
            users,
            leaves,
            acknowledged: Vec::new(),
            uncertain: Vec::new(),
            resolved: Vec::new(),
            cut: None,
            soak_seconds,
        }
    }

    fn label(&self) -> &'static str {
        label(self.users.len())
    }

    fn last_ack(&self) -> u64 {
        self.acknowledged
            .last()
            .map_or(self.genesis, |(_, r)| r.applied_revision.unwrap())
    }

    fn intent(&self, req: &Request) -> RootActorIntent {
        let Some(wire::root_recovery_mutation_request::Action::Enroll(e)) = &req.action else {
            panic!("campaign expects an enrollment")
        };
        RootActorIntent {
            operation_id: req.operation_id.clone().unwrap(),
            administrator_certificate: self.admin,
            administrator_revision: self.genesis,
            absolute_deadline: instant(req.absolute_deadline),
            change: RootActorChange::Enroll(RootActorEnrollment {
                cluster_incarnation: self.cluster.to_vec(),
                certificate_sha256: e.certificate_sha256.as_slice().try_into().unwrap(),
                role: RootActorRole::BackupProvider,
                logical_id: e.logical_id.clone(),
                process_incarnation: e.process_incarnation.clone(),
                worker_admission_domain_id: None,
                qualified_worker_pool_id: None,
                root_authority_epoch: 1,
                registry_authority_epoch: 1,
                active: true,
                allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
            }),
        }
    }

    fn check_receipt(&self, req: &Request, r: &Receipt) {
        let intent = self.intent(req);
        assert_eq!(r.operation_id, intent.operation_id);
        assert_eq!(r.intent_sha256, intent.digest().unwrap());
        assert_eq!(r.original_deadline, req.absolute_deadline);
        assert_eq!(r.certificate_sha256, intent.change.target());
        assert_eq!(r.active, Some(true));
        assert!(r.applied_revision.unwrap() > self.genesis);
    }

    pub(super) fn acknowledged(&mut self, req: Request, receipt: Receipt) {
        self.check_receipt(&req, &receipt);
        let revision = receipt.applied_revision.unwrap();
        assert!(revision > self.last_ack());
        assert!(self.cut.is_none_or(|cut| revision > cut.index));
        assert!(self
            .acknowledged
            .iter()
            .all(|(_, prev)| prev.operation_id != receipt.operation_id
                && prev.certificate_sha256 != receipt.certificate_sha256));
        self.acknowledged.push((req, receipt));
    }

    pub(super) fn record_write(
        &mut self,
        req: Request,
        response: wire::RootRecoveryMutationResponse,
    ) {
        let Some(Mutation::Actor(receipt)) = response.result else {
            panic!("write not acknowledged: {response:?}");
        };
        self.acknowledged(req, receipt);
    }

    fn advance(&mut self, applied: PersistedLogId) {
        assert!(applied.index >= self.last_ack());
        assert!(self
            .cut
            .is_none_or(|previous| previous.at_or_before(applied)));
        self.cut = Some(applied);
    }

    pub(super) fn check_route(&mut self, response: wire::ResolveScopeRouteResponse) {
        let Some(wire::resolve_scope_route_response::Result::Route(r)) = response.result else {
            panic!("strong route unavailable: {response:?}");
        };
        assert_eq!(r.route, Some(root_wire_route(self.cluster, self.genesis)));
        assert_eq!(
            log_id(r.group_membership),
            PersistedLogId {
                term: 0,
                node_id: 0,
                index: 0
            }
        );
        assert!(instant(r.observed_at) < instant(r.expires_at));
        self.advance(log_id(r.root_applied));
    }

    fn enrollment(&self, name: &str, seconds: i64) -> Request {
        let cert = issue_cert(self.dir, name);
        enroll_backup_provider_request(
            self.cluster,
            self.genesis,
            self.admin,
            name.as_bytes(),
            cert,
            name,
            &format!("{name}-inc"),
            shift(now_utc(), seconds),
        )
    }

    pub(super) async fn require_minority_unavailable(&mut self, node: usize) {
        use wire::RootRecoveryUnavailableReason::{Deadline, NoQuorum, Unavailable};
        let mut client = Client::new(connect_channel(self.dir, self.users[node], "admin").await);
        let req = self.enrollment(&format!("minority-{node}"), 3);
        let write = client
            .mutate_root_recovery(req.clone())
            .await
            .unwrap()
            .into_inner();
        let Some(Mutation::Unavailable(reason)) = write.result else {
            panic!("minority {node} returned a write result: {write:?}");
        };
        assert!(
            matches!(reason.reason(), NoQuorum | Unavailable | Deadline),
            "{reason:?}"
        );
        let read = status(&mut client, &req).await;
        let Status::Unavailable(unavailable) = read else {
            panic!("minority {node} returned a definitive status: {read:?}");
        };
        assert!(
            matches!(unavailable.reason(), NoQuorum | Unavailable | Deadline),
            "{unavailable:?}"
        );
        eprintln!(
            "{}_MINORITY node={node} mutation={:?} status={:?}",
            self.label(),
            reason.reason(),
            unavailable.reason()
        );
        self.uncertain.push(req);
    }

    async fn resolve(&mut self, client: &mut Client, req: &Request) -> Option<Receipt> {
        match status(client, req).await {
            Status::Actor(receipt) => {
                self.check_receipt(req, &receipt);
                Some(receipt)
            }
            Status::Missing(missing) => {
                let intent = self.intent(req);
                assert_eq!(missing.operation_id, intent.operation_id);
                assert_eq!(missing.intent_sha256, intent.digest().unwrap());
                self.advance(log_id(missing.applied));
                None
            }
            other => panic!("no definitive quorum status: {other:?}"),
        }
    }

    async fn settle_minority(&mut self, leader: usize) {
        // Loss of quorum never proves absence. Resolve after later S1 commits
        // have established a quorum barrier beyond the ambiguous proposals.
        let mut client = Client::new(connect_channel(self.dir, self.users[leader], "admin").await);
        let before = self.acknowledged[1].1.applied_revision.unwrap();
        let after = self.acknowledged[2].1.applied_revision.unwrap();
        assert_eq!(self.uncertain.len(), self.users.len() / 2);
        for req in std::mem::take(&mut self.uncertain) {
            let answer = self.resolve(&mut client, &req).await;
            if let Some(r) = &answer {
                let revision = r.applied_revision.unwrap();
                assert!(before < revision && revision < after);
                assert!(self.resolved.iter().all(|(_, other)| other
                    .as_ref()
                    .is_none_or(|o| o.applied_revision != Some(revision))));
            }
            self.resolved.push((req, answer));
        }
        let late = self.resolved.iter().filter(|(_, r)| r.is_some()).count();
        eprintln!(
            "{}_RESOLUTION late_commits={late} missing={}",
            self.label(),
            self.resolved.len() - late
        );
    }

    async fn verify_ledger(&mut self, client: &mut Client) {
        for (req, receipt) in &self.acknowledged {
            assert_eq!(status(client, req).await, Status::Actor(receipt.clone()));
        }
        for (req, expected) in self.resolved.clone() {
            assert_eq!(self.resolve(client, &req).await, expected);
        }
    }

    pub(super) async fn restart_and_verify(
        &mut self,
        procs: &mut [Option<ManagedProcess>],
        leader: usize,
        probe: &str,
    ) {
        self.settle_minority(leader).await;
        let (leader, mut client, directory) = self.restart_all(procs, probe, "RESTART").await;
        self.exercise(procs, &mut client, directory, leader).await;
        self.verify_ledger(&mut client).await;
        drop(client);
        if self.soak_seconds.is_some() {
            // Exercise recovery of the interval's own writes, before any clean stop.
            self.restart_all(procs, probe, "RECOVERY").await;
        }
    }

    async fn restart_all(
        &mut self,
        procs: &mut [Option<ManagedProcess>],
        probe: &str,
        phase: &str,
    ) -> (usize, Client, Directory<tonic::transport::Channel>) {
        let mut old_pids = Vec::new();
        for p in &mut *procs {
            let p = p.as_mut().unwrap();
            assert!(p.is_alive());
            old_pids.push(p.pid());
            p.child.as_mut().unwrap().kill().unwrap();
        }
        for p in &mut *procs {
            let exit = p.as_mut().unwrap().child.take().unwrap().wait().unwrap();
            assert!(!exit.success());
            #[cfg(unix)]
            assert_eq!(
                std::os::unix::process::ExitStatusExt::signal(&exit),
                Some(9)
            );
        }
        let start = Instant::now();
        let nodes: Vec<_> = (0..procs.len()).collect();
        for &n in &nodes {
            procs[n] = Some(spawn_serve(self.dir, n as u64));
        }
        for p in &mut *procs {
            let p = p.as_mut().unwrap();
            assert!(!old_pids.contains(&p.pid()));
            let _ = await_listener_ready(p.take_stderr(), Duration::from_secs(30));
            assert_eq!(
                process_executable(p.pid()),
                fs::canonicalize(bin_path()).unwrap()
            );
        }
        let (leader, proof) = find_leader_index(
            self.dir,
            self.users,
            self.leaves,
            &nodes,
            probe,
            self.cluster,
            self.genesis,
            Duration::from_secs(25),
        )
        .await;
        let ready_ms = start.elapsed().as_millis();
        let index = proof["applied_index"].as_u64().unwrap();
        assert!(index >= self.last_ack() && self.cut.is_none_or(|c| index >= c.index));
        let channel = connect_channel(self.dir, self.users[leader], "admin").await;
        let mut client = Client::new(channel.clone());
        self.verify_ledger(&mut client).await;
        eprintln!("{}_{phase} killed={} leader={leader} ready_ms={ready_ms} applied={index} verified_acks={} verified_ms={}",
            self.label(), procs.len(), self.acknowledged.len(), start.elapsed().as_millis());
        (leader, client, Directory::new(channel))
    }

    fn resources(&self, procs: &[Option<ManagedProcess>]) -> (u64, u64) {
        let mut rss = 0;
        let mut bytes = 0;
        for (n, p) in procs.iter().enumerate() {
            let kib = process_rss_kib(p.as_ref().unwrap().pid());
            let disk = directory_bytes(&self.dir.join(format!("node-{n}")));
            assert!(kib > 0 && disk > 0);
            rss += kib;
            bytes += disk;
        }
        (rss, bytes)
    }

    async fn exercise(
        &mut self,
        procs: &[Option<ManagedProcess>],
        client: &mut Client,
        mut directory: Directory<tonic::transport::Channel>,
        leader: usize,
    ) {
        // Default is a brief post-restart convergence check. Explicit soak
        // runs are read-heavy: reserve at most eight more unique enrollments
        // within the signed 32-actor / 32-receipt limits, even over seven days.
        let seconds = self.soak_seconds.unwrap_or(1);
        let target = Duration::from_secs(seconds);
        let writes = self.soak_seconds.unwrap_or(0).min(8);
        let phase = if writes == 0 { "CONVERGENCE" } else { "SOAK" };
        // Independent mTLS streams exercise status reads against the same
        // leader while it admits fresh writes and services route reads.
        let mut reader = if writes > 0 {
            Some(Client::new(
                connect_channel(self.dir, self.users[leader], "admin").await,
            ))
        } else {
            None
        };
        let (rss, disk) = self.resources(procs);
        let (mut peak_rss, mut peak_disk) = (rss, disk);
        let mut last = Instant::now();
        let mut samples = Samples::default();
        let mut committed = 0u64;
        let mut concurrent_status = 0u64;
        let start = Instant::now();
        // A slow read pair may cross one or more write slots, including the
        // end of the requested interval. Finish every still-unsent operation
        // once, each followed by a measured pair, on the same elapsed clock.
        while committed < writes || samples.count == 0 || start.elapsed() < target {
            if committed < writes
                && start.elapsed().as_nanos() * u128::from(writes)
                    >= target.as_nanos() * u128::from(committed)
            {
                let req = self.enrollment(&format!("soak-{committed}"), 30);
                let (previous, expected) = self.acknowledged.last().unwrap();
                let (response, observed) = tokio::join!(
                    client.mutate_root_recovery(req.clone()),
                    status(reader.as_mut().unwrap(), previous)
                );
                assert_eq!(observed, Status::Actor(expected.clone()));
                concurrent_status += 1;
                self.record_write(req, response.unwrap().into_inner());
                committed += 1;
            }
            let t0 = Instant::now();
            let route = directory.resolve_scope_route(wire::ResolveScopeRouteRequest {
                root_route: Some(root_wire_route(self.cluster, self.genesis)),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                absolute_deadline: Some(deadline()),
            });
            let (req, expected) = &self.acknowledged[samples.count % self.acknowledged.len()];
            let (response, observed) = match reader.as_mut() {
                Some(reader) => tokio::join!(route, status(reader, req)),
                None => (route.await, status(client, req).await),
            };
            assert_eq!(
                observed,
                Status::Actor(expected.clone()),
                "{}_{phase} status at prior cut {:?}, elapsed={:?} pairs={} writes={committed}",
                self.label(),
                self.cut,
                start.elapsed(),
                samples.count,
            );
            self.check_route(response.unwrap().into_inner());
            samples.record(t0.elapsed().as_micros());
            if last.elapsed() >= Duration::from_secs(60) {
                let (current_rss, current_disk) = self.resources(procs);
                peak_rss = peak_rss.max(current_rss);
                peak_disk = peak_disk.max(current_disk);
                eprintln!("{}_{phase}_SAMPLE elapsed_s={} pairs={} writes={committed} rss_kib={current_rss} disk_bytes={current_disk}",
                    self.label(), start.elapsed().as_secs(), samples.count);
                last = Instant::now();
            }
        }
        let observed = start.elapsed();
        assert!(observed >= target);
        assert_eq!(committed, writes);
        assert!(samples.count >= committed as usize);
        let elapsed = observed.as_secs_f64();
        let (end_rss, end_disk) = self.resources(procs);
        let (p50, p95, p99) = percentiles_us(&mut samples.us);
        eprintln!("{}_{phase} requested_s={seconds} total_s={elapsed:.3} writes={committed} concurrent_status={concurrent_status} route_status_pairs={} pairs_per_s={:.1} sample_n={} pair_p50_us={p50} pair_p95_us={p95} pair_p99_us={p99} rss_start_kib={rss} rss_sample_peak_kib={} rss_end_kib={end_rss} disk_start_bytes={disk} disk_sample_peak_bytes={} disk_end_bytes={end_disk}",
            self.label(), samples.count, samples.count as f64 / elapsed, samples.us.len(),
            peak_rss.max(end_rss), peak_disk.max(end_disk));
    }

    fn open_stopped(&self, node: usize) -> (GroupDb, EntryLimits, SnapshotLimits) {
        let directory = GroupDirectory::new(
            &self.dir.join(format!("node-{node}")),
            std::ffi::OsStr::new("group-root"),
        )
        .unwrap();
        let bytes = GroupPlacementIdentity {
            cluster_incarnation: self.cluster.to_vec(),
            group_id: b"root".to_vec(),
            node_id: node as u64,
            storage_generation: 1,
        }
        .encode()
        .unwrap();
        let identity =
            StorageIdentity::new(&bytes, STORAGE_FORMAT, bytes.len() + STORAGE_FORMAT.len())
                .unwrap();
        let config: serde_json::Value = serde_json::from_slice(
            &fs::read(self.dir.join(format!("config-{node}.json"))).unwrap(),
        )
        .unwrap();
        let storage = &config["groups"][0]["storage"];
        let size = |value: &serde_json::Value| usize::try_from(value.as_u64().unwrap()).unwrap();
        let limits = BatchLimits::new(
            size(&storage["batch_entries"]),
            size(&storage["batch_key_bytes"]),
            size(&storage["batch_value_bytes"]),
            size(&storage["batch_total_bytes"]),
        )
        .unwrap();
        let roster = &storage["membership"];
        let membership = MembershipLimits {
            max_configs: size(&roster["max_configs"]),
            max_voters_per_config: size(&roster["max_voters_per_config"]),
            max_nodes: size(&roster["max_nodes"]),
            max_endpoint_bytes: size(&roster["max_endpoint_bytes"]),
            max_payload_bytes: size(&roster["max_payload_bytes"]),
        };
        let entries = EntryLimits {
            membership,
            max_entry_payload_bytes: size(&storage["max_entry_payload_bytes"]),
            max_command_bytes: size(&storage["max_command_bytes"]),
            supported_features: storage["supported_features"].as_u64().unwrap(),
        };
        let cfg = &storage["snapshot"];
        let snapshots = SnapshotLimits {
            membership,
            supported_features: entries.supported_features,
            max_manifest_bytes: size(&cfg["max_manifest_bytes"]),
            max_records: cfg["max_records"].as_u64().unwrap(),
            max_stream_bytes: cfg["max_stream_bytes"].as_u64().unwrap(),
            max_key_bytes: size(&cfg["max_key_bytes"]),
            max_value_bytes: size(&cfg["max_value_bytes"]),
        };
        (
            GroupDb::open_existing(&directory, &identity, limits).unwrap(),
            entries,
            snapshots,
        )
    }

    pub(super) fn verify_stopped_replicas(&self) {
        // A leader ReadIndex cannot prove that every former laggard caught up.
        // Select each node's own active generation and compare exact records.
        let genesis =
            RootGenesisBody::decode(&fs::read(self.dir.join("genesis.bin")).unwrap()).unwrap();
        assert_eq!(genesis.group.replica_nodes.len(), self.users.len());
        let mut committed = std::collections::BTreeMap::new();
        for n in 0..self.users.len() {
            let (db, entries, snapshots) = self.open_stopped(n);
            let hard = |key| db.read(Family::HardState, key).unwrap().unwrap();
            let g =
                state_model::decode_active_generation(&hard(state_model::ACTIVE_GENERATION_KEY))
                    .unwrap();
            let applied = PersistedLogId::decode(&hard(state_model::LAST_APPLIED_KEY)).unwrap();
            assert!(
                applied.index >= self.last_ack(),
                "node {n} at {applied:?}, last ack {}",
                self.last_ack()
            );
            let ack = self.check_log(n, &db, entries, snapshots, &genesis, applied);
            let known = self.acknowledged.iter().map(|(req, r)| (req, Some(r)));
            let settled = self.resolved.iter().map(|(req, r)| (req, r.as_ref()));
            for (req, answer) in known.chain(settled) {
                let intent = self.intent(req);
                let RootActorChange::Enroll(actor) = &intent.change else {
                    unreachable!()
                };
                let process = RootActorProcess::for_actor(actor).unwrap();
                let rev = answer.map(|r| r.applied_revision.unwrap());
                if let Some(revision) = rev {
                    let entry = retained_entry(&db, entries, revision);
                    assert!(entry.log_id.at_or_before(ack));
                    // Matching command bytes at a given index are insufficient.
                    // Compare the complete committed leader and index on every node.
                    let first = committed.entry(revision).or_insert(entry.log_id);
                    assert_eq!(*first, entry.log_id, "node {n} LogId at revision {revision}");
                    let EntryBody::Normal(TypedCommand::RootActor(command)) = entry.body else {
                        panic!("node {n} has the wrong retained command at revision {revision}")
                    };
                    assert_eq!(command.intent, intent);
                    assert_eq!(command.intent_sha256, intent.digest().unwrap());
                }
                let actor_key = actor_enrollment_key(g, actor.certificate_sha256).unwrap();
                let receipt_key =
                    state_model::receipt_key(g, ROOT_DIRECTORY_SCOPE, &intent.operation_id)
                        .unwrap();
                assert_eq!(
                    db.read(Family::State, &actor_key).unwrap(),
                    rev.map(|r| actor.encode(r).unwrap()),
                    "node {n} actor {}",
                    actor.logical_id
                );
                assert_eq!(
                    db.read(Family::State, &process.key(g).unwrap()).unwrap(),
                    rev.map(|r| process.encode(r).unwrap()),
                    "node {n} process {}",
                    actor.logical_id
                );
                let expected = rev.map(|applied_revision| {
                    RootActorReceipt {
                        operation_id: intent.operation_id.clone(),
                        intent_sha256: intent.digest().unwrap(),
                        absolute_deadline: intent.absolute_deadline,
                        applied_revision,
                        certificate: actor.certificate_sha256,
                        active: true,
                    }
                    .encode(32768)
                    .unwrap()
                });
                assert_eq!(
                    db.read(Family::Auxiliary, &receipt_key).unwrap(),
                    expected,
                    "node {n} receipt {}",
                    actor.logical_id
                );
            }
            eprintln!("{}_REPLICA node={n} generation={g} applied={} last_ack={} verified_acks={} verified_minority={}",
                self.label(), applied.index, self.last_ack(), self.acknowledged.len(), self.resolved.len());
        }
    }

    fn check_log(
        &self,
        node: usize,
        db: &GroupDb,
        entries: EntryLimits,
        snapshots: SnapshotLimits,
        genesis: &RootGenesisBody,
        applied: PersistedLogId,
    ) -> PersistedLogId {
        // This fixture never releases its signed Genesis retention fence.
        // Every checked boundary must have the exact log entry, even when
        // a snapshot was selected. A checkpoint alone cannot imply a purge.
        let hard = |key| db.read(Family::HardState, key).unwrap();
        let root = RootGenesisCommitment::decode(&hard(ROOT_GENESIS_KEY).unwrap()).unwrap();
        assert_eq!(root.root_genesis_sha256, genesis.digest().unwrap());
        assert_eq!(root.committed_at.unwrap().index, self.genesis);
        assert!(root.ready.as_ref().unwrap().ready_at.at_or_before(applied));
        assert!(root.retention_released.is_none());
        assert!(hard(storage_model::PURGED_KEY).is_none());
        let bytes = hard(state_model::APPLIED_MEMBERSHIP_KEY).unwrap();
        let members = PersistedStoredMembership::decode(&bytes, entries.membership).unwrap();
        root.require_initial_membership(&members, entries.membership)
            .unwrap();
        genesis
            .group
            .require_current_membership(&members, applied)
            .unwrap();

        let tail = PersistedLogId::decode(&hard(storage_model::LAST_KEY).unwrap()).unwrap();
        let ack = retained_entry(db, entries, self.last_ack()).log_id;
        assert!(ack.at_or_before(applied) && applied.at_or_before(tail));
        let exact = |id: PersistedLogId| {
            assert_eq!(retained_entry(db, entries, id.index).log_id, id);
        };
        exact(tail);
        exact(applied);
        exact(members.log_id.unwrap());
        let committed = hard(storage_model::COMMITTED_KEY).map(|raw| {
            let id = PersistedLogId::decode(&raw).unwrap();
            assert!(id.at_or_before(tail));
            assert!(id.at_or_before(applied) || applied.at_or_before(id));
            exact(id);
            id.index
        });
        let snapshot = hard(state_model::SNAPSHOT_SELECTION_KEY).map(|raw| {
            let manifest = SnapshotManifest::decode(&raw, snapshots).unwrap();
            assert_eq!(manifest.cluster_incarnation, self.cluster);
            assert_eq!(manifest.group_id, genesis.group.group_id);
            assert_eq!(manifest.membership, members);
            let id = manifest.last_applied.unwrap();
            assert!(id.at_or_before(applied));
            exact(id);
            id.index
        });
        let index = |value: Option<u64>| value.map_or_else(|| "none".to_owned(), |v| v.to_string());
        eprintln!("{}_INVENTORY node={node} members={} membership_sha256={} genesis_sha256={} applied={} committed={} tail={} snapshot={} ack_term={} ack_node={} ack_index={}",
            self.label(), members.membership.nodes.len(), hex(&root.initial_membership_sha256), hex(&root.root_genesis_sha256),
            applied.index, index(committed), tail.index, index(snapshot), ack.term, ack.node_id, ack.index);
        ack
    }
}

fn retained_entry(db: &GroupDb, limits: EntryLimits, index: u64) -> PersistedEntry {
    let raw = db
        .read(Family::RaftLog, &storage_model::log_key(index))
        .unwrap()
        .unwrap();
    PersistedEntry::decode(index, &raw, limits).unwrap()
}

/// Uniformly spaced samples over the entire interval, bounded even for a
/// seven-day run. Count all completed pairs for throughput.
#[derive(Default)]
struct Samples {
    count: usize,
    us: Vec<u128>,
    shift: u32,
}

impl Samples {
    fn record(&mut self, us: u128) {
        if self.us.len() == 4096 {
            for i in 0..2048 {
                self.us[i] = self.us[i * 2];
            }
            self.us.truncate(2048);
            self.shift += 1;
        }
        if self.count.is_multiple_of(1 << self.shift) {
            self.us.push(us);
        }
        self.count += 1;
    }
}
