//! Bounded operator-local configuration, never an RPC authority or a source
//! of peer/worker/client grants. Every group must be separately authorized
//! by the actual original placement owner before storage is opened.
pub(crate) mod admission;
pub(crate) mod input;

use meta_protocol::{
    snapshot::SnapshotLimits, state::GroupPlacementIdentity, storage::entry::EntryLimits,
    storage::MembershipLimits,
};
use meta_raft::{
    live_horizon::LiveHorizon,
    log_store::{CanonicalLogCodec, LogStoreLimits},
    node::GroupStorageConfig,
    peer::PeerFrameGuard,
    replica::{ApplyLimits, SnapshotRuntimeLimits},
};
use meta_storage::{BatchLimits, GroupDirectory};
use openraft::{Config, SnapshotPolicy};
use rustls::pki_types::pem::PemObject;
use std::{
    collections::BTreeSet, ffi::OsStr, io, net::SocketAddr, path::Path, sync::Arc, time::Duration,
};
use tokio::sync::Semaphore;

pub use input::OperatorConfig;
use input::{
    hex, invalid, read_local, sha32, AuthorityFiles, RaftConfig, StorageConfig, CONFIG_MAX,
    TLS_FILE_MAX,
};
fn other(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn finite(ms: u64) -> io::Result<Duration> {
    let d = Duration::from_millis(ms);
    if d.is_zero() || std::time::Instant::now().checked_add(d).is_none() {
        return Err(invalid("invalid finite configured duration"));
    }
    Ok(d)
}
fn nonzero(v: usize) -> io::Result<usize> {
    if v == 0 {
        return Err(invalid("zero host/group quota"));
    }
    Ok(v)
}
fn certificate_leaf_sha256(pem: &[u8]) -> io::Result<[u8; 32]> {
    let certs = rustls::pki_types::CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("invalid configured TLS certificate chain"))?;
    if certs.is_empty()
        || certs.len() > 8
        || certs
            .iter()
            .any(|certificate| certificate.is_empty() || certificate.len() > 65536)
    {
        return Err(invalid("invalid configured TLS certificate chain"));
    }
    use sha2::{Digest, Sha256};
    Ok(Sha256::digest(certs[0].as_ref()).into())
}
pub struct UserListenerConfig {
    pub(crate) bind: SocketAddr,
    pub(crate) tls: PeerTlsMaterial,
    pub(crate) max_groups: usize,
    pub(crate) requests: usize,
    pub(crate) admin_requests: usize,
    pub(crate) provider_control_requests: usize,
    pub(crate) per_connection: usize,
    pub(crate) max_message_bytes_total: usize,
    pub(crate) startup: Duration,
    pub(crate) admission: admission::UserAdmissionLimits,
}

pub(crate) struct ProviderConfig {
    pub https: String,
    pub dns: String,
    pub certificate: [u8; 32],
    pub admin: PeerTlsMaterial,
    pub spool: Arc<meta_service::backup::WitnessSpoolPool>,
}

pub struct ValidatedHost {
    authority: ValidatedAuthority,
    pub(crate) peer_bind: SocketAddr,
    pub(crate) tls: PeerTlsMaterial,
    pub(crate) groups: Vec<ValidatedGroup>,
    pub(crate) max_groups: usize,
    pub(crate) blocking_workers: usize,
    pub(crate) peer_requests: usize,
    pub(crate) max_per_connection: usize,
    pub(crate) connect: Duration,
    pub(crate) peer_rpc: Duration,
    pub(crate) startup: Duration,
    pub(crate) shutdown: Duration,
    pub(crate) recovery_operation: Duration,
    pub(crate) ack_persistence: Duration,
    pub(crate) peer_recovery_requests: usize,
    pub(crate) peer_role_requests: usize,
    pub(crate) root_directory_requests: usize,
    pub(crate) provider_io_workers: usize,
}
enum ValidatedAuthority {
    Root {
        user_listener: Option<UserListenerConfig>,
        backup_provider: Option<ProviderConfig>,
    },
    Remote {
        authority: Option<ValidatedRemoteAuthority>,
    },
}
pub struct ValidatedRemoteAuthority {
    pub seeds: Vec<meta_service::peer::RootDirectorySeed>,
    /// Public original operator signer pin, not a private/admin credential.
    pub operator_signer_sha256: [u8; 32],
}
impl ValidatedHost {
    pub fn is_remote_only(&self) -> bool {
        matches!(self.authority, ValidatedAuthority::Remote { .. })
    }
    pub fn startup_timeout(&self) -> Duration {
        self.startup
    }
    pub fn shutdown_timeout(&self) -> Duration {
        self.shutdown
    }
    pub fn recovery_timeout(&self) -> Duration {
        self.recovery_operation
    }
    pub fn take_user_listener(&mut self) -> io::Result<UserListenerConfig> {
        let ValidatedAuthority::Root { user_listener, .. } = &mut self.authority else {
            return Err(invalid("remote-only host has no root user listener"));
        };
        user_listener
            .take()
            .ok_or_else(|| invalid("operator user listener already consumed"))
    }
    pub(crate) fn take_root_provider(&mut self) -> io::Result<ProviderConfig> {
        let ValidatedAuthority::Root {
            backup_provider, ..
        } = &mut self.authority
        else {
            return Err(invalid(
                "remote-only host cannot use root administrator credentials",
            ));
        };
        backup_provider
            .take()
            .ok_or_else(|| invalid("root provider configuration already consumed"))
    }
    pub fn take_remote_authority(&mut self) -> io::Result<ValidatedRemoteAuthority> {
        let ValidatedAuthority::Remote { authority } = &mut self.authority else {
            return Err(invalid(
                "root host cannot substitute remote placement authority",
            ));
        };
        authority
            .take()
            .ok_or_else(|| invalid("remote authority configuration already consumed"))
    }
}
pub(crate) struct PeerTlsMaterial {
    pub ca: Vec<u8>,
    pub certificate: Vec<u8>,
    pub key: Vec<u8>,
}
pub(crate) struct ValidatedGroup {
    pub placement: GroupPlacementIdentity,
    pub directory: GroupDirectory,
    pub storage: GroupStorageConfig,
    pub raft: Arc<Config>,
}

impl OperatorConfig {
    pub fn decode_identity_hex(text: &str) -> io::Result<Vec<u8>> {
        hex(text)
    }
    pub fn load(path: &Path) -> io::Result<Self> {
        Self::parse(&read_local(path, CONFIG_MAX, false)?)
    }
    pub fn validate(self) -> io::Result<ValidatedHost> {
        let cluster = hex(&self.cluster_incarnation_hex)?;
        let host = &self.host;
        if self.groups.is_empty()
            || self.groups.len() > nonzero(host.max_groups)?
            || self.peer_bind.port() == 0
        {
            return Err(invalid(
                "empty/oversized local group roster or zero peer endpoint",
            ));
        }
        for permits in [
            host.blocking_workers,
            host.peer_requests,
            host.max_per_connection,
            host.peer_recovery_requests,
            host.peer_role_requests,
            host.root_directory_requests,
            host.provider_io_workers,
        ] {
            if nonzero(permits)? > Semaphore::MAX_PERMITS {
                return Err(invalid("host quota exceeds actual semaphore limit"));
            }
        }
        if host.max_per_connection > host.peer_requests {
            return Err(invalid("per-connection quota exceeds host peer quota"));
        }
        let mut ids = BTreeSet::new();
        let mut paths = BTreeSet::new();
        let mut groups = Vec::with_capacity(self.groups.len());
        let mut queue_slots = 0usize;
        let mut buffered = 0usize;
        for group in self.groups {
            let group_id = hex(&group.group_id_hex)?;
            let placement = GroupPlacementIdentity {
                cluster_incarnation: cluster.clone(),
                group_id,
                node_id: group.node_id,
                storage_generation: group.storage_generation,
            };
            placement.encode().map_err(other)?;
            if !ids.insert(placement.group_id.clone())
                || !paths.insert(group.directory_component.clone())
            {
                return Err(invalid("duplicate local group or storage directory"));
            }
            if group.directory_component.len() > 128 {
                return Err(invalid("storage directory component bound"));
            }
            let directory =
                GroupDirectory::new(&self.storage_root, OsStr::new(&group.directory_component))
                    .map_err(other)?;
            let storage = group.storage.convert()?;
            let raft = group.raft.convert(&placement, storage.log)?;
            // The actual group owner has stricter state/physical checks at
            // open; peer ingress/egress limits are already derivable here.
            PeerFrameGuard::new(
                storage.horizon,
                CanonicalLogCodec::new(storage.entry),
                storage.log,
                &raft,
            )?;
            let slots = [
                group.raft.api_channel_size,
                group.raft.notification_channel_size,
                group.raft.state_machine_channel_size,
                group.raft.api_batch_capacity,
            ]
            .into_iter()
            .try_fold(0usize, |n, v| n.checked_add(usize::try_from(v).ok()?))
            .ok_or_else(|| invalid("Raft queue slots overflow"))?;
            queue_slots = queue_slots
                .checked_add(slots)
                .ok_or_else(|| invalid("host queue slots overflow"))?;
            buffered = buffered
                .checked_add(
                    slots
                        .checked_mul(storage.entry.max_encoded_entry_bytes().map_err(other)?)
                        .ok_or_else(|| invalid("group queue byte bound overflow"))?,
                )
                .ok_or_else(|| invalid("host queue byte bound overflow"))?;
            groups.push(ValidatedGroup {
                placement,
                directory,
                storage,
                raft: Arc::new(raft),
            });
        }
        // Host configured admission is conservative charged payload, not a
        // promise about exact process RSS/allocator or RocksDB cache memory.
        // Use the actual hard canonical frame cap, including snapshot/header.
        let directory_response = meta_service::peer::max_directory_response_bytes()?;
        let peer_connections = [
            host.peer_requests,
            host.peer_recovery_requests,
            host.peer_role_requests,
            host.root_directory_requests,
        ]
        .into_iter()
        .try_fold(0usize, |n, v| {
            n.checked_add(v)
                .ok_or_else(|| invalid("peer connection capacity overflow"))
        })?;
        let peer_bytes = meta_service::transport::payload_charge(
            peer_connections,
            host.max_per_connection,
            meta_protocol::rpc::canonical_codec::MAX_WIRE_BYTES,
        )?
        .checked_add(
            host.provider_io_workers
                .checked_mul(3 * 1024 * 1024 + 64 * 1024)
                .ok_or_else(|| invalid("provider I/O payload quota overflow"))?,
        )
        .ok_or_else(|| invalid("host peer buffered payload bound overflow"))?;
        buffered = buffered
            .checked_add(peer_bytes)
            .ok_or_else(|| invalid("host buffered payload bound overflow"))?;
        let tls = PeerTlsMaterial {
            ca: read_local(&self.tls.ca_pem, TLS_FILE_MAX, false)?,
            certificate: read_local(&self.tls.certificate_pem, TLS_FILE_MAX, false)?,
            key: read_local(&self.tls.private_key_pem, TLS_FILE_MAX, true)?,
        };
        let peer_leaf = certificate_leaf_sha256(&tls.certificate)?;
        let authority = match self.authority {
            AuthorityFiles::Root {
                user_listener: user,
                backup_provider: p,
            } => {
                if user.bind.port() == 0
                    || user.bind.port() == self.peer_bind.port()
                    || user.requests == 0
                    || user.requests > Semaphore::MAX_PERMITS
                    || user.admin_requests == 0
                    || user.admin_requests > Semaphore::MAX_PERMITS
                    || user.provider_control_requests == 0
                    || user.provider_control_requests > Semaphore::MAX_PERMITS
                    || user.per_connection == 0
                    || user.per_connection > user.requests
                {
                    return Err(invalid("distinct bounded user/peer listener required"));
                }
                if meta_service::registry::required_catalog_memory(
                    user.admission.catalog_sessions,
                    user.admission.catalog_capture_records,
                    user.admission.catalog_capture_bytes,
                )? > user.admission.catalog_total_bytes
                {
                    return Err(invalid("actual catalog capture memory exceeds host quota"));
                }
                let user_bytes = user.admission.charged_bytes(
                    user.requests,
                    user.admin_requests,
                    user.provider_control_requests,
                    user.per_connection,
                )?;
                buffered = buffered
                    .checked_add(user_bytes)
                    .ok_or_else(|| invalid("host combined buffered payload quota overflow"))?;
                let user_tls = PeerTlsMaterial {
                    ca: read_local(&user.tls.ca_pem, TLS_FILE_MAX, false)?,
                    certificate: read_local(&user.tls.certificate_pem, TLS_FILE_MAX, false)?,
                    key: read_local(&user.tls.private_key_pem, TLS_FILE_MAX, true)?,
                };
                let user_leaf = certificate_leaf_sha256(&user_tls.certificate)?;
                if user_leaf == peer_leaf || user_tls.key == tls.key {
                    return Err(invalid("separate actual user/peer TLS identity required"));
                }
                let user_listener = UserListenerConfig {
                    bind: user.bind,
                    tls: user_tls,
                    max_groups: host.max_groups,
                    requests: user.requests,
                    admin_requests: user.admin_requests,
                    provider_control_requests: user.provider_control_requests,
                    per_connection: user.per_connection,
                    max_message_bytes_total: user_bytes,
                    startup: finite(host.startup_ms)?,
                    admission: user.admission,
                };
                let cert = sha32(&p.certificate_sha256_hex, "exact provider SHA-256")?;
                if cert == [0; 32]
                    || p.https_uri.len() > 512
                    || p.dns_name.is_empty()
                    || p.dns_name.len() > 253
                {
                    return Err(invalid("invalid fixed original provider endpoint"));
                }
                let endpoint = tonic::transport::Endpoint::from_shared(p.https_uri.clone())
                    .map_err(|_| invalid("invalid fixed original provider endpoint"))?;
                if endpoint.uri().scheme_str() != Some("https")
                    || endpoint.uri().host() != Some(p.dns_name.as_str())
                    || endpoint.uri().path() != "/"
                    || endpoint.uri().query().is_some()
                    || endpoint
                        .uri()
                        .authority()
                        .is_none_or(|v| v.as_str().contains('@'))
                {
                    return Err(invalid("invalid fixed original provider HTTPS authority"));
                }
                let provider_tls = PeerTlsMaterial {
                    ca: read_local(&p.ca_pem, TLS_FILE_MAX, false)?,
                    certificate: read_local(&p.admin_certificate_pem, TLS_FILE_MAX, false)?,
                    key: read_local(&p.admin_private_key_pem, TLS_FILE_MAX, true)?,
                };
                let provider_leaf = certificate_leaf_sha256(&provider_tls.certificate)?;
                if provider_leaf == peer_leaf
                    || provider_leaf == user_leaf
                    || provider_tls.key == tls.key
                    || provider_tls.key == user_listener.tls.key
                {
                    return Err(invalid(
                        "separate actual original backup admin TLS credential required",
                    ));
                }
                if p.max_captured_witness_bytes != meta_service::backup::MAX_CANONICAL_WITNESS_BYTES
                {
                    return Err(invalid(
                        "root host must support full legal canonical captured witness",
                    ));
                }
                let simultaneous = u64::try_from(
                    host.provider_io_workers
                        .checked_add(user_listener.provider_control_requests)
                        .ok_or_else(|| invalid("captured witness worker count overflow"))?,
                )
                .map_err(other)?;
                let required_spool = simultaneous
                    .checked_mul(meta_service::backup::MAX_CANONICAL_ADMISSION_SPOOL_BYTES)
                    .ok_or_else(|| invalid("captured witness aggregate quota overflow"))?;
                // Both local builders and independent reverse verifiers can use the
                // same selected scope. Reserving their complete actual concurrency
                // prevents outgoing proofs from consuming their own reverse quota.
                if required_spool > p.captured_witness_scope_bytes
                    || required_spool > p.captured_witness_spool_bytes
                {
                    return Err(invalid("captured witness spool cannot cover actual concurrent outbound and reverse proof owners"));
                }
                let spool = meta_service::backup::WitnessSpoolPool::new(
                    &self.storage_root,
                    p.max_captured_witness_bytes,
                    p.captured_witness_spool_bytes,
                    p.captured_witness_scope_bytes,
                )?;
                // Disk proof quota is independent of in-memory incremental page
                // parser resources; charge actual bounded outbound and reverse concurrency.
                // Bound decoded original typed intent, raw body, canonical recheck and
                // hashing copies independently of the incrementally streamed pages.
                let cold_parser = meta_protocol::receipt::admission::MAX_COLD_RECEIPT_INTENT_BYTES
                    .checked_mul(6)
                    .and_then(|v| v.checked_add(4 * 1024 * 1024))
                    .ok_or_else(|| invalid("cold original intent parser memory overflow"))?;
                buffered = buffered
                    .checked_add(
                        usize::try_from(simultaneous)
                            .map_err(other)?
                            .checked_mul(cold_parser)
                            .ok_or_else(|| invalid("captured witness parser memory overflow"))?,
                    )
                    .ok_or_else(|| invalid("host captured witness parser memory overflow"))?;
                let backup_provider = ProviderConfig {
                    https: p.https_uri,
                    dns: p.dns_name,
                    certificate: cert,
                    admin: provider_tls,
                    spool,
                };
                ValidatedAuthority::Root {
                    user_listener: Some(user_listener),
                    backup_provider: Some(backup_provider),
                }
            }
            AuthorityFiles::Remote {
                root_seeds,
                operator_signer_sha256_hex,
            } => {
                let operator_signer_sha256 = sha32(
                    &operator_signer_sha256_hex,
                    "exact original operator signer SHA-256 pin",
                )?;
                if operator_signer_sha256 == [0; 32] {
                    return Err(invalid("zero original operator signer pin"));
                }
                if root_seeds.is_empty() || root_seeds.len() > 5 {
                    return Err(invalid("invalid bounded original root seed roster"));
                }
                let mut seeds: Vec<meta_service::peer::RootDirectorySeed> =
                    Vec::with_capacity(root_seeds.len());
                for raw in root_seeds {
                    let group_id = hex(&raw.group_id_hex)?;
                    if groups.iter().any(|g| g.placement.group_id == group_id) {
                        return Err(invalid(
                            "remote-only host cannot own a root discovery group",
                        ));
                    }
                    let placement = GroupPlacementIdentity {
                        cluster_incarnation: cluster.clone(),
                        group_id,
                        node_id: raw.node_id,
                        storage_generation: raw.storage_generation,
                    };
                    let seed = meta_service::peer::RootDirectorySeed {
                        placement,
                        process_incarnation: hex(&raw.process_incarnation_hex)?,
                        certificate_sha256: sha32(
                            &raw.certificate_sha256_hex,
                            "exact root seed SHA-256",
                        )?,
                        https: raw.https_uri,
                        dns_name: raw.dns_name,
                    };
                    seed.validate()?;
                    if seeds.iter().any(|x| {
                        x.placement.group_id != seed.placement.group_id
                            || x.placement.node_id == seed.placement.node_id
                            || x.certificate_sha256 == seed.certificate_sha256
                            || x.https == seed.https
                    }) {
                        return Err(invalid(
                            "root discovery roster must name one group and distinct pinned peers",
                        ));
                    }
                    seeds.push(seed);
                }
                // Separate bounded outbound strong placement lookups; do not
                // let blocked discovery consume ordinary consensus permits.
                buffered = buffered
                    .checked_add(
                        host.root_directory_requests
                            .checked_mul(directory_response)
                            .ok_or_else(|| {
                                invalid("remote discovery outbound byte quota overflow")
                            })?,
                    )
                    .ok_or_else(|| invalid("host remote discovery payload quota overflow"))?;
                ValidatedAuthority::Remote {
                    authority: Some(ValidatedRemoteAuthority {
                        seeds,
                        operator_signer_sha256,
                    }),
                }
            }
        };
        if queue_slots > host.max_raft_queue_slots || buffered > host.max_buffered_payload_bytes {
            return Err(invalid(
                "aggregate group/peer resource reservation exceeds host budget",
            ));
        }
        let recovery_operation = finite(host.recovery_operation_ms)?;
        let ack_persistence = finite(host.ack_persistence_ms)?;
        if matches!(&authority, ValidatedAuthority::Root { .. }) {
            meta_raft::replica::RecoveryMaintenanceWindow::new(recovery_operation).map_err(|_|invalid("two complete root recovery operations cannot fit original signed anchor lease and polling margins"))?;
        }
        if recovery_operation <= finite(host.peer_rpc_ms)? || ack_persistence > recovery_operation {
            return Err(invalid(
                "invalid recovery/ACK duration relative to ordinary peer bound",
            ));
        }
        Ok(ValidatedHost {
            authority,
            recovery_operation,
            ack_persistence,
            peer_recovery_requests: host.peer_recovery_requests,
            peer_role_requests: host.peer_role_requests,
            root_directory_requests: host.root_directory_requests,
            provider_io_workers: host.provider_io_workers,
            peer_bind: self.peer_bind,
            tls,
            groups,
            max_groups: host.max_groups,
            blocking_workers: host.blocking_workers,
            peer_requests: host.peer_requests,
            max_per_connection: host.max_per_connection,
            connect: finite(host.connect_ms)?,
            peer_rpc: finite(host.peer_rpc_ms)?,
            startup: finite(host.startup_ms)?,
            shutdown: finite(host.shutdown_ms)?,
        })
    }
}
impl StorageConfig {
    fn convert(self) -> io::Result<GroupStorageConfig> {
        let membership = MembershipLimits {
            max_configs: self.membership.max_configs,
            max_voters_per_config: self.membership.max_voters_per_config,
            max_nodes: self.membership.max_nodes,
            max_endpoint_bytes: self.membership.max_endpoint_bytes,
            max_payload_bytes: self.membership.max_payload_bytes,
        };
        let entry = EntryLimits {
            membership,
            max_entry_payload_bytes: self.max_entry_payload_bytes,
            max_command_bytes: self.max_command_bytes,
            supported_features: self.supported_features,
        };
        let batch = BatchLimits::new(
            self.batch_entries,
            self.batch_key_bytes,
            self.batch_value_bytes,
            self.batch_total_bytes,
        )
        .map_err(other)?;
        let log = LogStoreLimits {
            batch,
            max_entries: self.log_entries,
            max_bytes: self.log_bytes,
            page_entries: self.log_page_entries,
            page_bytes: self.log_page_bytes,
            recovery_timeout: finite(self.recovery_ms)?,
        };
        let horizon = LiveHorizon::new(self.max_live_index, self.max_live_term)?;
        let apply = ApplyLimits {
            max_anchors: self.apply.max_anchors,
            max_receipt_bytes: self.apply.max_receipt_bytes,
            scan_records: self.apply.scan_records,
            scan_bytes: self.apply.scan_bytes,
        };
        meta_protocol::managed::format::require_source_feature_pair(entry.supported_features)
            .map_err(|_|invalid("source publication and managed format schema capabilities must activate together"))?;
        if entry.supported_features & meta_protocol::source::acl::FEATURE_SOURCE_PUBLICATION != 0 {
            meta_protocol::source::policy::require_sql_roster_scan_capacity(apply.scan_records,apply.scan_bytes)
                .map_err(|_|invalid("actual selected source capacity cannot verify all original SQL session quota heads"))?;
        }
        let snapshot = SnapshotLimits {
            membership,
            supported_features: entry.supported_features,
            max_manifest_bytes: self.snapshot.max_manifest_bytes,
            max_records: self.snapshot.max_records,
            max_stream_bytes: self.snapshot.max_stream_bytes,
            max_key_bytes: self.snapshot.max_key_bytes,
            max_value_bytes: self.snapshot.max_value_bytes,
        };
        let a = self.artifact;
        let runtime = SnapshotRuntimeLimits {
            stage_records: a.stage_records,
            stage_bytes: a.stage_bytes,
            artifact_files: a.artifact_files,
            artifact_bytes: a.artifact_bytes,
            max_inactive_records: a.max_inactive_records,
            max_inactive_bytes: a.max_inactive_bytes,
            gc_records: a.gc_records,
            gc_bytes: a.gc_bytes,
            uniqueness_records: a.uniqueness_records,
            uniqueness_bytes: a.uniqueness_bytes,
        };
        Ok(GroupStorageConfig {
            entry,
            apply,
            snapshot,
            runtime,
            log,
            horizon,
        })
    }
}
impl RaftConfig {
    fn convert(
        &self,
        placement: &GroupPlacementIdentity,
        log: LogStoreLimits,
    ) -> io::Result<Config> {
        let count = usize::try_from(self.max_append_entries).map_err(other)?;
        if count == 0
            || count > log.max_entries
            || self.api_batch_capacity > self.max_append_entries
            || self.api_batch_capacity == 0
            || [
                self.api_channel_size,
                self.notification_channel_size,
                self.state_machine_channel_size,
            ]
            .into_iter()
            .any(|v| v == 0 || v > Semaphore::MAX_PERMITS as u64)
            || self.snapshot_logs_since_last == 0
            || self.snapshot_max_chunk_size == 0
            || self.purge_batch_size == 0
        {
            return Err(invalid("bounded Raft configuration invalid"));
        }
        for time in [
            self.election_min_ms,
            self.election_max_ms,
            self.heartbeat_ms,
            self.heartbeat_min_ms,
            self.install_snapshot_timeout_ms,
        ] {
            finite(time)?;
        }
        let cluster_name = placement
            .group_id
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Config {
            cluster_name,
            election_timeout_min: self.election_min_ms,
            election_timeout_max: self.election_max_ms,
            heartbeat_interval: self.heartbeat_ms,
            heartbeat_min_interval: Some(self.heartbeat_min_ms),
            install_snapshot_timeout: self.install_snapshot_timeout_ms,
            max_payload_entries: self.max_payload_entries,
            max_append_entries: Some(self.max_append_entries),
            replication_lag_threshold: self.replication_lag_threshold,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(self.snapshot_logs_since_last),
            snapshot_max_chunk_size: self.snapshot_max_chunk_size,
            max_in_snapshot_log_to_keep: self.max_in_snapshot_log_to_keep,
            purge_batch_size: self.purge_batch_size,
            api_channel_size: Some(self.api_channel_size),
            api_batch_capacity: Some(self.api_batch_capacity),
            api_batch_linger_ms: Some(self.api_batch_linger_ms),
            notification_channel_size: Some(self.notification_channel_size),
            state_machine_channel_size: Some(self.state_machine_channel_size),
            enable_unbounded_state_machine_buffer: Some(false),
            enable_local_lease_read: Some(false),
            enable_relaxed_read: Some(false),
            allow_log_reversion: Some(false),
            enable_tick: true,
            enable_heartbeat: true,
            enable_elect: true,
            ..Config::default()
        }
        .validate()
        .map_err(other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn actual_host_config_validates_group_roster_limits_without_creating_storage() {
        use std::fs;
        let root =
            std::env::temp_dir().join(format!("pangrova-meta-host-config-{}", std::process::id()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let mut fixture = crate::config::input::tests::fixture();
        fixture["storage_root"] = serde_json::json!(root);
        crate::pki::write_ca(&root);
        for (name, key) in [
            ("cert", "key.pem"),
            ("user-cert", "user-key.pem"),
            ("backup-admin-cert", "backup-admin-key.pem"),
        ] {
            crate::pki::issue_cert(&root, name);
            fs::rename(root.join(format!("{name}.key")), root.join(key)).unwrap();
        }
        fs::write(root.join("user-ca.pem"), b"user ca bytes").unwrap();
        fs::write(root.join("provider-ca.pem"), b"provider ca bytes").unwrap();
        for (field, name) in [
            ("ca_pem", "ca.pem"),
            ("certificate_pem", "cert.pem"),
            ("private_key_pem", "key.pem"),
        ] {
            fixture["tls"][field] = serde_json::json!(root.join(name));
        }
        for (section, field, name) in [
            ("user_listener", "ca_pem", "user-ca.pem"),
            ("user_listener", "certificate_pem", "user-cert.pem"),
            ("user_listener", "private_key_pem", "user-key.pem"),
            ("backup_provider", "ca_pem", "provider-ca.pem"),
            (
                "backup_provider",
                "admin_certificate_pem",
                "backup-admin-cert.pem",
            ),
            (
                "backup_provider",
                "admin_private_key_pem",
                "backup-admin-key.pem",
            ),
        ] {
            let path = root.join(name);
            if section == "user_listener" {
                fixture["authority"][section]["tls"][field] = serde_json::json!(path)
            } else {
                fixture["authority"][section][field] = serde_json::json!(path)
            }
        }
        let validate = |value: &serde_json::Value| {
            OperatorConfig::parse(&serde_json::to_vec(value).unwrap())
                .unwrap()
                .validate()
        };
        let valid = validate(&fixture).unwrap();
        assert_eq!(valid.groups.len(), 1);
        assert_eq!(valid.groups[0].placement.node_id, 0);
        let mut longer = fixture.clone();
        longer["host"]["recovery_operation_ms"] = serde_json::json!(240000);
        assert!(validate(&longer)
            .err()
            .unwrap()
            .to_string()
            .contains("two complete root recovery operations"));
        assert!(!root.join("group-zero").exists()); // never create on config validation
        let mut insufficient_source = fixture.clone();
        let mut legacy_source = fixture.clone();
        legacy_source["groups"][0]["storage"]["supported_features"] =
            serde_json::json!(9 | meta_protocol::source::acl::FEATURE_SOURCE_PUBLICATION);
        assert!(validate(&legacy_source)
            .err()
            .unwrap()
            .to_string()
            .contains("managed format schema capabilities must activate together"));
        insufficient_source["groups"][0]["storage"]["supported_features"] =
            serde_json::json!(9 | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES);
        insufficient_source["groups"][0]["storage"]["apply"]["scan_records"] =
            serde_json::json!(64);
        insufficient_source["groups"][0]["storage"]["apply"]["scan_bytes"] =
            serde_json::json!(8 * 1024 * 1024);
        assert!(validate(&insufficient_source)
            .err()
            .unwrap()
            .to_string()
            .contains("all original SQL session quota heads"));
        assert!(!root.join("group-zero").exists());
        let maximum = meta_service::backup::MAX_CANONICAL_WITNESS_BYTES;
        let mut under = fixture.clone();
        under["authority"]["backup_provider"]["max_captured_witness_bytes"] =
            serde_json::json!(maximum - 1);
        assert!(validate(&under)
            .err()
            .unwrap()
            .to_string()
            .contains("full legal canonical"));
        for field in [
            "captured_witness_scope_bytes",
            "captured_witness_spool_bytes",
        ] {
            let mut insufficient = fixture.clone();
            insufficient["authority"]["backup_provider"][field] = serde_json::json!(
                4 * meta_service::backup::MAX_CANONICAL_ADMISSION_SPOOL_BYTES - 1
            );
            assert!(validate(&insufficient)
                .err()
                .unwrap()
                .to_string()
                .contains("actual concurrent outbound and reverse"));
        }
        let mut overflow = fixture.clone();
        overflow["authority"]["backup_provider"]["captured_witness_spool_bytes"] =
            serde_json::json!(u64::MAX);
        assert!(validate(&overflow).is_err());
        assert!(fs::read_dir(&root).unwrap().all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".pangrova-witness-")));
        let mut remote = fixture.clone();
        remote["authority"] = serde_json::json!({"kind":"remote","operator_signer_sha256_hex":"22".repeat(32),"root_seeds":[{
            "group_id_hex":"726f6f74","node_id":1,"storage_generation":1,"process_incarnation_hex":"726f6f742d31",
            "certificate_sha256_hex":"11".repeat(32),"https_uri":"https://localhost:9405","dns_name":"localhost"}]});
        let mut longer_remote = remote.clone();
        longer_remote["host"]["recovery_operation_ms"] = serde_json::json!(240000);
        assert!(validate(&longer_remote).is_ok()); // no local root maintenance owner on this host
        let mut validated = validate(&remote).unwrap();
        assert!(validated.take_user_listener().is_err());
        assert!(validated.take_root_provider().is_err());
        let remote_authority = validated.take_remote_authority().unwrap();
        assert_eq!(remote_authority.seeds.len(), 1);
        assert_eq!(remote_authority.operator_signer_sha256, [0x22; 32]);
        assert!(validated.take_remote_authority().is_err());
        remote["authority"]["backup_provider"] = fixture["authority"]["backup_provider"].clone();
        assert!(OperatorConfig::parse(&serde_json::to_vec(&remote).unwrap()).is_err());
        let mut duplicate = fixture.clone();
        duplicate["groups"]
            .as_array_mut()
            .unwrap()
            .push(fixture["groups"][0].clone());
        assert!(validate(&duplicate).is_err());
        let mut low = fixture.clone();
        low["host"]["max_buffered_payload_bytes"] = serde_json::json!(1);
        assert!(validate(&low).is_err());
        let mut large = fixture.clone();
        large["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(100);
        assert!(validate(&large).is_err());
        let original_user_cert = fs::read(root.join("user-cert.pem")).unwrap();
        let reencoded_peer = String::from_utf8(fs::read(root.join("cert.pem")).unwrap())
            .unwrap()
            .replace('\n', "\r\n");
        fs::write(root.join("user-cert.pem"), reencoded_peer.as_bytes()).unwrap();
        assert!(validate(&fixture)
            .err()
            .unwrap()
            .to_string()
            .contains("separate actual user/peer TLS identity required"));
        fs::write(root.join("user-cert.pem"), &original_user_cert).unwrap();
        assert!(validate(&fixture).is_ok());
        for name in [
            "ca.key",
            "ca.pem",
            "cert.pem",
            "key.pem",
            "user-ca.pem",
            "user-cert.pem",
            "user-key.pem",
            "provider-ca.pem",
            "backup-admin-cert.pem",
            "backup-admin-key.pem",
        ] {
            fs::remove_file(root.join(name)).unwrap();
        }
        fs::remove_dir(root).unwrap();
    }
}
