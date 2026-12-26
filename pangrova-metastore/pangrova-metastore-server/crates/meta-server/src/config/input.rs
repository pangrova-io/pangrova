//! The one bounded local operator JSON parser, independent of network and DB.
use serde::Deserialize;
use std::{
    fs::{self, File},
    io::{self, Read},
    net::SocketAddr,
    path::{Path, PathBuf},
};
pub(crate) const CONFIG_MAX: usize = 1024 * 1024;
pub(crate) const TLS_FILE_MAX: usize = 1024 * 1024;
pub(crate) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
pub(crate) fn hex(s: &str) -> io::Result<Vec<u8>> {
    if s.is_empty() || s.len() > 256 || s.len() % 2 != 0 {
        return Err(invalid("invalid canonical scope identity hex length"));
    }
    let nibble = |v| match v {
        b'0'..=b'9' => Ok(v - b'0'),
        b'a'..=b'f' => Ok(v - b'a' + 10),
        _ => Err(invalid("noncanonical lowercase hex identity")),
    };
    s.as_bytes()
        .chunks_exact(2)
        .map(|b| Ok(nibble(b[0])? * 16 + nibble(b[1])?))
        .collect()
}
pub(crate) fn sha32(text: &str, name: &'static str) -> io::Result<[u8; 32]> {
    hex(text)?.try_into().map_err(|_| invalid(name))
}
/// Inputs and new output files must be rooted at the same kind of
/// canonical local directory. A final component may not yet exist.
pub(crate) fn require_local_parent(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| invalid("missing operator file name"))?;
    if !path.is_absolute() || path.file_name().is_none() || fs::canonicalize(parent)? != parent {
        return Err(invalid("operator file path is not absolute canonical"));
    }
    for parent in path.ancestors().skip(1) {
        let meta = fs::symlink_metadata(parent)?;
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err(invalid("operator path contains non-directory or symlink"));
        }
    }
    Ok(())
}
pub(crate) fn read_local(path: &Path, max: usize, private: bool) -> io::Result<Vec<u8>> {
    require_local_parent(path)?;
    if fs::canonicalize(path)? != path {
        return Err(invalid("operator file path is not absolute canonical"));
    }
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || meta.file_type().is_symlink() || meta.len() > max as u64 {
        return Err(invalid("operator file type/size invalid"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if mode & 0o022 != 0 || (private && mode & 0o077 != 0) {
            return Err(invalid(
                "operator file permissions are not private/write protected",
            ));
        }
    }
    let file = File::open(path)?;
    let opened = file.metadata()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if opened.dev() != meta.dev() || opened.ino() != meta.ino() {
            return Err(invalid("operator file identity changed before read"));
        }
    }
    let mut bytes = Vec::new();
    file.take((max as u64) + 1).read_to_end(&mut bytes)?;
    if bytes.len() > max || bytes.len() as u64 != opened.len() {
        return Err(invalid("operator file changed or exceeded read bound"));
    }
    Ok(bytes)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorConfig {
    pub(crate) cluster_incarnation_hex: String,
    pub(crate) storage_root: PathBuf,
    pub(crate) peer_bind: SocketAddr,
    pub(crate) tls: PeerTlsFiles,
    pub(crate) authority: AuthorityFiles,
    pub(crate) host: HostConfig,
    pub(crate) groups: Vec<GroupConfig>,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AuthorityFiles {
    Root {
        user_listener: UserListenerFiles,
        backup_provider: BackupProviderFiles,
    },
    Remote {
        root_seeds: Vec<RootSeedFiles>,
        operator_signer_sha256_hex: String,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RootSeedFiles {
    pub(crate) group_id_hex: String,
    pub(crate) node_id: u64,
    pub(crate) storage_generation: u64,
    pub(crate) process_incarnation_hex: String,
    pub(crate) certificate_sha256_hex: String,
    pub(crate) https_uri: String,
    pub(crate) dns_name: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerTlsFiles {
    pub(crate) ca_pem: PathBuf,
    pub(crate) certificate_pem: PathBuf,
    pub(crate) private_key_pem: PathBuf,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UserListenerFiles {
    pub(crate) bind: SocketAddr,
    pub(crate) tls: PeerTlsFiles,
    pub(crate) requests: usize,
    pub(crate) per_connection: usize,
    pub(crate) admin_requests: usize,
    pub(crate) provider_control_requests: usize,
    pub(crate) admission: super::admission::UserAdmissionLimits,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupProviderFiles {
    pub(crate) https_uri: String,
    pub(crate) dns_name: String,
    pub(crate) certificate_sha256_hex: String,
    pub(crate) ca_pem: PathBuf,
    pub(crate) admin_certificate_pem: PathBuf,
    pub(crate) admin_private_key_pem: PathBuf,
    pub(crate) max_captured_witness_bytes: u64,
    pub(crate) captured_witness_spool_bytes: u64,
    pub(crate) captured_witness_scope_bytes: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HostConfig {
    pub(crate) max_groups: usize,
    pub(crate) blocking_workers: usize,
    pub(crate) peer_requests: usize,
    pub(crate) max_per_connection: usize,
    pub(crate) max_raft_queue_slots: usize,
    pub(crate) max_buffered_payload_bytes: usize,
    pub(crate) connect_ms: u64,
    pub(crate) peer_rpc_ms: u64,
    pub(crate) startup_ms: u64,
    pub(crate) shutdown_ms: u64,
    pub(crate) peer_recovery_requests: usize,
    pub(crate) peer_role_requests: usize,
    pub(crate) root_directory_requests: usize,
    pub(crate) provider_io_workers: usize,
    pub(crate) recovery_operation_ms: u64,
    pub(crate) ack_persistence_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GroupConfig {
    pub(crate) group_id_hex: String,
    pub(crate) node_id: u64,
    pub(crate) storage_generation: u64,
    pub(crate) directory_component: String,
    pub(crate) storage: StorageConfig,
    pub(crate) raft: RaftConfig,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StorageConfig {
    pub(crate) batch_entries: usize,
    pub(crate) batch_key_bytes: usize,
    pub(crate) batch_value_bytes: usize,
    pub(crate) batch_total_bytes: usize,
    pub(crate) log_entries: usize,
    pub(crate) log_bytes: usize,
    pub(crate) log_page_entries: usize,
    pub(crate) log_page_bytes: usize,
    pub(crate) recovery_ms: u64,
    pub(crate) max_live_index: u64,
    pub(crate) max_live_term: u64,
    pub(crate) max_entry_payload_bytes: usize,
    pub(crate) max_command_bytes: usize,
    pub(crate) supported_features: u64,
    pub(crate) membership: MemberConfig,
    pub(crate) apply: ApplyConfig,
    pub(crate) snapshot: SnapshotConfig,
    pub(crate) artifact: ArtifactConfig,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemberConfig {
    pub(crate) max_configs: usize,
    pub(crate) max_voters_per_config: usize,
    pub(crate) max_nodes: usize,
    pub(crate) max_endpoint_bytes: usize,
    pub(crate) max_payload_bytes: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApplyConfig {
    pub(crate) max_anchors: usize,
    pub(crate) max_receipt_bytes: usize,
    pub(crate) scan_records: usize,
    pub(crate) scan_bytes: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SnapshotConfig {
    pub(crate) max_manifest_bytes: usize,
    pub(crate) max_records: u64,
    pub(crate) max_stream_bytes: u64,
    pub(crate) max_key_bytes: usize,
    pub(crate) max_value_bytes: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArtifactConfig {
    pub(crate) stage_records: usize,
    pub(crate) stage_bytes: usize,
    pub(crate) artifact_files: usize,
    pub(crate) artifact_bytes: u64,
    pub(crate) max_inactive_records: u64,
    pub(crate) max_inactive_bytes: u64,
    pub(crate) gc_records: usize,
    pub(crate) gc_bytes: usize,
    pub(crate) uniqueness_records: usize,
    pub(crate) uniqueness_bytes: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RaftConfig {
    pub(crate) election_min_ms: u64,
    pub(crate) election_max_ms: u64,
    pub(crate) heartbeat_ms: u64,
    pub(crate) heartbeat_min_ms: u64,
    pub(crate) install_snapshot_timeout_ms: u64,
    pub(crate) max_payload_entries: u64,
    pub(crate) max_append_entries: u64,
    pub(crate) replication_lag_threshold: u64,
    pub(crate) snapshot_logs_since_last: u64,
    pub(crate) snapshot_max_chunk_size: u64,
    pub(crate) max_in_snapshot_log_to_keep: u64,
    pub(crate) purge_batch_size: u64,
    pub(crate) api_channel_size: u64,
    pub(crate) api_batch_capacity: u64,
    pub(crate) api_batch_linger_ms: u64,
    pub(crate) notification_channel_size: u64,
    pub(crate) state_machine_channel_size: u64,
}

const LEGACY_SERVICE_SCHEMES: &[&str] = &[
    "postgres://",
    "postgresql://",
    "jdbc:",
    "zookeeper://",
    "zk://",
    "etcd://",
    "mysql://",
    "sqlite:",
];

fn legacy_service_uri(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(fields) => fields.values().any(legacy_service_uri),
        serde_json::Value::Array(items) => items.iter().any(legacy_service_uri),
        serde_json::Value::String(text) => {
            let lowered = text.to_ascii_lowercase();
            LEGACY_SERVICE_SCHEMES
                .iter()
                .any(|scheme| lowered.contains(scheme))
        }
        _ => false,
    }
}

impl OperatorConfig {
    pub fn parse(bytes: &[u8]) -> io::Result<Self> {
        if bytes.is_empty() || bytes.len() > CONFIG_MAX {
            return Err(invalid("operator config exceeds exact byte budget"));
        }
        let config: Self =
            serde_json::from_slice(bytes).map_err(|e| io::Error::other(e.to_string()))?;
        let raw: serde_json::Value =
            serde_json::from_slice(bytes).map_err(|e| io::Error::other(e.to_string()))?;
        if legacy_service_uri(&raw) {
            return Err(invalid(
                "legacy database/coordination/recovery service URI is forbidden",
            ));
        }
        Ok(config)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    pub(crate) fn fixture() -> serde_json::Value {
        let mut fixture = serde_json::json!({
            "cluster_incarnation_hex":"636c7573746572","storage_root":"/owned/runtime",
            "peer_bind":"127.0.0.1:9402","tls":{"ca_pem":"/owned/ca.pem","certificate_pem":"/owned/cert.pem","private_key_pem":"/owned/key.pem"},
            "host":{"max_groups":2,"blocking_workers":4,"peer_requests":4,"max_per_connection":2,
                "max_raft_queue_slots":128,"max_buffered_payload_bytes":1073741824,
                "connect_ms":1000,"peer_rpc_ms":2000,"startup_ms":60000,"shutdown_ms":60000,
                "peer_recovery_requests":2,"peer_role_requests":2,"root_directory_requests":4,"provider_io_workers":2,"recovery_operation_ms":120000,"ack_persistence_ms":5000},
            "groups":[{"group_id_hex":"67","node_id":0,"storage_generation":1,"directory_component":"group-zero",
                "storage":{"batch_entries":512,"batch_key_bytes":4096,"batch_value_bytes":3145728,"batch_total_bytes":33554432,
                    "log_entries":128,"log_bytes":8388608,"log_page_entries":2,"log_page_bytes":3145728,"recovery_ms":60000,
                    "max_live_index":1024,"max_live_term":1024,"max_entry_payload_bytes":2097408,"max_command_bytes":2097152,
                    "supported_features":9,
                    "membership":{"max_configs":4,"max_voters_per_config":16,"max_nodes":32,"max_endpoint_bytes":256,"max_payload_bytes":4096},
                    "apply":{"max_anchors":16,"max_receipt_bytes":32768,"scan_records":17,"scan_bytes":1048576},
                    "snapshot":{"max_manifest_bytes":65536,"max_records":128,"max_stream_bytes":2097152,"max_key_bytes":2048,"max_value_bytes":131072},
                    "artifact":{"stage_records":16,"stage_bytes":2097152,"artifact_files":32,"artifact_bytes":33554432,
                        "max_inactive_records":512,"max_inactive_bytes":8388608,"gc_records":16,"gc_bytes":2097152,"uniqueness_records":128,"uniqueness_bytes":2097152}},
                "raft":{"election_min_ms":150,"election_max_ms":300,"heartbeat_ms":50,"heartbeat_min_ms":10,
                    "install_snapshot_timeout_ms":10000,"max_payload_entries":2,"max_append_entries":2,"replication_lag_threshold":64,
                    "snapshot_logs_since_last":64,"snapshot_max_chunk_size":65536,"max_in_snapshot_log_to_keep":16,"purge_batch_size":8,
                    "api_channel_size":16,"api_batch_capacity":2,"api_batch_linger_ms":0,"notification_channel_size":16,"state_machine_channel_size":16}}]
        });
        fixture["authority"] = serde_json::json!({"kind":"root"});
        fixture["authority"]["user_listener"] = serde_json::json!({"bind":"127.0.0.1:9403","tls":{"ca_pem":"/owned/user-ca.pem",
            "certificate_pem":"/owned/user-cert.pem","private_key_pem":"/owned/user-key.pem"},"requests":4,"per_connection":2,"admin_requests":2,"provider_control_requests":2,
            "admission":{"max_connections":4,"worker_list_sessions":4,"worker_scan_bytes":8388608,"catalog_sessions":2,
              "catalog_capture_records":512,"catalog_capture_bytes":8388608,"catalog_total_bytes":100663296,"catalog_workflow_millis":60000,
              "source_requests":2,"source_bootstrap_requests":1,"group_provision_requests":1,"query_journal_requests":2,"task_window_requests":2}});
        fixture["authority"]["backup_provider"] = serde_json::json!({"https_uri":"https://localhost:9404","dns_name":"localhost","certificate_sha256_hex":"11".repeat(32),"ca_pem":"/owned/provider-ca.pem","admin_certificate_pem":"/owned/admin-cert.pem","admin_private_key_pem":"/owned/admin-key.pem","max_captured_witness_bytes":269485865,"captured_witness_spool_bytes":1094851748,"captured_witness_scope_bytes":1094851748});
        fixture
    }
    #[test]
    fn actual_exact_operator_json_and_strict_rejections() {
        let valid = serde_json::to_vec(&fixture()).unwrap();
        let c = OperatorConfig::parse(&valid).unwrap();
        assert_eq!(c.groups[0].node_id, 0);
        assert_eq!(hex(&c.cluster_incarnation_hex).unwrap(), b"cluster");
        let mut unknown = fixture();
        unknown["grants"] = serde_json::json!([]);
        assert!(OperatorConfig::parse(&serde_json::to_vec(&unknown).unwrap()).is_err());
        let mut nested = fixture();
        nested["groups"][0]["raft"]["enable_relaxed_read"] = serde_json::json!(true);
        assert!(OperatorConfig::parse(&serde_json::to_vec(&nested).unwrap()).is_err());
        let mut number = fixture();
        number["groups"][0]["node_id"] = serde_json::json!(1.5);
        assert!(OperatorConfig::parse(&serde_json::to_vec(&number).unwrap()).is_err());
        for legacy in [
            "postgres",
            "postgresql",
            "jdbc_url",
            "zookeeper",
            "zk",
            "etcd",
            "recovery_daemon",
            "java_recovery_daemon",
            "legacy_pg",
            "fallback_backend",
        ] {
            let mut value = fixture();
            value[legacy] = serde_json::json!({"enabled":true});
            assert!(
                OperatorConfig::parse(&serde_json::to_vec(&value).unwrap()).is_err(),
                "legacy key {legacy} must be rejected"
            );
        }
        let mut legacy_nested = fixture();
        legacy_nested["authority"]["postgres"] =
            serde_json::json!({"jdbc_url":"jdbc:postgresql://localhost/meta"});
        assert!(OperatorConfig::parse(&serde_json::to_vec(&legacy_nested).unwrap()).is_err());
        for legacy_uri in [
            "postgresql://localhost:5432/meta",
            "jdbc:postgresql://localhost/meta",
            "zookeeper://localhost:2181",
            "etcd://localhost:2379",
            "mysql://localhost/meta",
            "sqlite:meta.db",
        ] {
            let mut value = fixture();
            value["authority"]["backup_provider"]["https_uri"] = serde_json::json!(legacy_uri);
            let error = OperatorConfig::parse(&serde_json::to_vec(&value).unwrap())
                .err()
                .expect("legacy service URI must be rejected")
                .to_string();
            assert!(
                error.contains("legacy"),
                "legacy URI {legacy_uri} must be rejected: {error}"
            );
        }
        let duplicate = String::from_utf8(valid.clone()).unwrap().replacen(
            "{",
            "{\"peer_bind\":\"127.0.0.1:1\",",
            1,
        );
        assert!(serde_json::from_str::<serde_json::Value>(&duplicate).is_ok()); // actual duplicate, not malformed JSON
        assert!(OperatorConfig::parse(duplicate.as_bytes()).is_err());
        let mut trailing = valid;
        trailing.extend_from_slice(b" {}");
        assert!(OperatorConfig::parse(&trailing).is_err());
        assert!(OperatorConfig::parse(&vec![0; CONFIG_MAX + 1]).is_err());
        assert!(hex("A1").is_err());
        assert!(hex("0").is_err());
        assert!(hex(&"00".repeat(129)).is_err());
    }
    #[test]
    fn actual_local_file_bound_permissions_and_symlink() {
        let root =
            std::env::temp_dir().join(format!("pangrova-meta-local-config-{}", std::process::id()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let path = root.join("config.json");
        let mut open = fs::OpenOptions::new();
        open.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.mode(0o600);
        }
        {
            use std::io::Write;
            let mut file = open.open(&path).unwrap();
            file.write_all(b"exact").unwrap();
        }
        assert_eq!(read_local(&path, 5, true).unwrap(), b"exact");
        assert!(read_local(&path, 4, true).is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::{symlink, PermissionsExt};
            let link = root.join("linked");
            symlink(&path, &link).unwrap();
            assert!(read_local(&link, 5, true).is_err());
            fs::remove_file(link).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(read_local(&path, 5, true).is_err());
            assert_eq!(read_local(&path, 5, false).unwrap(), b"exact");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o666)).unwrap();
            assert!(read_local(&path, 5, false).is_err());
        }
        fs::remove_file(path).unwrap();
        fs::remove_dir(root).unwrap();
    }
}
