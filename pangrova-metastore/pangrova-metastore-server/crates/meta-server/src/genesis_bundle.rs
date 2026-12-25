//! Offline operator canonical genesis and unsigned manifest-body generator.
//! Accepts only public identities and explicit bounded budgets; never reads
//! or generates private signing keys. Operators sign the output manifest body
//! externally with their Ed25519 key before invoking `meta-server fresh-root`.
use std::{fs::OpenOptions, io::{self, Write}, path::Path};
use meta_protocol::{
    bootstrap_model::RootBootstrapManifest,
    command_model::InstantValue,
    immutable_root_ref::ObjectProvider,
    receipt_archive_model::transfer::ArchiveNamespace,
    root_directory_model::{
        DirectoryBudget, GroupDescriptor, ROOT_DIRECTORY_SCOPE, ReplicaNode, RootActorEnrollment,
        RootActorRole,
    },
    root_genesis::{RootGenesisBody, RootGenesisCommand},
    state_model::{GroupPlacementIdentity, ReceiptBudget},
    storage_model::PersistedLogId,
};
use serde::Deserialize;
use crate::config_model::{CONFIG_MAX, hex, invalid, read_local};

pub const USAGE: &str = "meta-server prepare-genesis <spec.json> <genesis-out> <manifest-body-out>";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GenesisSpec {
    cluster_incarnation_hex: String,
    group_id_hex: String,
    initializer_node_id: u64,
    operator_signer_sha256_hex: String,
    minimum_distinct_voter_domains: u8,
    capability_set: u64,
    replicas: Vec<ReplicaSpec>,
    admin: AdminSpec,
    max_actors: u64,
    max_directory_bytes: u64,
    #[serde(default)]
    max_scopes: Option<u64>,
    max_receipt_count: u64,
    max_receipt_bytes: u64,
    max_group_records: u64,
    max_group_bytes: u64,
    unreleased_max_log_entries: u64,
    unreleased_max_log_bytes: u64,
    clock_epoch_second: i64,
    not_before_epoch_second: i64,
    expires_at_epoch_second: i64,
    archive_provider: String,
    archive_scope_sha256_hex: String,
    archive_key_prefix: String,
    min_hot_replay_millis: u64,
    min_archive_protection_millis: u64,
    max_object_bytes: u64,
    max_leaf_bytes: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplicaSpec {
    node_id: u64,
    storage_generation: u64,
    failure_domain: String,
    peer_endpoint: String,
    peer_certificate_sha256_hex: String,
    process_incarnation_hex: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdminSpec {
    certificate_sha256_hex: String,
    logical_id: String,
    process_incarnation: String,
}

fn sha32(text: &str, name: &'static str) -> io::Result<[u8; 32]> {
    hex(text)?.try_into().map_err(|_| invalid(name))
}

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn write_exclusive(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(invalid("output path must be absolute"));
    }
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)?.write_all(bytes)
}

pub fn build_bundle(spec_bytes: &[u8]) -> io::Result<(Vec<u8>, Vec<u8>, [u8; 32])> {
    if spec_bytes.is_empty() || spec_bytes.len() > CONFIG_MAX {
        return Err(invalid("genesis spec exceeds exact byte budget"));
    }
    let spec: GenesisSpec = serde_json::from_slice(spec_bytes).map_err(ioerr)?;
    let cluster = hex(&spec.cluster_incarnation_hex)?;
    let group_id = hex(&spec.group_id_hex)?;
    let operator_signer_sha256 = sha32(&spec.operator_signer_sha256_hex, "exact operator signer SHA-256")?;
    let admin_cert = sha32(&spec.admin.certificate_sha256_hex, "exact admin certificate SHA-256")?;
    let max_scopes = spec.max_scopes.unwrap_or(1);
    if max_scopes == 0 {
        return Err(invalid("genesis max_scopes must be nonzero"));
    }
    let archive_scope = sha32(&spec.archive_scope_sha256_hex, "exact archive scope SHA-256")?;
    let provider = match spec.archive_provider.as_str() {
        "s3" => ObjectProvider::S3,
        "oss" => ObjectProvider::Oss,
        _ => return Err(invalid("unsupported archive_provider (expected s3 or oss)")),
    };
    let mut replica_nodes = Vec::with_capacity(spec.replicas.len());
    let mut voters = Vec::with_capacity(spec.replicas.len());
    for r in spec.replicas {
        voters.push(r.node_id);
        replica_nodes.push(ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: cluster.clone(),
                group_id: group_id.clone(),
                node_id: r.node_id,
                storage_generation: r.storage_generation,
            },
            voter: true,
            failure_domain: r.failure_domain,
            peer_endpoint: r.peer_endpoint,
            peer_certificate_sha256: sha32(&r.peer_certificate_sha256_hex, "exact peer certificate SHA-256")?,
            process_incarnation: hex(&r.process_incarnation_hex)?,
        });
    }
    let descriptor = GroupDescriptor {
        cluster_incarnation: cluster.clone(),
        group_id,
        replica_nodes,
        voter_configs: vec![voters],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: spec.initializer_node_id,
            index: 0,
        },
        minimum_distinct_voter_domains: spec.minimum_distinct_voter_domains,
        capability_set: spec.capability_set,
    };
    let body = RootGenesisBody {
        operator_signer_sha256,
        group: descriptor.clone(),
        admin: RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: cluster,
            certificate_sha256: admin_cert,
            role: RootActorRole::Administrator,
            logical_id: spec.admin.logical_id,
            process_incarnation: spec.admin.process_incarnation,
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        },
        directory_budget: DirectoryBudget {
            max_groups: 1,
            max_scopes,
            max_transfers: 1,
            max_actors: spec.max_actors,
            max_bytes: spec.max_directory_bytes,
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
            max_count: spec.max_receipt_count,
            max_bytes: spec.max_receipt_bytes,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        max_group_records: spec.max_group_records,
        max_group_bytes: spec.max_group_bytes,
        unreleased_max_log_entries: spec.unreleased_max_log_entries,
        unreleased_max_log_bytes: spec.unreleased_max_log_bytes,
        clock: InstantValue { epoch_second: spec.clock_epoch_second, nano: 0 },
        archive_namespace: ArchiveNamespace {
            provider,
            scope_sha256: archive_scope,
            key_prefix: spec.archive_key_prefix,
        },
        min_hot_replay_millis: spec.min_hot_replay_millis,
        min_archive_protection_millis: spec.min_archive_protection_millis,
        max_object_bytes: spec.max_object_bytes,
        max_leaf_bytes: spec.max_leaf_bytes,
    };
    let command = RootGenesisCommand::from_body(&body).map_err(ioerr)?;
    let digest = command.digest().map_err(ioerr)?;
    let manifest = RootBootstrapManifest {
        descriptor,
        initializer_node_id: spec.initializer_node_id,
        root_genesis_sha256: digest,
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: InstantValue { epoch_second: spec.not_before_epoch_second, nano: 0 },
        expires_at: InstantValue { epoch_second: spec.expires_at_epoch_second, nano: 0 },
    };
    let manifest_bytes = manifest.canonical_bytes().map_err(ioerr)?;
    Ok((command.canonical_body, manifest_bytes, digest))
}

pub fn run(args: &[String]) -> io::Result<[u8; 32]> {
    if args.len() != 4 || args.iter().any(|v| v.len() > 4096) || args[0] != "prepare-genesis" {
        return Err(invalid(USAGE));
    }
    let spec = read_local(Path::new(&args[1]), CONFIG_MAX, false)?;
    let (genesis, manifest, digest) = build_bundle(&spec)?;
    write_exclusive(Path::new(&args[2]), &genesis)?;
    write_exclusive(Path::new(&args[3]), &manifest)?;
    Ok(digest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_genesis_bundle_validates_and_rejects_unknown_fields() {
        let spec = serde_json::json!({
            "cluster_incarnation_hex": "636c7573746572",
            "group_id_hex": "726f6f74",
            "initializer_node_id": 0,
            "operator_signer_sha256_hex": "11".repeat(32),
            "minimum_distinct_voter_domains": 1,
            "capability_set": 201,
            "replicas": [{
                "node_id": 0,
                "storage_generation": 1,
                "failure_domain": "zone-0",
                "peer_endpoint": "https://127.0.0.1:9402",
                "peer_certificate_sha256_hex": "22".repeat(32),
                "process_incarnation_hex": "70726f63"
            }],
            "admin": {
                "certificate_sha256_hex": "33".repeat(32),
                "logical_id": "admin",
                "process_incarnation": "admin-inc"
            },
            "max_actors": 16,
            "max_directory_bytes": 262144,
            "max_scopes": 8,
            "max_receipt_count": 16,
            "max_receipt_bytes": 131072,
            "max_group_records": 512,
            "max_group_bytes": 16777216,
            "unreleased_max_log_entries": 128,
            "unreleased_max_log_bytes": 268435456,
            "clock_epoch_second": 1700000000,
            "not_before_epoch_second": 1699999990,
            "expires_at_epoch_second": 1700000300,
            "archive_provider": "s3",
            "archive_scope_sha256_hex": "44".repeat(32),
            "archive_key_prefix": "meta/root",
            "min_hot_replay_millis": 1000,
            "min_archive_protection_millis": 60000,
            "max_object_bytes": 8388608,
            "max_leaf_bytes": 8192
        });
        let (genesis, manifest, digest) = build_bundle(&serde_json::to_vec(&spec).unwrap()).unwrap();
        assert!(!genesis.is_empty() && !manifest.is_empty() && digest != [0; 32]);
        let decoded = RootGenesisBody::decode(&genesis).unwrap();
        assert_eq!(decoded.directory_budget.max_scopes, 8);
        assert_eq!(RootGenesisCommand::from_body(&decoded).unwrap().digest().unwrap(), digest);
        let mut legacy = spec.clone();
        legacy.as_object_mut().unwrap().remove("max_scopes");
        let (legacy_genesis, _, _) = build_bundle(&serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert_eq!(RootGenesisBody::decode(&legacy_genesis).unwrap().directory_budget.max_scopes, 1);
        let mut zero = spec.clone();
        zero["max_scopes"] = serde_json::json!(0);
        assert!(build_bundle(&serde_json::to_vec(&zero).unwrap()).is_err());

        let mut bad = spec.clone();
        bad["private_key"] = serde_json::json!("forbidden");
        assert!(build_bundle(&serde_json::to_vec(&bad).unwrap()).is_err());
    }
}
