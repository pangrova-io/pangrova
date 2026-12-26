//! Offline operator canonical genesis and unsigned manifest-body generator.
//! Accepts only public identities and explicit bounded budgets; never reads
//! or generates private signing keys. Operators sign the output manifest body
//! externally with their Ed25519 key before invoking `meta-server fresh-root`.
use crate::{
    bootstrap::require_root_budget,
    config::input::{hex, invalid, read_local, require_local_parent, sha32, CONFIG_MAX},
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
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
};
use serde::Deserialize;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
};

pub const USAGE: &str = crate::cli::PREPARE_GENESIS_USAGE;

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
    #[serde(default = "one")]
    max_groups: u64,
    #[serde(default = "one")]
    max_scopes: u64,
    #[serde(default = "one")]
    max_transfers: u64,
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

fn one() -> u64 {
    1
}

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, e.to_string())
}

fn check_output(path: &Path) -> io::Result<()> {
    require_local_parent(path)?;
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "genesis output already exists",
        )),
    }
}

fn create_output(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

// Do not unlink a different object if another operator has moved the file.
fn discard_output(path: &Path, file: &File) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let opened = file.metadata()?;
    let current = fs::symlink_metadata(path)?;
    if current.dev() != opened.dev() || current.ino() != opened.ino() {
        return Err(invalid("genesis output changed during rollback"));
    }
    fs::remove_file(path)
}

fn write_bundle(genesis: &Path, body: &[u8], manifest: &Path, unsigned: &[u8]) -> io::Result<()> {
    if genesis == manifest {
        return Err(invalid(
            "genesis and manifest require distinct output paths",
        ));
    }
    check_output(genesis)?;
    check_output(manifest)?;
    // Reserve both files exclusively before writing either one. Preflight
    // alone cannot exclude a concurrent creator after the path checks.
    let mut first = create_output(genesis)?;
    let mut second = None;
    let write = (|| -> io::Result<()> {
        let output = second.insert(create_output(manifest)?);
        first.write_all(body)?;
        first.sync_all()?;
        output.write_all(unsigned)?;
        output.sync_all()
    })();
    if let Err(cause) = write {
        let files = [
            Some((genesis, &first)),
            second.as_ref().map(|file| (manifest, file)),
        ];
        let mut cleanup_failed = false;
        for (path, file) in files.into_iter().flatten() {
            if discard_output(path, file).is_err() {
                cleanup_failed = true;
            }
        }
        if cleanup_failed {
            return Err(io::Error::new(
                cause.kind(),
                format!("{cause}; genesis output cleanup incomplete"),
            ));
        }
        return Err(cause);
    }
    Ok(())
}

pub fn build_bundle(spec_bytes: &[u8]) -> io::Result<(Vec<u8>, Vec<u8>, [u8; 32])> {
    if spec_bytes.is_empty() || spec_bytes.len() > CONFIG_MAX {
        return Err(invalid("genesis spec exceeds exact byte budget"));
    }
    let spec: GenesisSpec = serde_json::from_slice(spec_bytes).map_err(ioerr)?;
    let cluster = hex(&spec.cluster_incarnation_hex)?;
    let group_id = hex(&spec.group_id_hex)?;
    let operator_signer_sha256 = sha32(
        &spec.operator_signer_sha256_hex,
        "exact operator signer SHA-256",
    )?;
    let admin_cert = sha32(
        &spec.admin.certificate_sha256_hex,
        "exact admin certificate SHA-256",
    )?;
    let archive_scope = sha32(
        &spec.archive_scope_sha256_hex,
        "exact archive scope SHA-256",
    )?;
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
            peer_certificate_sha256: sha32(
                &r.peer_certificate_sha256_hex,
                "exact peer certificate SHA-256",
            )?,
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
            max_groups: spec.max_groups,
            max_scopes: spec.max_scopes,
            max_transfers: spec.max_transfers,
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
        clock: InstantValue {
            epoch_second: spec.clock_epoch_second,
            nano: 0,
        },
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
    require_root_budget(&body)?;
    let command = RootGenesisCommand::from_body(&body).map_err(ioerr)?;
    let digest = command.digest().map_err(ioerr)?;
    let manifest = RootBootstrapManifest {
        descriptor,
        initializer_node_id: spec.initializer_node_id,
        root_genesis_sha256: digest,
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: InstantValue {
            epoch_second: spec.not_before_epoch_second,
            nano: 0,
        },
        expires_at: InstantValue {
            epoch_second: spec.expires_at_epoch_second,
            nano: 0,
        },
    };
    let manifest_bytes = manifest.canonical_bytes().map_err(ioerr)?;
    Ok((command.canonical_body, manifest_bytes, digest))
}

pub fn run(args: &[String]) -> io::Result<[u8; 32]> {
    let args = crate::cli::parse_prepare_genesis(args)?;
    execute(&args)
}

/// Execute one already parsed `prepare-genesis` command.
pub fn execute(args: &crate::cli::PrepareGenesisArgs) -> io::Result<[u8; 32]> {
    let spec = read_local(Path::new(&args.spec), CONFIG_MAX, false)?;
    let (genesis, manifest, digest) = build_bundle(&spec)?;
    write_bundle(
        Path::new(&args.genesis_out),
        &genesis,
        Path::new(&args.manifest_out),
        &manifest,
    )?;
    Ok(digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bootstrap::VerifiedBootstrapInput;
    use crate::pki;
    use sha2::{Digest, Sha256};

    fn spec() -> serde_json::Value {
        serde_json::json!({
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
        })
    }

    #[test]
    fn canonical_genesis_bundle_validates_and_rejects_unknown_fields() {
        let spec = spec();
        let (genesis, manifest, digest) =
            build_bundle(&serde_json::to_vec(&spec).unwrap()).unwrap();
        assert!(!genesis.is_empty() && !manifest.is_empty() && digest != [0; 32]);
        let decoded = RootGenesisBody::decode(&genesis).unwrap();
        assert_eq!(decoded.directory_budget.max_scopes, 8);
        assert_eq!(decoded.directory_budget.max_groups, 1);
        assert_eq!(decoded.directory_budget.max_transfers, 1);
        let mut explicit = spec.clone();
        explicit["max_groups"] = 1.into();
        explicit["max_transfers"] = 1.into();
        assert_eq!(
            build_bundle(&serde_json::to_vec(&explicit).unwrap()).unwrap(),
            (genesis.clone(), manifest.clone(), digest)
        );
        assert_eq!(
            RootGenesisCommand::from_body(&decoded)
                .unwrap()
                .digest()
                .unwrap(),
            digest
        );
        let mut legacy = spec.clone();
        legacy.as_object_mut().unwrap().remove("max_scopes");
        let (legacy_genesis, _, _) = build_bundle(&serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert_eq!(
            RootGenesisBody::decode(&legacy_genesis)
                .unwrap()
                .directory_budget
                .max_scopes,
            1
        );
        let mut zero = spec.clone();
        zero["max_scopes"] = serde_json::json!(0);
        assert!(build_bundle(&serde_json::to_vec(&zero).unwrap()).is_err());

        let mut bad = spec.clone();
        bad["private_key"] = serde_json::json!("forbidden");
        assert!(build_bundle(&serde_json::to_vec(&bad).unwrap()).is_err());
    }

    #[test]
    fn directory_limits_reject_zero_overflow_and_records_exceeding_the_signed_group() {
        for field in ["max_groups", "max_transfers", "max_scopes"] {
            let mut invalid = spec();
            invalid[field] = serde_json::Value::Null;
            assert!(build_bundle(&serde_json::to_vec(&invalid).unwrap()).is_err());
            for value in [0, 513, u64::MAX] {
                let mut input = spec();
                input[field] = value.into();
                let error = build_bundle(&serde_json::to_vec(&input).unwrap()).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            }
        }
    }

    #[test]
    fn directory_and_receipts_share_the_same_record_byte_and_hot_receipt_limits() {
        let mut policy = spec();
        let (raw, _, _) = build_bundle(&serde_json::to_vec(&policy).unwrap()).unwrap();
        let mut body = RootGenesisBody::decode(&raw).unwrap();
        let rows =
            body.directory_budget.max_directory_records().unwrap() + body.receipt_budget.max_count;
        let bytes = body.directory_budget.max_bytes + body.receipt_budget.max_bytes;
        body.max_group_records = rows;
        body.max_group_bytes = bytes;
        require_root_budget(&body).unwrap();
        for (field, bound) in [("max_group_records", rows), ("max_group_bytes", bytes)] {
            policy[field] = (bound - 1).into();
            assert_eq!(
                build_bundle(&serde_json::to_vec(&policy).unwrap())
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
            policy = spec();
        }
        body.max_group_bytes = u64::MAX;
        body.directory_budget.max_bytes = u64::MAX;
        assert!(require_root_budget(&body).is_err());
        body.directory_budget.max_bytes = bytes;
        body.max_group_records = u64::MAX;
        body.receipt_budget.max_count =
            meta_protocol::receipt::archive::snapshot::MAX_HOT_PROOF_ROWS;
        require_root_budget(&body).unwrap();
        body.receipt_budget.max_count += 1;
        assert!(require_root_budget(&body).is_err());
    }

    #[test]
    fn signed_input_requires_the_same_signer_and_budget_as_offline_generation() {
        use meta_protocol::root::bootstrap::MAX_SIGNED_ROOT_BOOTSTRAP_BYTES;
        let dir = fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("meta-signed-input-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let digest = Sha256::digest(pki::operator_key(&dir));
        let mut policy = spec();
        policy["operator_signer_sha256_hex"] = format!("{digest:x}").into();
        let (raw, unsigned, _) = build_bundle(&serde_json::to_vec(&policy).unwrap()).unwrap();
        let body = RootGenesisBody::decode(&raw).unwrap();
        let manifest = RootBootstrapManifest::decode(&unsigned).unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let check = |name: &str, body: &RootGenesisBody| {
            let genesis = dir.join(format!("{name}.bin"));
            let signed = dir.join(format!("{name}.signed"));
            let mut proposal = manifest.clone();
            proposal.root_genesis_sha256 = body.digest().unwrap();
            let mut bytes = proposal.canonical_bytes().unwrap();
            bytes.extend(pki::sign_operator(&dir, &bytes));
            create_output(&genesis)
                .unwrap()
                .write_all(&body.canonical_bytes().unwrap())
                .unwrap();
            create_output(&signed).unwrap().write_all(&bytes).unwrap();
            VerifiedBootstrapInput::load(
                &signed,
                &genesis,
                &dir.join("operator.pub"),
                digest.into(),
                &provider,
                body.clock,
                MAX_SIGNED_ROOT_BOOTSTRAP_BYTES,
            )
        };
        let original = check("original", &body).unwrap();
        assert_eq!(original.command.canonical_body, raw);
        assert_eq!(original.verified.manifest(), &manifest);
        // Both manifests have a valid operator signature over their exact
        // altered body digest. The signed policy itself must still be valid.
        let mut wrong = body.clone();
        wrong.operator_signer_sha256[0] ^= 1;
        assert!(check("wrong-signer", &wrong).is_err());
        let mut underfunded = body;
        underfunded.max_group_bytes = underfunded.directory_budget.max_bytes;
        assert_eq!(
            check("too-small", &underfunded).err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn prepare_genesis_reserves_both_outputs_and_binds_the_full_directory_policy() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let dir = fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("meta-genesis-bundle-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let spec_path = dir.join("spec.json");
        let genesis = dir.join("genesis");
        let manifest = dir.join("manifest");
        let mut policy = spec();
        policy["max_groups"] = 8.into();
        policy["max_transfers"] = 4.into();
        let raw = serde_json::to_vec(&policy).unwrap();
        create_output(&spec_path).unwrap().write_all(&raw).unwrap();
        let prepare = |first: &Path, second: &Path| {
            run(&[
                "prepare-genesis".into(),
                spec_path.to_str().unwrap().into(),
                first.to_str().unwrap().into(),
                second.to_str().unwrap().into(),
            ])
        };

        assert!(prepare(&genesis, &genesis).is_err());
        assert!(prepare(&genesis, Path::new("relative")).is_err());
        assert!(prepare(&genesis, &dir.join("missing/manifest")).is_err());
        let alias = dir.join("alias");
        symlink(&dir, &alias).unwrap();
        assert!(prepare(&genesis, &alias.join("manifest")).is_err());
        assert!(read_local(&alias.join("spec.json"), CONFIG_MAX, false).is_err());
        fs::remove_file(&alias).unwrap();
        assert!(!genesis.exists());

        // An existing object at either destination remains untouched.
        assert_eq!(
            prepare(&genesis, &spec_path).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            prepare(&spec_path, &manifest).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&spec_path).unwrap(), raw);
        symlink(&spec_path, &manifest).unwrap();
        assert!(prepare(&genesis, &manifest).is_err());
        assert!(manifest.is_symlink());
        fs::remove_file(&manifest).unwrap();
        assert!(!genesis.exists());

        let digest = prepare(&genesis, &manifest).unwrap();
        let decoded = RootGenesisBody::decode(&fs::read(&genesis).unwrap()).unwrap();
        assert_eq!(decoded.directory_budget.max_groups, 8);
        assert_eq!(decoded.directory_budget.max_transfers, 4);
        assert_eq!(decoded.digest().unwrap(), digest);
        let unsigned = RootBootstrapManifest::decode(&fs::read(&manifest).unwrap()).unwrap();
        assert_eq!(unsigned.root_genesis_sha256, digest);
        assert_eq!(unsigned.descriptor, decoded.group);
        assert_eq!(
            prepare(&genesis, &manifest).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        for path in [genesis, manifest, spec_path] {
            assert_eq!(path.metadata().unwrap().permissions().mode() & 0o077, 0);
            fs::remove_file(path).unwrap();
        }
        fs::remove_dir(dir).unwrap();
    }
}
