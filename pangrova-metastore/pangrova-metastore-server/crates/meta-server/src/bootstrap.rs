//! Local operator-only signed root bootstrap input. No network fallback,
//! no JSON genesis body and no inferred signing key from peer certificates.
use crate::config::input::{invalid, read_local};
use meta_protocol::root::scope::GroupScopeCapacity;
use meta_protocol::{
    command::InstantValue,
    group::provision::{SignedGroupBootstrap, MAX_ROOT_GROUP_RPC_BYTES},
    root::bootstrap::{VerifiedRootBootstrap, MAX_SIGNED_ROOT_BOOTSTRAP_BYTES},
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    storage::PersistedLogId,
};
use rustls::crypto::CryptoProvider;
use std::{io, path::Path, sync::Arc};

pub struct VerifiedBootstrapInput {
    pub verified: Arc<VerifiedRootBootstrap>,
    pub command: RootGenesisCommand,
}
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Common lower bound before either signing or accepting a local bundle.
/// The state-machine preflight still accounts for the remaining recovery
/// and history rows, physical batch limits and actual local snapshot limits.
pub(crate) fn require_root_budget(body: &RootGenesisBody) -> io::Result<()> {
    let exceeded = || invalid("directory and receipt quotas exceed the root group budget");
    let capacity = GroupScopeCapacity {
        max_records: body.max_group_records,
        max_bytes: body.max_group_bytes,
        reserved_records: 0,
        reserved_bytes: 0,
        reserved_hot_receipts: 0,
    };
    let directory = &body.directory_budget;
    let receipts = &body.receipt_budget;
    let records = directory.max_directory_records().ok_or_else(exceeded)?;
    let reserved = capacity
        .admit(records, directory.max_bytes, 0)
        .map_err(|_| exceeded())?
        .ok_or_else(exceeded)?;
    reserved
        .admit(receipts.max_count, receipts.max_bytes, receipts.max_count)
        .map_err(|_| exceeded())?
        .ok_or_else(exceeded)?;
    Ok(())
}

impl VerifiedBootstrapInput {
    /// Only the trusted local deployment supplies the independently pinned
    /// operator key hash. The signed manifest and canonical command are
    /// validated against exactly that key before opening any durable group.
    pub fn load(
        manifest_file: &Path,
        genesis_file: &Path,
        operator_public_key_file: &Path,
        trusted_operator_sha256: [u8; 32],
        provider: &CryptoProvider,
        now: InstantValue,
        max_genesis_bytes: usize,
    ) -> io::Result<Self> {
        if max_genesis_bytes == 0 || max_genesis_bytes > MAX_SIGNED_ROOT_BOOTSTRAP_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "root genesis local input bound invalid",
            ));
        }
        let key: [u8; 32] = read_local(operator_public_key_file, 32, false)?
            .try_into()
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "operator raw Ed25519 key length",
                )
            })?;
        let signed = read_local(manifest_file, MAX_SIGNED_ROOT_BOOTSTRAP_BYTES, false)?;
        let verified =
            VerifiedRootBootstrap::verify(&signed, &key, trusted_operator_sha256, provider, now)
                .map_err(err)?;
        let command = RootGenesisCommand {
            canonical_body: read_local(genesis_file, max_genesis_bytes, false)?,
        };
        // body() verifies byte-for-byte canonicality against the protocol codec.
        let body = command.body().map_err(err)?;
        if body.operator_signer_sha256 != verified.signer_sha256()
            || body.digest().map_err(err)? != verified.manifest().root_genesis_sha256
            || body.group != verified.manifest().descriptor
            || body.unreleased_max_log_entries != verified.manifest().unreleased_max_log_entries
            || body.unreleased_max_log_bytes != verified.manifest().unreleased_max_log_bytes
        {
            return Err(io::Error::other(
                "root genesis differs from operator signed manifest",
            ));
        }
        require_root_budget(&body)?;
        Ok(Self {
            verified: Arc::new(verified),
            command,
        })
    }
}

/// Local operator-only signed nonroot group bootstrap input. The signed
/// manifest is decoded and verified against the configured public operator
/// pin before any target storage is opened. The exact root creation LogId is
/// an operator-supplied identity, never guessed from local configuration.
pub struct PendingTargetBootstrapInput {
    pub signed: SignedGroupBootstrap,
    pub manifest_sha256: [u8; 32],
    pub root_created: PersistedLogId,
}
impl PendingTargetBootstrapInput {
    pub fn load(
        path: &Path,
        group_id: &[u8],
        operator_pin: [u8; 32],
        root_created: PersistedLogId,
        provider: &CryptoProvider,
    ) -> io::Result<Self> {
        if root_created.index == 0 || group_id.is_empty() || operator_pin == [0; 32] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "target bootstrap explicit input required",
            ));
        }
        let raw = read_local(path, MAX_ROOT_GROUP_RPC_BYTES, false)?;
        let signed = SignedGroupBootstrap::decode(&raw).map_err(err)?;
        if signed.manifest.descriptor.group_id != group_id {
            return Err(io::Error::other(
                "signed target group differs from local placement",
            ));
        }
        signed.verify(operator_pin, provider).map_err(err)?;
        let manifest_sha256 = signed.manifest.digest().map_err(err)?;
        Ok(Self {
            signed,
            manifest_sha256,
            root_created,
        })
    }
}
