//! Canonical one-time signed root enrollment. This is a local operator
//! bootstrap input, not a committed directory record, general peer grant,
//! or runtime fallback. A durable group is never recreated from this file.

use crate::{
    command::{framed, read_frame, InstantValue},
    root::directory::{GroupDescriptor, ReplicaNode, ROOT_DIRECTORY_SCOPE},
    state::GroupPlacementIdentity,
    storage::{
        CodecError, Cursor, MembershipLimits, PersistedLogId, PersistedMembership,
        PersistedStoredMembership,
    },
};
#[cfg(feature = "bootstrap-signature")]
use sha2::{Digest, Sha256};

const DOMAIN: &[u8] = b"PANGROVA-META-ROOT-BOOTSTRAP-V1\0";
pub const MAX_SIGNED_ROOT_BOOTSTRAP_BYTES: usize = 512 * 1024;
const SIGNATURE_BYTES: usize = 64;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootBootstrapManifest {
    pub descriptor: GroupDescriptor,
    pub initializer_node_id: u64,
    pub root_genesis_sha256: [u8; 32],
    pub unreleased_max_log_entries: u64,
    pub unreleased_max_log_bytes: u64,
    pub not_before: InstantValue,
    pub expires_at: InstantValue,
}
impl RootBootstrapManifest {
    fn validate(&self) -> Result<(), CodecError> {
        self.descriptor.validate()?;
        self.not_before.validate()?;
        self.expires_at.validate()?;
        // Actual pinned OpenRaft initialize creates the first membership
        // at index 0, term default 0, and the designated initializer's ID.
        let genesis = PersistedLogId {
            term: 0,
            node_id: self.initializer_node_id,
            index: 0,
        };
        if self.root_genesis_sha256 == [0; 32]
            || self.unreleased_max_log_entries == 0
            || self.unreleased_max_log_bytes == 0
            || self.not_before >= self.expires_at
            || self.descriptor.membership_log_id != genesis
            || self.descriptor.voter_configs.len() != 1
            || self.descriptor.replica_nodes.iter().any(|node| !node.voter)
            || self.descriptor.replica_nodes.len() != self.descriptor.voter_configs[0].len()
            || !self.descriptor.voter_configs[0].contains(&self.initializer_node_id)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// This prospective descriptor's canonical revision 1 is not proof of
    /// a committed root directory cell. Only later actual typed Raft apply
    /// can establish that authority.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let descriptor = self.descriptor.encode(1)?;
        let mut out = Vec::new();
        out.extend(DOMAIN);
        framed(&mut out, ROOT_DIRECTORY_SCOPE)?;
        out.extend(self.initializer_node_id.to_be_bytes());
        out.extend(self.root_genesis_sha256);
        out.extend(self.unreleased_max_log_entries.to_be_bytes());
        out.extend(self.unreleased_max_log_bytes.to_be_bytes());
        self.not_before.append(&mut out);
        self.expires_at.append(&mut out);
        out.extend(
            u32::try_from(descriptor.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        out.extend(descriptor);
        if out
            .len()
            .checked_add(SIGNATURE_BYTES)
            .is_none_or(|n| n > MAX_SIGNED_ROOT_BOOTSTRAP_BYTES)
        {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes
            .len()
            .checked_add(SIGNATURE_BYTES)
            .is_none_or(|n| n > MAX_SIGNED_ROOT_BOOTSTRAP_BYTES)
        {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(bytes.strip_prefix(DOMAIN).ok_or(CodecError::NonCanonical)?);
        if read_frame(&mut c, ROOT_DIRECTORY_SCOPE.len())? != ROOT_DIRECTORY_SCOPE {
            return Err(CodecError::Inconsistent);
        }
        let initializer_node_id = c.u64()?;
        let root_genesis_sha256 = c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let unreleased_max_log_entries = c.u64()?;
        let unreleased_max_log_bytes = c.u64()?;
        let not_before = InstantValue::read(&mut c)?;
        let expires_at = InstantValue::read(&mut c)?;
        let n = usize::try_from(c.u32()?).map_err(|_| CodecError::Bounds)?;
        let (revision, descriptor) = GroupDescriptor::decode(c.take(n)?)?;
        c.finish()?;
        if revision != 1 {
            return Err(CodecError::Inconsistent);
        }
        let value = Self {
            descriptor,
            initializer_node_id,
            root_genesis_sha256,
            unreleased_max_log_entries,
            unreleased_max_log_bytes,
            not_before,
            expires_at,
        };
        if value.canonical_bytes()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
    fn require_time(&self, now: InstantValue) -> Result<(), CodecError> {
        now.validate()?;
        if now < self.not_before || now >= self.expires_at {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn expected_membership(
        &self,
        limits: MembershipLimits,
    ) -> Result<PersistedStoredMembership, CodecError> {
        self.validate()?;
        let value = PersistedStoredMembership {
            log_id: Some(self.descriptor.membership_log_id),
            membership: PersistedMembership {
                configs: self.descriptor.voter_configs.clone(),
                nodes: self
                    .descriptor
                    .replica_nodes
                    .iter()
                    .map(|v| (v.placement.node_id, v.peer_endpoint.clone()))
                    .collect(),
            },
        };
        value.encode(limits)?;
        Ok(value)
    }
}
/// Opaque authenticated token. Bytes alone or an ordinary decoded
/// RootBootstrapManifest cannot construct it. The caller's operator key pin
/// must come from the trusted local bootstrap configuration, never RPC data.
pub struct VerifiedRootBootstrap {
    manifest: RootBootstrapManifest,
    signer_sha256: [u8; 32],
    body_sha256: [u8; 32],
}
impl VerifiedRootBootstrap {
    pub fn manifest(&self) -> &RootBootstrapManifest {
        &self.manifest
    }
    pub fn signer_sha256(&self) -> [u8; 32] {
        self.signer_sha256
    }
    pub fn body_sha256(&self) -> [u8; 32] {
        self.body_sha256
    }
    pub fn require_current(&self, now: InstantValue) -> Result<(), CodecError> {
        self.manifest.require_time(now)
    }
    pub fn require_local(
        &self,
        placement: &GroupPlacementIdentity,
        actual_certificate_sha256: [u8; 32],
    ) -> Result<&ReplicaNode, CodecError> {
        let member = self.manifest.descriptor.require_peer(
            placement.node_id,
            placement.storage_generation,
            actual_certificate_sha256,
        )?;
        if &member.placement != placement || !member.voter {
            return Err(CodecError::Inconsistent);
        }
        Ok(member)
    }
    /// The launcher supplies its actual process enrollment, not an identity
    /// inferred from a durable group path or the TLS certificate alone.
    pub fn require_process(
        &self,
        placement: &GroupPlacementIdentity,
        actual_certificate_sha256: [u8; 32],
        actual_process_incarnation: &[u8],
    ) -> Result<&ReplicaNode, CodecError> {
        let peer = self.require_local(placement, actual_certificate_sha256)?;
        if actual_process_incarnation.is_empty()
            || peer.process_incarnation != actual_process_incarnation
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(peer)
    }
    /// Strict detached Ed25519 over exact canonical bytes, using only the
    /// already selected trusted Rustls CryptoProvider. No alternative crypto
    /// implementation, certificate issuer inference, JSON, or legacy format.
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        signed: &[u8],
        operator_key: &[u8; 32],
        trusted_operator_sha256: [u8; 32],
        provider: &rustls::crypto::CryptoProvider,
        now: InstantValue,
    ) -> Result<Self, CodecError> {
        if signed.len() > MAX_SIGNED_ROOT_BOOTSTRAP_BYTES
            || signed.len() <= SIGNATURE_BYTES
            || trusted_operator_sha256 == [0; 32]
            || <[u8; 32]>::from(Sha256::digest(operator_key)) != trusted_operator_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let (body, signature) = signed.split_at(signed.len() - SIGNATURE_BYTES);
        let manifest = RootBootstrapManifest::decode(body)?;
        manifest.require_time(now)?;
        verify_operator_signature(
            provider,
            operator_key,
            trusted_operator_sha256,
            body,
            signature,
        )?;
        Ok(Self {
            manifest,
            signer_sha256: trusted_operator_sha256,
            body_sha256: Sha256::digest(body).into(),
        })
    }
}

/// Same original pinned operator signing primitive for bootstrap and explicit
/// recovery. The trusted SHA always comes from the original configured or
/// committed root authority, never a request-selected signer.
#[cfg(feature = "bootstrap-signature")]
pub fn verify_operator_signature(
    provider: &rustls::crypto::CryptoProvider,
    operator_key: &[u8; 32],
    trusted_operator_sha256: [u8; 32],
    body: &[u8],
    signature: &[u8],
) -> Result<(), CodecError> {
    if trusted_operator_sha256 == [0; 32]
        || <[u8; 32]>::from(Sha256::digest(operator_key)) != trusted_operator_sha256
        || signature.len() != 64
    {
        return Err(CodecError::Inconsistent);
    }
    let mut matches = provider
        .signature_verification_algorithms
        .mapping
        .iter()
        .filter(|(scheme, _)| *scheme == rustls::SignatureScheme::ED25519);
    let (_, algorithms) = matches.next().ok_or(CodecError::Inconsistent)?;
    if matches.next().is_some() || algorithms.len() != 1 {
        return Err(CodecError::Inconsistent);
    }
    algorithms[0]
        .verify_signature(operator_key, body, signature)
        .map_err(|_| CodecError::Inconsistent)
}

#[cfg(test)]
pub(crate) mod tests {
    #[cfg(feature = "bootstrap-signature")]
    mod signature;
    use super::*;
    pub(crate) fn instant(t: i64) -> InstantValue {
        InstantValue {
            epoch_second: t,
            nano: 0,
        }
    }
    pub(crate) fn fixture() -> RootBootstrapManifest {
        let placement = GroupPlacementIdentity {
            cluster_incarnation: b"test-bootstrap-cluster".to_vec(),
            group_id: b"test-root-group".to_vec(),
            node_id: 7,
            storage_generation: 3,
        };
        RootBootstrapManifest {
            descriptor: GroupDescriptor {
                cluster_incarnation: placement.cluster_incarnation.clone(),
                group_id: placement.group_id.clone(),
                replica_nodes: vec![ReplicaNode {
                    placement,
                    voter: true,
                    failure_domain: "fixture-domain".into(),
                    peer_endpoint: "https://localhost:9402".into(),
                    peer_certificate_sha256: [7; 32],
                    process_incarnation: b"fixture-initial-process".to_vec(),
                }],
                voter_configs: vec![vec![7]],
                membership_log_id: PersistedLogId {
                    term: 0,
                    node_id: 7,
                    index: 0,
                },
                minimum_distinct_voter_domains: 1,
                capability_set: 1,
            },
            initializer_node_id: 7,
            root_genesis_sha256: [42; 32],
            unreleased_max_log_entries: 1024,
            unreleased_max_log_bytes: 1024 * 1024 * 1024,
            not_before: instant(100),
            expires_at: instant(200),
        }
    }

    #[test]
    fn actual_canonical_root_bootstrap_binds_full_genesis() {
        let original = fixture();
        let body = original.canonical_bytes().unwrap();
        assert_eq!(RootBootstrapManifest::decode(&body).unwrap(), original);
        let limits = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 16,
            max_nodes: 32,
            max_endpoint_bytes: 256,
            max_payload_bytes: 4096,
        };
        assert_eq!(
            original
                .expected_membership(limits)
                .unwrap()
                .log_id
                .unwrap()
                .node_id,
            7
        );
        let mut wrong = original.clone();
        wrong.descriptor.membership_log_id.node_id = 0;
        assert!(wrong.canonical_bytes().is_err());
        let mut wrong = original.clone();
        wrong.root_genesis_sha256 = [0; 32];
        assert!(wrong.canonical_bytes().is_err());
        for (entries, bytes) in [
            (0, original.unreleased_max_log_bytes),
            (original.unreleased_max_log_entries, 0),
        ] {
            let mut wrong = original.clone();
            wrong.unreleased_max_log_entries = entries;
            wrong.unreleased_max_log_bytes = bytes;
            assert!(wrong.canonical_bytes().is_err());
        }
        let mut wrong = body.clone();
        wrong.push(0);
        assert!(RootBootstrapManifest::decode(&wrong).is_err());
    }
}
