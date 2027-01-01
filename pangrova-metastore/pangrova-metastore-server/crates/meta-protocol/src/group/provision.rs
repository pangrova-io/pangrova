//! Canonical original nonroot group bootstrap and root directory qualification.
//! A pending descriptor is not an active directory GroupDescriptor. One
//! original root witness owns provisioning; one actual target physical marker
//! owns its initial membership and bootstrap apply. No ordinary scope route,
//! authority or log purge is conferred by this data alone.
use crate::{
    command::{framed, read_frame, InstantValue, MetaScopeRoute},
    root::directory::{GroupDescriptor, FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE},
    state::GroupPlacementIdentity,
    storage::{
        self, CodecError, Cursor, Kind, MembershipLimits, PersistedLogId, PersistedMembership,
        PersistedStoredMembership,
    },
};
use meta_common::digest::sha256 as sha;
pub const FEATURE_GROUP_PROVISION: u64 = FEATURE_ROOT_DIRECTORY;
pub const MAX_GROUP_BOOTSTRAP_MANIFEST: usize = 512 * 1024;
const MAX_WITNESS: usize = MAX_GROUP_BOOTSTRAP_MANIFEST + 4096;
const MAX_BODY: usize = 1024;
const MAX_ACK_PROOF: usize = 16 * 1024;
fn bad() -> CodecError {
    CodecError::Inconsistent
}
fn nz(h: [u8; 32]) -> Result<(), CodecError> {
    if h == [0; 32] {
        Err(bad())
    } else {
        Ok(())
    }
}

fn hash(c: &mut Cursor<'_>) -> Result<[u8; 32], CodecError> {
    c.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn opaque(v: &[u8]) -> Result<(), CodecError> {
    if v.is_empty() || v.len() > 128 {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
fn frame32(p: &mut Vec<u8>, v: &[u8], max: usize) -> Result<(), CodecError> {
    if v.is_empty() || v.len() > max {
        return Err(CodecError::Bounds);
    }
    p.extend(
        u32::try_from(v.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    p.extend(v);
    Ok(())
}
fn read32(c: &mut Cursor<'_>, max: usize) -> Result<Vec<u8>, CodecError> {
    let n = c.u32()? as usize;
    if n == 0 || n > max {
        return Err(CodecError::Bounds);
    }
    Ok(c.take(n)?.to_vec())
}
fn root_route(v: &MetaScopeRoute) -> Result<(), CodecError> {
    v.validate()?;
    if v.scope_id != ROOT_DIRECTORY_SCOPE {
        return Err(bad());
    }
    Ok(())
}
/// Immutable exact target local initialization body. The target has no
/// ordinary scope or root actor until subsequent real root-directory routes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupBootstrapBody {
    pub root_route: MetaScopeRoute,
    pub target_group_id: Vec<u8>,
    pub descriptor_sha256: [u8; 32],
    pub initial_membership_sha256: [u8; 32],
    pub capability_set: u64,
    pub max_group_records: u64,
    pub max_group_bytes: u64,
    pub unreleased_max_log_entries: u64,
    pub unreleased_max_log_bytes: u64,
}
impl GroupBootstrapBody {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        root_route(&self.root_route)?;
        opaque(&self.target_group_id)?;
        nz(self.descriptor_sha256)?;
        nz(self.initial_membership_sha256)?;
        if self.target_group_id == self.root_route.group_id
            || self.capability_set
                & (FEATURE_ROOT_DIRECTORY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT)
                != (FEATURE_ROOT_DIRECTORY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT)
            || [
                self.max_group_records,
                self.max_group_bytes,
                self.unreleased_max_log_entries,
                self.unreleased_max_log_bytes,
            ]
            .contains(&0)
        {
            return Err(bad());
        }
        let mut p = b"PANGROVA-META-NONROOT-BOOTSTRAP-BODY-V1\0".to_vec();
        self.root_route.append(&mut p)?;
        framed(&mut p, &self.target_group_id)?;
        p.extend(self.descriptor_sha256);
        p.extend(self.initial_membership_sha256);
        for n in [
            self.capability_set,
            self.max_group_records,
            self.max_group_bytes,
            self.unreleased_max_log_entries,
            self.unreleased_max_log_bytes,
        ] {
            p.extend(n.to_be_bytes())
        }
        if p.len() > MAX_BODY {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_BODY {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(
            raw.strip_prefix(b"PANGROVA-META-NONROOT-BOOTSTRAP-BODY-V1\0")
                .ok_or(CodecError::NonCanonical)?,
        );
        let v = Self {
            root_route: MetaScopeRoute::read(&mut c)?,
            target_group_id: read_frame(&mut c, 128)?,
            descriptor_sha256: hash(&mut c)?,
            initial_membership_sha256: hash(&mut c)?,
            capability_set: c.u64()?,
            max_group_records: c.u64()?,
            max_group_bytes: c.u64()?,
            unreleased_max_log_entries: c.u64()?,
            unreleased_max_log_bytes: c.u64()?,
        };
        c.finish()?;
        if v.canonical_bytes()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(sha(&self.canonical_bytes()?))
    }
}
/// Original operator-signed prospective descriptor. The destination physical
/// generation is NOT a signed root revision; membership0 has its actual
/// designated initializer node and exact canonical bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupBootstrapManifest {
    pub operation_id: Vec<u8>,
    pub root_membership: PersistedLogId,
    pub root_descriptor_sha256: [u8; 32],
    pub descriptor: GroupDescriptor,
    pub initializer: u64,
    pub body: GroupBootstrapBody,
    pub not_before: InstantValue,
    pub expires_at: InstantValue,
}
impl GroupBootstrapManifest {
    fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        nz(self.root_descriptor_sha256)?;
        self.descriptor.validate()?;
        self.body.canonical_bytes()?;
        self.not_before.validate()?;
        self.expires_at.validate()?;
        if self.not_before >= self.expires_at
            || self.descriptor.cluster_incarnation != self.body.root_route.cluster_incarnation
            || self.descriptor.group_id != self.body.target_group_id
            || self.descriptor.capability_set != self.body.capability_set
            || sha(&self.descriptor.encode(1)?) != self.body.descriptor_sha256
            || self.descriptor.membership_log_id
                != (PersistedLogId {
                    term: 0,
                    node_id: self.initializer,
                    index: 0,
                })
            || self.descriptor.voter_configs.len() != 1
            || self.descriptor.replica_nodes.iter().any(|n| !n.voter)
            || self.descriptor.replica_nodes.len() != self.descriptor.voter_configs[0].len()
            || !self.descriptor.voter_configs[0].contains(&self.initializer)
        {
            return Err(bad());
        }
        Ok(())
    }
    pub fn expected_membership(
        &self,
        limits: MembershipLimits,
    ) -> Result<PersistedStoredMembership, CodecError> {
        self.validate()?;
        let m = PersistedStoredMembership {
            log_id: Some(self.descriptor.membership_log_id),
            membership: PersistedMembership {
                configs: self.descriptor.voter_configs.clone(),
                nodes: self
                    .descriptor
                    .replica_nodes
                    .iter()
                    .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
                    .collect(),
            },
        };
        if sha(&m.encode(limits)?) != self.body.initial_membership_sha256 {
            return Err(bad());
        }
        Ok(m)
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = b"PANGROVA-META-NONROOT-BOOTSTRAP-MANIFEST-V1\0".to_vec();
        framed(&mut p, &self.operation_id)?;
        self.root_membership.append_payload(&mut p);
        p.extend(self.root_descriptor_sha256);
        p.extend(self.initializer.to_be_bytes());
        self.not_before.append(&mut p);
        self.expires_at.append(&mut p);
        frame32(&mut p, &self.descriptor.encode(1)?, 320 * 1024)?;
        frame32(&mut p, &self.body.canonical_bytes()?, MAX_BODY)?;
        if p.len() + 96 > MAX_GROUP_BOOTSTRAP_MANIFEST {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_GROUP_BOOTSTRAP_MANIFEST {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(
            raw.strip_prefix(b"PANGROVA-META-NONROOT-BOOTSTRAP-MANIFEST-V1\0")
                .ok_or(CodecError::NonCanonical)?,
        );
        let operation_id = read_frame(&mut c, 128)?;
        let root_membership = PersistedLogId::read_payload(&mut c)?;
        let root_descriptor_sha256 = hash(&mut c)?;
        let initializer = c.u64()?;
        let not_before = InstantValue::read(&mut c)?;
        let expires_at = InstantValue::read(&mut c)?;
        let (rev, descriptor) = GroupDescriptor::decode(&read32(&mut c, 320 * 1024)?)?;
        if rev != 1 {
            return Err(bad());
        }
        let body = GroupBootstrapBody::decode(&read32(&mut c, MAX_BODY)?)?;
        c.finish()?;
        let v = Self {
            operation_id,
            root_membership,
            root_descriptor_sha256,
            descriptor,
            initializer,
            body,
            not_before,
            expires_at,
        };
        if v.canonical_bytes()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(sha(&self.canonical_bytes()?))
    }
    pub fn require_current_root(
        &self,
        root: &MetaScopeRoute,
        root_membership: PersistedLogId,
        root_raw: &[u8],
        now: InstantValue,
    ) -> Result<(), CodecError> {
        self.validate()?;
        if &self.body.root_route != root
            || self.root_membership != root_membership
            || self.root_descriptor_sha256 != sha(root_raw)
            || now < self.not_before
            || now >= self.expires_at
        {
            return Err(bad());
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedGroupBootstrap {
    pub manifest: GroupBootstrapManifest,
    pub operator_key: [u8; 32],
    pub signature: [u8; 64],
}
impl SignedGroupBootstrap {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_ROOT_GROUP_RPC_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(raw);
        let v = Self::read(&mut c)?;
        c.finish()?;
        if v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(self.operator_key)?;
        frame32(
            p,
            &self.manifest.canonical_bytes()?,
            MAX_GROUP_BOOTSTRAP_MANIFEST,
        )?;
        p.extend(self.operator_key);
        p.extend(self.signature);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            manifest: GroupBootstrapManifest::decode(&read32(c, MAX_GROUP_BOOTSTRAP_MANIFEST)?)?,
            operator_key: hash(c)?,
            signature: c.take(64)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        pin: [u8; 32],
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<(), CodecError> {
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.operator_key,
            pin,
            &self.manifest.canonical_bytes()?,
            &self.signature,
        )
    }
}
/// Explicit bounded recovery of the same original signed pending group. A
/// refresh cannot change target identity/body/roster, or erase a prior
/// physical initialization. Only current root proof and validity can change.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupBootstrapRefresh {
    pub original_manifest_sha256: [u8; 32],
    pub created: PersistedLogId,
    pub previous_authorization_sha256: [u8; 32],
    pub current_root_route: MetaScopeRoute,
    pub current_root_membership: PersistedLogId,
    pub current_root_descriptor_sha256: [u8; 32],
    pub not_before: InstantValue,
    pub expires_at: InstantValue,
    pub operator_key: [u8; 32],
    pub signature: [u8; 64],
}
impl GroupBootstrapRefresh {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_ROOT_GROUP_RPC_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(raw);
        let v = Self::read(&mut c)?;
        c.finish()?;
        if v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }

    /// Exact bytes signed by the operator, without the key and signature.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        nz(self.original_manifest_sha256)?;
        nz(self.previous_authorization_sha256)?;
        nz(self.current_root_descriptor_sha256)?;
        root_route(&self.current_root_route)?;
        self.not_before.validate()?;
        self.expires_at.validate()?;
        if self.created.index == 0 || self.not_before >= self.expires_at {
            return Err(bad());
        }
        let mut p = b"PANGROVA-META-NONROOT-BOOTSTRAP-REFRESH-V1\0".to_vec();
        p.extend(self.original_manifest_sha256);
        self.created.append_payload(&mut p);
        p.extend(self.previous_authorization_sha256);
        self.current_root_route.append(&mut p)?;
        self.current_root_membership.append_payload(&mut p);
        p.extend(self.current_root_descriptor_sha256);
        self.not_before.append(&mut p);
        self.expires_at.append(&mut p);
        Ok(p)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(sha(&self.canonical_bytes()?))
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        frame32(p, &self.canonical_bytes()?, MAX_BODY)?;
        nz(self.operator_key)?;
        p.extend(self.operator_key);
        p.extend(self.signature);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let raw = read32(c, MAX_BODY)?;
        let mut b = Cursor::new(
            raw.strip_prefix(b"PANGROVA-META-NONROOT-BOOTSTRAP-REFRESH-V1\0")
                .ok_or(CodecError::NonCanonical)?,
        );
        let v = Self {
            original_manifest_sha256: hash(&mut b)?,
            created: PersistedLogId::read_payload(&mut b)?,
            previous_authorization_sha256: hash(&mut b)?,
            current_root_route: MetaScopeRoute::read(&mut b)?,
            current_root_membership: PersistedLogId::read_payload(&mut b)?,
            current_root_descriptor_sha256: hash(&mut b)?,
            not_before: InstantValue::read(&mut b)?,
            expires_at: InstantValue::read(&mut b)?,
            operator_key: hash(c)?,
            signature: c.take(64)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        b.finish()?;
        if v.canonical_bytes()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        pin: [u8; 32],
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<(), CodecError> {
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.operator_key,
            pin,
            &self.canonical_bytes()?,
            &self.signature,
        )
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingGroupProvision {
    pub original: SignedGroupBootstrap,
    pub created: PersistedLogId,
    pub refreshed: Option<(PersistedLogId, GroupBootstrapRefresh)>,
}
impl PendingGroupProvision {
    pub fn authorization_sha256(&self) -> Result<[u8; 32], CodecError> {
        match &self.refreshed {
            None => self.original.manifest.digest(),
            Some((_, r)) => r.digest(),
        }
    }
    pub fn expires_at(&self) -> InstantValue {
        self.refreshed
            .as_ref()
            .map_or(self.original.manifest.expires_at, |(_, r)| r.expires_at)
    }
    pub fn changed_at(&self) -> PersistedLogId {
        self.refreshed.as_ref().map_or(self.created, |(id, _)| *id)
    }
    fn require_refresh_origin(
        &self,
        next: &GroupBootstrapRefresh,
        manifest_sha256: [u8; 32],
    ) -> Result<(), CodecError> {
        let original = &self.original.manifest;
        if next.original_manifest_sha256 != manifest_sha256
            || next.created != self.created
            || next.current_root_route.cluster_incarnation
                != original.body.root_route.cluster_incarnation
            || next.current_root_route.group_id != original.body.root_route.group_id
            || next.expires_at <= original.expires_at
        {
            return Err(bad());
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.created.index == 0 {
            return Err(bad());
        }
        self.original.append(p)?;
        self.created.append_payload(p);
        match &self.refreshed {
            None => p.push(0),
            Some((at, r)) => {
                if !self.created.at_or_before(*at) || self.created.index >= at.index {
                    return Err(bad());
                }
                self.require_refresh_origin(r, self.original.manifest.digest()?)?;
                p.push(1);
                at.append_payload(p);
                r.append(p)?;
            }
        }
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            original: SignedGroupBootstrap::read(c)?,
            created: PersistedLogId::read_payload(c)?,
            refreshed: match c.u8()? {
                0 => None,
                1 => Some((
                    PersistedLogId::read_payload(c)?,
                    GroupBootstrapRefresh::read(c)?,
                )),
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    /// Check the pending authorization chain at the selected root cut. The
    /// caller verifies the operator signature against the cluster's signer.
    pub fn require_refresh(
        &self,
        next: &GroupBootstrapRefresh,
        root: &MetaScopeRoute,
        root_membership: PersistedLogId,
        root_raw: &[u8],
        now: InstantValue,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        let previous = self.authorization_sha256()?;
        // For the first refresh the previous authorization is the manifest.
        // Later refreshes retain its digest, verified by append above.
        let manifest = self
            .refreshed
            .as_ref()
            .map_or(previous, |(_, r)| r.original_manifest_sha256);
        self.require_refresh_origin(next, manifest)?;
        if next.previous_authorization_sha256 != previous
            || next.current_root_route != *root
            || next.current_root_membership != root_membership
            || next.current_root_descriptor_sha256 != sha(root_raw)
            || next.not_before > now
            || now >= next.expires_at
            || next.expires_at <= self.expires_at()
        {
            return Err(bad());
        }
        next.append(&mut Vec::new())
    }
    pub fn refresh(
        &self,
        next: GroupBootstrapRefresh,
        at: PersistedLogId,
        root: &MetaScopeRoute,
        root_membership: PersistedLogId,
        root_raw: &[u8],
        now: InstantValue,
    ) -> Result<Self, CodecError> {
        self.require_refresh(&next, root, root_membership, root_raw, now)?;
        let changed = self.changed_at();
        if !changed.at_or_before(at) || changed.index >= at.index {
            return Err(bad());
        }
        Ok(Self {
            original: self.original.clone(),
            created: self.created,
            refreshed: Some((at, next)),
        })
    }
    pub fn require_current_root(
        &self,
        root: &MetaScopeRoute,
        membership: PersistedLogId,
        raw: &[u8],
        now: InstantValue,
    ) -> Result<(), CodecError> {
        match &self.refreshed {
            None => self
                .original
                .manifest
                .require_current_root(root, membership, raw, now),
            Some((_, r)) => {
                if r.current_root_route != *root
                    || r.current_root_membership != membership
                    || r.current_root_descriptor_sha256 != sha(raw)
                    || now < r.not_before
                    || now >= r.expires_at
                {
                    Err(bad())
                } else {
                    Ok(())
                }
            }
        }
    }
}
/// Opaque local creation qualification. Production construction is limited
/// to the actual current mTLS root peer's selected pending witness, checked
/// independently against the original pinned operator signer and exact local
/// physical identity. No ordinary root descriptor or local static fallback.
#[cfg(feature = "bootstrap-signature")]
pub struct VerifiedPendingGroupBootstrap {
    pending: PendingGroupProvision,
    marker: GroupBootstrapMarker,
}
#[cfg(feature = "bootstrap-signature")]
impl VerifiedPendingGroupBootstrap {
    #[allow(clippy::too_many_arguments)]
    pub fn qualify(
        pending: PendingGroupProvision,
        root: &MetaScopeRoute,
        root_membership: PersistedLogId,
        root_raw: &[u8],
        root_applied: PersistedLogId,
        operator_pin: [u8; 32],
        provider: &rustls::crypto::CryptoProvider,
        now: InstantValue,
        placement: &GroupPlacementIdentity,
        certificate: [u8; 32],
        process: &[u8],
        limits: MembershipLimits,
    ) -> Result<Self, CodecError> {
        pending.append(&mut Vec::new())?;
        pending.original.verify(operator_pin, provider)?;
        if let Some((_, r)) = &pending.refreshed {
            r.verify(operator_pin, provider)?
        }
        pending.require_current_root(root, root_membership, root_raw, now)?;
        if !pending.changed_at().at_or_before(root_applied)
            || !root_membership.at_or_before(root_applied)
        {
            return Err(bad());
        }
        let m = &pending.original.manifest;
        let n = m.descriptor.require_peer(
            placement.node_id,
            placement.storage_generation,
            certificate,
        )?;
        if n.placement != *placement || !n.voter || n.process_incarnation != process {
            return Err(bad());
        }
        m.expected_membership(limits)?;
        let marker = GroupBootstrapMarker::from_pending(&pending)?;
        Ok(Self { pending, marker })
    }
    pub fn pending(&self) -> &PendingGroupProvision {
        &self.pending
    }
    pub fn marker(&self) -> &GroupBootstrapMarker {
        &self.marker
    }
}

/// Actual local target group's immutable precreation commitment, independently
/// verified against current original root pending proof before opening a new DB.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupBootstrapMarker {
    pub root_created: PersistedLogId,
    pub root_group_id: Vec<u8>,
    pub manifest_sha256: [u8; 32],
    pub body_sha256: [u8; 32],
    pub canonical_body: Vec<u8>,
    pub initial_membership: PersistedLogId,
    pub initial_membership_sha256: [u8; 32],
    pub unreleased_max_log_entries: u64,
    pub unreleased_max_log_bytes: u64,
    pub committed_at: Option<PersistedLogId>,
}
pub const GROUP_BOOTSTRAP_KEY: &[u8] = b"group_bootstrap_v17";
const MAX_GROUP_BOOTSTRAP_MARKER: usize = MAX_BODY + 400;
impl GroupBootstrapMarker {
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        storage::max_encoded_envelope_bytes(MAX_GROUP_BOOTSTRAP_MARKER)
    }
    pub fn from_pending(p: &PendingGroupProvision) -> Result<Self, CodecError> {
        p.append(&mut Vec::new())?;
        let m = &p.original.manifest;
        let v = Self {
            root_created: p.created,
            root_group_id: m.body.root_route.group_id.clone(),
            manifest_sha256: m.digest()?,
            body_sha256: m.body.digest()?,
            canonical_body: m.body.canonical_bytes()?,
            initial_membership: m.descriptor.membership_log_id,
            initial_membership_sha256: m.body.initial_membership_sha256,
            unreleased_max_log_entries: m.body.unreleased_max_log_entries,
            unreleased_max_log_bytes: m.body.unreleased_max_log_bytes,
            committed_at: None,
        };
        v.encode()?;
        Ok(v)
    }
    pub fn body(&self) -> Result<GroupBootstrapBody, CodecError> {
        let b = GroupBootstrapBody::decode(&self.canonical_body)?;
        if b.digest()? != self.body_sha256
            || b.root_route.group_id != self.root_group_id
            || b.initial_membership_sha256 != self.initial_membership_sha256
            || b.unreleased_max_log_entries != self.unreleased_max_log_entries
            || b.unreleased_max_log_bytes != self.unreleased_max_log_bytes
        {
            return Err(bad());
        }
        Ok(b)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.body()?;
        opaque(&self.root_group_id)?;
        for h in [
            self.manifest_sha256,
            self.body_sha256,
            self.initial_membership_sha256,
        ] {
            nz(h)?
        }
        if self.root_created.index == 0
            || self.initial_membership.term != 0
            || self.initial_membership.index != 0
            || self.unreleased_max_log_entries == 0
            || self.unreleased_max_log_bytes == 0
            || self
                .committed_at
                .is_some_and(|v| v.index == 0 || !self.initial_membership.at_or_before(v))
        {
            return Err(bad());
        }
        let mut p = Vec::new();
        self.root_created.append_payload(&mut p);
        framed(&mut p, &self.root_group_id)?;
        p.extend(self.manifest_sha256);
        p.extend(self.body_sha256);
        frame32(&mut p, &self.canonical_body, MAX_BODY)?;
        self.initial_membership.append_payload(&mut p);
        p.extend(self.initial_membership_sha256);
        p.extend(self.unreleased_max_log_entries.to_be_bytes());
        p.extend(self.unreleased_max_log_bytes.to_be_bytes());
        match self.committed_at {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                v.append_payload(&mut p)
            }
        }
        storage::encode(
            Kind::GroupBootstrapMarker,
            self.committed_at.map_or(0, |v| v.index),
            FEATURE_GROUP_PROVISION,
            &p,
            MAX_GROUP_BOOTSTRAP_MARKER,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::GroupBootstrapMarker,
            raw,
            FEATURE_GROUP_PROVISION,
            MAX_GROUP_BOOTSTRAP_MARKER,
        )?;
        if f != FEATURE_GROUP_PROVISION {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            root_created: PersistedLogId::read_payload(&mut c)?,
            root_group_id: read_frame(&mut c, 128)?,
            manifest_sha256: hash(&mut c)?,
            body_sha256: hash(&mut c)?,
            canonical_body: read32(&mut c, MAX_BODY)?,
            initial_membership: PersistedLogId::read_payload(&mut c)?,
            initial_membership_sha256: hash(&mut c)?,
            unreleased_max_log_entries: c.u64()?,
            unreleased_max_log_bytes: c.u64()?,
            committed_at: match c.u8()? {
                0 => None,
                1 => Some(PersistedLogId::read_payload(&mut c)?),
                _ => return Err(CodecError::Kind),
            },
        };
        c.finish()?;
        if rev != v.committed_at.map_or(0, |x| x.index) || v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn require_initial_membership(
        &self,
        m: &PersistedStoredMembership,
        limits: MembershipLimits,
    ) -> Result<(), CodecError> {
        if m.log_id != Some(self.initial_membership)
            || sha(&m.encode(limits)?) != self.initial_membership_sha256
        {
            return Err(bad());
        }
        Ok(())
    }
    pub fn committed(
        &self,
        at: PersistedLogId,
        body: &GroupBootstrapBody,
        m: &PersistedStoredMembership,
        limits: MembershipLimits,
    ) -> Result<Self, CodecError> {
        self.require_initial_membership(m, limits)?;
        if self.committed_at.is_some()
            || body.canonical_bytes() != Ok(self.canonical_body.clone())
            || at.index == 0
            || !self.initial_membership.at_or_before(at)
        {
            return Err(bad());
        }
        let v = Self {
            committed_at: Some(at),
            ..self.clone()
        };
        v.encode()?;
        Ok(v)
    }
}
/// Acks originate only from the real mTLS peer collector, never a public
/// caller. They bind actual durable target membership and bootstrap apply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupBootstrapAck {
    pub placement: GroupPlacementIdentity,
    pub process_incarnation: Vec<u8>,
    pub certificate_sha256: [u8; 32],
    pub root_created: PersistedLogId,
    pub authorization_sha256: [u8; 32],
    pub manifest_sha256: [u8; 32],
    pub body_sha256: [u8; 32],
    pub initial_membership: PersistedLogId,
    pub initial_membership_sha256: [u8; 32],
    pub committed_at: PersistedLogId,
    pub applied: PersistedLogId,
}
impl GroupBootstrapAck {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.process_incarnation)?;
        for h in [
            self.certificate_sha256,
            self.authorization_sha256,
            self.manifest_sha256,
            self.body_sha256,
            self.initial_membership_sha256,
        ] {
            nz(h)?
        }
        if self.root_created.index == 0
            || self.initial_membership.term != 0
            || self.initial_membership.index != 0
            || self.committed_at.index == 0
            || !self.initial_membership.at_or_before(self.committed_at)
            || !self.committed_at.at_or_before(self.applied)
        {
            return Err(bad());
        }
        frame32(p, &self.placement.encode()?, 512)?;
        framed(p, &self.process_incarnation)?;
        p.extend(self.certificate_sha256);
        self.root_created.append_payload(p);
        p.extend(self.authorization_sha256);
        p.extend(self.manifest_sha256);
        p.extend(self.body_sha256);
        self.initial_membership.append_payload(p);
        p.extend(self.initial_membership_sha256);
        self.committed_at.append_payload(p);
        self.applied.append_payload(p);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            placement: GroupPlacementIdentity::decode(&read32(c, 512)?)?,
            process_incarnation: read_frame(c, 128)?,
            certificate_sha256: hash(c)?,
            root_created: PersistedLogId::read_payload(c)?,
            authorization_sha256: hash(c)?,
            manifest_sha256: hash(c)?,
            body_sha256: hash(c)?,
            initial_membership: PersistedLogId::read_payload(c)?,
            initial_membership_sha256: hash(c)?,
            committed_at: PersistedLogId::read_payload(c)?,
            applied: PersistedLogId::read_payload(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupActivationProof {
    pub root_created: PersistedLogId,
    pub authorization_sha256: [u8; 32],
    pub committed_at: PersistedLogId,
    pub acks: Vec<GroupBootstrapAck>,
}
impl GroupActivationProof {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        nz(self.authorization_sha256)?;
        if self.root_created.index == 0
            || self.committed_at.index == 0
            || ![1usize, 3, 5].contains(&self.acks.len())
            || self
                .acks
                .windows(2)
                .any(|w| w[0].placement.node_id >= w[1].placement.node_id)
        {
            return Err(bad());
        }
        let mut p = b"PANGROVA-META-NONROOT-BOOTSTRAP-ALL-VOTERS-V1\0".to_vec();
        self.root_created.append_payload(&mut p);
        p.extend(self.authorization_sha256);
        self.committed_at.append_payload(&mut p);
        p.push(self.acks.len() as u8);
        for a in &self.acks {
            a.append(&mut p)?;
            if a.root_created != self.root_created
                || a.authorization_sha256 != self.authorization_sha256
                || a.committed_at != self.committed_at
            {
                return Err(bad());
            }
        }
        if p.len() > MAX_ACK_PROOF {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_ACK_PROOF {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(
            raw.strip_prefix(b"PANGROVA-META-NONROOT-BOOTSTRAP-ALL-VOTERS-V1\0")
                .ok_or(CodecError::NonCanonical)?,
        );
        let root_created = PersistedLogId::read_payload(&mut c)?;
        let authorization_sha256 = hash(&mut c)?;
        let committed_at = PersistedLogId::read_payload(&mut c)?;
        let n = c.u8()? as usize;
        if ![1, 3, 5].contains(&n) {
            return Err(bad());
        }
        let mut acks = Vec::with_capacity(n);
        for _ in 0..n {
            acks.push(GroupBootstrapAck::read(&mut c)?)
        }
        c.finish()?;
        let v = Self {
            root_created,
            authorization_sha256,
            committed_at,
            acks,
        };
        if v.canonical_bytes()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(sha(&self.canonical_bytes()?))
    }
    pub fn require(&self, p: &PendingGroupProvision) -> Result<(), CodecError> {
        self.canonical_bytes()?;
        let m = &p.original.manifest;
        if self.root_created != p.created
            || self.authorization_sha256 != p.authorization_sha256()?
            || self.acks.len() != m.descriptor.replica_nodes.len()
        {
            return Err(bad());
        }
        for (node, a) in m.descriptor.replica_nodes.iter().zip(&self.acks) {
            if !node.voter
                || a.placement != node.placement
                || a.process_incarnation != node.process_incarnation
                || a.certificate_sha256 != node.peer_certificate_sha256
                || a.manifest_sha256 != m.digest()?
                || a.body_sha256 != m.body.digest()?
                || a.initial_membership != m.descriptor.membership_log_id
                || a.initial_membership_sha256 != m.body.initial_membership_sha256
            {
                return Err(bad());
            }
        }
        Ok(())
    }
}
/// One compact permanent proof per current active target group, while the
/// original active GroupDescriptor remains the sole directory authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualifiedGroupProvision {
    pub group_id: Vec<u8>,
    pub created: PersistedLogId,
    pub activated: PersistedLogId,
    pub initial_membership: PersistedLogId,
    pub bootstrap_committed: PersistedLogId,
    pub manifest_sha256: [u8; 32],
    pub body_sha256: [u8; 32],
    pub descriptor_sha256: [u8; 32],
    pub proof_sha256: [u8; 32],
}
impl QualifiedGroupProvision {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.group_id)?;
        for h in [
            self.manifest_sha256,
            self.body_sha256,
            self.descriptor_sha256,
            self.proof_sha256,
        ] {
            nz(h)?
        }
        if self.created.index == 0
            || !self.created.at_or_before(self.activated)
            || self.created.index >= self.activated.index
            || self.initial_membership.term != 0
            || self.initial_membership.index != 0
            || self.bootstrap_committed.index == 0
            || !self
                .initial_membership
                .at_or_before(self.bootstrap_committed)
        {
            return Err(bad());
        }
        framed(p, &self.group_id)?;
        for id in [
            self.created,
            self.activated,
            self.initial_membership,
            self.bootstrap_committed,
        ] {
            id.append_payload(p)
        }
        p.extend(self.manifest_sha256);
        p.extend(self.body_sha256);
        p.extend(self.descriptor_sha256);
        p.extend(self.proof_sha256);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            group_id: read_frame(c, 128)?,
            created: PersistedLogId::read_payload(c)?,
            activated: PersistedLogId::read_payload(c)?,
            initial_membership: PersistedLogId::read_payload(c)?,
            bootstrap_committed: PersistedLogId::read_payload(c)?,
            manifest_sha256: hash(c)?,
            body_sha256: hash(c)?,
            descriptor_sha256: hash(c)?,
            proof_sha256: hash(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_local_marker(&self, marker: &GroupBootstrapMarker) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        let body = marker.body()?;
        if body.target_group_id != self.group_id
            || marker.root_created != self.created
            || marker.manifest_sha256 != self.manifest_sha256
            || marker.body_sha256 != self.body_sha256
            || marker.initial_membership != self.initial_membership
            || marker.committed_at != Some(self.bootstrap_committed)
        {
            return Err(bad());
        }
        Ok(())
    }
    /// Activation first publishes the descriptor in the root log. Its content digest
    /// intentionally excludes the record revision and cannot establish this bound.
    pub fn require_descriptor_record(
        &self,
        revision: u64,
        descriptor: &GroupDescriptor,
        root_applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        if revision < self.activated.index || revision > root_applied.index {
            return Err(bad());
        }
        self.require_descriptor(descriptor, root_applied)
    }
    pub fn require_descriptor(
        &self,
        descriptor: &GroupDescriptor,
        root_applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.group_id != descriptor.group_id
            || !self.activated.at_or_before(root_applied)
            || self.initial_membership != descriptor.membership_log_id
            || self.descriptor_sha256 != sha(&descriptor.encode(1)?)
        {
            return Err(bad());
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GroupProvisionWitness {
    Pending(PendingGroupProvision),
    Qualified(QualifiedGroupProvision),
}
impl GroupProvisionWitness {
    pub fn group_id(&self) -> &[u8] {
        match self {
            Self::Pending(p) => &p.original.manifest.descriptor.group_id,
            Self::Qualified(q) => &q.group_id,
        }
    }
    pub fn revision(&self) -> PersistedLogId {
        match self {
            Self::Pending(p) => p.changed_at(),
            Self::Qualified(q) => q.activated,
        }
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        match self {
            Self::Pending(v) => {
                p.push(1);
                v.append(&mut p)?
            }
            Self::Qualified(v) => {
                p.push(2);
                v.append(&mut p)?
            }
        }
        storage::encode(
            Kind::GroupProvisionWitness,
            self.revision().index,
            FEATURE_GROUP_PROVISION,
            &p,
            MAX_WITNESS,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::GroupProvisionWitness,
            raw,
            FEATURE_GROUP_PROVISION,
            MAX_WITNESS,
        )?;
        if f != FEATURE_GROUP_PROVISION {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = match c.u8()? {
            1 => Self::Pending(PendingGroupProvision::read(&mut c)?),
            2 => Self::Qualified(QualifiedGroupProvision::read(&mut c)?),
            _ => return Err(CodecError::Kind),
        };
        c.finish()?;
        if rev != v.revision().index || v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn qualify(
        p: &PendingGroupProvision,
        proof: &GroupActivationProof,
        at: PersistedLogId,
    ) -> Result<(Self, GroupDescriptor), CodecError> {
        proof.require(p)?;
        if !p.changed_at().at_or_before(at) || p.changed_at().index >= at.index {
            return Err(bad());
        }
        let d = p.original.manifest.descriptor.clone();
        let q = QualifiedGroupProvision {
            group_id: d.group_id.clone(),
            created: p.created,
            activated: at,
            initial_membership: d.membership_log_id,
            bootstrap_committed: proof.committed_at,
            manifest_sha256: p.original.manifest.digest()?,
            body_sha256: p.original.manifest.body.digest()?,
            descriptor_sha256: sha(&d.encode(1)?),
            proof_sha256: proof.digest()?,
        };
        q.require_descriptor(&d, at)?;
        Ok((Self::Qualified(q), d))
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        storage::max_encoded_envelope_bytes(MAX_WITNESS)
    }
    /// Future occupancy held by this pending group. A refresh replaces only the
    /// fixed-width current signature record and never changes the original route
    /// identifiers; activation adds exactly one descriptor and compact witness.
    pub fn reserved_bytes(
        generation: u64,
        pending: &PendingGroupProvision,
    ) -> Result<u64, CodecError> {
        let id = &pending.original.manifest.descriptor.group_id;
        let key = group_provision_key(generation, id)?.len();
        let current = Self::Pending(pending.clone()).encode()?.len();
        let initial = Self::Pending(PendingGroupProvision {
            original: pending.original.clone(),
            created: pending.created,
            refreshed: None,
        })
        .encode()?
        .len();
        let mut route = Vec::new();
        pending
            .original
            .manifest
            .body
            .root_route
            .append(&mut route)?;
        let refresh_body = b"PANGROVA-META-NONROOT-BOOTSTRAP-REFRESH-V1\0"
            .len()
            .checked_add(32 + 24 + 32 + 24 + 32 + 24)
            .and_then(|n| n.checked_add(route.len()))
            .ok_or(CodecError::Bounds)?;
        let refreshed = initial
            .checked_add(24 + 4 + 32 + 64)
            .and_then(|n| n.checked_add(refresh_body))
            .ok_or(CodecError::Bounds)?;
        let qualified = storage::max_encoded_envelope_bytes(1 + 2 + id.len() + 4 * 24 + 4 * 32)?;
        let active = qualified
            .checked_add(crate::root::directory::group_key(generation, id)?.len())
            .and_then(|n| n.checked_add(pending.original.manifest.descriptor.encode(1).ok()?.len()))
            .ok_or(CodecError::Bounds)?;
        let future = refreshed.max(active);
        let total = key.checked_add(future).ok_or(CodecError::Bounds)?;
        let occupied = key.checked_add(current).ok_or(CodecError::Bounds)?;
        u64::try_from(total.checked_sub(occupied).ok_or(CodecError::Bounds)?)
            .map_err(|_| CodecError::Bounds)
    }
}
fn group_provision_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut key = crate::state::generation_prefix(generation)?;
    key.extend([52, 1]);
    framed(&mut key, ROOT_DIRECTORY_SCOPE)?;
    Ok(key)
}
pub fn group_provision_key(generation: u64, group: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(group)?;
    let mut key = group_provision_prefix(generation)?;
    framed(&mut key, group)?;
    Ok(key)
}
pub fn group_provision_range(generation: u64) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let lo = group_provision_prefix(generation)?;
    let hi = crate::state::prefix_upper_bound(&lo)?;
    Ok((lo, hi))
}

#[cfg(test)]
mod tests {
    #[test]
    fn exact_group_provision_range_uses_same_key_prefix() {
        let (lo, hi) = super::group_provision_range(1).unwrap();
        for id in [b"a".as_slice(), b"zz", &[255u8][..]] {
            let k = super::group_provision_key(1, id).unwrap();
            assert!(lo < k && k < hi)
        }
        assert!(super::group_provision_key(2, b"a").unwrap() > hi);
    }
    use super::*;
    use crate::root::directory::ReplicaNode;
    pub(super) fn t(s: i64) -> InstantValue {
        InstantValue {
            epoch_second: s,
            nano: 0,
        }
    }
    fn id(term: u64, node_id: u64, index: u64) -> PersistedLogId {
        PersistedLogId {
            term,
            node_id,
            index,
        }
    }
    pub(super) fn limits() -> MembershipLimits {
        MembershipLimits {
            max_configs: 2,
            max_voters_per_config: 5,
            max_nodes: 5,
            max_endpoint_bytes: 128,
            max_payload_bytes: 4096,
        }
    }
    fn descriptor(group: &[u8], ids: &[u64], initializer: u64) -> GroupDescriptor {
        GroupDescriptor {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: group.to_vec(),
            replica_nodes: ids
                .iter()
                .map(|&n| ReplicaNode {
                    placement: GroupPlacementIdentity {
                        cluster_incarnation: b"cluster".to_vec(),
                        group_id: group.to_vec(),
                        node_id: n,
                        storage_generation: n + 10,
                    },
                    voter: true,
                    failure_domain: format!("rack-{n}"),
                    peer_endpoint: format!("https://localhost:{}", 9000 + n),
                    peer_certificate_sha256: [n as u8; 32],
                    process_incarnation: format!("process-{n}").into_bytes(),
                })
                .collect(),
            voter_configs: vec![ids.to_vec()],
            membership_log_id: id(0, initializer, 0),
            minimum_distinct_voter_domains: ids.len() as u8,
            capability_set: FEATURE_ROOT_DIRECTORY | 1 | 8 | 128,
        }
    }
    pub(super) fn fixture() -> (GroupDescriptor, PendingGroupProvision) {
        let root = descriptor(b"root", &[1, 2, 3], 1);
        let target = descriptor(b"data", &[7, 8, 9], 7);
        let root_route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 2,
            authority_epoch: 1,
        };
        let initial = PersistedStoredMembership {
            log_id: Some(target.membership_log_id),
            membership: PersistedMembership {
                configs: target.voter_configs.clone(),
                nodes: target
                    .replica_nodes
                    .iter()
                    .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
                    .collect(),
            },
        };
        let body = GroupBootstrapBody {
            root_route,
            target_group_id: target.group_id.clone(),
            descriptor_sha256: sha(&target.encode(1).unwrap()),
            initial_membership_sha256: sha(&initial.encode(limits()).unwrap()),
            capability_set: target.capability_set,
            max_group_records: 2048,
            max_group_bytes: 16 * 1024 * 1024,
            unreleased_max_log_entries: 128,
            unreleased_max_log_bytes: 32 * 1024 * 1024,
        };
        let manifest = GroupBootstrapManifest {
            operation_id: b"provision-data".to_vec(),
            root_membership: root.membership_log_id,
            root_descriptor_sha256: sha(&root.encode(2).unwrap()),
            descriptor: target,
            initializer: 7,
            body,
            not_before: t(10),
            expires_at: t(20),
        };
        (
            root,
            PendingGroupProvision {
                original: SignedGroupBootstrap {
                    manifest,
                    operator_key: [44; 32],
                    signature: [45; 64],
                },
                created: id(3, 1, 17),
                refreshed: None,
            },
        )
    }
    fn proof(p: &PendingGroupProvision) -> GroupActivationProof {
        let m = &p.original.manifest;
        let committed_at = id(1, 7, 2);
        GroupActivationProof {
            root_created: p.created,
            authorization_sha256: p.authorization_sha256().unwrap(),
            committed_at,
            acks: m
                .descriptor
                .replica_nodes
                .iter()
                .map(|n| GroupBootstrapAck {
                    placement: n.placement.clone(),
                    process_incarnation: n.process_incarnation.clone(),
                    certificate_sha256: n.peer_certificate_sha256,
                    root_created: p.created,
                    authorization_sha256: p.authorization_sha256().unwrap(),
                    manifest_sha256: m.digest().unwrap(),
                    body_sha256: m.body.digest().unwrap(),
                    initial_membership: m.descriptor.membership_log_id,
                    initial_membership_sha256: m.body.initial_membership_sha256,
                    committed_at,
                    applied: id(1, 7, 3),
                })
                .collect(),
        }
    }
    #[test]
    fn exact_nonroot_signed_body_marker_and_all_voter_proof() {
        let (root, p) = fixture();
        let m = &p.original.manifest;
        let raw = m.canonical_bytes().unwrap();
        assert_eq!(GroupBootstrapManifest::decode(&raw).unwrap(), *m);
        let mut badraw = raw.clone();
        badraw.push(0);
        assert!(GroupBootstrapManifest::decode(&badraw).is_err());
        let body = m.body.canonical_bytes().unwrap();
        assert_eq!(GroupBootstrapBody::decode(&body).unwrap(), m.body);
        let root_raw = root.encode(2).unwrap();
        assert!(m
            .require_current_root(&m.body.root_route, root.membership_log_id, &root_raw, t(19))
            .is_ok());
        assert!(m
            .require_current_root(&m.body.root_route, root.membership_log_id, &root_raw, t(20))
            .is_err());
        let mut foreign = m.body.root_route.clone();
        foreign.group_id = b"foreign".to_vec();
        assert!(m
            .require_current_root(&foreign, root.membership_log_id, &root_raw, t(19))
            .is_err());
        let membership = m.expected_membership(limits()).unwrap();
        assert_eq!(membership.log_id, Some(id(0, 7, 0)));
        let marker = GroupBootstrapMarker::from_pending(&p).unwrap();
        assert_eq!(
            GroupBootstrapMarker::decode(&marker.encode().unwrap()).unwrap(),
            marker
        );
        let mut wrong = membership.clone();
        wrong.log_id = Some(id(0, 8, 0));
        assert!(marker.require_initial_membership(&wrong, limits()).is_err());
        let committed = marker
            .committed(id(1, 7, 2), &m.body, &membership, limits())
            .unwrap();
        assert_eq!(committed.committed_at, Some(id(1, 7, 2)));
        assert!(committed
            .committed(id(1, 7, 3), &m.body, &membership, limits())
            .is_err());
        let pr = proof(&p);
        assert_eq!(
            GroupActivationProof::decode(&pr.canonical_bytes().unwrap()).unwrap(),
            pr
        );
        let witness = GroupProvisionWitness::Pending(p.clone());
        assert!(GroupProvisionWitness::reserved_bytes(1, &p).unwrap() > 0);
        assert_eq!(
            GroupProvisionWitness::decode(&witness.encode().unwrap()).unwrap(),
            witness
        );
        let (q, d) = GroupProvisionWitness::qualify(&p, &pr, id(3, 1, 22)).unwrap();
        assert_eq!(d, m.descriptor);
        assert_eq!(
            GroupProvisionWitness::decode(&q.encode().unwrap()).unwrap(),
            q
        );
        assert!(q.encode().unwrap().len() < witness.encode().unwrap().len());
        assert_eq!(group_provision_key(1, b"data").unwrap()[9], 52);
    }
    #[test]
    fn qualified_descriptor_revision_is_bounded_by_activation_and_the_root_cut() {
        let (_, pending) = fixture();
        let activation = id(3, 1, 22);
        let (witness, descriptor) =
            GroupProvisionWitness::qualify(&pending, &proof(&pending), activation).unwrap();
        use crate::root::directory::{
            group_key, validate_directory_relative_record, DirectoryRelativeValue,
        };
        // Exercise both snapshot record directions, with the same bytes as the peer read.
        let key = group_provision_key(1, &descriptor.group_id).unwrap();
        let row = validate_directory_relative_record(false, &key[9..], &witness.encode().unwrap())
            .unwrap();
        let DirectoryRelativeValue::GroupProvision(GroupProvisionWitness::Qualified(q)) = row.value
        else {
            panic!("expected activation");
        };
        let key = group_key(1, &descriptor.group_id).unwrap();
        let applied = id(3, 1, 23);
        // All four records have identical signed contents. Only the envelope differs.
        for (revision, accepted) in [(21, false), (22, true), (23, true), (24, false)] {
            let raw = descriptor.encode(revision).unwrap();
            let row = validate_directory_relative_record(false, &key[9..], &raw).unwrap();
            let DirectoryRelativeValue::Group(decoded) = row.value else {
                panic!("expected group")
            };
            assert_eq!(row.revision, revision);
            assert_eq!(
                q.require_descriptor_record(row.revision, &decoded, applied)
                    .is_ok(),
                accepted
            );
        }
        // The index range alone cannot replace the full activation log identity.
        assert!(q
            .require_descriptor_record(22, &descriptor, id(3, 2, 22))
            .is_err());
    }
    #[test]
    fn wrong_current_voter_or_root_pending_never_qualifies() {
        let (_, p) = fixture();
        let pr = proof(&p);
        for change in 0..8 {
            let mut x = pr.clone();
            match change {
                0 => {
                    x.acks.pop();
                }
                1 => x.acks[0].placement.storage_generation += 1,
                2 => x.acks[0].process_incarnation.push(0),
                3 => x.acks[0].certificate_sha256[0] ^= 1,
                4 => x.acks[0].initial_membership.node_id = 8,
                5 => x.acks[0].body_sha256[0] ^= 1,
                6 => x.acks[0].root_created = id(3, 1, 18),
                _ => x.acks[0].applied = id(1, 8, 2),
            }
            assert!(x.require(&p).is_err(), "change {change}")
        }
    }
    #[test]
    fn refresh_preflight_and_apply_bind_original_and_previous_authorization() {
        let (root, pending) = fixture();
        let raw = root.encode(2).unwrap();
        let route = &pending.original.manifest.body.root_route;
        let membership = root.membership_log_id;
        let manifest = pending.original.manifest.digest().unwrap();
        let first = GroupBootstrapRefresh {
            original_manifest_sha256: manifest,
            created: pending.created,
            previous_authorization_sha256: manifest,
            current_root_route: route.clone(),
            current_root_membership: membership,
            current_root_descriptor_sha256: sha(&raw),
            not_before: t(20),
            expires_at: t(30),
            operator_key: pending.original.operator_key,
            signature: [46; 64],
        };
        pending
            .require_refresh(&first, route, membership, &raw, t(20))
            .unwrap();
        let changed = id(3, 1, 18);
        let renewed = pending
            .refresh(first.clone(), changed, route, membership, &raw, t(20))
            .unwrap();
        let second = GroupBootstrapRefresh {
            previous_authorization_sha256: first.digest().unwrap(),
            not_before: t(21),
            expires_at: t(40),
            ..first
        };
        let at = id(4, 1, 19);
        let check = |next: &GroupBootstrapRefresh, now| {
            renewed.require_refresh(next, route, membership, &raw, now)
        };
        let apply = |next: &GroupBootstrapRefresh, now| {
            renewed.refresh(next.clone(), at, route, membership, &raw, now)
        };
        check(&second, t(21)).unwrap();
        let twice = apply(&second, t(21)).unwrap();
        assert_eq!(twice.original, pending.original);
        assert_eq!(
            twice.authorization_sha256().unwrap(),
            second.digest().unwrap()
        );
        let reject = |next: &GroupBootstrapRefresh, now| {
            assert!(check(next, now).is_err());
            assert!(apply(next, now).is_err());
        };
        let mut wrong = second.clone();
        wrong.original_manifest_sha256 = second.previous_authorization_sha256;
        reject(&wrong, t(21));
        reject(
            &GroupBootstrapRefresh {
                previous_authorization_sha256: manifest,
                ..second.clone()
            },
            t(21),
        );
        reject(
            &GroupBootstrapRefresh {
                created: id(3, 2, pending.created.index),
                ..second.clone()
            },
            t(21),
        );
        reject(
            &GroupBootstrapRefresh {
                expires_at: renewed.expires_at(),
                ..second.clone()
            },
            t(21),
        );
        reject(&second, t(20));
        reject(&second, t(40));
        // The committed log ID is known only at apply.
        for invalid in [changed, id(2, 1, 19)] {
            assert!(renewed
                .refresh(second.clone(), invalid, route, membership, &raw, t(21))
                .is_err());
        }
    }
    #[test]
    fn original_receipts_bind_each_action_and_classify_conflict_separately() {
        let (_, pending) = fixture();
        let m = &pending.original.manifest;
        let manifest = m.digest().unwrap();
        let group_id = m.descriptor.group_id.clone();
        let refresh = GroupBootstrapRefresh {
            original_manifest_sha256: manifest,
            created: pending.created,
            previous_authorization_sha256: manifest,
            current_root_route: m.body.root_route.clone(),
            current_root_membership: m.root_membership,
            current_root_descriptor_sha256: m.root_descriptor_sha256,
            not_before: t(20),
            expires_at: t(30),
            operator_key: pending.original.operator_key,
            signature: [46; 64],
        };
        let activation = proof(&pending);
        let cases = [
            (
                RootGroupAction::Provision(pending.original.clone()),
                RootGroupOutcome::Provisioned,
                manifest,
                pending.created,
            ),
            (
                RootGroupAction::Refresh {
                    group_id: group_id.clone(),
                    authorization: refresh.clone(),
                },
                RootGroupOutcome::Refreshed,
                refresh.digest().unwrap(),
                id(4, 1, 20),
            ),
            (
                RootGroupAction::Activate {
                    group_id: group_id.clone(),
                    proof: activation.clone(),
                },
                RootGroupOutcome::Activated,
                activation.digest().unwrap(),
                id(4, 1, 21),
            ),
        ];
        for (action, outcome, commitment_sha256, changed) in cases {
            let intent = RootGroupIntent {
                operation_id: m.operation_id.clone(),
                administrator_certificate: [11; 32],
                administrator_revision: 1,
                absolute_deadline: t(25),
                action,
            };
            let digest = intent.digest().unwrap();
            let receipt = RootGroupReceipt {
                operation_id: intent.operation_id.clone(),
                intent_sha256: digest,
                absolute_deadline: intent.absolute_deadline,
                group_id: group_id.clone(),
                created: pending.created,
                changed,
                commitment_sha256,
                outcome,
            };
            // Every altered receipt below is canonical in isolation.
            let replay = |value: RootGroupReceipt, applied| {
                let bytes = value.encode(512).unwrap();
                RootGroupReceipt::decode(&bytes, 512)
                    .unwrap()
                    .matches_original(&intent, digest, applied)
            };
            assert_eq!(replay(receipt.clone(), changed), Ok(true));
            assert_eq!(replay(receipt.clone(), id(5, 2, 23)), Ok(true));
            let other = RootGroupIntent {
                administrator_revision: 2,
                ..intent.clone()
            };
            assert_eq!(
                receipt.matches_original(&other, other.digest().unwrap(), changed),
                Ok(false)
            );
            assert!(replay(receipt.clone(), id(changed.term, 2, changed.index)).is_err());
            assert!(replay(receipt.clone(), id(2, 1, 24)).is_err());
            let altered = RootGroupReceipt {
                commitment_sha256: [99; 32],
                ..receipt.clone()
            };
            assert!(replay(altered, changed).is_err());
            assert!(replay(
                RootGroupReceipt {
                    absolute_deadline: t(26),
                    ..receipt.clone()
                },
                changed
            )
            .is_err());
            assert!(replay(
                RootGroupReceipt {
                    group_id: b"other".to_vec(),
                    ..receipt.clone()
                },
                changed
            )
            .is_err());
            if outcome != RootGroupOutcome::Provisioned {
                let substituted = id(3, 2, pending.created.index);
                assert!(replay(
                    RootGroupReceipt {
                        created: substituted,
                        ..receipt.clone()
                    },
                    changed
                )
                .is_err());
                let other = if outcome == RootGroupOutcome::Refreshed {
                    RootGroupOutcome::Activated
                } else {
                    RootGroupOutcome::Refreshed
                };
                assert!(replay(
                    RootGroupReceipt {
                        outcome: other,
                        ..receipt
                    },
                    changed
                )
                .is_err());
            }
        }
    }
    #[test]
    fn refresh_is_same_original_physical_group_and_new_root_current_cut() {
        let (root, p) = fixture();
        let raw = root.encode(2).unwrap();
        let r = GroupBootstrapRefresh {
            original_manifest_sha256: p.original.manifest.digest().unwrap(),
            created: p.created,
            previous_authorization_sha256: p.authorization_sha256().unwrap(),
            current_root_route: p.original.manifest.body.root_route.clone(),
            current_root_membership: root.membership_log_id,
            current_root_descriptor_sha256: sha(&raw),
            not_before: t(20),
            expires_at: t(30),
            operator_key: p.original.operator_key,
            signature: [46; 64],
        };
        let next = p
            .refresh(
                r.clone(),
                id(3, 1, 18),
                &r.current_root_route,
                root.membership_log_id,
                &raw,
                t(21),
            )
            .unwrap();
        assert_eq!(p.original, next.original);
        assert_eq!(p.created, next.created);
        assert_eq!(
            GroupBootstrapMarker::from_pending(&p).unwrap(),
            GroupBootstrapMarker::from_pending(&next).unwrap()
        );
        assert!(next
            .require_current_root(&r.current_root_route, root.membership_log_id, &raw, t(29))
            .is_ok());
        assert!(next
            .require_current_root(&r.current_root_route, root.membership_log_id, &raw, t(30))
            .is_err());
        assert!(next
            .refresh(
                r.clone(),
                id(3, 1, 19),
                &r.current_root_route,
                root.membership_log_id,
                &raw,
                t(22)
            )
            .is_err());
        assert!(proof(&p).require(&next).is_err());
        let mut transplanted = proof(&p);
        transplanted.authorization_sha256 = next.authorization_sha256().unwrap();
        assert!(transplanted.require(&next).is_err());
        assert!(proof(&next).require(&next).is_ok());
    }
}
#[cfg(all(test, feature = "bootstrap-signature"))]
mod signature_tests {
    use super::*;
    use aws_lc_rs::{
        rand::SystemRandom,
        signature::{Ed25519KeyPair, KeyPair},
    };
    #[test]
    fn actual_configured_aws_lc_operator_signature_and_refresh() {
        let (root, mut p) = super::tests::fixture();
        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let key = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let raw: [u8; 32] = key.public_key().as_ref().try_into().unwrap();
        let pin = sha(&raw);
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let body = p.original.manifest.canonical_bytes().unwrap();
        p.original.operator_key = raw;
        p.original.signature = key.sign(&body).as_ref().try_into().unwrap();
        p.original.verify(pin, &provider).unwrap();
        assert!(p.original.verify([3; 32], &provider).is_err());
        let mut wrong = p.original.clone();
        wrong.manifest.expires_at = super::tests::t(21);
        assert!(wrong.verify(pin, &provider).is_err());
        let current = root.encode(2).unwrap();
        let mut r = GroupBootstrapRefresh {
            original_manifest_sha256: p.original.manifest.digest().unwrap(),
            created: p.created,
            previous_authorization_sha256: p.authorization_sha256().unwrap(),
            current_root_route: p.original.manifest.body.root_route.clone(),
            current_root_membership: root.membership_log_id,
            current_root_descriptor_sha256: sha(&current),
            not_before: super::tests::t(20),
            expires_at: super::tests::t(30),
            operator_key: raw,
            signature: [0; 64],
        };
        r.signature = key
            .sign(&r.canonical_bytes().unwrap())
            .as_ref()
            .try_into()
            .unwrap();
        r.verify(pin, &provider).unwrap();
        let mut wrong = r.clone();
        wrong.created.index += 1;
        assert!(wrong.verify(pin, &provider).is_err());
        assert!(r.verify([5; 32], &provider).is_err());
        let local = p.original.manifest.descriptor.replica_nodes[0].clone();
        let rr = p.original.manifest.body.root_route.clone();
        let root_applied = PersistedLogId {
            term: 3,
            node_id: 1,
            index: 19,
        };
        let verified = VerifiedPendingGroupBootstrap::qualify(
            p.clone(),
            &rr,
            root.membership_log_id,
            &current,
            root_applied,
            pin,
            &provider,
            super::tests::t(19),
            &local.placement,
            local.peer_certificate_sha256,
            &local.process_incarnation,
            super::tests::limits(),
        )
        .unwrap();
        assert_eq!(
            verified.marker(),
            &GroupBootstrapMarker::from_pending(&p).unwrap()
        );
        assert!(VerifiedPendingGroupBootstrap::qualify(
            p.clone(),
            &rr,
            root.membership_log_id,
            &current,
            root_applied,
            pin,
            &provider,
            super::tests::t(21),
            &local.placement,
            local.peer_certificate_sha256,
            &local.process_incarnation,
            super::tests::limits()
        )
        .is_err());
        // A signer can sign a different manifest while retaining all the current
        // root, predecessor and time fields. Reject before proposing that action.
        let mut foreign = r.clone();
        foreign.original_manifest_sha256[0] ^= 1;
        foreign.signature = key
            .sign(&foreign.canonical_bytes().unwrap())
            .as_ref()
            .try_into()
            .unwrap();
        foreign.verify(pin, &provider).unwrap();
        let now = super::tests::t(21);
        p.require_refresh(&r, &rr, root.membership_log_id, &current, now)
            .unwrap();
        assert!(p
            .require_refresh(&foreign, &rr, root.membership_log_id, &current, now)
            .is_err());
        assert!(p
            .refresh(
                foreign,
                root_applied,
                &rr,
                root.membership_log_id,
                &current,
                now
            )
            .is_err());
        let refreshed = p
            .refresh(
                r.clone(),
                PersistedLogId {
                    term: 3,
                    node_id: 1,
                    index: 18,
                },
                &rr,
                root.membership_log_id,
                &current,
                super::tests::t(21),
            )
            .unwrap();
        let again = VerifiedPendingGroupBootstrap::qualify(
            refreshed.clone(),
            &rr,
            root.membership_log_id,
            &current,
            root_applied,
            pin,
            &provider,
            super::tests::t(21),
            &local.placement,
            local.peer_certificate_sha256,
            &local.process_incarnation,
            super::tests::limits(),
        )
        .unwrap();
        assert_eq!(verified.marker(), again.marker());
        assert!(VerifiedPendingGroupBootstrap::qualify(
            refreshed.clone(),
            &rr,
            root.membership_log_id,
            &current,
            root_applied,
            pin,
            &provider,
            super::tests::t(21),
            &local.placement,
            local.peer_certificate_sha256,
            b"foreign-process",
            super::tests::limits()
        )
        .is_err());
        assert!(VerifiedPendingGroupBootstrap::qualify(
            refreshed,
            &rr,
            root.membership_log_id,
            &current,
            PersistedLogId {
                term: 3,
                node_id: 1,
                index: 17
            },
            pin,
            &provider,
            super::tests::t(21),
            &local.placement,
            local.peer_certificate_sha256,
            &local.process_incarnation,
            super::tests::limits()
        )
        .is_err());
    }
}

/// Stable original root-admin operation identity. Current root TLS actor and
/// trusted clock are accepted by the actual service and rechecked by Apply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootGroupAction {
    Provision(SignedGroupBootstrap),
    Refresh {
        group_id: Vec<u8>,
        authorization: GroupBootstrapRefresh,
    },
    Activate {
        group_id: Vec<u8>,
        proof: GroupActivationProof,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGroupIntent {
    pub operation_id: Vec<u8>,
    pub administrator_certificate: [u8; 32],
    pub administrator_revision: u64,
    pub absolute_deadline: InstantValue,
    pub action: RootGroupAction,
}
const MAX_ROOT_GROUP_INTENT: usize = MAX_WITNESS + MAX_ACK_PROOF;
pub const MAX_ROOT_GROUP_RPC_BYTES: usize = MAX_ROOT_GROUP_INTENT + 4096;
/// Canonical typed group operation plus exact existing archive proof and
/// normal physical entry envelope. Caller must compare actual configured caps.
pub fn root_group_command_required_bytes(
    max_receipt_payload: usize,
    max_leaf_bytes: usize,
) -> Result<usize, CodecError> {
    if max_receipt_payload == 0
        || max_leaf_bytes == 0
        || max_leaf_bytes > crate::index::MAX_LEAF_BYTES
    {
        return Err(CodecError::Bounds);
    }
    let receipt = storage::max_encoded_envelope_bytes(max_receipt_payload)?;
    MAX_ROOT_GROUP_RPC_BYTES
        .checked_add(32 + crate::index::PROOF_BYTES + 10 + 5)
        .and_then(|n| n.checked_add(max_leaf_bytes))
        .and_then(|n| n.checked_add(receipt))
        .ok_or(CodecError::Bounds)
}

impl RootGroupIntent {
    pub fn group_id(&self) -> &[u8] {
        match &self.action {
            RootGroupAction::Provision(v) => &v.manifest.descriptor.group_id,
            RootGroupAction::Refresh { group_id, .. }
            | RootGroupAction::Activate { group_id, .. } => group_id,
        }
    }
    /// Stable bytes for local custody and exact operation resolution.
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        nz(self.administrator_certificate)?;
        self.absolute_deadline.validate()?;
        if self.administrator_revision == 0 {
            return Err(bad());
        }
        let mut p = b"PANGROVA-META-ROOT-GROUP-INTENT-V1\0".to_vec();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.administrator_certificate);
        p.extend(self.administrator_revision.to_be_bytes());
        self.absolute_deadline.append(&mut p);
        match &self.action {
            RootGroupAction::Provision(v) => {
                if v.manifest.operation_id != self.operation_id {
                    return Err(bad());
                }
                p.push(1);
                v.append(&mut p)?
            }
            RootGroupAction::Refresh {
                group_id,
                authorization,
            } => {
                opaque(group_id)?;
                p.push(2);
                framed(&mut p, group_id)?;
                authorization.append(&mut p)?
            }
            RootGroupAction::Activate { group_id, proof } => {
                opaque(group_id)?;
                p.push(3);
                framed(&mut p, group_id)?;
                frame32(&mut p, &proof.canonical_bytes()?, MAX_ACK_PROOF)?
            }
        }
        if p.len() > MAX_ROOT_GROUP_INTENT {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    /// Strict bounded inverse of the original operation encoding.
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_ROOT_GROUP_INTENT {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(
            raw.strip_prefix(b"PANGROVA-META-ROOT-GROUP-INTENT-V1\0")
                .ok_or(CodecError::NonCanonical)?,
        );
        let operation_id = read_frame(&mut c, 128)?;
        let administrator_certificate = hash(&mut c)?;
        let administrator_revision = c.u64()?;
        let absolute_deadline = InstantValue::read(&mut c)?;
        let action = match c.u8()? {
            1 => RootGroupAction::Provision(SignedGroupBootstrap::read(&mut c)?),
            2 => RootGroupAction::Refresh {
                group_id: read_frame(&mut c, 128)?,
                authorization: GroupBootstrapRefresh::read(&mut c)?,
            },
            3 => RootGroupAction::Activate {
                group_id: read_frame(&mut c, 128)?,
                proof: GroupActivationProof::decode(&read32(&mut c, MAX_ACK_PROOF)?)?,
            },
            _ => return Err(CodecError::Kind),
        };
        c.finish()?;
        let v = Self {
            operation_id,
            administrator_certificate,
            administrator_revision,
            absolute_deadline,
            action,
        };
        if v.canonical()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    /// Decode verifies equality to the re-encoded value. Hash those same bytes
    /// for RPC identity without serializing a second copy of the signed action.
    pub fn decode_with_digest(raw: &[u8]) -> Result<(Self, [u8; 32]), CodecError> {
        Ok((Self::decode(raw)?, sha(raw)))
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(sha(&self.canonical()?))
    }
}
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RootGroupAccepted {
    pub route: MetaScopeRoute,
    pub intent_bytes: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
}
impl RootGroupAccepted {
    pub fn from_intent(
        intent: &RootGroupIntent,
        route: MetaScopeRoute,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let v = Self {
            route,
            intent_bytes: intent.canonical()?,
            intent_sha256: intent.digest()?,
            observed_at,
            activation_version,
            archive_evidence,
        };
        v.intent()?;
        Ok(v)
    }
    pub fn intent(&self) -> Result<RootGroupIntent, CodecError> {
        root_route(&self.route)?;
        self.observed_at.validate()?;
        let v = RootGroupIntent::decode(&self.intent_bytes)?;
        if self.activation_version == 0
            || self.observed_at.nano % 1000 != 0
            || self.observed_at >= v.absolute_deadline
            || v.digest()? != self.intent_sha256
            || v.group_id() == self.route.group_id
        {
            return Err(bad());
        }
        Ok(v)
    }
}
/// One original command discriminant (33). Root mutations and the internal
/// target bootstrap have distinct concrete bodies and cannot substitute.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RootGroupCommand {
    Root(RootGroupAccepted),
    TargetBootstrap { canonical_body: Vec<u8> },
}
impl RootGroupCommand {
    pub const REQUIRED_FEATURES: u64 =
        FEATURE_GROUP_PROVISION | crate::receipt::archive::retention::FEATURE_ARCHIVE;
    pub fn target(body: &GroupBootstrapBody) -> Result<Self, CodecError> {
        Ok(Self::TargetBootstrap {
            canonical_body: body.canonical_bytes()?,
        })
    }
    pub fn activation_version(&self) -> u64 {
        match self {
            Self::Root(v) => v.activation_version,
            Self::TargetBootstrap { .. } => 1,
        }
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        match self {
            Self::Root(v) => {
                v.intent()?;
                p.push(1);
                v.route.append(&mut p)?;
                frame32(&mut p, &v.intent_bytes, MAX_ROOT_GROUP_INTENT)?;
                p.extend(v.intent_sha256);
                v.observed_at.append(&mut p);
                crate::receipt::archive::retention::ArchiveAdmissionEvidence::append_optional(
                    v.archive_evidence.as_ref(),
                    &mut p,
                    max,
                )?
            }
            Self::TargetBootstrap { canonical_body } => {
                GroupBootstrapBody::decode(canonical_body)?;
                p.push(2);
                frame32(&mut p, canonical_body, MAX_BODY)?
            }
        }
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        raw: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if raw.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(raw);
        let v = match c.u8()? {
            1 => Self::Root(RootGroupAccepted {
                route: MetaScopeRoute::read(&mut c)?,
                intent_bytes: read32(&mut c, MAX_ROOT_GROUP_INTENT)?,
                intent_sha256: hash(&mut c)?,
                observed_at: InstantValue::read(&mut c)?,
                activation_version,
                archive_evidence:
                    crate::receipt::archive::retention::ArchiveAdmissionEvidence::read_optional(
                        &mut c, max,
                    )?,
            }),
            2 => {
                if activation_version != 1 {
                    return Err(bad());
                }
                Self::TargetBootstrap {
                    canonical_body: read32(&mut c, MAX_BODY)?,
                }
            }
            _ => return Err(CodecError::Kind),
        };
        c.finish()?;
        if v.encode_payload(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RootGroupOutcome {
    Provisioned,
    Refreshed,
    Activated,
}
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RootGroupReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub group_id: Vec<u8>,
    pub created: PersistedLogId,
    pub changed: PersistedLogId,
    pub commitment_sha256: [u8; 32],
    pub outcome: RootGroupOutcome,
}
/// The action commits to its own canonical body. The full signed intent
/// binds the operation, administrator and deadline separately.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExpectedGroupReceipt {
    pub outcome: RootGroupOutcome,
    pub created: Option<PersistedLogId>,
    pub commitment_sha256: [u8; 32],
}

impl RootGroupAction {
    pub fn expected_receipt(&self) -> Result<ExpectedGroupReceipt, CodecError> {
        use RootGroupOutcome::*;
        let (outcome, created, commitment_sha256) = match self {
            Self::Provision(signed) => (Provisioned, None, signed.manifest.digest()?),
            Self::Refresh { authorization, .. } => (
                Refreshed,
                Some(authorization.created),
                authorization.digest()?,
            ),
            Self::Activate { proof, .. } => (Activated, Some(proof.root_created), proof.digest()?),
        };
        Ok(ExpectedGroupReceipt {
            outcome,
            created,
            commitment_sha256,
        })
    }
}

impl ExpectedGroupReceipt {
    pub fn require(&self, receipt: &RootGroupReceipt) -> Result<(), CodecError> {
        if receipt.outcome != self.outcome
            || receipt.created != self.created.unwrap_or(receipt.changed)
            || receipt.commitment_sha256 != self.commitment_sha256
        {
            return Err(bad());
        }
        Ok(())
    }
}

impl RootGroupReceipt {
    /// Compare a decoded receipt under the selected key and applied cut.
    /// The caller supplies the already verified digest of this exact intent.
    /// Another intent under the same key is a conflict. A contradiction of
    /// the selected data or of the same intent is a durable inconsistency.
    pub fn matches_original(
        &self,
        intent: &RootGroupIntent,
        verified_intent_sha256: [u8; 32],
        applied: PersistedLogId,
    ) -> Result<bool, CodecError> {
        if self.operation_id != intent.operation_id || !self.changed.at_or_before(applied) {
            return Err(bad());
        }
        if self.intent_sha256 != verified_intent_sha256 {
            return Ok(false);
        }
        if self.absolute_deadline != intent.absolute_deadline || self.group_id != intent.group_id()
        {
            return Err(bad());
        }
        intent.action.expected_receipt()?.require(self)?;
        Ok(true)
    }

    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        opaque(&self.group_id)?;
        nz(self.intent_sha256)?;
        nz(self.commitment_sha256)?;
        self.absolute_deadline.validate()?;
        if self.created.index == 0
            || !self.created.at_or_before(self.changed)
            || ((self.outcome == RootGroupOutcome::Provisioned) != (self.created == self.changed))
        {
            return Err(bad());
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        framed(&mut p, &self.group_id)?;
        self.created.append_payload(&mut p);
        self.changed.append_payload(&mut p);
        p.extend(self.commitment_sha256);
        p.push(match self.outcome {
            RootGroupOutcome::Provisioned => 1,
            RootGroupOutcome::Refreshed => 2,
            RootGroupOutcome::Activated => 3,
        });
        storage::encode(
            Kind::RootGroupReceipt,
            self.changed.index,
            FEATURE_GROUP_PROVISION,
            &p,
            max.min(512),
        )
    }
    pub fn decode(raw: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::RootGroupReceipt,
            raw,
            FEATURE_GROUP_PROVISION,
            max.min(512),
        )?;
        if f != FEATURE_GROUP_PROVISION {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            operation_id: read_frame(&mut c, 128)?,
            intent_sha256: hash(&mut c)?,
            absolute_deadline: InstantValue::read(&mut c)?,
            group_id: read_frame(&mut c, 128)?,
            created: PersistedLogId::read_payload(&mut c)?,
            changed: PersistedLogId::read_payload(&mut c)?,
            commitment_sha256: hash(&mut c)?,
            outcome: match c.u8()? {
                1 => RootGroupOutcome::Provisioned,
                2 => RootGroupOutcome::Refreshed,
                3 => RootGroupOutcome::Activated,
                _ => return Err(CodecError::Kind),
            },
        };
        c.finish()?;
        if rev != v.changed.index || v.encode(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[cfg(test)]
mod command_tests {
    use super::*;
    #[test]
    fn root_group_and_internal_target_bootstrap_never_substitute() {
        let (_, p) = super::tests::fixture();
        let m = &p.original.manifest;
        let intent = RootGroupIntent {
            operation_id: m.operation_id.clone(),
            administrator_certificate: [11; 32],
            administrator_revision: 1,
            absolute_deadline: super::tests::t(19),
            action: RootGroupAction::Provision(p.original.clone()),
        };
        let c = RootGroupCommand::Root(
            RootGroupAccepted::from_intent(
                &intent,
                m.body.root_route.clone(),
                super::tests::t(15),
                1,
                None,
            )
            .unwrap(),
        );
        let raw = c.encode_payload(1024 * 1024).unwrap();
        assert_eq!(
            RootGroupCommand::decode_payload(&raw, 1, 1024 * 1024).unwrap(),
            c
        );
        let t = RootGroupCommand::target(&m.body).unwrap();
        let r = t.encode_payload(1024 * 1024).unwrap();
        assert_ne!(raw, r);
        assert_eq!(
            RootGroupCommand::decode_payload(&r, 1, 1024 * 1024).unwrap(),
            t
        );
        assert!(RootGroupCommand::decode_payload(&r, 2, 1024 * 1024).is_err());
        let receipt = RootGroupReceipt {
            operation_id: intent.operation_id,
            intent_sha256: [12; 32],
            absolute_deadline: super::tests::t(19),
            group_id: m.descriptor.group_id.clone(),
            created: p.created,
            changed: p.created,
            commitment_sha256: m.digest().unwrap(),
            outcome: RootGroupOutcome::Provisioned,
        };
        assert_eq!(
            RootGroupReceipt::decode(&receipt.encode(512).unwrap(), 512).unwrap(),
            receipt
        );
        let mut bad = receipt;
        bad.outcome = RootGroupOutcome::Activated;
        assert!(bad.encode(512).is_err());
    }
}
