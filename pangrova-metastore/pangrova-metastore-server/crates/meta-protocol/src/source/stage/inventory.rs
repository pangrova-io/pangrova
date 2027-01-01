//! Ordered original members, verified prefix and immutable terminal inventory.
mod slot;
use super::{
    CurrentStageWorker, MAX_DELTA_DATA_OBJECTS, MAX_OBJECT_BYTES, MAX_PACK_BYTES, MAX_PREFIX,
    MAX_ROWS, OriginalStageIssue, nonzero, u32_len, uuid_text,
};
use crate::source::publication as source;
use crate::{
    index::Hash,
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    source::prepare::OriginalPublicationAllocation,
    storage::CodecError,
};
use prost::Message;
use sha2::{Digest, Sha256};

/// Use the sole actual original generated v2 descriptor; no handwritten
/// secondary protobuf parser/encoder or raw caller receipt bytes.
pub(super) fn encode_original_receipt(
    member: &OriginalStageMember,
    revision: &ImmutableObjectRef,
) -> Result<Vec<u8>, CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::{
        Checksum, ExactObjectRevisionRef, LanceReadObjectReceipt,
    };
    revision.validate(MAX_OBJECT_BYTES)?;
    Ok(LanceReadObjectReceipt {
        relative_path: member.relative_path.clone(),
        revision: Some(ExactObjectRevisionRef {
            provider: revision.provider as i32,
            scope_sha256: revision.scope_sha256.to_vec(),
            object_key: revision.object_key.clone(),
            version_id: revision.version_id.clone(),
            size_bytes: Some(u64::try_from(revision.size_bytes).map_err(|_| CodecError::Bounds)?),
        }),
        content_sha256: Some(Checksum {
            algorithm: 1,
            digest: revision.content_sha256.to_vec(),
        }),
    }
    .encode_to_vec())
}

/// Digest the original Native pack receipt, never a provider HEAD.
pub fn pack_receipt_sha256(source:&crate::source::publication::SourceIdentity,root:&crate::source::publication::NativeAcceptedRoot)->Result<Hash,CodecError>{
    let r=&root.extent_pack;
    let path=format!("_pangrova/blob-extents/{}/{}.bin",crate::source::publication::hex(&root.membership_id),crate::source::publication::hex(&r.content_sha256));
    if source.source_object_key(&path)?!=r.object_key {return Err(CodecError::Inconsistent);}
    let m=OriginalStageMember{role:MemberRole::ExtentPack,relative_path:path,bytes:u64::try_from(r.size_bytes).map_err(|_|CodecError::Bounds)?,sha256:r.content_sha256};
    Ok(Sha256::digest(encode_original_receipt(&m,r)?).into())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum MemberRole {
    Manifest = 1,
    Transaction = 2,
    Data = 3,
    Media = 4,
    ExtentPack = 6,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalStageMember {
    pub role: MemberRole,
    pub relative_path: String,
    pub bytes: u64,
    pub sha256: Hash,
}

impl OriginalStageMember {
    pub fn target(
        &self,
        a: &OriginalPublicationAllocation,
    ) -> Result<ImmutableObjectTarget, CodecError> {
        self.target_for_source(&a.source)
    }
    fn target_for_source(&self, source:&source::SourceIdentity) -> Result<ImmutableObjectTarget, CodecError> {
        nonzero(&self.sha256)?;
        let object = ImmutableObjectTarget {
            provider: source.provider(),
            scope_sha256: source.exact_storage_scope_sha256,
            object_key: source.source_object_key(&self.relative_path)?,
            size_bytes: i64::try_from(self.bytes).map_err(|_| CodecError::Bounds)?,
            content_sha256: self.sha256,
        };
        object.validate(if self.role == MemberRole::ExtentPack {
            MAX_PACK_BYTES
        } else {
            MAX_OBJECT_BYTES
        })?;
        Ok(object)
    }
}

/// Exact original LanceBlobExtentStageSeal.memberDigest framing. The Native
/// inventory itself remains the original canonical producer bytes.
pub fn original_inventory_digest(
    members: &[OriginalStageMember],
    terminal: bool,
) -> Result<Hash, CodecError> {
    if members.len() < 3 || members.len() > MAX_PREFIX + usize::from(terminal) {
        return Err(CodecError::Bounds);
    }
    let mut hash = Sha256::new();
    hash.update(if terminal {
        b"pangrova.lance.managed-blob.members.v2\0"
    } else {
        b"pangrova.lance.managed-blob.members.v1\0"
    });
    hash.update(u32_len(members.len())?);
    for m in members {
        hash.update((m.role as u32).to_be_bytes());
        hash.update(u32_len(m.relative_path.len())?);
        hash.update(m.relative_path.as_bytes());
        hash.update(m.bytes.to_be_bytes());
        hash.update(m.sha256);
    }
    Ok(hash.finalize().into())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalStageInitial {
    pub original_response_sha256: Hash,
    pub inventory_sha256: Hash,
    pub original_delta_rows: u64,
    pub semantic_schema_sha256: Hash,
    pub physical_schema_sha256: Hash,
    pub producer_row_root_sha256: Hash,
    pub blob_field_id: u32,
    pub members: Vec<OriginalStageMember>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedInitial {
    /// First observed on the authentic empty-source producer and reverified by the independent Native observer.
    pub genesis_shape: Option<(u32, Hash)>,
    pub original_response_sha256: Hash,
    pub inventory_sha256: Hash,
    pub delta_rows: u64,
    pub data_objects: u64,
    pub data_bytes: u64,
    pub metadata_bytes: u64,
    pub row_root_sha256: Hash,
    pub count: u16,
}

impl VerifiedInitial {
    pub fn original_shape(
        &self,
        a: &OriginalPublicationAllocation,
    ) -> Result<(u32, Hash), CodecError> {
        match (
            a.base_version,
            a.blob_field_id,
            a.semantic_schema_sha256,
            self.genesis_shape,
        ) {
            (0, None, None, Some((id, sha))) if id <= i32::MAX as u32 && sha != [0; 32] => {
                Ok((id, sha))
            }
            (1.., Some(id), Some(sha), None) => Ok((id, sha)),
            _ => Err(CodecError::Inconsistent),
        }
    }
}

fn exact_inventory(
    raw: &[u8],
    maximum: usize,
) -> Result<meta_capability::original_v2::pangrova::protocol::v2::LanceBlobStageInventory, CodecError>
{
    use meta_capability::original_v2::pangrova::protocol::v2::LanceBlobStageInventory;
    if raw.is_empty() || raw.len() > maximum {
        return Err(CodecError::Bounds);
    }
    let v = LanceBlobStageInventory::decode(raw).map_err(|_| CodecError::NonCanonical)?;
    if v.encode_to_vec() != raw {
        return Err(CodecError::NonCanonical);
    }
    Ok(v)
}

fn digest_field(bytes: &[u8]) -> Result<Hash, CodecError> {
    bytes.try_into().map_err(|_| CodecError::Bounds)
}

fn original_member(
    v: &meta_capability::original_v2::pangrova::protocol::v2::lance_blob_stage_inventory::Member,
) -> Result<OriginalStageMember, CodecError> {
    let role = match v.role {
        1 => MemberRole::Manifest,
        2 => MemberRole::Transaction,
        3 => MemberRole::Data,
        4 => MemberRole::Media,
        6 => MemberRole::ExtentPack,
        _ => return Err(CodecError::Kind),
    };
    Ok(OriginalStageMember {
        role,
        relative_path: v.relative_path.clone(),
        bytes: v.size_bytes,
        sha256: digest_field(&v.sha256)?,
    })
}

fn exact_original_inventory_identity(
    v: &meta_capability::original_v2::pangrova::protocol::v2::LanceBlobStageInventory,
    a: &OriginalPublicationAllocation,
    issue: &OriginalStageIssue,
) -> Result<(), CodecError> {
    if v.closure_profile != 2
        || v.publication_intent_sha256 != a.fingerprint
        || v.transaction_uuid != issue.transaction_uuid
        || v.timestamp_nanos != issue.timestamp_nanos
        || v.version != a.base_version.checked_add(1).ok_or(CodecError::Bounds)?
        || a.base_rows.checked_add(a.elected_rows) != Some(v.rows)
        || v.physical_schema_sha256 != a.base_schema_sha256
        || digest_field(&v.semantic_schema_sha256).is_err()
        || !matches!(v.blob_field_ids.as_slice(), [id] if *id >= 0)
        || a.semantic_schema_sha256
            .is_some_and(|sha| v.semantic_schema_sha256 != sha)
        || a.blob_field_id
            .is_some_and(|id| v.blob_field_ids.as_slice() != [id as i32])
        || v.producer_segment_seal.is_some()
        || v.producer_tree_seal.is_some()
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

impl OriginalStageInitial {
    pub fn from_original_inventory(
        a: &OriginalPublicationAllocation,
        issue: &OriginalStageIssue,
        raw: &[u8],
    ) -> Result<Self, CodecError> {
        let v = exact_inventory(raw, 300 * 1024 - 4096)?;
        exact_original_inventory_identity(&v, a, issue)?;
        if v.producer_extent_root.is_some()
            || !v.original_initial_inventory_sha256.is_empty()
            || !v.verified_prefix_receipts_sha256.is_empty()
        {
            return Err(CodecError::Inconsistent);
        }
        let members = v
            .members
            .iter()
            .map(original_member)
            .collect::<Result<Vec<_>, _>>()?;
        let total = members.iter().try_fold(0u64, |sum, m| {
            sum.checked_add(m.bytes).ok_or(CodecError::Bounds)
        })?;
        if total != v.total_bytes {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            original_response_sha256: Sha256::digest(raw).into(),
            inventory_sha256: digest_field(&v.inventory_sha256)?,
            original_delta_rows: a.elected_rows,
            semantic_schema_sha256: digest_field(&v.semantic_schema_sha256)?,
            physical_schema_sha256: a.base_schema_sha256,
            producer_row_root_sha256: digest_field(&v.producer_extent_row_root_sha256)?,
            blob_field_id: u32::try_from(v.blob_field_ids[0]).map_err(|_| CodecError::Bounds)?,
            members,
        })
    }

    pub fn verify(
        &self,
        a: &OriginalPublicationAllocation,
        issue: &OriginalStageIssue,
        current: &CurrentStageWorker<'_>,
    ) -> Result<(VerifiedInitial, Vec<OriginalStageSlot>), CodecError> {
        current.require(&issue.producer, a, false)?;
        if current.selected_signed_source_release.acceptance_sha256 != issue.signed_release_sha256 {
            return Err(CodecError::Inconsistent);
        }
        for h in [
            &self.original_response_sha256,
            &self.inventory_sha256,
            &self.producer_row_root_sha256,
        ] {
            nonzero(h)?;
        }
        if self.original_delta_rows != a.elected_rows
            || self.original_delta_rows == 0
            || self.original_delta_rows > 4096
            || a.base_rows
                .checked_add(self.original_delta_rows)
                .is_none_or(|v| v > MAX_ROWS)
            || self.physical_schema_sha256 != a.base_schema_sha256
            || self.semantic_schema_sha256 == [0; 32]
            || self.blob_field_id > i32::MAX as u32
            || a.semantic_schema_sha256
                .is_some_and(|sha| self.semantic_schema_sha256 != sha)
            || a.blob_field_id.is_some_and(|id| self.blob_field_id != id)
            || self.members.len() < 3
            || self.members.len() > MAX_PREFIX
            || self
                .members
                .windows(2)
                .any(|w| w[0].relative_path.as_bytes() >= w[1].relative_path.as_bytes())
            || original_inventory_digest(&self.members, false)? != self.inventory_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let tx = format!(
            "_transactions/{}-{}.txn",
            a.base_version,
            uuid_text(issue.transaction_uuid)
        );
        let (mut manifests, mut transactions, mut data, mut bytes, mut metadata) =
            (0u64, 0u64, 0u64, 0u64, 0u64);
        let mut slots = Vec::with_capacity(self.members.len());
        for (ordinal, m) in self.members.iter().enumerate() {
            // First tranche eager strict INSERT does not allow inherited reference or
            // detached retained-input media; genuine newly materialized MEDIA members
            // are allowed from original eager rows and no external reference is inferred.
            match m.role {
                MemberRole::Manifest if m.relative_path == a.manifest_relative_path => {
                    manifests += 1;
                    metadata = metadata.checked_add(m.bytes).ok_or(CodecError::Bounds)?;
                }
                MemberRole::Transaction if m.relative_path == tx => {
                    transactions += 1;
                    metadata = metadata.checked_add(m.bytes).ok_or(CodecError::Bounds)?;
                }
                MemberRole::Data if m.relative_path.starts_with("data/") => {
                    data += 1;
                    bytes = bytes.checked_add(m.bytes).ok_or(CodecError::Bounds)?;
                }
                MemberRole::Media if m.relative_path.starts_with("_blobs/") => {
                    bytes = bytes.checked_add(m.bytes).ok_or(CodecError::Bounds)?;
                }
                _ => return Err(CodecError::Inconsistent),
            }
            slots.push(OriginalStageSlot {
                verifier: None,
                fingerprint: a.fingerprint,
                ordinal: ordinal as u16,
                member: m.clone(),
                target: m.target(a)?,
                state: SlotState::Reserved,
            });
        }
        let objects = self.members.len() as u64 - 2;
        if manifests != 1
            || transactions != 1
            || data == 0
            || objects > MAX_DELTA_DATA_OBJECTS
            || bytes > issue.stage_bytes
            || metadata
                .checked_add(MAX_PACK_BYTES)
                .is_none_or(|v| v > issue.metadata_bytes)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok((
            VerifiedInitial {
                genesis_shape: (a.base_version == 0)
                    .then_some((self.blob_field_id, self.semantic_schema_sha256)),
                original_response_sha256: self.original_response_sha256,
                inventory_sha256: self.inventory_sha256,
                delta_rows: self.original_delta_rows,
                data_objects: objects,
                data_bytes: bytes,
                metadata_bytes: metadata,
                row_root_sha256: self.producer_row_root_sha256,
                count: self.members.len() as u16,
            },
            slots,
        ))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SlotState {
    Reserved,
    Started {
        original_start_sha256: Hash,
    },
    Acknowledged {
        original_start_sha256: Hash,
        revision: ImmutableObjectRef,
    },
    Verified {
        original_start_sha256: Hash,
        revision: ImmutableObjectRef,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalStageSlot {
    /// Set only at the genuine GENESIS START; never synthesized from a later VERIFY.
    pub verifier: Option<Box<super::StageWorker>>,
    pub fingerprint: Hash,
    pub ordinal: u16,
    pub member: OriginalStageMember,
    pub target: ImmutableObjectTarget,
    pub state: SlotState,
}

/// Require all exact selected verified prefix slots, not a count or a cache.
/// Canonical original receipt protobuf bytes were validated by the selected
/// provider owner against ACK during VERIFY, not by a second parser here.
pub fn verified_prefix_digest(
    a: &OriginalPublicationAllocation,
    initial: &VerifiedInitial,
    slots: &[OriginalStageSlot],
) -> Result<Hash, CodecError> {
    verified_original_prefix(&a.source, a.fingerprint, initial, slots)
}
/// The accepted reservation retains exact source and original fingerprint even after allocation is consumed.
pub fn verified_original_prefix(source:&source::SourceIdentity, fingerprint:Hash, initial:&VerifiedInitial,
    slots:&[OriginalStageSlot]) -> Result<Hash,CodecError> {
    if slots.len() != usize::from(initial.count) || slots.len() < 3 {
        return Err(CodecError::Inconsistent);
    }
    if original_inventory_digest(
        &slots.iter().map(|s| s.member.clone()).collect::<Vec<_>>(),
        false,
    )? != initial.inventory_sha256
    {
        return Err(CodecError::Inconsistent);
    }
    let mut h = Sha256::new();
    h.update(b"pangrova.lance.managed-blob.verified-prefix.v1\0");
    h.update(initial.original_response_sha256);
    h.update(u32_len(slots.len())?);
    for (ordinal, slot) in slots.iter().enumerate() {
        if slot.fingerprint != fingerprint
            || slot.ordinal as usize != ordinal
            || slot.target != slot.member.target_for_source(source)?
        {
            return Err(CodecError::Inconsistent);
        }
        let SlotState::Verified { revision, .. } = &slot.state else {
            return Err(CodecError::Inconsistent);
        };
        slot.target.require_matches(revision, MAX_OBJECT_BYTES)?;
        let canonical_original_receipt = encode_original_receipt(&slot.member, revision)?;
        h.update(u32_len(canonical_original_receipt.len())?);
        h.update(canonical_original_receipt);
    }
    Ok(h.finalize().into())
}

/// Exact terminal extent pack is still an unversioned expected target until
/// its own START→ACK→VERIFY has produced the actual immutable provider ref.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalStageTerminal {
    pub original_response_sha256: Hash,
    pub original_initial_sha256: Hash,
    pub verified_prefix_sha256: Hash,
    pub terminal_inventory_sha256: Hash,
    pub row_root_sha256: Hash,
    pub member_root_sha256: Hash,
    pub index_sha256: Hash,
    pub index_bytes: u64,
    pub parent_pack_sha256: Option<Hash>,
    pub cumulative_rows: u64,
    pub cumulative_objects: u64,
    pub cumulative_bytes: u64,
    pub blob_field_id: u32,
    pub pack: OriginalStageMember,
}

impl OriginalStageTerminal {
    pub fn from_original_inventory(
        a: &OriginalPublicationAllocation,
        issue: &OriginalStageIssue,
        initial: &VerifiedInitial,
        slots: &[OriginalStageSlot],
        raw: &[u8],
    ) -> Result<Self, CodecError> {
        let v = exact_inventory(raw, 300 * 1024)?;
        exact_original_inventory_identity(&v, a, issue)?;
        let (field_id, semantic) = initial.original_shape(a)?;
        if v.blob_field_ids.as_slice() != [field_id as i32] || v.semantic_schema_sha256 != semantic
        {
            return Err(CodecError::Inconsistent);
        }

        if v.members.len() != slots.len() + 1
            || v.members.len() > MAX_PREFIX + 1
            || v.original_initial_inventory_sha256 != initial.original_response_sha256
            || v.verified_prefix_receipts_sha256 != verified_prefix_digest(a, initial, slots)?
            || v.producer_extent_row_root_sha256 != initial.row_root_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let members = v
            .members
            .iter()
            .map(original_member)
            .collect::<Result<Vec<_>, _>>()?;
        for (selected, actual) in slots.iter().zip(&members) {
            if selected.member != *actual {
                return Err(CodecError::Inconsistent);
            }
        }
        let total = members.iter().try_fold(0u64, |sum, m| {
            sum.checked_add(m.bytes).ok_or(CodecError::Bounds)
        })?;
        if total != v.total_bytes {
            return Err(CodecError::Inconsistent);
        }
        let pack = members.last().ok_or(CodecError::Bounds)?.clone();
        let root = v
            .producer_extent_root
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        if root.format_version != 1
            || root.source_scope_sha256 != a.source.stable_scope(&a.base_schema_sha256)?
            || root.publication_intent_sha256 != a.fingerprint
            || root.version != v.version
            || root.rows != v.rows
            || root.pack_sha256 != pack.sha256
            || root.pack_bytes != pack.bytes
            || root.blob_field_id != Some(field_id as i32)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            original_response_sha256: Sha256::digest(raw).into(),
            original_initial_sha256: initial.original_response_sha256,
            verified_prefix_sha256: digest_field(&v.verified_prefix_receipts_sha256)?,
            terminal_inventory_sha256: digest_field(&v.inventory_sha256)?,
            row_root_sha256: digest_field(&root.row_root_sha256)?,
            member_root_sha256: digest_field(&root.member_root_sha256)?,
            index_sha256: digest_field(&root.pack_index_sha256)?,
            index_bytes: root.pack_index_bytes,
            parent_pack_sha256: if root.parent_pack_sha256.is_empty() {
                None
            } else {
                Some(digest_field(&root.parent_pack_sha256)?)
            },
            cumulative_rows: root.rows,
            cumulative_objects: root.data_objects,
            cumulative_bytes: root.data_bytes,
            blob_field_id: field_id,
            pack,
        })
    }

    pub fn verify(
        &self,
        a: &OriginalPublicationAllocation,
        issue: &OriginalStageIssue,
        initial: &VerifiedInitial,
        slots: &[OriginalStageSlot],
        current: &CurrentStageWorker<'_>,
    ) -> Result<OriginalStageSlot, CodecError> {
        current.require(&issue.producer, a, false)?;
        if current.selected_signed_source_release.acceptance_sha256 != issue.signed_release_sha256 {
            return Err(CodecError::Inconsistent);
        }
        for h in [
            &self.original_response_sha256,
            &self.row_root_sha256,
            &self.member_root_sha256,
            &self.index_sha256,
        ] {
            nonzero(h)?
        }
        if self.original_initial_sha256 != initial.original_response_sha256
            || self.verified_prefix_sha256 != verified_prefix_digest(a, initial, slots)?
            || self.row_root_sha256 != initial.row_root_sha256
            || self.parent_pack_sha256 != a.base_pack_sha256
            || self.blob_field_id != initial.original_shape(a)?.0
            || a.base_rows.checked_add(initial.delta_rows) != Some(self.cumulative_rows)
            || a.base_data_objects.checked_add(initial.data_objects)
                != Some(self.cumulative_objects)
            || a.base_data_bytes.checked_add(initial.data_bytes) != Some(self.cumulative_bytes)
            || self.pack.role != MemberRole::ExtentPack
            || self.pack.relative_path
                != format!(
                    "_pangrova/blob-extents/{}/{}.bin",
                    source::hex(&a.fingerprint),
                    source::hex(&self.pack.sha256)
                )
            || self.index_bytes == 0
            || self.index_bytes > 64 * 1024
            || self.index_bytes >= self.pack.bytes
            || self.pack.bytes > MAX_PACK_BYTES
            || initial
                .metadata_bytes
                .checked_add(self.pack.bytes)
                .is_none_or(|v| v > issue.metadata_bytes)
        {
            return Err(CodecError::Inconsistent);
        }
        let mut members = slots.iter().map(|s| s.member.clone()).collect::<Vec<_>>();
        members.push(self.pack.clone());
        if original_inventory_digest(&members, true)? != self.terminal_inventory_sha256 {
            return Err(CodecError::Inconsistent);
        }
        Ok(OriginalStageSlot {
            verifier: None,
            fingerprint: a.fingerprint,
            ordinal: initial.count,
            member: self.pack.clone(),
            target: self.pack.target(a)?,
            state: SlotState::Reserved,
        })
    }
}
