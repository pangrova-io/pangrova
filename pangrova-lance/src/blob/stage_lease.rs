//! A read-only local lease over one completed official SDK CREATE. The
//! original publisher, not this lease, owns provider requests and catalog CAS.
use std::sync::Arc;

use sha2::{Digest, Sha256};
use prost::Message;
use crate::canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef,LanceBlobExtentFinalizeInput,LanceBlobStageInventory,
    lance_blob_stage_inventory::Member as WireMember};
use super::extent_stage::{ExtentDraft,FirstExtent,CreateExtentAuthority,LegacyExtentPrior,SuccessorExtent,inventory_digest,verified_prefix_digest};
use super::extent_pack_read::AcceptedPack;
use tokio::runtime::Runtime;

use crate::blob::managed_write::{ManagedBlobMember, PreparedManagedBlob};

pub(crate) const TRANSFER_WINDOW: usize = 64 * 1024;
const DOMAIN: &[u8] = b"pangrova.lance.managed-blob.members.v1\0";

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub(crate) enum MemberRole {
    Manifest = 1,
    Transaction = 2,
    Data = 3,
    Media = 4,
    SegmentManifest = 5,
    ExtentPack = 6,
}

pub(crate) struct Member {
    pub(crate) role: MemberRole,
    pub(crate) fact: ManagedBlobMember,
}

pub(crate) struct LanceCBlobStage {
    pub(crate) runtime: Arc<Runtime>,
    pub(crate) prepared: PreparedManagedBlob,
    pub(crate) members: Vec<Member>,
    pub(crate) total_bytes: u64,
    pub(crate) inventory: [u8; 32],
    retiring: bool,
    extent: Option<ExtentState>,
}
struct ExtentState {
    draft: ExtentDraft,
    initial: LanceBlobStageInventory,
    final_request: Option<Vec<u8>>,
    final_inventory: Option<Vec<u8>>,
    pack: Option<Vec<u8>>,
}

impl LanceCBlobStage {
    pub(crate) fn new(runtime: Arc<Runtime>, prepared: PreparedManagedBlob) -> Result<Self, String> {
        Self::new_common(runtime,prepared,false)
    }

    fn new_common(runtime:Arc<Runtime>,prepared:PreparedManagedBlob,extent:bool)->Result<Self,String>{
        let intent = prepared.manifest.tag.as_deref().ok_or("Managed Blob stage has no original intent")?;
        let mut members: Vec<_> = prepared.members.iter().map(|fact| {
            let role = if fact.relative_path.starts_with("data/") {
                MemberRole::Data
            } else if fact.relative_path.starts_with("_blobs/") {
                MemberRole::Media
            } else {
                return Err("Unexpected SDK managed Blob member family");
            };
            Ok(Member { role, fact: fact.clone() })
        }).collect::<Result<_, _>>()?;
        members.push(Member {
            role: MemberRole::Manifest,
            fact: ManagedBlobMember {
                relative_path: format!("_pangrova/prepared/{intent}.manifest"),
                bytes: prepared.manifest_bytes.len() as u64,
                sha256: prepared.manifest_sha256,
            },
        });
        members.push(Member {
            role: MemberRole::Transaction,
            fact: ManagedBlobMember {
                relative_path: prepared.transaction_relative_path.clone(),
                bytes: prepared.transaction_bytes.len() as u64,
                sha256: prepared.transaction_sha256,
            },
        });
        if let Some(segment_manifest) = prepared.segment_manifest.as_ref().filter(|_|!extent) {
            members.push(Member {
                role: MemberRole::SegmentManifest,
                fact: ManagedBlobMember {
                    relative_path: segment_manifest.relative_path.clone(),
                    bytes: segment_manifest.bytes.len() as u64,
                    sha256: segment_manifest.sha256,
                },
            });
        }
        members.sort_by(|left, right| left.fact.relative_path.cmp(&right.fact.relative_path));
        if members.windows(2).any(|pair| pair[0].fact.relative_path == pair[1].fact.relative_path) {
            return Err("Duplicate managed Blob stage member".into());
        }

        // Domain-separated fixed framing. Paths are the original UTF-8 bytes
        // sorted bytewise. All integer fields are unsigned, big endian.
        let mut digest = Sha256::new();
        digest.update(DOMAIN);
        let count = u32::try_from(members.len()).map_err(|e| e.to_string())?;
        digest.update(count.to_be_bytes());
        let mut total_bytes = 0_u64;
        for member in &members {
            let fact = &member.fact;
            let len = u32::try_from(fact.relative_path.len()).map_err(|e| e.to_string())?;
            digest.update((member.role as u32).to_be_bytes());
            digest.update(len.to_be_bytes());
            digest.update(fact.relative_path.as_bytes());
            digest.update(fact.bytes.to_be_bytes());
            digest.update(fact.sha256);
            total_bytes = total_bytes.checked_add(fact.bytes).ok_or("Managed Blob total overflow")?;
        }
        Ok(Self { runtime, prepared, members, total_bytes, inventory: digest.finalize().into(), retiring: false, extent: None })
    }

    /// Original stage owner, explicit first P2 conversion. Freeze the same
    /// actual SDK members except the private old segment sidecar; its full
    /// historical proof was independently checked by the original SDK observer.
    pub(crate) fn new_extent(runtime:Arc<Runtime>,prepared:PreparedManagedBlob,prior:LegacyExtentPrior,
            intent:[u8;32],transaction:[u8;16],timestamp:u64,metadata_budget:u64)->Result<Self,String>{
        let draft=ExtentDraft::First(FirstExtent::new(prior,&prepared,intent)?);
        Self::new_extent_draft(runtime,prepared,draft,intent,transaction,timestamp,metadata_budget)
    }

    pub(crate) fn new_extent_create(runtime:Arc<Runtime>,prepared:PreparedManagedBlob,
            authority:CreateExtentAuthority,intent:[u8;32],transaction:[u8;16],timestamp:u64,
            metadata_budget:u64)->Result<Self,String>{
        let draft=ExtentDraft::First(FirstExtent::create(authority,&prepared,intent)?);
        Self::new_extent_draft(runtime,prepared,draft,intent,transaction,timestamp,metadata_budget)
    }

    pub(crate) fn new_extent_successor(runtime:Arc<Runtime>,prepared:PreparedManagedBlob,
            source:AcceptedSourceSnapshotRef,prior:AcceptedPack,ancestors:Vec<AcceptedPack>,intent:[u8;32],
            transaction:[u8;16],timestamp:u64,metadata_budget:u64)->Result<Self,String>{
        let draft=ExtentDraft::Successor(SuccessorExtent::new(source,prior,ancestors,&prepared,intent)?);
        Self::new_extent_draft(runtime,prepared,draft,intent,transaction,timestamp,metadata_budget)
    }

    fn new_extent_draft(runtime:Arc<Runtime>,prepared:PreparedManagedBlob,mut draft:ExtentDraft,
            intent:[u8;32],transaction:[u8;16],timestamp:u64,metadata_budget:u64)->Result<Self,String>{
        let mut stage=Self::new_common(runtime,prepared,true)?;
        let initial=LanceBlobStageInventory{
            publication_intent_sha256:intent.to_vec(),transaction_uuid:transaction.to_vec(),
            timestamp_nanos:timestamp,inventory_sha256:stage.inventory.to_vec(),
            physical_schema_sha256:stage.prepared.physical_schema_sha256.to_vec(),
            semantic_schema_sha256:stage.prepared.semantic_schema_sha256.to_vec(),
            version:stage.prepared.manifest.version,rows:stage.prepared.manifest.next_row_id,
            total_bytes:stage.total_bytes,blob_field_ids:stage.prepared.blob_field_ids().to_vec(),
            members:stage.members.iter().map(|m|WireMember{role:m.role as i32,
                relative_path:m.fact.relative_path.clone(),size_bytes:m.fact.bytes,sha256:m.fact.sha256.to_vec()})
                .collect(),
            closure_profile:2,producer_extent_row_root_sha256:draft.row_root().to_vec(),
            ..Default::default()};
        if initial.encoded_len()>300*1024-4096{return Err("Original extent initial inventory exceeds reserved headroom".into())}
        draft.preflight(&initial,metadata_budget)?;
        stage.extent=Some(ExtentState{draft,initial,final_request:None,final_inventory:None,pack:None});
        Ok(stage)
    }

    pub(crate) fn extent_inventory(&self,terminal:bool)->Result<Vec<u8>,String>{
        if self.retiring{return Err("Original extent stage is retiring".into())}
        let state=self.extent.as_ref().ok_or("Original stage is not extent profile")?;
        if terminal{state.final_inventory.clone().ok_or_else(||"Original extent finalization is absent".into())}
        else{Ok(state.initial.encode_to_vec())}
    }

    pub(crate) fn observe_extent(&self,request:&[u8])->Result<Option<Vec<u8>>,String>{
        if self.retiring{return Err("Original extent stage is retiring".into())}
        let state=self.extent.as_ref().ok_or("Original stage is not extent profile")?;
        match state.final_request.as_ref(){
            None=>Ok(None),
            Some(previous) if previous==request=>Ok(state.final_inventory.clone()),
            Some(_)=>Err("Original extent observation differs from the finalized receipt cohort".into()),
        }
    }

    /// Exact repeated finalization returns only the original same in-process
    /// result. Changed receipt versions never generate another pack.
    pub(crate) fn finalize_extent(&mut self,request:&[u8])->Result<Vec<u8>,String>{
        if self.retiring || request.is_empty() || request.len()>1024*1024{
            return Err("Original extent finalization is not live or bounded".into());
        }
        let state=self.extent.as_mut().ok_or("Original stage is not extent profile")?;
        if let Some(previous)=state.final_request.as_ref(){
            if previous!=request{return Err("Original extent finalization receipt cohort changed".into())}
            return state.final_inventory.clone().ok_or_else(||"Original extent finalization is unconfirmed".into());
        }
        let verified=LanceBlobExtentFinalizeInput::decode(request).map_err(|e|e.to_string())?;
        if verified.encode_to_vec()!=request{return Err("Original extent receipt request is not canonical".into())}
        state.final_request=Some(request.to_vec());
        let (pack,root)=state.draft.final_pack(&state.initial,&verified)?;
        let sha:[u8;32]=root.pack_sha256.as_slice().try_into().map_err(|_|"Invalid original extent pack digest")?;
        let relative_path=format!("_pangrova/blob-extents/{}/{}.bin",
            crate::write::write_identity::hex_digest(&state.initial.publication_intent_sha256),
            crate::write::write_identity::hex_digest(&sha));
        let fact=ManagedBlobMember{relative_path:relative_path.clone(),bytes:pack.len() as u64,sha256:sha};
        let mut final_inventory=state.initial.clone();
        final_inventory.members.push(WireMember{role:MemberRole::ExtentPack as i32,relative_path,
            size_bytes:fact.bytes,sha256:sha.to_vec()});
        final_inventory.total_bytes=final_inventory.total_bytes.checked_add(fact.bytes)
            .ok_or("Original extent inventory byte overflow")?;
        final_inventory.producer_extent_root=Some(root);
        final_inventory.original_initial_inventory_sha256=verified.initial_inventory_sha256.clone();
        final_inventory.verified_prefix_receipts_sha256=verified_prefix_digest(&verified)?.to_vec();
        final_inventory.inventory_sha256=inventory_digest(&final_inventory.members,true)?.to_vec();
        let raw=final_inventory.encode_to_vec();
        if raw.len()>300*1024{return Err("Original extent final inventory exceeds its bound".into())}
        self.members.push(Member{role:MemberRole::ExtentPack,fact});
        self.total_bytes=final_inventory.total_bytes;
        state.pack=Some(pack);state.final_inventory=Some(raw.clone());
        Ok(raw)
    }

    pub(crate) fn field_id(&self, ordinal: usize) -> Result<i32, String> {
        if self.retiring { return Err("Managed Blob stage is retiring".into()); }
        self.prepared.blob_field_ids().get(ordinal).copied()
            .ok_or_else(|| "Unknown managed Blob stage field ordinal".into())
    }

    pub(crate) fn member(&self, ordinal: usize) -> Result<&Member, String> {
        if self.retiring { return Err("Managed Blob stage is retiring".into()); }
        self.members.get(ordinal).ok_or_else(|| "Unknown managed Blob stage ordinal".into())
    }

    pub(crate) fn retire(&mut self) -> Result<(), String> {
        self.retiring = true;
        self.prepared.retire_stage()
    }

    pub(crate) async fn read(&self, ordinal: usize, offset: u64, dst: &mut [u8]) -> Result<(), String> {
        let member = self.member(ordinal)?;
        if dst.is_empty() || dst.len() > TRANSFER_WINDOW ||
            offset.checked_add(dst.len() as u64).is_none_or(|end| end > member.fact.bytes) {
            return Err("Managed Blob transfer outside original grant or size".into());
        }
        let direct = match member.role {
            MemberRole::Manifest => Some(&self.prepared.manifest_bytes),
            MemberRole::Transaction => Some(&self.prepared.transaction_bytes),
            MemberRole::SegmentManifest => Some(&self.prepared.segment_manifest.as_ref()
                .ok_or("Missing original segment manifest member")?.bytes),
            MemberRole::ExtentPack => Some(self.extent.as_ref().and_then(|state|state.pack.as_ref())
                .ok_or("Missing original finalized extent pack")?),
            MemberRole::Data | MemberRole::Media => None,
        };
        if let Some(direct) = direct {
            let start = usize::try_from(offset).map_err(|e| e.to_string())?;
            let end = start + dst.len();
            dst.copy_from_slice(&direct[start..end]);
        } else {
            let actual = self.prepared.read_member_range(&member.fact.relative_path, offset, dst.len())
                .await.map_err(|e| e.to_string())?;
            dst.copy_from_slice(&actual);
        }
        Ok(())
    }
}
