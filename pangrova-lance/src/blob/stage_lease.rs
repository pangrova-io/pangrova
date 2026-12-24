//! A read-only local lease over one completed official SDK CREATE. The
//! original publisher, not this lease, owns provider requests and catalog CAS.
use std::sync::Arc;

use sha2::{Digest, Sha256};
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
}

impl LanceCBlobStage {
    pub(crate) fn new(runtime: Arc<Runtime>, prepared: PreparedManagedBlob) -> Result<Self, String> {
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
        if let Some(segment_manifest) = prepared.segment_manifest.as_ref() {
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
        Ok(Self { runtime, prepared, members, total_bytes, inventory: digest.finalize().into(), retiring: false })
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
