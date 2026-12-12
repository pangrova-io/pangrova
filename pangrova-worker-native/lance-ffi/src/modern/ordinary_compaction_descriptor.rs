//! Compact immutable original ordinary SDK plan identity. The governing
//! maintenance plan retains these neutral digests and exact group facts, not
//! live SDK objects, current paths, or a second state machine.
use super::*;
use lance::dataset::optimize::{CompactionOptions, CompactionTask};
use std::io::{self, Write};

const SDK_OPTIONS_CODEC: &[u8] = b"pangrova.lance.sdk15.compaction-options.v1\0";
const SDK_TASK_CODEC: &[u8] = b"pangrova.lance.sdk15.compaction-task.v1\0";
const PLAN_CODEC: &[u8] = b"pangrova.lance.ordinary-plan.v1\0";
const STAGE_CODEC: &[u8] = b"pangrova.lance.ordinary-stage.v1\0";

pub(super) fn hash_frame(hash: &mut Sha256, bytes: &[u8]) {
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
}

/// The official pinned SDK serializer writes into a bounded hashing sink. In
/// this ordinary cohort all map-valued task/fragment metadata is empty and
/// transaction properties are disallowed; original array order remains.
/// Do not buffer or embed the potentially large SDK task JSON in PostgreSQL.
struct BoundedDigest<'a> {
    hash: Sha256,
    remaining: &'a mut u64,
}
impl<'a> BoundedDigest<'a> {
    fn new(codec: &[u8], remaining: &'a mut u64) -> Self {
        let mut hash = Sha256::new();
        hash.update(codec);
        Self { hash, remaining }
    }
    fn finish(self) -> [u8; 32] { self.hash.finalize().into() }
}
impl Write for BoundedDigest<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        *self.remaining = (*self.remaining).checked_sub(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("Original SDK descriptor exceeds its aggregate metadata grant"))?;
        self.hash.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct OrdinaryCompactionGroupDescriptor {
    pub(crate) ordinal: u64,
    pub(crate) sdk_task_sha256: [u8; 32],
    pub(crate) input_inventory_sha256: [u8; 32],
    pub(crate) input_files: u64,
    pub(crate) input_bytes: u64,
    pub(crate) physical_rows: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct OrdinaryCompactionDescriptor {
    pub(crate) source_version: u64,
    pub(crate) source_manifest_sha256: [u8; 32],
    pub(crate) source_membership: String,
    pub(crate) sdk_options_sha256: [u8; 32],
    pub(crate) plan_sha256: [u8; 32],
    pub(crate) groups: Vec<OrdinaryCompactionGroupDescriptor>,
}
impl OrdinaryCompactionDescriptor {
    /// The original V300/V249 format inputReference stays small and stable;
    /// the original group already carries its exact input inventory digest.
    pub(crate) fn group_reference(&self, ordinal: usize) -> Result<String> {
        let group = self.groups.get(ordinal).ok_or_else(|| invalid("Absent original SDK plan group"))?;
        Ok(format!("lance-ordinary-sdk15-v1:{}:{}:{}:{}",
            crate::write_identity::hex_digest(&self.source_manifest_sha256),
            crate::write_identity::hex_digest(&self.plan_sha256), group.ordinal,
            crate::write_identity::hex_digest(&group.sdk_task_sha256)))
    }

    /// Immutable stage result identity includes the original source, whole
    /// plan, exact task and inventory—not just a coincidentally equal group.
    pub(super) fn stage_anchor(&self, ordinal: usize) -> Result<[u8; 32]> {
        let group = self.groups.get(ordinal).ok_or_else(|| invalid("Absent original SDK plan group"))?;
        let mut hash = Sha256::new();
        hash.update(STAGE_CODEC);
        hash_frame(&mut hash, self.group_reference(ordinal)?.as_bytes());
        hash.update(group.input_inventory_sha256);
        Ok(hash.finalize().into())
    }
}

pub(super) struct OriginalGroupFacts {
    pub(super) inventory_sha256: [u8; 32],
    pub(super) files: u64,
    pub(super) bytes: u64,
    pub(super) rows: u64,
}

pub(super) struct DescriptorBuilder {
    source_version: u64,
    source_manifest_sha256: [u8; 32],
    source_membership: String,
    sdk_options_sha256: [u8; 32],
    remaining: u64,
    groups: Vec<OrdinaryCompactionGroupDescriptor>,
}
impl DescriptorBuilder {
    pub(super) fn new(source_version: u64, source_manifest_sha256: [u8; 32],
            source_membership: &str, options: &CompactionOptions, budget: u64) -> Result<Self> {
        let mut remaining = budget;
        let mut sink = BoundedDigest::new(SDK_OPTIONS_CODEC, &mut remaining);
        serde_json::to_writer(&mut sink, options)
            .map_err(|error| invalid(format!("Cannot retain original SDK options identity: {error}")))?;
        let sdk_options_sha256 = sink.finish();
        Ok(Self { source_version, source_manifest_sha256, source_membership: source_membership.to_owned(),
            sdk_options_sha256, remaining, groups: Vec::new() })
    }

    pub(super) fn push(&mut self, task: &CompactionTask, facts: OriginalGroupFacts) -> Result<()> {
        let mut sink = BoundedDigest::new(SDK_TASK_CODEC, &mut self.remaining);
        serde_json::to_writer(&mut sink, task)
            .map_err(|error| invalid(format!("Cannot retain original SDK task identity: {error}")))?;
        let sdk_task_sha256 = sink.finish();
        self.groups.push(OrdinaryCompactionGroupDescriptor {
            ordinal: self.groups.len() as u64, sdk_task_sha256,
            input_inventory_sha256: facts.inventory_sha256, input_files: facts.files,
            input_bytes: facts.bytes, physical_rows: facts.rows,
        });
        Ok(())
    }

    pub(super) fn finish(self) -> OrdinaryCompactionDescriptor {
        let mut hash = Sha256::new();
        hash.update(PLAN_CODEC);
        hash.update(self.source_version.to_be_bytes());
        hash.update(self.source_manifest_sha256);
        hash_frame(&mut hash, self.source_membership.as_bytes());
        hash.update(self.sdk_options_sha256);
        hash.update((self.groups.len() as u64).to_be_bytes());
        for group in &self.groups {
            hash.update(group.ordinal.to_be_bytes());
            hash.update(group.sdk_task_sha256);
            hash.update(group.input_inventory_sha256);
            hash.update(group.input_files.to_be_bytes());
            hash.update(group.input_bytes.to_be_bytes());
            hash.update(group.physical_rows.to_be_bytes());
        }
        OrdinaryCompactionDescriptor {
            source_version: self.source_version, source_manifest_sha256: self.source_manifest_sha256,
            source_membership: self.source_membership, sdk_options_sha256: self.sdk_options_sha256,
            plan_sha256: hash.finalize().into(), groups: self.groups,
        }
    }
}
