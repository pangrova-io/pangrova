// SPDX-License-Identifier: Apache-2.0
//! A coalescing table-local index of already committed journal writes. It is never an
//! execution grant. Consumers must re-open the original receipt and current declaration.
use super::*;
use crate::managed::iceberg::{ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Work {
    pub target: ManagedTableTarget,
    pub directory_root: [u8; 32],
    pub directory_revision: u64,
    pub indices: Vec<build::Id>,
    pub owner: DdlExecutionOwner,
    pub committed_head: u64,
    pub commit_fingerprint: [u8; 32],
    pub proposal: [u8; 32],
}

impl Work {
    /// Names may change without replacing the physical table.
    pub fn physical(left: &ManagedTableTarget, right: &ManagedTableTarget) -> bool {
        left.tenant == right.tenant
            && left.catalog == right.catalog
            && left.catalog_incarnation == right.catalog_incarnation
            && left.table_uuid == right.table_uuid
    }

    pub fn target(intent: &ManagedIcebergCatalogIntent) -> Option<ManagedTableTarget> {
        let ManagedIcebergCatalogAction::CommitTable {
            namespace,
            table,
            table_uuid,
            permit: Some(_),
            ..
        } = &intent.action
        else {
            return None;
        };
        Some(ManagedTableTarget {
            tenant: intent.tenant.clone(),
            catalog: intent.catalog.clone(),
            catalog_incarnation: intent.catalog_incarnation.clone(),
            schema: namespace.clone(),
            table: table.clone(),
            table_uuid: *table_uuid,
        })
    }
    pub fn select(
        intent: &ManagedIcebergCatalogIntent,
        d: &Directory,
    ) -> Result<Option<Self>, CodecError> {
        let Some(target) = Self::target(intent) else {
            return Ok(None);
        };
        if !Self::physical(&target, &d.target) {
            return Err(CodecError::Inconsistent);
        }
        let ManagedIcebergCatalogAction::CommitTable {
            expected_head_revision,
            permit: Some(permit),
            ..
        } = &intent.action
        else {
            return Err(CodecError::Kind);
        };
        let indices = d
            .rows
            .iter()
            .filter(|r| {
                !r.identity.dropped
                    && !matches!(r.definition.kind, 2 | 11)
                    && r.definition.snapshot.head_revision <= *expected_head_revision
            })
            .map(|r| build::Id {
                index: r.identity.index_id,
                generation: r.identity.generation,
            })
            .collect::<Vec<_>>();
        if indices.is_empty() {
            return Ok(None);
        }
        let mut canonical = b"PANGROVA-INDEX-COMMITTED-REBUILD-WORK-V17\0".to_vec();
        intent.append(&mut canonical)?;
        let value = Self {
            target,
            directory_root: d.root_sha256,
            directory_revision: d.revision,
            indices,
            owner: permit.owner.clone(),
            committed_head: expected_head_revision
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
            commit_fingerprint: permit.commit_fingerprint,
            proposal: Sha256::digest(canonical).into(),
        };
        value.validate()?;
        Ok(Some(value))
    }
    pub fn original_digest(intent: &ManagedIcebergCatalogIntent) -> Result<[u8; 32], CodecError> {
        let mut bytes = b"PANGROVA-INDEX-COMMITTED-REBUILD-WORK-V17\0".to_vec();
        intent.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }
    pub fn matches_original(
        &self,
        intent: &ManagedIcebergCatalogIntent,
    ) -> Result<bool, CodecError> {
        let ManagedIcebergCatalogAction::CommitTable {
            expected_head_revision,
            permit: Some(permit),
            ..
        } = &intent.action
        else {
            return Ok(false);
        };
        let mut canonical = b"PANGROVA-INDEX-COMMITTED-REBUILD-WORK-V17\0".to_vec();
        intent.append(&mut canonical)?;
        Ok(Self::target(intent).as_ref() == Some(&self.target)
            && self.owner == permit.owner
            && self.commit_fingerprint == permit.commit_fingerprint
            && expected_head_revision.checked_add(1) == Some(self.committed_head)
            && self.proposal == <[u8; 32]>::from(Sha256::digest(canonical)))
    }
    pub fn all_prefix(g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([build::TAG, 4]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::target_key(g, &self.target)
    }
    pub fn target_key(g: u64, target: &ManagedTableTarget) -> Result<Vec<u8>, CodecError> {
        let mut p = Self::all_prefix(g)?;
        if target.table_uuid == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(target.table_uuid);
        Ok(p)
    }
    fn validate(&self) -> Result<(), CodecError> {
        require_hash(&self.directory_root)?;
        require_hash(&self.proposal)?;
        require_hash(&self.commit_fingerprint)?;
        if self.directory_revision == 0
            || self.committed_head < 2
            || self.indices.is_empty()
            || self.indices.len() > MAX_ENTRIES
            || self.indices.windows(2).any(|p| p[0].index >= p[1].index)
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.target.append(p)?;
        p.extend(self.directory_root);
        p.extend(self.directory_revision.to_be_bytes());
        p.push(self.indices.len() as u8);
        for i in &self.indices {
            i.append(p)?;
        }
        self.owner.append(p)?;
        p.extend(self.committed_head.to_be_bytes());
        p.extend(self.commit_fingerprint);
        p.extend(self.proposal);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let target = ManagedTableTarget::read(r)?;
        let directory_root = hash(r)?;
        let directory_revision = r.u64()?;
        let n = count(r, MAX_ENTRIES)?;
        let indices = (0..n)
            .map(|_| build::Id::read(r))
            .collect::<Result<Vec<_>, _>>()?;
        let w = Self {
            target,
            directory_root,
            directory_revision,
            indices,
            owner: DdlExecutionOwner::read(r)?,
            committed_head: r.u64()?,
            commit_fingerprint: hash(r)?,
            proposal: hash(r)?,
        };
        w.validate()?;
        Ok(w)
    }
}

/// Separately re-opened commit and lease. Never supplied by the INSERT or
/// inherited from the historical commit's actor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reconcile {
    pub revision: u64,
    pub proposal: [u8; 32],
    pub attempt: [u8; 16],
    pub epoch: i64,
}
impl Reconcile {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.revision == 0 || self.attempt == [0; 16] || self.epoch <= 0 {
            return Err(CodecError::Bounds);
        }
        require_hash(&self.proposal)?;
        p.extend(self.revision.to_be_bytes());
        p.extend(self.proposal);
        p.extend(self.attempt);
        p.extend(self.epoch.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            revision: r.u64()?,
            proposal: hash(r)?,
            attempt: bytes(r)?,
            epoch: r.u64()? as i64,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

/// Original table term under which this successor can acquire its own physical build claim.
/// The physical attempt is a separate identifier, not a manufactured lease or journal owner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Grant {
    pub proof: Reconcile,
    pub holder: build::Owner,
    pub execution: String,
}
impl Grant {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.proof.append(p)?;
        self.holder.append(p)?;
        field(p, &self.execution, 512)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            proof: Reconcile::read(r)?,
            holder: build::Owner::read(r)?,
            execution: text(r, 512)?,
        })
    }
}
