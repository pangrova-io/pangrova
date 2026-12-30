// SPDX-License-Identifier: Apache-2.0
//! Original SQL CREATE reservation, distinct from both native read membership
//! and private materialization seedlings. A replayed START cannot issue a PUT.
use super::{
    super::{ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent},
    MAX_METADATA_BYTES,
};
use crate::{
    index::Hash,
    managed::format::canonical_root,
    object::{
        transfer::{OriginalAction, OriginalTransferCuts},
        ImmutableObjectRef, ImmutableObjectTarget,
    },
    source::input::FrameTransferPhase,
    storage::{CodecError, Cursor, PersistedLogId},
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryCreateSeed {
    pub prepared: ManagedIcebergCatalogIntent,
    pub target: ImmutableObjectTarget,
    pub fields_sha256: [u8; 32],
}
impl OrdinaryCreateSeed {
    pub fn from_create(create: &ManagedIcebergCatalogIntent) -> Result<Self, CodecError> {
        let mut prepared = create.clone();
        let ManagedIcebergCatalogAction::CreateTable {
            permit: Some(permit),
            ..
        } = &mut prepared.action
        else {
            return Err(CodecError::Kind);
        };
        let origin = permit.ordinary.take().ok_or(CodecError::Kind)?;
        let fields_sha256 = super::OrdinaryInitial::fields_sha256(&origin.fields)?;
        let original = origin.metadata;
        let seed = Self {
            prepared,
            fields_sha256,
            target: ImmutableObjectTarget {
                provider: original.provider,
                scope_sha256: original.scope_sha256,
                object_key: original.object_key,
                size_bytes: original.size_bytes,
                content_sha256: original.content_sha256,
            },
        };
        seed.append(&mut Vec::new())?;
        Ok(seed)
    }
    pub fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let ManagedIcebergCatalogAction::CreateTable {
            location,
            metadata_location,
            format_version: 2,
            permit: Some(permit),
            ..
        } = &self.prepared.action
        else {
            return Err(CodecError::Inconsistent);
        };
        if permit.generated.is_some()
            || permit.ordinary.is_some()
            || self.fields_sha256 == [0; 32]
            || self.target.scope_sha256 == [0; 32]
            || self.target.content_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        let (provider, bucket, prefix) = canonical_root(location)?;
        let (actual, host, key) = canonical_root(metadata_location)?;
        if actual != provider
            || self.target.provider != provider
            || bucket != host
            || self.target.object_key != key
            || !key
                .strip_prefix(prefix)
                .is_some_and(|s| s.starts_with("/metadata/"))
        {
            return Err(CodecError::Inconsistent);
        }
        self.prepared.append(out)?;
        self.target.append(out, MAX_METADATA_BYTES)?;
        out.extend(self.fields_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let seed = Self {
            prepared: ManagedIcebergCatalogIntent::read(r)?,
            target: ImmutableObjectTarget::read(r, MAX_METADATA_BYTES)?,
            fields_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        seed.append(&mut Vec::new())?;
        Ok(seed)
    }
    /// One execution owns the pending slot; conflicting SQL names, UUIDs and
    /// physical roots (including across catalog aliases) must all remain exclusive.
    pub fn slots(&self, generation: u64) -> Result<OrdinarySeedKeys, CodecError> {
        let [name, uuid, root] = self.claims()?;
        Ok(OrdinarySeedKeys {
            execution: name.slot_key(generation)?,
            name: name.key(generation)?,
            uuid: uuid.key(generation)?,
            root: root.key(generation)?,
        })
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORDINARY-ICEBERG-CREATE-SEED-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinarySeedKeys {
    pub execution: Vec<u8>,
    pub name: Vec<u8>,
    pub uuid: Vec<u8>,
    pub root: Vec<u8>,
}

/// Frozen consensus state. Only a verified *original* revision may be consumed by DDL CAS.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinarySeedSlot {
    pub seed: OrdinaryCreateSeed,
    pub reserved: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
}
impl OrdinarySeedSlot {
    pub fn advance(
        &mut self,
        action: &OriginalAction,
        digest: Hash,
        cut: PersistedLogId,
    ) -> Result<(), CodecError> {
        if !matches!(
            action,
            OriginalAction::Start | OriginalAction::Ack(_) | OriginalAction::Verify(_)
        ) {
            return Err(CodecError::Kind);
        }
        let (phase, cuts) = self.phase.advance_original(
            self.cuts,
            action,
            digest,
            cut,
            &self.seed.target,
            MAX_METADATA_BYTES,
        )?;
        cuts.require_reservation(self.reserved, cut)?;
        self.phase = phase;
        self.cuts = cuts;
        Ok(())
    }
    pub fn verified(
        &self,
        create: &ManagedIcebergCatalogIntent,
    ) -> Result<Option<&ImmutableObjectRef>, CodecError> {
        self.append(&mut Vec::new(), u64::MAX)?;
        create.append(&mut Vec::new())?;
        let FrameTransferPhase::Verified { revision, .. } = &self.phase else {
            return Ok(None);
        };
        let mut without_origin = create.clone();
        let ManagedIcebergCatalogAction::CreateTable {
            permit: Some(permit),
            ..
        } = &mut without_origin.action
        else {
            return Ok(None);
        };
        let Some(origin) = permit.ordinary.take() else {
            return Ok(None);
        };
        if without_origin != self.seed.prepared
            || super::OrdinaryInitial::fields_sha256(&origin.fields)? != self.seed.fields_sha256
            || origin.metadata != *revision
            || self.cuts.verified_cut().is_none()
        {
            return Ok(None);
        }
        self.seed
            .target
            .require_matches(revision, MAX_METADATA_BYTES)?;
        Ok(Some(revision))
    }
    pub fn append(&self, out: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.seed.append(out)?;
        self.reserved.append_payload(out);
        self.phase
            .append(out, &self.seed.target, MAX_METADATA_BYTES)?;
        self.cuts.append(self.phase.chronology(), out)?;
        let latest = self
            .cuts
            .verified_cut()
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved);
        if latest.index > revision {
            return Err(CodecError::Inconsistent);
        }
        self.cuts.require_reservation(self.reserved, latest)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let seed = OrdinaryCreateSeed::read(r)?;
        let reserved = PersistedLogId::read_payload(r)?;
        let phase = FrameTransferPhase::read(r, MAX_METADATA_BYTES)?;
        let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
        Ok(Self {
            seed,
            reserved,
            phase,
            cuts,
        })
    }
}

/// A typed secondary key claims a single physical/logical identity, not a
/// second copy of the slot or a second permission to submit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinarySeedClaim {
    pub execution: String,
    pub identity: OrdinaryClaimId,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OrdinaryClaimId {
    Name(crate::source::acl::TableIdentity, String),
    Uuid([u8; 16]),
    Root(String),
}
impl OrdinaryCreateSeed {
    pub fn candidate(&self) -> Result<super::super::ManagedIcebergTable, CodecError> {
        self.append(&mut Vec::new())?;
        let ManagedIcebergCatalogAction::CreateTable {
            namespace,
            table,
            table_uuid,
            location,
            metadata_location,
            format_version,
            ..
        } = &self.prepared.action
        else {
            return Err(CodecError::Kind);
        };
        Ok(super::super::ManagedIcebergTable {
            ordinary: None,
            generated: None,
            column_tags: Default::default(),
            tenant: self.prepared.tenant.clone(),
            catalog: self.prepared.catalog.clone(),
            catalog_incarnation: self.prepared.catalog_incarnation.clone(),
            catalog_revision: self.prepared.catalog_revision,
            namespace: namespace.clone(),
            table: table.clone(),
            table_uuid: *table_uuid,
            location: location.clone(),
            metadata_location: metadata_location.clone(),
            previous_metadata_location: None,
            format_version: *format_version,
            head_revision: 1,
        })
    }
    pub fn claims(&self) -> Result<[OrdinarySeedClaim; 3], CodecError> {
        let table = self.candidate()?;
        let owner = self.prepared.ddl_permit().ok_or(CodecError::Inconsistent)?;
        Ok(OrdinarySeedClaim::for_table(
            &table,
            &owner.owner.execution_id,
        ))
    }
}
impl OrdinarySeedClaim {
    pub fn for_table(table: &super::super::ManagedIcebergTable, execution: &str) -> [Self; 3] {
        [
            OrdinaryClaimId::Name(table.table_identity(), table.catalog_incarnation.clone()),
            OrdinaryClaimId::Uuid(table.table_uuid),
            OrdinaryClaimId::Root(table.location.clone()),
        ]
        .map(|identity| Self {
            identity,
            execution: execution.to_owned(),
        })
    }
    pub fn namespace_prefix(
        g: u64,
        tenant: &str,
        catalog: &str,
        incarnation: &str,
        namespace: &str,
    ) -> Result<Vec<u8>, CodecError> {
        use super::super::catalog::{append_name, source_prefix};
        let mut key = source_prefix(g, 6)?;
        for text in [tenant, catalog, incarnation, namespace] {
            append_name(&mut key, text)?;
        }
        Ok(key)
    }

    pub fn slot_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        if crate::state::execution_owner_scope(&self.execution)?
            != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        let mut key = super::super::catalog::source_prefix(g, 5)?;
        crate::command::framed(&mut key, self.execution.as_bytes())?;
        Ok(key)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        use super::super::catalog::{append_name, source_prefix};
        if let OrdinaryClaimId::Name(id, inc) = &self.identity {
            let mut key = Self::namespace_prefix(g, &id.tenant, &id.catalog, inc, &id.schema)?;
            append_name(&mut key, &id.table)?;
            return Ok(key);
        }
        let mut key = source_prefix(
            g,
            match self.identity {
                OrdinaryClaimId::Uuid(_) => 7,
                OrdinaryClaimId::Root(_) => 8,
                OrdinaryClaimId::Name(..) => unreachable!(),
            },
        )?;
        match &self.identity {
            OrdinaryClaimId::Name(..) => unreachable!(),
            OrdinaryClaimId::Uuid(id) => key.extend(super::super::table::uuid_bytes(*id)?),
            OrdinaryClaimId::Root(root) => key.extend(super::super::identity::root_hash(root)?),
        }
        Ok(key)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        use super::super::{catalog::append_name, table::append_location};
        if crate::state::execution_owner_scope(&self.execution)?
            != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        crate::command::framed(p, self.execution.as_bytes())?;
        match &self.identity {
            OrdinaryClaimId::Name(id, inc) => {
                p.push(1);
                id.append(p)?;
                append_name(p, inc)?;
            }
            OrdinaryClaimId::Uuid(id) => {
                p.push(2);
                p.extend(super::super::table::uuid_bytes(*id)?);
            }
            OrdinaryClaimId::Root(root) => {
                p.push(3);
                canonical_root(root)?;
                append_location(p, root)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let execution = String::from_utf8(crate::command::read_frame(r, 1024)?)
            .map_err(|_| CodecError::Utf8)?;
        let identity = match r.u8()? {
            1 => OrdinaryClaimId::Name(
                crate::source::acl::TableIdentity::read(r)?,
                super::super::catalog::read_name(r)?,
            ),
            2 => OrdinaryClaimId::Uuid(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?),
            3 => OrdinaryClaimId::Root(super::super::table::read_location(r)?),
            _ => return Err(CodecError::Kind),
        };
        let claim = Self {
            execution,
            identity,
        };
        claim.append(&mut Vec::new())?;
        Ok(claim)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinarySeedIntent {
    pub seed: OrdinaryCreateSeed,
    pub action: OriginalAction,
}
impl OrdinarySeedIntent {
    pub fn operation_id(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORDINARY-ICEBERG-SEED-OP-V17\0".to_vec();
        p.extend(self.seed.statement_sha256()?);
        p.push(self.action.number());
        Ok(Sha256::digest(p).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.seed.append(p)?;
        if matches!(self.action, OriginalAction::Commit(_)) {
            return Err(CodecError::Kind);
        }
        p.push(self.action.number());
        if let Some(proof) = self.action.proof() {
            if proof.start_sha256 == [0; 32] {
                return Err(CodecError::Inconsistent);
            }
            self.seed
                .target
                .require_matches(&proof.revision, MAX_METADATA_BYTES)?;
            p.extend(proof.start_sha256);
            proof.revision.append(p, MAX_METADATA_BYTES)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let seed = OrdinaryCreateSeed::read(r)?;
        let action = match r.u8()? {
            1 => OriginalAction::Reserve,
            2 => OriginalAction::Start,
            tag @ (3 | 4) => {
                let proof = crate::object::transfer::OriginalProof {
                    start_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                    revision: ImmutableObjectRef::read(r, MAX_METADATA_BYTES)?,
                };
                if tag == 3 {
                    OriginalAction::Ack(proof)
                } else {
                    OriginalAction::Verify(proof)
                }
            }
            _ => return Err(CodecError::Kind),
        };
        let intent = Self { seed, action };
        intent.append(&mut Vec::new())?;
        Ok(intent)
    }
}
