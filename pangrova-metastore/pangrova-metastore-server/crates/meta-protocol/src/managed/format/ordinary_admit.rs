// SPDX-License-Identifier: Apache-2.0
//! A pending owner claim for one genuine foreground REDO. No transfer or publication grant.
use super::*;
use crate::managed::iceberg::OrdinaryAppendOwner;
use crate::storage::PersistedLogId;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryNativeRequest {
    pub owner: OrdinaryAppendOwner,
    pub original_redo: ImmutableObjectRef,
    pub redo_committed_at: u64,
}
impl OrdinaryNativeRequest {
    pub(crate) fn append(&self, b: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(b)?;
        self.original_redo
            .append(b, crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?;
        if self.redo_committed_at == 0 || self.redo_committed_at > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        b.extend(self.redo_committed_at.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            owner: OrdinaryAppendOwner::read(r)?,
            original_redo: ImmutableObjectRef::read(
                r,
                crate::journal::provider::MAX_JOURNAL_EVENT_BYTES,
            )?,
            redo_committed_at: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn matches(&self, w: &ManagedFormatWrite) -> Result<bool, CodecError> {
        self.append(&mut Vec::new())?;
        w.commitment()?;
        let owner = &self.owner;
        let t = &owner.write.scope.target;
        let i = &w.identity;
        Ok(w.format == ManagedFormat::Iceberg
            && w.owner == owner.write.owner
            && w.principal == owner.write.scope.principal
            && w.fingerprint == owner.write.commit_fingerprint
            && w.base_head_revision == owner.write.expected_head_revision
            && i.table.tenant == t.tenant
            && i.table.catalog == t.catalog
            && i.table.schema == t.schema
            && i.table.table == t.table
            && i.table_uuid == t.table_uuid
            && i.deployment_incarnation == t.catalog_incarnation
            && i.deployment_revision == owner.write.scope.catalog_revision
            && i.table_root == owner.table_root
            && i.storage_namespace_sha256 == owner.base.scope_sha256)
    }
    pub fn operation(&self, w: &ManagedFormatWrite) -> Result<Hash, CodecError> {
        if !self.matches(w)? {
            return Err(CodecError::Inconsistent);
        }
        let mut b = w.commitment()?.to_vec();
        self.append(&mut b)?;
        Ok(digest(
            b"PANGROVA-META-ORDINARY-NATIVE-PENDING-REDO-V17\0",
            &b,
        ))
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryNativeAdmission {
    pub request: OrdinaryNativeRequest,
    pub original_write: Hash,
    pub created: PersistedLogId,
}
impl OrdinaryNativeAdmission {
    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        if self.created.index != revision || revision <= self.request.redo_committed_at {
            return Err(CodecError::Inconsistent);
        }
        self.request.append(p)?;
        nonzero(&self.original_write)?;
        p.extend(self.original_write);
        self.created.append_payload(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let row = Self {
            request: OrdinaryNativeRequest::read(r)?,
            original_write: hash(r)?,
            created: PersistedLogId::read_payload(r)?,
        };
        row.append(&mut Vec::new(), row.created.index)?;
        Ok(row)
    }
    pub fn require_journal(&self, j: &ManagedFormatJournal) -> Result<(), CodecError> {
        if self.created != j.created
            || self.original_write != j.write.commitment()?
            || !self.request.matches(&j.write)?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

/// The authenticated writer may select only its existing committed original REDO.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryNativeQuery {
    pub owner: OrdinaryAppendOwner,
}
impl OrdinaryNativeQuery {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = vec![1];
        self.owner.append(&mut p)?;
        Ok(p)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > 32 * 1024 {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let q = Self {
            owner: OrdinaryAppendOwner::read(&mut r)?,
        };
        if q.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(q)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn observation(
        &self,
        head: &IcebergHead,
        ns: &NativeProofNamespace,
        subject: Hash,
        admission: Hash,
        redo: &ImmutableObjectRef,
        at: u64,
        event: [u8; 16],
    ) -> Result<Vec<u8>, CodecError> {
        if event == [0; 16]
            || at == 0
            || at > i64::MAX as u64
            || head.metadata != self.owner.base
            || head.head_revision != self.owner.write.expected_head_revision
        {
            return Err(CodecError::Inconsistent);
        }
        let mut b = vec![1];
        b.extend(Sha256::digest(self.encode()?));
        framed(&mut b, &head.identity.native_catalog_namespace_id)?;
        ns.require_disjoint(&head.identity)?;
        ns.append(&mut b)?;
        for h in [
            subject,
            admission,
            head.declaration_sha256,
            head.commitment()?,
        ] {
            nonzero(&h)?;
            b.extend(h);
        }
        redo.append(&mut b, crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?;
        b.extend(at.to_be_bytes());
        b.extend(event);
        Ok(b)
    }
}

/// Reserve the *first* SDK metadata target against both actual, installed empty roots.
/// Never infer absence for an existing tree: that case needs original immutable page paths.
pub fn reserve_first_original(
    j: &ManagedFormatJournal,
    custody: &crate::managed::names::NativeNameCustody,
    source: &crate::managed::iceberg::OrdinaryAppendObject,
    id: crate::managed::slots::NativeSlotId,
    at: PersistedLogId,
) -> Result<
    (
        ManagedFormatJournal,
        crate::managed::names::NativeNameCustody,
    ),
    CodecError,
> {
    use crate::{
        index::pages::OriginalPath,
        managed::{
            names::{NativeNameClaim, NativeNameFold, NativeNameKeyKind, NativeNameRoot},
            slots::{
                MAX_ACTIVE_WINDOW_BYTES, MAX_ACTIVE_WINDOW_SLOTS, NativeSlotDomain, NativeSlotKind,
                NativeSlotPlan, NativeSlotWindow,
            },
        },
    };
    let write = &j.write;
    let root = &custody.published;
    if !matches!(j.phase, ManagedFormatJournalPhase::PendingNeverDispatched)
        || j.created.index >= at.index
        || !j.created.at_or_before(at)
        || custody.changed_at.index >= at.index
        || !custody.changed_at.at_or_before(at)
        || custody.active.is_some()
        || root != &NativeNameRoot::empty()
        || write.owner != source.owner.write.owner
        || write.fingerprint != source.owner.write.commit_fingerprint
        || write.identity.table_root != source.owner.table_root
        || write.proof_namespace.exclusive_namespace_sha256
            != custody.domain.exclusive_namespace_sha256
    {
        return Err(CodecError::Inconsistent);
    }
    source.validate()?;
    let w = NativeSlotWindow::new(
        MAX_ACTIVE_WINDOW_SLOTS as u16,
        MAX_ACTIVE_WINDOW_BYTES as u64,
    )?;
    let d = NativeSlotDomain { write };
    let primary = OriginalPath::empty_tree(&d, d.primary_identity(id)?)?;
    let target = OriginalPath::empty_tree(&d, d.target_identity(&source.target.object_key)?)?;
    let next = w.reserve(
        write,
        NativeSlotPlan {
            reservation: id,
            ordinal: 1,
            write_sha256: write.commitment()?,
            kind: NativeSlotKind::IcebergOriginal,
            target: source.target.clone(),
        },
        &primary,
        &target,
        at,
    )?;
    let [original] = next.active.as_slice() else {
        return Err(CodecError::Inconsistent);
    };
    let claim = NativeNameClaim::from_slot(write, original)?;
    let d = &custody.domain;
    let scope = OriginalPath::empty_tree(d, d.identity(&claim, NativeNameKeyKind::ScopeKey)?)?;
    let uri = OriginalPath::empty_tree(d, d.identity(&claim, NativeNameKeyKind::ProviderUri)?)?;
    let fold = NativeNameFold::begin(d, root, write, original, &scope, &uri, at)?;
    let c = crate::managed::names::NativeNameCustody {
        active: Some(fold),
        changed_at: at,
        ..custody.clone()
    };
    let j = ManagedFormatJournal {
        phase: ManagedFormatJournalPhase::Staging {
            window: next,
            fold: None,
            changed_at: at,
        },
        ..j.clone()
    };
    j.commitment()?;
    c.commitment()?;
    Ok((j, c))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        managed::{
            iceberg::{ManagedTableTarget, OrdinaryAppendObject},
            names::{NativeNameCustody, NativeNameDomain, NativeNameRoot},
            slots::{NativeSlotId, NativeSlotPhase},
        },
        object::{ImmutableObjectTarget, ObjectProvider},
        source::quality::{QualityScope, WriteQualityQuery},
    };
    fn at(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 2,
            node_id: 3,
            index,
        }
    }
    #[test]
    fn admitted_redo_and_real_reserved_name_never_report_a_provider_start() {
        let mut w = crate::managed::slots::tests::write();
        w.format = ManagedFormat::Iceberg;
        let t = &w.identity;
        let base = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: t.storage_namespace_sha256,
            object_key: "db/t/metadata/initial.metadata.json".into(),
            size_bytes: 223,
            version_id: "v1".into(),
            content_sha256: [82; 32],
        };
        let o = OrdinaryAppendOwner {
            write: WriteQualityQuery {
                owner: w.owner.clone(),
                acceptance_sha256: [18; 32],
                scope: QualityScope {
                    principal: w.principal.clone(),
                    authorization_revision: 1,
                    catalog_revision: t.deployment_revision,
                    target: ManagedTableTarget {
                        tenant: t.table.tenant.clone(),
                        catalog: t.table.catalog.clone(),
                        catalog_incarnation: t.deployment_incarnation.clone(),
                        schema: t.table.schema.clone(),
                        table: t.table.table.clone(),
                        table_uuid: t.table_uuid,
                    },
                },
                expected_head_revision: w.base_head_revision,
                commit_fingerprint: w.fingerprint,
            },
            policy: [24; 32],
            parent: w.base_head_sha256,
            table_root: t.table_root.clone(),
            base_uri: "s3://bucket/db/t/metadata/initial.metadata.json".into(),
            base,
        };
        let mut req = OrdinaryNativeRequest {
            owner: o.clone(),
            original_redo: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [32; 32],
                object_key: "journal/redo.bin".into(),
                size_bytes: 100,
                version_id: "redo-v1".into(),
                content_sha256: [33; 32],
            },
            redo_committed_at: 3,
        };
        let old = req.operation(&w).unwrap();
        let query = OrdinaryNativeQuery { owner: o.clone() };
        assert_eq!(
            OrdinaryNativeQuery::decode(&query.encode().unwrap()).unwrap(),
            query
        );
        let mut trailing = query.encode().unwrap();
        trailing.push(0);
        assert!(OrdinaryNativeQuery::decode(&trailing).is_err());
        req.redo_committed_at += 1;
        assert_ne!(req.operation(&w).unwrap(), old);
        req.redo_committed_at -= 1;
        let j = ManagedFormatJournal {
            write: w.clone(),
            created: at(4),
            phase: ManagedFormatJournalPhase::PendingNeverDispatched,
        };
        let ad = OrdinaryNativeAdmission {
            request: req.clone(),
            original_write: w.commitment().unwrap(),
            created: j.created,
        };
        ad.require_journal(&j).unwrap();
        let n = &w.proof_namespace;
        let new = NativeNameCustody {
            last_promotion:None,confirmed_scope:Vec::new(),
            domain: NativeNameDomain {
                exclusive_namespace_sha256: n.exclusive_namespace_sha256,
                proof_root_uri: n.root_uri.clone(),
                proof_provider_scope_sha256: n.provider_scope_sha256,
            },
            original_origin: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: n.provider_scope_sha256,
                object_key: format!(
                    "private/native-proof/native-origin/signed-proof/{}.bin",
                    crate::source::publication::hex(&[55; 32])
                ),
                size_bytes: 120,
                version_id: "origin-v1".into(),
                content_sha256: [55; 32],
            },
            published: NativeNameRoot::empty(),
            active: None,
            changed_at: at(2),
        };
        let uri = "s3://bucket/db/t/metadata/manifest.avro";
        let slot = OrdinaryAppendObject {
            owner: o,
            id: Sha256::digest(uri.as_bytes())[..16].try_into().unwrap(),
            uri: uri.into(),
            target: ImmutableObjectTarget {
                provider: ObjectProvider::S3,
                scope_sha256: t.storage_namespace_sha256,
                object_key: "db/t/metadata/manifest.avro".into(),
                size_bytes: 25,
                content_sha256: [34; 32],
            },
        };
        let id = NativeSlotId::from_sequence(1).unwrap();
        let (staging, custody) = reserve_first_original(&j, &new, &slot, id, at(5)).unwrap();
        ad.require_journal(&staging).unwrap();
        let ManagedFormatJournalPhase::Staging {
            window,
            fold: None,
            changed_at,
        } = &staging.phase
        else {
            panic!("wrong native journal")
        };
        assert_eq!(*changed_at, at(5));
        let [reserved] = window.active.as_slice() else {
            panic!("wrong native inventory")
        };
        assert_eq!(reserved.phase, NativeSlotPhase::Reserved);
        assert_eq!(window.checkpoint.original_verified_count, 0);
        let fold = custody.active.as_ref().unwrap();
        fold.require_selected(&custody.domain, &custody.published, &w, reserved)
            .unwrap();
        assert!(custody.published.node(&custody.domain).unwrap().is_none());
        assert!(reserve_first_original(&j, &custody, &slot, id, at(6)).is_err());
        assert!(reserve_first_original(&staging, &new, &slot, id, at(6)).is_err());
        super::super::native_control::check_first_original(staging.clone(), custody.clone());
        let mut foreign = slot;
        foreign.owner.write.commit_fingerprint = [59; 32];
        assert!(reserve_first_original(&j, &new, &foreign, id, at(5)).is_err());
    }
}
