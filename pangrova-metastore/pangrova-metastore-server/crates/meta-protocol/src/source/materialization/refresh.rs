// SPDX-License-Identifier: Apache-2.0
//! First refresh binds a specific declaration and native source vector to one execution.
//! The result may become readable only together with the original native table CAS.
use super::*;
use crate::{
    index::Hash,
    managed::iceberg::ManagedIcebergTable,
    source::definition::{Decode, Parameters},
    source::session::hash,
    storage::PersistedLogId,
};
use sha2::{Digest, Sha256};

pub const CANDIDATE_SCHEMA: &str = "__pangrova_materializations";
pub const CANDIDATE_PREFIX: &str = "__pg_mat_";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refresh {
    pub prepared: Box<ManagedIcebergTable>,
    pub request: Request,
    pub definition_sha256: Hash,
    pub source_heads: Vec<u64>,
}

pub fn refresh_key(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, REFRESH)?;
    framed(&mut p, execution.as_bytes())?;
    Ok(p)
}

impl Refresh {
    pub fn generation(&self) -> [u8; 16] {
        let h = Sha256::digest(self.request.owner.execution_id.as_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(&h[..16]);
        id
    }

    pub fn candidate(&self) -> String {
        format!(
            "{CANDIDATE_PREFIX}{:032x}",
            u128::from_be_bytes(self.generation())
        )
    }

    pub fn publication(&self) -> PublicationId {
        let id = &self.request.identity;
        PublicationId {
            name: id.name.clone(),
            catalog_incarnation: id.catalog_incarnation.clone(),
            generation_id: self.generation(),
        }
    }

    pub fn current(&self, row: &Declaration) -> bool {
        !row.suspended
            && self.request.identity == row.identity
            && row.epoch.checked_add(1) == Some(self.request.epoch)
            && row.original.content_sha256 == self.definition_sha256
    }

    pub fn prepared_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let row = &self.prepared;
        crate::managed::iceberg::table_key(
            g,
            &row.tenant,
            &row.catalog,
            &row.catalog_incarnation,
            &row.namespace,
            &row.table,
        )
    }

    pub fn owns_metadata(&self, location: &str) -> bool {
        let prefix = format!("{}/metadata/", self.prepared.location.trim_end_matches('/'));
        location.strip_prefix(&prefix).is_some_and(|tail| {
            !tail.is_empty()
                && !tail.ends_with('/')
                && crate::managed::iceberg::table_root_key(1, location).is_ok()
        })
    }

    fn validate_candidate(&self) -> Result<(), CodecError> {
        let row = &self.prepared;
        let id = &self.request.identity;
        if row.tenant != id.name.tenant
            || row.catalog != id.name.catalog
            || row.catalog_incarnation != id.catalog_incarnation
            || row.catalog_revision != id.catalog_revision
            || row.namespace != CANDIDATE_SCHEMA
            || row.table != self.candidate()
            || row.previous_metadata_location.is_some()
            || row.head_revision != 1
            || row.column_tags != Default::default()
            || id.sources.iter().any(|s| s.table_uuid == row.table_uuid)
            || !self.owns_metadata(&row.metadata_location)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.request.append(p)?;
        if self.request.epoch == 0
            || self.request.identity.sources.len() != self.source_heads.len()
            || self.generation() == [0; 16]
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.definition_sha256)?;
        p.extend(self.definition_sha256);
        for revision in &self.source_heads {
            if !(1..=i64::MAX as u64).contains(revision) {
                return Err(CodecError::Bounds);
            }
            p.extend(revision.to_be_bytes());
        }
        self.validate_candidate()?;
        self.prepared.append(p)
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let request = Request::read(r)?;
        let definition_sha256 = hash(r)?;
        let source_heads = (0..request.identity.sources.len())
            .map(|_| r.u64())
            .collect::<Result<_, _>>()?;
        Ok(Self {
            request,
            definition_sha256,
            source_heads,
            prepared: Box::new(ManagedIcebergTable::read(r)?),
        })
    }

    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut body = b"PANGROVA-META-MATERIALIZATION-REFRESH-V17\0".to_vec();
        self.append(&mut body)?;
        Ok(Sha256::digest(body).to_vec())
    }
}

/// Kept independently of the query history retention horizon.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Capture {
    pub refresh: Refresh,
    pub declaration: Declaration,
    pub table_uuid: [u8; 16],
    pub head_revision: u64,
    pub metadata_location_sha256: Hash,
    pub commit_fingerprint: Hash,
    pub applied: PersistedLogId,
    pub published_at: InstantValue,
    pub redo: ImmutableObjectRef,
    pub proposal: ImmutableObjectRef,
}
impl Capture {
    pub fn table_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.refresh.prepared_key(generation)
    }

    pub fn matches_table(&self, row: &crate::managed::iceberg::ManagedIcebergTable) -> bool {
        let id = &self.declaration.identity;
        row.tenant == id.name.tenant
            && row.catalog == id.name.catalog
            && row.catalog_incarnation == id.catalog_incarnation
            && row.catalog_revision == id.catalog_revision
            && row.namespace == CANDIDATE_SCHEMA
            && row.table == self.refresh.candidate()
            && row.format_version == self.refresh.prepared.format_version
            && self.refresh.owns_metadata(&row.metadata_location)
            && row.location == self.refresh.prepared.location
            && row.previous_metadata_location.as_ref()
                == Some(&self.refresh.prepared.metadata_location)
            && row.table_uuid == self.table_uuid
            && row.head_revision == self.head_revision
            && Sha256::digest(row.metadata_location.as_bytes())[..] == self.metadata_location_sha256
    }
    pub fn matches(&self, row: &Declaration, revision: u64) -> bool {
        row.active.as_ref().is_some_and(|active| {
            active.id == self.refresh.generation()
                && active.revision == revision
                && self.applied.index == revision
                && active.published_at == self.published_at
        }) && self.declaration.identity == row.identity
            && self.declaration.original == row.original
            && self.declaration.reserved == row.reserved
            && self.declaration.cuts == row.cuts
            && self.declaration.created == row.created
            && self.refresh.request.epoch <= row.epoch
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        capture_key(g, &self.refresh.generation())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.table_uuid != self.refresh.prepared.table_uuid
            || self.head_revision != 2
            || !self.refresh.current(&self.declaration)
            || self.published_at < self.declaration.updated
            || self
                .declaration
                .active
                .as_ref()
                .is_some_and(|previous| previous.revision >= self.applied.index)
            || self.redo == self.proposal
        {
            return Err(CodecError::Inconsistent);
        }
        self.refresh.append(p)?;
        self.declaration.append(p)?;
        p.extend(self.table_uuid);
        p.extend(self.head_revision.to_be_bytes());
        require_hash(&self.metadata_location_sha256)?;
        require_hash(&self.commit_fingerprint)?;
        p.extend(self.metadata_location_sha256);
        p.extend(self.commit_fingerprint);
        self.applied.append_payload(p);
        self.published_at.validate()?;
        self.published_at.append(p);
        self.redo.append(p, MAX_BODY)?;
        self.proposal.append(p, MAX_BODY)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            refresh: Refresh::read(r)?,
            declaration: Declaration::read(r)?,
            table_uuid: id(r)?,
            head_revision: r.u64()?,
            metadata_location_sha256: hash(r)?,
            commit_fingerprint: hash(r)?,
            applied: PersistedLogId::read_payload(r)?,
            published_at: InstantValue::read(r)?,
            redo: ImmutableObjectRef::read(r, MAX_BODY)?,
            proposal: ImmutableObjectRef::read(r, MAX_BODY)?,
        })
    }
}
pub fn capture_key(g: u64, generation: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, CAPTURE)?;
    p.extend(generation);
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{publication::DdlExecutionOwner, session::SqlOwner};

    fn uuid(most: u64, least: u64) -> [u8; 16] {
        ((u128::from(most) << 64) | u128::from(least)).to_be_bytes()
    }

    fn refresh() -> Refresh {
        Refresh {
            request: Request {
                owner: DdlExecutionOwner {
                    execution_id: "refresh".into(),
                    owner_id: "coord".into(),
                    owner_incarnation: "inc".into(),
                    fence: 3,
                    coordinator_certificate_sha256: [0x19; 32],
                    coordinator_enrollment_revision: 1,
                },
                acceptance: [0x21; 32],
                revision: 1,
                epoch: 1,
                identity: Identity {
                    subject: SqlOwner {
                        tenant: "tenant".into(),
                        principal: "alice".into(),
                    },
                    name: TableIdentity {
                        tenant: "tenant".into(),
                        catalog: "lake".into(),
                        schema: "sales".into(),
                        table: "totals".into(),
                    },
                    catalog_incarnation: "lake-1".into(),
                    catalog_revision: 2,
                    incarnation: uuid(1, 2),
                    dynamic_table: true,
                    sources: vec![ManagedTableTarget {
                        tenant: "tenant".into(),
                        catalog: "lake".into(),
                        catalog_incarnation: "lake-1".into(),
                        schema: "raw".into(),
                        table: "items".into(),
                        table_uuid: uuid(3, 4),
                    }],
                },
            },
            definition_sha256: [0x26; 32],
            prepared: Box::new(ManagedIcebergTable {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "lake-1".into(),
                catalog_revision: 2,
                namespace: CANDIDATE_SCHEMA.into(),
                table: "__pg_mat_d6cc0a088c07683c65cd266860cab8d9".into(),
                table_uuid: uuid(5, 9),
                location: "s3://bucket/root/gen".into(),
                metadata_location: "s3://bucket/root/gen/metadata/v1.json".into(),
                previous_metadata_location: None,
                format_version: 2,
                head_revision: 1,
                column_tags: Default::default(),
                generated: None,
            }),
            source_heads: vec![7],
        }
    }
    #[test]
    fn original_matches_java_and_rejects_inconsistent_cuts() {
        let mut original = refresh();
        let id = original.operation_id().unwrap();
        assert_eq!(
            crate::source::publication::hex(&id.as_slice().try_into().unwrap()),
            "21b230d717895afa9752d8b1ddc2b076fe7e5f364e5dd3b2d28137bb6f9dcc43"
        );
        let cell = MaterializationCell::Refresh(Box::new(original.clone()));
        let bytes = cell.encode(13).unwrap();
        assert_eq!(MaterializationCell::decode(&bytes).unwrap(), (13, cell));
        assert!(MaterializationCell::decode(&bytes[..bytes.len() - 1]).is_err());
        assert!(original.owns_metadata("s3://bucket/root/gen/metadata/v2.json"));
        assert!(!original.owns_metadata("s3://bucket/root/gen/metadata/../../other.json"));
        assert!(!original.owns_metadata("s3://bucket/root/other/metadata/v2.json"));
        let mut substituted = original.clone();
        substituted.prepared.table = "wrong".into();
        assert!(substituted.operation_id().is_err());
        substituted = original.clone();
        substituted.prepared.head_revision = 2;
        assert!(substituted.operation_id().is_err());
        substituted = original.clone();
        substituted.prepared.table_uuid = uuid(3, 4);
        assert!(substituted.operation_id().is_err());
        original.request.epoch = 2;
        assert_ne!(original.operation_id().unwrap(), id);
        original.request.epoch = 1;
        original.source_heads[0] = 8;
        assert_ne!(original.operation_id().unwrap(), id);
        for cut in [vec![], vec![0], vec![u64::MAX], vec![1, 2]] {
            original.source_heads = cut;
            assert!(original.operation_id().is_err());
        }
    }
    #[test]
    fn capture_binds_declaration_and_commit_but_survives_suspend() {
        use crate::object::{transfer::OriginalTransferCuts, ObjectProvider};
        let at = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let cut = |index| PersistedLogId {
            term: 5,
            node_id: 1,
            index,
        };
        let reference = |name: &str, digest| ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            object_key: format!("private/{name}"),
            version_id: format!("exact-{name}"),
            size_bytes: 77,
            content_sha256: [digest; 32],
        };
        let request = refresh();
        let mut row = Declaration {
            active: None,
            identity: request.request.identity.clone(),
            epoch: 0,
            suspended: false,
            created: at(100),
            updated: at(100),
            original: reference("definition", 0x26),
            reserved: cut(1),
            cuts: OriginalTransferCuts::reserved()
                .started(cut(2))
                .unwrap()
                .acknowledged(cut(3))
                .unwrap()
                .verified(cut(4))
                .unwrap(),
        };
        let capture = Capture {
            refresh: request.clone(),
            declaration: row.clone(),
            table_uuid: uuid(5, 9),
            head_revision: 2,
            metadata_location_sha256: [9; 32],
            commit_fingerprint: [8; 32],
            applied: cut(12),
            published_at: at(109),
            redo: reference("redo", 7),
            proposal: reference("proposal", 6),
        };
        assert!(request.current(&row));
        row.epoch = 1;
        row.active = Some(ActiveGeneration {
            id: request.generation(),
            revision: 12,
            published_at: at(109),
        });
        row.updated = at(109);
        assert!(!request.current(&row));
        assert!(capture.matches(&row, 12));
        assert!(!capture.matches(&row, 13));
        row.epoch = 2;
        row.suspended = true;
        row.updated = at(110);
        assert!(capture.matches(&row, 12));
        for (n, cell) in [
            (12, MaterializationCell::Capture(Box::new(capture.clone()))),
            (13, MaterializationCell::Declared(Box::new(row.clone()))),
        ] {
            let bytes = cell.encode(n).unwrap();
            assert_eq!(MaterializationCell::decode(&bytes).unwrap(), (n, cell));
        }
        row.identity.incarnation = uuid(5, 6);
        assert!(!capture.matches(&row, 12));
        let mut torn = capture.clone();
        torn.proposal = torn.redo.clone();
        assert!(MaterializationCell::Capture(Box::new(torn))
            .encode(12)
            .is_err());
        let mut stale = capture;
        stale.declaration.suspended = true;
        assert!(MaterializationCell::Capture(Box::new(stale))
            .encode(12)
            .is_err());
    }
}
