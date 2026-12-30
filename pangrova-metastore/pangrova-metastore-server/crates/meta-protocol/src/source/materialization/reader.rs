// SPDX-License-Identifier: Apache-2.0
//! Query reader authority. A generation hold and its original query identity
//! are durable in the same state cut; a physical table name grants nothing.
use super::*;
use crate::{
    index::Hash,
    managed::format::{IcebergHead, MAX_NATIVE_METADATA_BYTES},
    managed::iceberg::ManagedIcebergTable,
    source::{
        publication::DdlExecutionOwner,
        session::{hash, SqlOwner},
    },
};
use sha2::{Digest, Sha256};

pub(super) const READER: u8 = 16;
pub(super) const READER_HOLD: u8 = 17;
pub const MAX_READER_ROWS: usize = 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderIntent {
    pub owner: DdlExecutionOwner,
    pub acceptance: [u8; 32],
    pub subject: SqlOwner,
    pub authorization_revision: u64,
    pub publication_revision: u64,
    pub logical: TableIdentity,
    pub dependency:Option<DependencyWrite>,
}
impl ReaderIntent {
    pub(super) fn append_original(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.owner.append(p)?;
        require_hash(&self.acceptance)?;
        p.extend(self.acceptance);
        self.subject.append(p)?;
        identifier(&self.subject.tenant)?;
        if self.logical.tenant != self.subject.tenant
            || self.authorization_revision == 0
            || self.authorization_revision > i64::MAX as u64
            || self.publication_revision > i64::MAX as u64
            || self.logical.schema.eq_ignore_ascii_case(CANDIDATE_SCHEMA)
            || self
                .logical
                .table
                .to_ascii_lowercase()
                .starts_with(CANDIDATE_PREFIX)
            || self
                .logical
                .table
                .to_ascii_lowercase()
                .starts_with("__pg_dt_")
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.authorization_revision.to_be_bytes());
        p.extend(self.publication_revision.to_be_bytes());
        self.logical.append(p)
    }

    pub fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.append_original(p)?;if let Some(dependency)=&self.dependency{dependency.append(p,self)?;}Ok(())
    }
    fn read_original(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        Ok(Self{owner:DdlExecutionOwner::read(r)?,acceptance:hash(r)?,subject:SqlOwner::read(r)?,authorization_revision:r.u64()?,
            publication_revision:r.u64()?,logical:TableIdentity::read(r)?,dependency:None})
    }
    fn read_typed(r:&mut Cursor<'_>,typed:bool)->Result<Self,CodecError>{
        let mut v=Self::read_original(r)?;
        if typed {v.dependency=DependencyWrite::read_optional(r)?;if v.dependency.is_none(){return Err(CodecError::Kind)}}
        Ok(v)
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let mut v=Self::read_original(r)?;v.dependency=DependencyWrite::read_optional(r)?;Ok(v)
    }

    pub fn decode(body: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(body);
        let value = Self::read(&mut r)?;
        r.finish()?;
        let mut encoded = Vec::new();
        value.append(&mut encoded)?;
        if encoded != body {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }

    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-META-MATERIALIZATION-READER-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }

    // One operation per logical name under the original execution. A changed
    // cut or subject must conflict, not create a second generation observation.
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut p = b"PANGROVA-META-MATERIALIZATION-READER-OP-V17\0".to_vec();
        framed(&mut p, self.owner.execution_id.as_bytes())?;
        self.logical.append(&mut p)?;
        Ok(Sha256::digest(p).to_vec())
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        reader_key(g,&self.owner.execution_id,&self.logical)
    }

    pub fn transport_subject(
        &self,
    ) -> (crate::root::directory::RootActorRole, [u8; 32], Option<u64>) {
        (
            crate::root::directory::RootActorRole::Coordinator,
            self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision),
        )
    }
}

pub fn reader_key(g:u64,execution:&str,logical:&TableIdentity)->Result<Vec<u8>,CodecError>{
    let mut key=reader_prefix(g,execution)?;logical.append(&mut key)?;Ok(key)
}

pub fn reader_prefix(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    if crate::state::execution_owner_scope(execution)?
        != crate::root::directory::EXECUTION_OWNER_SCOPE
    {
        return Err(CodecError::Inconsistent);
    }
    let mut key = prefix(g, READER)?;
    framed(&mut key, execution.as_bytes())?;
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderGeneration {
    pub incarnation: [u8; 16],
    pub generation: [u8; 16],
    pub generation_revision: u64,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub table_uuid: [u8; 16],
    pub physical: String,
    pub native_head_revision: u64,
    pub native_snapshot: u64,
    pub native_head_sha256: [u8; 32],
    pub commit_fingerprint: [u8; 32],
    pub metadata_location_sha256: [u8; 32],
    pub metadata: ImmutableObjectRef,
}
impl ReaderGeneration {
    pub fn select(
        capture: &Capture,
        table: &ManagedIcebergTable,
        head: &IcebergHead,
    ) -> Result<Self, CodecError> {
        use crate::managed::iceberg::IcebergSnapshot;
        let accepted = head.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
        let snapshot = IcebergSnapshot {
            head_revision: head.head_revision,
            snapshot_id: accepted.snapshot_id,
            head_sha256: head.commitment()?,
        };
        snapshot.require_head(table, head)?;
        if !capture.matches_table(table)
            || accepted.fingerprint != capture.commit_fingerprint
            || capture.applied.index == 0
        {
            return Err(CodecError::Inconsistent);
        }
        let value = Self {
            incarnation: capture.declaration.identity.incarnation,
            generation: capture.refresh.generation(),
            generation_revision: capture.applied.index,
            catalog_incarnation: table.catalog_incarnation.clone(),
            catalog_revision: table.catalog_revision,
            table_uuid: table.table_uuid,
            physical: table.table.clone(),
            native_head_revision: snapshot.head_revision,
            native_snapshot: snapshot.snapshot_id,
            native_head_sha256: snapshot.head_sha256,
            commit_fingerprint: capture.commit_fingerprint,
            metadata_location_sha256: capture.metadata_location_sha256,
            metadata: head.metadata.clone(),
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }

    pub fn wire_bytes(&self)->Result<Vec<u8>,CodecError>{
        let mut bytes=Vec::new();
        self.append(&mut bytes)?;
        Ok(bytes)
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for value in [self.incarnation, self.generation, self.table_uuid] {
            if value == [0; 16] {
                return Err(CodecError::Inconsistent);
            }
            p.extend(value);
        }
        for value in [
            self.generation_revision,
            self.catalog_revision,
            self.native_head_revision,
            self.native_snapshot,
        ] {
            if value == 0 || value > i64::MAX as u64 {
                return Err(CodecError::Bounds);
            }
            p.extend(value.to_be_bytes());
        }
        identifier(&self.catalog_incarnation)?;
        framed(p, self.catalog_incarnation.as_bytes())?;
        identifier(&self.physical)?;
        let suffix = self
            .physical
            .strip_prefix(CANDIDATE_PREFIX)
            .ok_or(CodecError::Inconsistent)?;
        if suffix.len() != 32
            || !suffix
                .bytes()
                .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, self.physical.as_bytes())?;
        for value in [
            self.native_head_sha256,
            self.commit_fingerprint,
            self.metadata_location_sha256,
        ] {
            require_hash(&value)?;
            p.extend(value);
        }
        self.metadata.append(p, MAX_NATIVE_METADATA_BYTES)
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            incarnation: id(r)?,
            generation: id(r)?,
            table_uuid: id(r)?,
            generation_revision: r.u64()?,
            catalog_revision: r.u64()?,
            native_head_revision: r.u64()?,
            native_snapshot: r.u64()?,
            catalog_incarnation: string(r)?,
            physical: string(r)?,
            native_head_sha256: hash(r)?,
            commit_fingerprint: hash(r)?,
            metadata_location_sha256: hash(r)?,
            metadata: ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReaderSelection {
    Ordinary,
    Pending,
    Pinned(Box<ReaderGeneration>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderRow {
    pub intent: ReaderIntent,
    pub selection: ReaderSelection,
    pub admitted_at: InstantValue,
    pub valid_through: InstantValue,
}
impl ReaderRow {
    /// Canonical business observation for the authenticated exact-reader RPC.
    pub fn wire_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut body = Vec::new();
        self.append(&mut body)?;
        Ok(body)
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.intent.key(g)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.intent.append(p)?;
        self.admitted_at.validate()?;
        self.valid_through.validate()?;
        if self.admitted_at >= self.valid_through {
            return Err(CodecError::Inconsistent);
        }
        self.admitted_at.append(p);
        self.valid_through.append(p);
        match &self.selection {
            ReaderSelection::Ordinary => p.push(1),
            ReaderSelection::Pending => p.push(2),
            ReaderSelection::Pinned(generation) => {
                if generation.generation_revision > self.intent.publication_revision {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                generation.append(p)?;
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>,typed:bool) -> Result<Self, CodecError> {
        Ok(Self {
            intent: ReaderIntent::read_typed(r,typed)?,
            admitted_at: InstantValue::read(r)?,
            valid_through: InstantValue::read(r)?,
            selection: match r.u8()? {
                1 => ReaderSelection::Ordinary,
                2 => ReaderSelection::Pending,
                3 => ReaderSelection::Pinned(Box::new(ReaderGeneration::read(r)?)),
                _ => return Err(CodecError::Kind),
            },
        })
    }
    pub fn hold(&self, revision: u64) -> Result<Option<ReaderHold>, CodecError> {
        let ReaderSelection::Pinned(generation) = &self.selection else {
            return Ok(None);
        };
        Ok(Some(ReaderHold {
            generation: generation.generation,
            intent: self.intent.clone(),
            pin_revision: revision,
        }))
    }
}

/// Original immutable selected acknowledgement, written with the reader row
/// and reverse hold in one Raft batch. Its pin commitment survives legitimate
/// removal of the reader key and proves exactly which generation was held.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ReaderAcquisition {
    pub intent_sha256:Hash,
    pub row_sha256:Hash,
    pub selection:u8,
    pub generation:Option<[u8;16]>,
}
impl ReaderAcquisition {
    pub fn from_row(row:&ReaderRow)->Result<Self,CodecError>{
        let (selection,generation)=match &row.selection{
            ReaderSelection::Ordinary=>(1,None),ReaderSelection::Pending=>(2,None),
            ReaderSelection::Pinned(g)=>(3,Some(g.generation)),
        };
        let mut sha=Sha256::new();sha.update(b"PANGROVA-META-MATERIALIZATION-READER-PIN-ROW-V17\0");sha.update(row.wire_bytes()?);
        Ok(Self{intent_sha256:row.intent.digest()?,row_sha256:sha.finalize().into(),selection,generation})
    }
    pub fn require(&self)->Result<(),CodecError>{
        require_hash(&self.intent_sha256)?;require_hash(&self.row_sha256)?;
        if !matches!(self.selection,1..=3)||(self.selection==3)!=self.generation.is_some()
            ||self.generation==Some([0;16]){return Err(CodecError::Inconsistent)}Ok(())
    }
    // Intent digest remains the existing receipt prefix.
    pub(crate) fn append_extension(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.require()?;p.push(1);p.push(self.selection);
        if let Some(g)=self.generation{p.extend(g)}p.extend(self.row_sha256);Ok(())
    }
    pub(crate) fn read_extension(r:&mut Cursor<'_>,intent_sha256:Hash)->Result<Self,CodecError>{
        if r.u8()?!=1{return Err(CodecError::Kind)}
        let selection=r.u8()?;let generation=if selection==3{Some(id(r)?)}else{None};
        let v=Self{intent_sha256,row_sha256:hash(r)?,selection,generation};
        v.require()?;Ok(v)
    }
}

/// A bounded same-owner diagnostic, never a physical source or file grant.
#[derive(Clone,Debug)]
pub struct ReaderPinStateQuery{
    pub tenant:String,
    pub principal:String,
    pub authorization_revision:u64,
    pub minimum_publication_revision:u64,
    pub execution:String,
    pub name:TableIdentity,
    pub generation:[u8;16],
    pub original:Option<(ReaderIntent,u64)>,
}
impl ReaderPinStateQuery{
    pub fn validate(&self)->Result<(),CodecError>{
        self.name.append(&mut Vec::new())?;
        if self.tenant!=self.name.tenant||self.generation==[0;16]||self.authorization_revision==0
            ||self.authorization_revision>i64::MAX as u64||self.principal.is_empty()
            ||crate::state::execution_owner_scope(&self.execution)?!=crate::root::directory::EXECUTION_OWNER_SCOPE{
            return Err(CodecError::Inconsistent)
        }
        if let Some((intent,pin))=&self.original{
            intent.append(&mut Vec::new())?;
            if intent.owner.execution_id!=self.execution||intent.logical!=self.name||intent.subject.tenant!=self.tenant
                ||intent.subject.principal!=self.principal||intent.dependency.is_some()||*pin<=intent.publication_revision{
                return Err(CodecError::Inconsistent)
            }
        }Ok(())
    }
}
#[derive(Clone,Debug)]
pub struct ReaderPinStateObservation{
    pub intent:ReaderIntent,
    pub pin_revision:u64,
    pub generation:[u8;16],
    pub terminal:Option<([u8;16],u64)>,
    pub valid_through:InstantValue,
}

/// Reverse index used by retention. Expiry does not authorize deleting the
/// held generation; the original execution must reach its terminal drain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderHold {
    pub generation: [u8; 16],
    pub intent: ReaderIntent,
    pub pin_revision: u64,
}
impl ReaderHold {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut key = reader_hold_prefix(g, self.generation)?;
        framed(&mut key, self.intent.owner.execution_id.as_bytes())?;
        self.intent.logical.append(&mut key)?;
        Ok(key)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.generation == [0; 16]
            || self.pin_revision <= self.intent.publication_revision
            || self.pin_revision > i64::MAX as u64
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.generation);
        self.intent.append(p)?;
        p.extend(self.pin_revision.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>,typed:bool) -> Result<Self, CodecError> {
        Ok(Self {
            generation: id(r)?,
            intent: ReaderIntent::read_typed(r,typed)?,
            pin_revision: r.u64()?,
        })
    }
}
pub fn reader_hold_prefix(g: u64, generation: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    if generation == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut key = prefix(g, READER_HOLD)?;
    key.extend(generation);
    Ok(key)
}

/// Original signed Worker task selection. It cannot substitute a digest for
/// the actual immutable file membership proof.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderTaskSelection {
    pub intent: ReaderIntent,
    pub pin_revision: u64,
    pub plan_sha256: [u8; 32],
    pub split_sha256: [u8; 32],
    pub snapshot: u64,
    pub native_head_sha256: [u8; 32],
    pub metadata_sha256: [u8; 32],
    pub roster_sha256: [u8; 32],
    pub membership_sha256: [u8; 32],
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::ObjectProvider;

    fn intent() -> ReaderIntent {
        ReaderIntent {
            owner: DdlExecutionOwner {
                execution_id: "reader".into(),
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fence: 7,
                coordinator_certificate_sha256: [1; 32],
                coordinator_enrollment_revision: 4,
            },
            acceptance: [2; 32],
            subject: SqlOwner {
                tenant: "tenant".into(),
                principal: "alice".into(),
            },
            authorization_revision: 5,
            publication_revision: 9,
            dependency:None,
            logical: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "sales".into(),
                table: "rollup".into(),
            },
        }
    }

    fn at(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }

    #[test]
    fn original_reader_intent_replays_only_identical_body() {
        let original = intent();
        let mut body = Vec::new();
        original.append(&mut body).unwrap();
        assert_eq!(ReaderIntent::decode(&body).unwrap(), original);
        assert_eq!(
            meta_common::hex::encode_lower(&original.digest().unwrap()),
            "dab9431c4a199656cc4f1ce697867d73d3ded93a33903d105098fb6a66ca6ceb"
        );
        assert_eq!(
            meta_common::hex::encode_lower(&original.operation_id().unwrap()),
            "5360fbfbe345540dc0070cf5b4f099ce3e2b1dc1b43e5a12c92973c620888450"
        );
        body.push(0);
        assert!(ReaderIntent::decode(&body).is_err());
        let mut changed = original.clone();
        changed.publication_revision += 1;
        assert_eq!(
            changed.operation_id().unwrap(),
            original.operation_id().unwrap()
        );
        assert_ne!(changed.digest().unwrap(), original.digest().unwrap());
        changed.subject.tenant = "different".into();
        assert!(changed.digest().is_err());
        changed = original.clone();
        changed.logical.table = "__pangrova_mat_unsafe".into();
        assert!(changed.digest().is_err());
    }

    #[test]
    fn hold_is_an_immutable_generation_and_exact_original_execution_reverse_index() {
        let row = ReaderRow {
            intent: intent(),
            admitted_at: at(3),
            valid_through: at(20),
            selection: ReaderSelection::Pinned(Box::new(ReaderGeneration {
                incarnation: [1; 16],
                generation: [2; 16],
                generation_revision: 8,
                catalog_incarnation: "lake-inc".into(),
                catalog_revision: 3,
                table_uuid: [3; 16],
                physical: format!("__pangrova_mat_{}", "1".repeat(32)),
                native_head_revision: 8,
                native_snapshot: 77,
                native_head_sha256: [3; 32],
                commit_fingerprint: [4; 32],
                metadata_location_sha256: [5; 32],
                metadata: ImmutableObjectRef {
                    provider: ObjectProvider::S3,
                    scope_sha256: [5; 32],
                    object_key: "warehouse/metadata/v1.json".into(),
                    version_id: "version-1".into(),
                    size_bytes: 11,
                    content_sha256: [6; 32],
                },
            })),
        };
        let saved = MaterializationCell::Reader(Box::new(row.clone()));
        assert_eq!(
            MaterializationCell::decode(&saved.encode(10).unwrap()).unwrap(),
            (10, saved.clone())
        );
        assert!(saved.encode(9).is_err());
        let hold = row.hold(10).unwrap().unwrap();
        assert!(hold
            .key(4)
            .unwrap()
            .starts_with(&reader_hold_prefix(4, [2; 16]).unwrap()));
        let index = MaterializationCell::ReaderHold(Box::new(hold));
        assert_eq!(
            MaterializationCell::decode(&index.encode(10).unwrap()).unwrap(),
            (10, index.clone())
        );
        assert!(index.encode(11).is_err());
        // Original typed receipt binds the actually held generation and full
        // acquisition row, not only the previously requested query intent.
        use crate::source::publication::{SourceAuthorityReceipt,SourceOutcome};
        let acquired=ReaderAcquisition::from_row(&row).unwrap();
        let receipt=SourceAuthorityReceipt{
            operation_id:row.intent.operation_id().unwrap(),intent_sha256:[9;32],
            applied_revision:10,absolute_deadline:at(20),outcome:SourceOutcome::MaterializationReaderSelected(acquired.clone()),
        };
        let original=receipt.encode(8192).unwrap();
        assert_eq!(SourceAuthorityReceipt::decode(&original,8192).unwrap(),receipt);
        assert_eq!(acquired.generation,Some([2;16]));
        assert_eq!(acquired.selection,3);
        let mut changed=row.clone();
        let ReaderSelection::Pinned(generation)=&mut changed.selection else{unreachable!()};
        generation.generation=[8;16];
        let other=ReaderAcquisition::from_row(&changed).unwrap();
        assert_ne!(other.generation,acquired.generation);
        assert_ne!(other.row_sha256,acquired.row_sha256);
        assert_eq!(other.intent_sha256,acquired.intent_sha256);
        let mut invalid=acquired.clone();invalid.selection=1;assert!(invalid.require().is_err());
        let query=ReaderPinStateQuery{tenant:"tenant".into(),principal:"alice".into(),
            authorization_revision:5,minimum_publication_revision:9,execution:"reader".into(),
            name:row.intent.logical.clone(),generation:[2;16],original:Some((row.intent.clone(),10))};
        assert!(query.validate().is_ok());
        let mut foreign=query.clone();foreign.execution="another".into();assert!(foreign.validate().is_err());
        let mut wrong=query;wrong.original.as_mut().unwrap().1=9;assert!(wrong.validate().is_err());

    }
}
