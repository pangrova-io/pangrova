// SPDX-License-Identifier: Apache-2.0
//! Managed Lance declaration. The original column document and physical
//! schema fingerprint have distinct hashes and are never interchangeable.
use super::{
    acl::TableIdentity,
    publication::{DdlExecutionOwner, SourceHead, SourceIdentity},
    session::{hash, require_hash, SqlOwner},
};
use crate::{
    command::{canonical_uuid, framed, opaque, read_frame, InstantValue},
    index::Hash,
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub mod dataset_blob;
pub mod dataset_flight;
pub mod namespace;
pub mod binding;
pub mod retention;
pub mod reader;
pub mod official_btree;
pub mod read_control;
pub mod protected_task;
pub mod scalar_read;
pub mod quality_read;
pub mod preplan;

pub const TAG: u8 = 102;
const MAX_DECLARATION: usize = 48 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Declaration {
    pub source: SourceIdentity,
    pub schema_sha256: Hash,
    pub declaration_sha256: Hash,
    pub document: Vec<u8>,
}
impl Declaration {
    /// Only a typed EVENT_TABLE declaration may advance from SQL CREATE to MemWAL.
    /// Parse the original document without normalizing or rewriting its signed bytes.
    pub fn event_table(&self) -> bool {
        #[derive(serde::Deserialize)]
        struct Properties {
            #[serde(rename = "cdc.target.kind")]
            kind: String,
            #[serde(rename = "primary-key")]
            primary_key: String,
        }
        #[derive(serde::Deserialize)]
        struct Table {
            properties: Properties,
        }
        serde_json::from_slice::<Table>(&self.document).is_ok_and(|table| {
            table.properties.kind == "EVENT_TABLE" && table.properties.primary_key == "event_id"
        })
    }

    pub fn initial(&self) -> SourceHead {
        SourceHead {
            source: self.source.clone(),
            schema_sha256: self.schema_sha256,
            head_revision: 1,
            version: 0,
            rows: 0,
            ordinary: None,
            accepted: None,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        require_hash(&self.schema_sha256)?;
        if !canonical_uuid(&self.source.table_id)
            || !self
                .source
                .dataset_uri
                .ends_with(&format!("/{}.lance", self.source.table_id))
            || self.document.is_empty()
            || self.document.len() > MAX_DECLARATION
            || Hash::from(Sha256::digest(&self.document)) != self.declaration_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.schema_sha256);
        p.extend(self.declaration_sha256);
        framed(p, &self.document)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            source: SourceIdentity::read(r)?,
            schema_sha256: hash(r)?,
            declaration_sha256: hash(r)?,
            document: read_frame(r, MAX_DECLARATION)?,
        })
    }
}

/// Resolves the original physical claim independently of the current catalog and ACL.
pub fn physical_key(g: u64, uri: &str) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(g)?;
    key.extend([TAG, 2]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.extend(Sha256::digest(uri.as_bytes()));
    Ok(key)
}

pub fn declaration_key(g: u64, id: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(g)?;
    key.extend([TAG, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.extend(id);
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Slot {
    Document(Declaration),
    Name(Box<binding::Name>),
    Vacated(Box<binding::Name>),
    Bound(Box<binding::Current>),
    PreviousName { name: Box<binding::Name>, bound_at: u64 },
    /// Exact logical name at retirement, independent of the original birth name.
    RetiredName { name: Box<binding::Name>, bound_at: u64 },
    Physical(SourceIdentity),
    /// Historical proof only. Live readers and writers require Document and the current name.
    RetiredEmpty { original: Declaration, created: u64 },
    RetiredPublished {
        original: Declaration,
        created: u64,
        published: u64,
        head: Box<SourceHead>,
    },
}
impl Slot {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Document(d) | Self::RetiredEmpty { original: d, .. }
            | Self::RetiredPublished { original: d, .. } => {
                declaration_key(g, d.source.table_uuid()?)
            }
            Self::Name(v) => v.key(g),
            Self::Vacated(v) => binding::vacated_key(g, &v.table),
            Self::PreviousName { name, bound_at } => binding::previous_key(g, name.uuid, *bound_at),
            Self::RetiredName { name, .. } => binding::current_key(g, name.uuid),
            Self::Bound(v) => binding::current_key(g, v.head.source.table_uuid()?),
            Self::Physical(s) => physical_key(g, &s.dataset_uri),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Document(d) => {
                p.push(1);
                d.append(p)
            }
            Self::Name(v) => {
                p.push(5);
                v.append(p)
            }
            Self::Vacated(v) => {
                p.push(8);
                v.append(p)
            }
            Self::PreviousName { name, bound_at } => {
                revision(*bound_at)?;
                p.push(9);
                p.extend(bound_at.to_be_bytes());
                name.append(p)
            }
            Self::RetiredName { name, bound_at } => {
                revision(*bound_at)?;
                p.push(7);
                p.extend(bound_at.to_be_bytes());
                name.append(p)
            }
            Self::Bound(v) => {
                p.push(6);
                v.append(p)
            }
            Self::Physical(s) => {
                p.push(2);
                s.append(p)
            }
            Self::RetiredPublished { original, created, published, head } => {
                revision(*created)?;
                revision(*published)?;
                if created >= published || original.event_table() || head.version == 0
                    || original.source != head.source || original.schema_sha256 != head.schema_sha256
                    || head.version.checked_add(1) != Some(head.head_revision)
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(4);
                p.extend(created.to_be_bytes());
                p.extend(published.to_be_bytes());
                original.append(p)?;
                head.append(p)
            }
            Self::RetiredEmpty { original, created } => {
                revision(*created)?;
                if original.event_table() {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                p.extend(created.to_be_bytes());
                original.append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Document(Declaration::read(r)?)),
            2 => Ok(Self::Physical(SourceIdentity::read(r)?)),
            9 => Ok(Self::PreviousName {
                bound_at: r.u64()?,
                name: Box::new(binding::Name::read(r)?),
            }),
            8 => Ok(Self::Vacated(Box::new(binding::Name::read(r)?))),
            7 => Ok(Self::RetiredName {
                bound_at: r.u64()?,
                name: Box::new(binding::Name::read(r)?),
            }),
            5 => Ok(Self::Name(Box::new(binding::Name::read(r)?))),
            6 => Ok(Self::Bound(Box::new(binding::Current::read(r)?))),
            4 => Ok(Self::RetiredPublished {
                created: r.u64()?,
                published: r.u64()?,
                original: Declaration::read(r)?,
                head: Box::new(SourceHead::read(r)?),
            }),
            3 => Ok(Self::RetiredEmpty {
                created: r.u64()?,
                original: Declaration::read(r)?,
            }),
            _ => Err(CodecError::NonCanonical),
        }
    }
}

/// Original worker run selected by the independently authenticated maintenance RPC.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Maintenance {
    pub run: [u8; 16],
    pub epoch: i64,
    pub fence: i64,
    pub catalog: Hash,
    pub table: Hash,
    pub security: Hash,
}

/// Exact logical Dataset and an ordinary immutable source; unrelated to Blob or maintenance selection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatasetOriginal {
    pub key: crate::source::training::Key,
    pub owner: String,
    pub hold: Hash,
    pub version: u64,
    pub membership: Hash,
    pub manifest: Hash,
    pub include_members: bool,
    pub blob_read: Option<Box<dataset_blob::Read>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppendOriginal {
    pub execution:String,pub fingerprint:Hash,pub allocation:Hash,pub version:u64,pub parent:Hash,pub exact:AppendExact,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AppendExact { Ancestor(Hash), Member {path:String,role:u8,version:u64,creator:Hash,proof:Vec<u8>} }
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlobAuditRequest {
    pub version:u64, pub fingerprint:Hash, pub release:Option<ReleasedMediaInput>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReleasedMediaInput { pub parent:u64, pub execution:String, pub acquisition_acl:u64 }
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query {
    pub compaction_candidate: bool,
    pub official_btree: Option<Box<official_btree::logical::Selection>>,
    pub blob_audit: Option<BlobAuditRequest>,
    pub custody_counts: bool,
    pub append:Option<Box<AppendOriginal>>,
    pub reader:Option<Box<reader::Selection>>,
    pub original: Option<(u64, Hash)>,
    pub dataset: Option<DatasetOriginal>,
    pub protected: Option<(String,Hash,u64)>,
    pub scalar: Option<scalar_read::Owner>,
    pub quality: Option<quality_read::Selection>,
    pub maintenance: Option<Maintenance>,
    pub coordinator: String,
    pub incarnation: String,
    pub table: TableIdentity,
    pub table_uuid: [u8; 16],
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub physical_id: String,
    pub dataset_uri: String,
    pub principal: String,
    pub authorization_revision: u64,
}

impl Query {
    /// A pre-run selector has no task or file authority, and cannot be combined with any other read.
    pub fn exact_compaction_candidate(&self) -> bool {
        self.compaction_candidate && self.table_uuid != [0; 16] && !self.physical_id.is_empty()
            && !self.dataset_uri.is_empty() && self.official_btree.is_none() && self.blob_audit.is_none()
            && !self.custody_counts && self.append.is_none() && self.reader.is_none()
            && self.original.is_none() && self.dataset.is_none() && self.protected.is_none()
            && self.scalar.is_none() && self.quality.is_none() && self.maintenance.is_none()
    }


    /// The request either names the deployment or pins all three original physical selectors.
    pub fn by_name(&self) -> bool {
        self.table_uuid == [0; 16] && self.physical_id.is_empty() && self.dataset_uri.is_empty()
    }
}

/// The SQL-committed native extent head is a different contract from an ordinary SDK DATA roster.
pub struct PositiveBlobHead {
    pub selected_frame:Option<Box<crate::object::ImmutableObjectRef>>,
    pub execution:String,
    pub origin:retention::Origin,
}
pub struct BlobVersionAudit {
    pub release: Option<[u64;3]>,
    pub head: u64,
    pub retained_pins: u64,
    pub versions: Vec<(u64, u64, u64)>,
}
pub struct Observation {
    /// Selected revision of an explicit logical binding. The declaration is always original.
    pub name_revision: Option<u64>,
    pub blob_audit: Option<BlobVersionAudit>,
    pub custody_counts: Option<[u64;3]>,
    pub sql_release: Option<[u64;3]>,
    /// Only policy and schema are observable; the service withholds raw object receipts.
    pub protected_policy: Option<Vec<u8>>,
    pub scalar: Option<scalar_read::Decision>,
    pub quality: Option<Hash>,
    pub positive_blob:Option<PositiveBlobHead>,
    pub data: Vec<crate::object::ImmutableObjectRef>,
    pub valid_through: InstantValue,
    pub declaration: Declaration,
    pub head: SourceHead,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BlobOriginal {
    AcceptedCurrent,
    AcceptedVersion,
    Fingerprint(Hash),
    Execution(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlobQuery {
    pub selection: Query,
    pub version: u64,
    pub original: BlobOriginal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlobAcceptance {
    pub original_stage_proof: Option<[Hash;3]>,
    pub valid_through: InstantValue,
    pub fingerprint: Hash,
    pub execution_id: String,
    pub rows: u64,
    pub blob_field_id: u32,
    pub dataset_uri: String,
    pub storage_scope_sha256: Hash,
    pub manifest: crate::object::ImmutableObjectRef,
    pub retention: Option<BlobOrigin>,
    pub retention_head: Option<(Declaration,u64,u64)>,
    pub current_head: bool,
}

/// Only an exact-version retention request selects the original Native pack index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlobOrigin {
    pub live_revision: Option<u64>,
    pub origin: retention::Origin,
    pub pack: crate::object::ImmutableObjectRef,
    pub parent_pack: Option<Hash>,
    pub index: Hash,
    pub index_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub namespace_generation: u64,
    pub declaration: Declaration,
}
fn revision(value: u64) -> Result<(), CodecError> {
    if value == 0 || value > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn physical_id(execution: &str, acceptance: &Hash) -> Result<String, CodecError> {
    let mut bytes = b"PANGROVA-META-LANCE-PHYSICAL-ID-V17\0".to_vec();
    framed(&mut bytes, execution.as_bytes())?;
    bytes.extend(acceptance);
    let mut id = [0; 16];
    id.copy_from_slice(&Sha256::digest(bytes)[..16]);
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    let id = format!("{:032x}", u128::from_be_bytes(id));
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &id[..8],
        &id[8..12],
        &id[12..16],
        &id[16..20],
        &id[20..]
    ))
}

impl Command {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-LANCE-CREATE-OP-V17\0".to_vec();
        let query = self.owner.execution_id.as_bytes();
        opaque(query)?;
        framed(&mut bytes, query)?;
        Ok(Sha256::digest(bytes).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-LANCE-CREATE-DDL-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }

    pub(crate) fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision),
        )
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        self.actor.append(p)?;
        revision(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        if self.namespace_generation > i64::MAX as u64 { return Err(CodecError::Bounds); }
        p.extend(self.namespace_generation.to_be_bytes());
        let d = &self.declaration;
        if self.actor.tenant != d.source.table.tenant
            || d.source.generation != 1
            || d.source.table_id != physical_id(&self.owner.execution_id, &self.acceptance_sha256)?
        {
            return Err(CodecError::Inconsistent);
        }
        d.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            actor: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            namespace_generation: r.u64()?,
            declaration: Declaration::read(r)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::publication::{hex, SourceCell};

    fn command() -> Command {
        let id = physical_id("query", &[2; 32]).unwrap();
        let document = b"original".to_vec();
        Command {
            owner: DdlExecutionOwner {
                execution_id: "query".into(),
                owner_id: "c".into(),
                owner_incarnation: "i".into(),
                fence: 1,
                coordinator_certificate_sha256: [1; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance_sha256: [2; 32],
            actor: SqlOwner {
                tenant: "tenant".into(),
                principal: "actor".into(),
            },
            authorization_revision: 9,
            namespace_generation: 5,
            declaration: Declaration {
                source: SourceIdentity {
                    table: TableIdentity {
                        tenant: "tenant".into(),
                        catalog: "lake".into(),
                        schema: "sales".into(),
                        table: "files".into(),
                    },
                    dataset_uri: format!("s3://bucket/{id}.lance"),
                    table_id: id,
                    generation: 1,
                    deployment_incarnation: "ci".into(),
                    deployment_revision: 2,
                    exact_storage_scope_sha256: [3; 32],
                },
                schema_sha256: [4; 32],
                declaration_sha256: Sha256::digest(&document).into(),
                document,
            },
        }
    }

    #[test]
    fn describe_projects_only_verified_columns_of_the_selected_identity() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let mut d = command().declaration;
        let columns = r#"[{"name":"id","type":"BIGINT","signature":{"base":"BIGINT","parameters":[]}}]"#;
        let doc = serde_json::json!({
            "catalog": "lake", "tenantId": "tenant", "table": {"schema":"sales","table":"files"},
            "datasetUri": d.source.dataset_uri, "tableId": d.source.table_id,
            "schemaFence": STANDARD.encode(d.schema_sha256),
            "version":0,"revision":1,"rowCount":0,
            "properties":{"private":"not visible"},
            "columns": serde_json::from_str::<serde_json::Value>(columns).unwrap()
        });
        d.document = serde_json::to_vec(&doc).unwrap();
        d.declaration_sha256 = Sha256::digest(&d.document).into();
        let selected = namespace::Description::project(&d).unwrap();
        assert_eq!(selected.columns, columns.as_bytes());
        assert_eq!(hex(&selected.digest), "72a8aad8a194912730ba90c4af58e9fe06dec2c05f7f8ae2faf5e0dd79527904");
        let mut other = d.clone();
        other.source.table_id = "different".into();
        assert!(namespace::Description::project(&other).is_err());
        d.declaration_sha256[0] ^= 1;
        assert!(namespace::Description::project(&d).is_err());
    }

    #[test]
    fn event_declaration_requires_the_original_typed_primary_key() {
        let mut declaration=command().declaration;
        for document in [
            r#"{"properties":{"primary-key":"event_id"}}"#,
            r#"{"properties":{"cdc.target.kind":"EVENT_TABLE","primary-key":"other"}}"#,
            r#"{"properties":{"cdc.target.kind":"EVENT_TABLE","primary-key":"other","primary-key":"event_id"}}"#,
            r#"{"properties":{"cdc.target.kind":"EVENT_TABLE","primary-key":["event_id"]}}"#,
        ] {
            declaration.document = document.as_bytes().to_vec();
            assert!(!declaration.event_table());
        }
        declaration.document = br#"{"columns":[],"properties":{"cdc.target.kind":"EVENT_TABLE","primary-key":"event_id"}}"#.to_vec();
        assert!(declaration.event_table());
    }

    #[test]
    fn lance_declaration_binds_java_statement_and_rejects_substitution() {
        let mut cmd = command();
        assert_eq!(
            cmd.declaration.source.table_id,
            "5b0d0ca0-ad30-8ea4-95e9-faf24d1b0741"
        );
        assert_eq!(
            hex(&cmd.statement_sha256().unwrap()),
            "d5263184d3a3462422ceb212e97d0439f6e85e15feab4aab561d441c5e2d1b92"
        );
        cmd.acceptance_sha256[0] ^= 1;
        assert!(cmd.statement_sha256().is_err());
        cmd.acceptance_sha256[0] ^= 1;
        cmd.declaration.document.push(0);
        assert!(cmd.statement_sha256().is_err());
    }

    #[test]
    fn renamed_binding_preserves_the_birth_head_and_invalidates_prior_name_pins() {
        let d = command().declaration;
        let mut name = binding::Name {
            table: d.source.table.clone(),
            incarnation: d.source.deployment_incarnation.clone(),
            uuid: d.source.table_uuid().unwrap(),
        };
        let old = name.key(1).unwrap();
        let vacant = Slot::Vacated(Box::new(name.clone()));
        assert_ne!(vacant.key(1).unwrap(), old);
        let mut reused = name.clone();
        reused.uuid = [9; 16];
        assert_eq!(vacant.key(1), Slot::Vacated(Box::new(reused.clone())).key(1));
        reused.table.tenant = "other".into();
        assert_ne!(vacant.key(1), Slot::Vacated(Box::new(reused)).key(1));
        name.table.table = "new_name".into();
        let mut current = binding::Current { name, published: 7, head: d.initial() };
        let new = current.name.key(1).unwrap();
        assert_ne!(old, new);
        let reverse = binding::current_key(1, current.name.uuid).unwrap();
        assert_ne!(new, reverse);
        assert_ne!(Slot::Document(d.clone()).key(1).unwrap(), reverse);
        for slot in [
            vacant,
            Slot::Name(Box::new(current.name.clone())),
            Slot::Bound(Box::new(current.clone())),
        ] {
            let cell = SourceCell::LanceDeclaration(Box::new(slot));
            let bytes = cell.encode(19).unwrap();
            assert_eq!(SourceCell::decode(&bytes).unwrap(), (19, cell));
            assert!(SourceCell::decode(&bytes[..bytes.len()-1]).is_err());
        }
        let pin = current.commitment([0x37; 32], 19).unwrap();
        assert_eq!(hex(&pin), "6cf00209146d0f76b8b649dd50ba23cf43a5bde51680320154192d5971e1050c");
        assert_ne!(current.commitment([0x37; 32], 21).unwrap(), pin);
        current.name.table.table.clone_from(&d.source.table.table);
        assert_eq!(current.name.key(1).unwrap(), old);
        assert_eq!(current.head, d.initial());
        assert_ne!(current.commitment(d.declaration_sha256, 20).unwrap(), d.declaration_sha256);
        current.name.table.tenant = "other".into();
        let cell = SourceCell::LanceDeclaration(Box::new(Slot::Bound(Box::new(current))));
        assert!(cell.encode(21).is_err());
    }

    #[test]
    fn retirement_retains_the_original_uuid_and_recreation_only_reuses_the_name() {
        use crate::source::publication::source_head_key;
        let original = command().declaration;
        let first = Slot::Document(original.clone());
        let retired = Slot::RetiredEmpty { original: original.clone(), created: 7 };
        assert_eq!(first.key(1).unwrap(), retired.key(1).unwrap());
        let cell = SourceCell::LanceDeclaration(Box::new(retired));
        let encoded = cell.encode(9).unwrap();
        assert_eq!(SourceCell::decode(&encoded).unwrap(), (9, cell));
        assert!(SourceCell::decode(&encoded[..encoded.len() - 1]).is_err());

        let mut next = original.clone();
        let id = physical_id("later", &[3; 32]).unwrap();
        next.source.dataset_uri = format!("s3://bucket/{id}.lance");
        next.source.table_id = id;
        assert_eq!(
            source_head_key(1, &original.source).unwrap(),
            source_head_key(1, &next.source).unwrap()
        );
        assert_ne!(
            Slot::Physical(original.source.clone()).key(1).unwrap(),
            Slot::Physical(next.source.clone()).key(1).unwrap()
        );
        assert_ne!(first.key(1).unwrap(), Slot::Document(next).key(1).unwrap());
        let invalid = Slot::RetiredEmpty { original, created: 0 };
        assert!(SourceCell::LanceDeclaration(Box::new(invalid)).encode(9).is_err());
    }

    #[test]
    fn lance_declaration_survives_generation_relocation_and_excludes_physical_aliases() {
        let d = command().declaration;
        let claim = Slot::Physical(d.source.clone());
        let mut foreign = d.source.clone();
        foreign.table.tenant = "other".into();
        assert_ne!(
            d.source.table_uuid().unwrap(),
            foreign.table_uuid().unwrap()
        );
        assert_eq!(
            claim.key(1).unwrap(),
            Slot::Physical(foreign).key(1).unwrap()
        );
        for row in [Slot::Document(d), claim] {
            let original = SourceCell::LanceDeclaration(Box::new(row.clone()));
            let raw = original.encode(9).unwrap();
            assert_eq!(SourceCell::decode(&raw).unwrap().1, original);
            assert_ne!(row.key(1).unwrap(), row.key(2).unwrap());
            assert!(SourceCell::decode(&raw[..raw.len() - 1]).is_err());
        }
    }
}
