// SPDX-License-Identifier: Apache-2.0
//! Exact SQL authority for unbinding an empty or an explicitly published incarnation. The original
//! schema, native UUID and exclusive root remain reserved for retained evidence.
use super::*;

pub fn retired_key(generation: u64, uuid: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut key = schema_key(generation, uuid)?;
    key.push(1);
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DropEmpty {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub table: TableIdentity,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub uuid: [u8; 16],
    pub declaration_sha256: Hash,
    pub schema_revision: u64,
}

impl DropEmpty {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-DROP-EMPTY-OP-V17\0".to_vec();
        opaque(self.owner.execution_id.as_bytes())?;
        framed(&mut bytes, self.owner.execution_id.as_bytes())?;
        Ok(Sha256::digest(bytes).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-DROP-EMPTY-DDL-V17\0".to_vec();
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
        if self.table.tenant != self.actor.tenant || self.uuid == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(&mut Vec::new())?;
        crate::command::text(&self.incarnation)?;
        for value in [
            &self.table.catalog,
            &self.table.schema,
            &self.table.table,
            &self.incarnation,
        ] {
            framed(p, value.as_bytes())?;
        }
        revision(self.catalog_revision)?;
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.uuid);
        require_hash(&self.declaration_sha256)?;
        p.extend(self.declaration_sha256);
        revision(self.schema_revision)?;
        p.extend(self.schema_revision.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance_sha256 = hash(r)?;
        let actor = SqlOwner::read(r)?;
        let authorization_revision = r.u64()?;
        let mut name = || String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8);
        let table = TableIdentity {
            tenant: actor.tenant.clone(),
            catalog: name()?,
            schema: name()?,
            table: name()?,
        };
        Ok(Self {
            owner,
            acceptance_sha256,
            actor,
            authorization_revision,
            table,
            incarnation: name()?,
            catalog_revision: r.u64()?,
            uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            declaration_sha256: hash(r)?,
            schema_revision: r.u64()?,
        })
    }
}

/// The final immutable publication observed by DROP. The declaration binds the UUID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublishedHead {
    pub applied: u64,
    pub snapshot: u64,
    pub reference: PaimonReferenceRevision,
    pub digest: Hash,
}

impl PublishedHead {
    pub fn matches(&self, applied: u64, pointer: &publication::Pointer) -> bool {
        self.applied == applied
            && self.snapshot == pointer.snapshot
            && self.reference == pointer.reference
            && self.digest == pointer.digest
    }

    pub fn validate(&self, schema_revision: u64) -> Result<(), CodecError> {
        revision(self.applied)?;
        revision(self.snapshot)?;
        if self.applied <= schema_revision || self.reference.sequence()?.is_none() {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.digest)
    }

    pub(super) fn append(&self, p: &mut Vec<u8>, schema_revision: u64) -> Result<(), CodecError> {
        self.validate(schema_revision)?;
        p.extend(self.applied.to_be_bytes());
        p.extend(self.snapshot.to_be_bytes());
        p.extend(self.reference.0);
        p.extend(self.digest);
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>, schema_revision: u64) -> Result<Self, CodecError> {
        let head = Self {
            applied: r.u64()?,
            snapshot: r.u64()?,
            reference: PaimonReferenceRevision(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?),
            digest: hash(r)?,
        };
        head.validate(schema_revision)?;
        Ok(head)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DropPublished {
    pub target: DropEmpty,
    pub head: PublishedHead,
}

impl DropPublished {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-DROP-PUBLISHED-OP-V17\0".to_vec();
        opaque(self.target.owner.execution_id.as_bytes())?;
        framed(&mut bytes, self.target.owner.execution_id.as_bytes())?;
        Ok(Sha256::digest(bytes).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-DROP-PUBLISHED-DDL-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }

    pub(crate) fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        self.target.transport_subject()
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.target.append(p)?;
        self.head.append(p, self.target.schema_revision)
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let target = DropEmpty::read(r)?;
        let head = PublishedHead::read(r, target.schema_revision)?;
        Ok(Self { target, head })
    }
}

/// Reverse and historical indexes belong to one immutable UUID. Reusing a name never
/// transfers a historical publication or an outstanding pin to a successor.
pub fn current_name_key(g: u64, uuid: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut k = schema_key(g, uuid)?;
    k.push(2);
    Ok(k)
}
pub fn historical_name_key(g: u64, uuid: [u8; 16], name: &TableIdentity) -> Result<Vec<u8>, CodecError> {
    let mut k = schema_key(g, uuid)?;
    k.push(3);
    let mut canonical = Vec::new();
    name.append(&mut canonical)?;
    k.extend(Sha256::digest(canonical));
    Ok(k)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Rename {
    pub target: DropEmpty,
    pub head: Option<PublishedHead>,
    pub destination: TableIdentity,
}
impl Rename {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-RENAME-OP-V17\0".to_vec();
        let id = self.target.owner.execution_id.as_bytes();
        opaque(id)?;
        framed(&mut bytes, id)?;
        Ok(Sha256::digest(bytes).to_vec())
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-RENAME-DDL-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }
    pub(crate) fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        self.target.transport_subject()
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.target.append(p)?;
        let to = &self.destination;
        validate_name(&self.target.table, to)?;
        if to == &self.target.table { return Err(CodecError::Inconsistent); }
        p.push(u8::from(self.head.is_some()));
        if let Some(head) = &self.head { head.append(p, self.target.schema_revision)?; }
        framed(p, to.schema.as_bytes())?;
        framed(p, to.table.as_bytes())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let target = DropEmpty::read(r)?;
        let head = match r.u8()? {
            0 => None,
            1 => Some(PublishedHead::read(r, target.schema_revision)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let destination = TableIdentity {
            schema: String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?,
            table: String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?,
            ..target.table.clone()
        };
        let value = Self { target, head, destination };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

pub(super) fn validate_name(original: &TableIdentity, name: &TableIdentity) -> Result<(), CodecError> {
    use crate::managed::iceberg::VisibleNames;
    if original.tenant != name.tenant || original.catalog != name.catalog
        || name.schema == VisibleNames::RESERVED || VisibleNames::reserved_table(&name.table)
        || name.schema.len() > 1024 || name.table.len() > 1024 {
        return Err(CodecError::Inconsistent);
    }
    name.append(&mut Vec::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::publication::hex;

    #[test]
    fn retirement_matches_the_java_operation_and_binds_the_original_version() {
        let mut drop = DropEmpty {
            owner: DdlExecutionOwner {
                execution_id: "paimon-drop".into(),
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fence: 3,
                coordinator_certificate_sha256: [0x19; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance_sha256: [0x2a; 32],
            actor: SqlOwner {
                tenant: "tenant".into(),
                principal: "writer".into(),
            },
            authorization_revision: 8,
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "events".into(),
            },
            incarnation: "deployment".into(),
            catalog_revision: 11,
            uuid: [1; 16],
            declaration_sha256: [0x37; 32],
            schema_revision: 13,
        };
        let id = drop.operation_id().unwrap();
        let statement = drop.statement_sha256().unwrap();
        assert_eq!(
            meta_common::hex::encode_lower(&id),
            "cd5fdad06266012ae189e28a9ae6d440b06848ba812262dc6732a04067aff5e2"
        );
        assert_eq!(
            hex(&statement),
            "f3317376bb33288298ef7b7d9b510e3cf0149fca3aab13089f5293fe7544228e"
        );
        let mut published = DropPublished {
            target: drop.clone(),
            head: PublishedHead {
                applied: 17,
                snapshot: 2,
                reference: PaimonReferenceRevision::from_sequence(3).unwrap(),
                digest: [0x38; 32],
            },
        };
        let mut rename = Rename {
            target: drop.clone(),
            head: None,
            destination: TableIdentity { table: "new_name".into(), ..drop.table.clone() },
        };
        let rename_id = rename.operation_id().unwrap();
        assert_eq!(meta_common::hex::encode_lower(&rename_id),
            "cab0ec75b82295fb7caed60a83bd3bea96302361d7357bfd950924d388b36828");
        assert_eq!(hex(&rename.statement_sha256().unwrap()),
            "be7ce55aaeb1bdc21cb8ff3d838ce59607ad1f2403ae487d4cc2579379b6db4f");
        rename.head = Some(published.head.clone());
        assert_eq!(rename.operation_id().unwrap(), rename_id);
        assert_eq!(hex(&rename.statement_sha256().unwrap()),
            "a03b0ba6ac50a94929ec527afb745033c60ea3368ecab5e1274ce534342418c2");
        let mut payload = Vec::new();
        rename.append(&mut payload).unwrap();
        let mut reader = Cursor::new(&payload);
        assert_eq!(Rename::read(&mut reader).unwrap(), rename);
        reader.finish().unwrap();
        rename.destination.tenant = "other".into();
        assert!(rename.statement_sha256().is_err());
        rename.destination = drop.table.clone();
        assert!(rename.statement_sha256().is_err());

        let published_id = published.operation_id().unwrap();
        let digest = published.statement_sha256().unwrap();
        assert_eq!(meta_common::hex::encode_lower(&published_id),
            "0b45e86c2f42eb0701f49e916ad0f34d64951945f437a04c76025510b914bb80");
        assert_eq!(hex(&digest), "0dfed969de7842f7de39c7f727ba372b80bc9771f92191cd36a9752c96a66d4f");
        let mut bytes = Vec::new();
        published.append(&mut bytes).unwrap();
        let mut reader = Cursor::new(&bytes);
        assert_eq!(DropPublished::read(&mut reader).unwrap(), published);
        reader.finish().unwrap();
        published.head.snapshot += 1;
        assert_eq!(published.operation_id().unwrap(), published_id);
        assert_ne!(published.statement_sha256().unwrap(), digest);
        published.head.applied = drop.schema_revision;
        assert!(published.statement_sha256().is_err());
        drop.uuid = [2; 16];
        assert_eq!(drop.operation_id().unwrap(), id);
        assert_ne!(drop.statement_sha256().unwrap(), statement);
        drop.table.tenant = "other".into();
        assert!(drop.statement_sha256().is_err());
    }
}
