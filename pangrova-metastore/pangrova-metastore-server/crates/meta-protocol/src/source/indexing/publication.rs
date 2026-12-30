// SPDX-License-Identifier: Apache-2.0
//! Immutable typed scalar mapping history; a single head points to the active revision.
use super::*;
use crate::root::directory::RootActorRole;
use crate::source::indexing::build::{Build, Id as Generation, Owner};

pub const HISTORY: u8 = 130;
pub const HEAD: u8 = 131;
const LIMIT: usize = 384 * 1024;
const MAX_FILES: usize = 2048;
const SCHEMA: &str = "0505ea37ea32f59c6b216d3b4cb2c87e757e461859a6dc016ea3a19014cee7e6";
const WRITER: &str = "pangrova-scalar-selected-source-owner-v4";
type Result<T> = std::result::Result<T, CodecError>;
type Hash = [u8; 32];
fn key(g: u64, tag: u8, index: &Id) -> Result<Vec<u8>> {
    if *index == [0; 16] {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([tag, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(index);
    Ok(p)
}
pub fn head_key(g: u64, index: &Id) -> Result<Vec<u8>> {
    key(g, HEAD, index)
}
pub fn history_key(g: u64, id: &Generation) -> Result<Vec<u8>> {
    let mut p = key(g, HISTORY, &id.index)?;
    p.extend(id.generation.to_be_bytes());
    Ok(p)
}
pub fn matches_physical(
    physical: &[u8; 32],
    revision: u64,
    table: &crate::managed::iceberg::ManagedIcebergTable,
) -> bool {
    let original = format!("{}\0{}\0EMPTY", uuid(&table.table_uuid), table.location);
    *physical == physical_hash(original.as_bytes()) && revision == table.head_revision
}
fn physical_hash(value: &[u8]) -> Hash {
    Sha256::digest(value).into()
}
pub(super) fn hex(value: &[u8]) -> String {
    value.iter().map(|b| format!("{b:02x}")).collect()
}
pub(super) fn uuid(id: &Id) -> String {
    let s = hex(id);
    format!(
        "{}-{}-{}-{}-{}",
        &s[..8],
        &s[8..12],
        &s[12..16],
        &s[16..20],
        &s[20..]
    )
}
fn kind(kind: u8) -> Result<&'static str> {
    Ok(match kind {
        1 => "BTREE",
        3 => "BLOOM_FILTER",
        4 => "PREFIX",
        5 => "NGRAM_BLOOM_FILTER",
        6 => "BITMAP",
        7 => "HASH",
        8 => "SPARSE",
        9 => "R_TREE",
        10 => "GIN",
        _ => return Err(CodecError::Kind),
    })
}
fn update(d: &mut Sha256, value: &str) {
    d.update((value.len() as u32).to_be_bytes());
    d.update(value.as_bytes());
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Mapping {
    pub data: String,
    pub artifact: String,
    pub rows: u64,
    pub size: u64,
    pub checksum: Hash,
    pub snapshot: String,
    pub sequence: u64,
    pub original: Option<crate::object::ImmutableObjectRef>,
}
impl Mapping {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        field(p, &self.data, 8192)?;
        field(p, &self.artifact, 8192)?;
        // Only local scalar files are admitted without an exact object version and custody proof.
        if self.original.is_some() != super::remote::remote(&self.artifact)
            || self.artifact.starts_with("//")
            || self.original.is_none()
                && self
                    .artifact
                    .split('/')
                    .next()
                    .is_some_and(|s| s.contains(':'))
            || self.artifact.split('/').any(|s| s == ".." || s == ".")
            || self.size == 0
            || self.rows.max(self.size).max(self.sequence) > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.rows.to_be_bytes());
        p.extend(self.size.to_be_bytes());
        require_hash(&self.checksum)?;
        p.extend(self.checksum);
        field(p, &self.snapshot, 1024)?;
        p.extend(self.sequence.to_be_bytes());
        if let Some(original) = &self.original {
            super::remote::requires_original(&self.artifact, original, self.size, &self.checksum)?;
            original.append(p, super::remote::MAX_BYTES)?;
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let data = text(r, 8192)?;
        let artifact = text(r, 8192)?;
        let is_remote = super::remote::remote(&artifact);
        Ok(Self {
            data,
            artifact,
            rows: r.u64()?,
            size: r.u64()?,
            checksum: hash(r)?,
            snapshot: text(r, 1024)?,
            sequence: r.u64()?,
            original: if is_remote {
                Some(crate::object::ImmutableObjectRef::read(
                    r,
                    super::remote::MAX_BYTES,
                )?)
            } else {
                None
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub id: Generation,
    pub owner: Owner,
    pub claim_revision: u64,
    pub authorization_revision: u64,
    pub catalog_revision: u64,
    pub directory_revision: u64,
    pub expected: InstantValue,
    pub source: String,
    pub physical: Hash,
    pub snapshot: IcebergSnapshot,
    pub kind: u8,
    pub manifest: Hash,
    pub files: Vec<Mapping>,
}
impl Intent {
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.owner.certificate,
            Some(self.owner.enrollment),
        )
    }
    pub fn digest(&self) -> Result<Hash> {
        let mut p = b"PANGROVA-META-INDEX-PUBLICATION-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn matches(&self, b: &Build) -> bool {
        self.id == b.id
            && self.snapshot == b.definition.snapshot
            && self.kind == b.definition.kind
            && self.source.len() == 64
            && self
                .source
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    }
    pub fn matches_table(&self, table: &crate::managed::iceberg::ManagedIcebergTable) -> bool {
        matches_physical(&self.physical, self.snapshot.head_revision, table)
    }
    fn transcript(&self) -> Result<Hash> {
        let mut d = Sha256::new();
        for s in [
            uuid(&self.id.index),
            self.source.clone(),
            hex(&self.physical),
            self.id.generation.to_string(),
            self.snapshot.snapshot_id.to_string(),
            kind(self.kind)?.into(),
            "pangrova.index-file".into(),
            "1".into(),
            "0".into(),
            SCHEMA.into(),
            WRITER.into(),
        ] {
            update(&mut d, &s);
        }
        for f in &self.files {
            for s in [
                &f.data,
                &f.artifact,
                &hex(&f.checksum),
                &f.rows.to_string(),
                &f.size.to_string(),
                &f.snapshot,
                &f.sequence.to_string(),
            ] {
                update(&mut d, s);
            }
        }
        Ok(d.finalize().into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        let at = p.len();
        self.id.append(p)?;
        self.owner.append(p)?;
        for n in [
            self.claim_revision,
            self.authorization_revision,
            self.catalog_revision,
            self.directory_revision,
        ] {
            if n == 0 || n > i64::MAX as u64 {
                return Err(CodecError::Bounds);
            }
            p.extend(n.to_be_bytes());
        }
        self.expected.validate()?;
        self.expected.append(p);
        self.content(p, at)
    }
    fn content(&self, p: &mut Vec<u8>, at: usize) -> Result<()> {
        field(p, &self.source, 1024)?;
        require_hash(&self.physical)?;
        p.extend(self.physical);
        p.extend(self.snapshot.head_revision.to_be_bytes());
        p.extend(self.snapshot.snapshot_id.to_be_bytes());
        require_hash(&self.snapshot.head_sha256)?;
        p.extend(self.snapshot.head_sha256);
        p.push(self.kind);
        p.extend(self.manifest);
        if self.files.len() > MAX_FILES
            || self.files.windows(2).any(|w| {
                !w[0]
                    .data
                    .encode_utf16()
                    .cmp(w[1].data.encode_utf16())
                    .is_lt()
            })
        {
            return Err(CodecError::NonCanonical);
        }
        p.extend((self.files.len() as u16).to_be_bytes());
        let mut paths = BTreeSet::new();
        let (mut rows, mut size) = (0u64, 0u64);
        for f in &self.files {
            f.append(p)?;
            rows = rows.checked_add(f.rows).ok_or(CodecError::Bounds)?;
            size = size.checked_add(f.size).ok_or(CodecError::Bounds)?;
            if !paths.insert(&f.artifact)
                || p.len() - at > LIMIT
                || rows.max(size) > i64::MAX as u64
            {
                return Err(CodecError::Bounds);
            }
        }
        if self.transcript()? != self.manifest {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let id = Generation::read(r)?;
        let owner = Owner::read(r)?;
        let claim_revision = r.u64()?;
        let authorization_revision = r.u64()?;
        let catalog_revision = r.u64()?;
        let directory_revision = r.u64()?;
        let expected = InstantValue::read(r)?;
        let source = text(r, 1024)?;
        let physical = hash(r)?;
        let snapshot = IcebergSnapshot {
            head_revision: r.u64()?,
            snapshot_id: r.u64()?,
            head_sha256: hash(r)?,
        };
        let kind = r.u8()?;
        let manifest = hash(r)?;
        let n = usize::from(r.u16()?);
        if n > MAX_FILES {
            return Err(CodecError::Bounds);
        }
        let files = (0..n)
            .map(|_| Mapping::read(r))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            id,
            owner,
            claim_revision,
            authorization_revision,
            catalog_revision,
            directory_revision,
            expected,
            source,
            physical,
            snapshot,
            kind,
            manifest,
            files,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Published {
    pub intent: Intent,
    pub revision: u64,
    pub at: InstantValue,
}
impl Published {
    pub fn head(&self) -> Result<Head> {
        Ok(Head {
            id: self.intent.id.clone(),
            digest: self.intent.digest()?,
            revision: self.revision,
            at: self.at,
        })
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        history_key(g, &self.intent.id)
    }
    pub fn body(&self) -> Result<Vec<u8>> {
        let mut p = Vec::new();
        self.intent.id.append(&mut p)?;
        self.intent.content(&mut p, 0)?;
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<()> {
        if self.revision != revision
            || self.at < self.intent.expected
            || self.intent.claim_revision >= revision
            || self.intent.directory_revision >= revision
        {
            return Err(CodecError::Inconsistent);
        }
        self.intent.append(p)?;
        p.extend(revision.to_be_bytes());
        self.at.validate()?;
        self.at.append(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            intent: Intent::read(r)?,
            revision: r.u64()?,
            at: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Head {
    pub id: Generation,
    pub digest: Hash,
    pub revision: u64,
    pub at: InstantValue,
}
impl Head {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        head_key(g, &self.id.index)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<()> {
        if self.revision != revision || revision == 0 {
            return Err(CodecError::Inconsistent);
        }
        self.id.append(p)?;
        require_hash(&self.digest)?;
        p.extend(self.digest);
        p.extend(revision.to_be_bytes());
        self.at.validate()?;
        self.at.append(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            id: Generation::read(r)?,
            digest: hash(r)?,
            revision: r.u64()?,
            at: InstantValue::read(r)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_mapping_history_rejects_substitution_and_reordered_paths() {
        let mut v = Intent {
            id: Generation {
                index: [1; 16],
                generation: 3,
            },
            owner: Owner {
                coordinator: "one".into(),
                incarnation: "boot".into(),
                certificate: [2; 32],
                enrollment: 5,
                attempt: "attempt".into(),
            },
            claim_revision: 17,
            authorization_revision: 6,
            catalog_revision: 7,
            directory_revision: 8,
            expected: InstantValue {
                epoch_second: 50,
                nano: 2,
            },
            source: "a".repeat(64),
            physical: [7; 32],
            snapshot: IcebergSnapshot {
                head_revision: 13,
                snapshot_id: 25,
                head_sha256: [8; 32],
            },
            kind: 3,
            manifest: [0; 32],
            files: vec![Mapping {
                data: "data/a".into(),
                artifact: "index/a".into(),
                rows: 100,
                size: 200,
                checksum: [11; 32],
                snapshot: "25".into(),
                sequence: 1,
                original: None,
            }],
        };
        v.manifest = v.transcript().unwrap();
        let at = InstantValue {
            epoch_second: 51,
            nano: 2,
        };
        let row = Published {
            intent: v.clone(),
            revision: 21,
            at,
        };
        let mut p = vec![];
        row.append(&mut p, 21).unwrap();
        assert_eq!(Published::read(&mut Cursor::new(&p)).unwrap(), row);
        assert_ne!(row.key(1).unwrap(), row.head().unwrap().key(1).unwrap());
        assert!(row.append(&mut Vec::new(), 22).is_err());
        v.files[0].size += 1;
        assert!(v.digest().is_err());
        v.files.push(v.files[0].clone());
        v.manifest = v.transcript().unwrap();
        assert!(v.digest().is_err());
    }
}
