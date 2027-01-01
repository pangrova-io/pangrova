// SPDX-License-Identifier: Apache-2.0
//! Original, attempt-scoped local artifact ownership, independent of a later active head.
use super::{
    build::{Build, Id, Owner, TAG},
    publication::{Mapping, hex, uuid},
    *,
};
type Result<T> = std::result::Result<T, CodecError>;
pub const MAX_OBJECTS: u32 = 2048;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Slot {
    pub data: String,
    pub artifact: String,
    pub sequence: u64,
}
impl Slot {
    pub fn object_id(&self) -> [u8; 16] {
        let digest = Sha256::digest(self.data.as_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(&digest[..16]);
        id
    }

    pub fn of(mapping: &Mapping) -> Self {
        Self {
            data: mapping.data.clone(),
            artifact: mapping.artifact.clone(),
            sequence: mapping.sequence,
        }
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.sequence >= u64::from(MAX_OBJECTS)
            || !super::remote::remote(&self.artifact)
                && (!self.artifact.starts_with('/')
                    || self.artifact.contains("//")
                    || self.artifact.contains('\\')
                    || self.artifact.split('/').any(|v| matches!(v, "." | ".."))
                    || self
                        .artifact
                        .split('/')
                        .next()
                        .unwrap_or_default()
                        .contains(':'))
        {
            return Err(CodecError::Bounds);
        }
        if super::remote::remote(&self.artifact) {
            super::remote::require_path(&self.artifact)?;
        }
        field(p, &self.data, 8192)?;
        field(p, &self.artifact, 8192)?;
        p.extend(self.sequence.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            data: text(r, 8192)?,
            artifact: text(r, 8192)?,
            sequence: r.u64()?,
        })
    }
    pub fn in_attempt(&self, b: &Build, owner: &Owner) -> bool {
        let id = &owner.attempt;
        if id.len() != 36
            || !id.bytes().enumerate().all(|(i, c)| {
                if matches!(i, 8 | 13 | 18 | 23) {
                    c == b'-'
                } else {
                    c.is_ascii_hexdigit() && !c.is_ascii_uppercase()
                }
            })
        {
            return false;
        }
        let t = &b.target;
        let leaf = hex(&self.object_id());
        self.artifact.ends_with(&format!(
            "/v3/{}/{}/{}/{}/g{}/{}/{}.idx",
            t.catalog,
            t.schema,
            t.table,
            uuid(&b.id.index),
            b.id.generation,
            id,
            leaf
        ))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Artifact {
    pub id: Id,
    pub owner: Owner,
    pub slot: Slot,
    pub sealed: Option<Mapping>,
    pub started: Option<super::remote::Started>,
}
impl Artifact {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        key(g, &self.id, &self.owner, self.slot.sequence)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.id.append(p)?;
        self.owner.append(p)?;
        self.slot.append(p)?;
        p.push(u8::from(self.sealed.is_some()));
        if let Some(result) = &self.sealed {
            if Slot::of(result) != self.slot {
                return Err(CodecError::Inconsistent);
            }
            result.append(p)?;
        }
        if super::remote::remote(&self.slot.artifact) {
            p.push(u8::from(self.started.is_some()));
            if let Some(started) = &self.started {
                started.append(p, &self.slot.artifact)?;
            }
            if let Some(mapping) = &self.sealed {
                if mapping.original.is_none()
                    || self.started.as_ref().and_then(|s| s.original.as_ref())
                        != mapping.original.as_ref()
                {
                    return Err(CodecError::Inconsistent);
                }
            }
        } else if self.started.is_some() {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let id = Id::read(r)?;
        let owner = Owner::read(r)?;
        let slot = Slot::read(r)?;
        let remote = super::remote::remote(&slot.artifact);
        Ok(Self {
            id,
            owner,
            slot,
            sealed: match r.u8()? {
                0 => None,
                1 => Some(Mapping::read(r)?),
                _ => return Err(CodecError::Kind),
            },
            started: if remote {
                match r.u8()? {
                    0 => None,
                    1 => Some(super::remote::Started::read(r)?),
                    _ => return Err(CodecError::Kind),
                }
            } else {
                None
            },
        })
    }
}

/// The admission never reuses a writer's sequence, even on release/reacquire.
pub fn key(g: u64, id: &Id, owner: &Owner, sequence: u64) -> Result<Vec<u8>> {
    if sequence >= u64::from(MAX_OBJECTS) {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 2]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    id.append(&mut p)?;
    // Attempt UUID is also in the physical storage key. Do not permit another enrollment to reuse it.
    field(&mut p, &owner.attempt, 512)?;
    p.extend(sequence.to_be_bytes());
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::InstantValue;
    use crate::source::indexing::build::{Action, Claim, Intent};
    use crate::source::publication::SourceCell;

    fn source() -> (Build, Owner, Slot, Mapping) {
        let owner = Owner {
            coordinator: "coord".into(),
            incarnation: "one".into(),
            certificate: [3; 32],
            enrollment: 7,
            attempt: "00000000-0000-4000-a000-000000000004".into(),
        };
        let id = Id {
            index: [1; 16],
            generation: 2,
        };
        let b = Build {
            grant: None,
            id: id.clone(),
            target: ManagedTableTarget {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "inc".into(),
                schema: "s".into(),
                table: "t".into(),
                table_uuid: [2; 16],
            },
            principal: "p".into(),
            root: [4; 32],
            definition: Definition {
                name: "idx".into(),
                kind: 3,
                columns: vec!["x".into()],
                properties: vec![],
                snapshot: IcebergSnapshot {
                    head_revision: 5,
                    snapshot_id: 9,
                    head_sha256: [5; 32],
                },
            },
            claim: None,
        };
        let data = "file-a";
        let path = format!(
            "/tmp/indices/v3/lake/s/t/{}/g2/{}/{}.idx",
            uuid(&id.index),
            &owner.attempt,
            hex(&Sha256::digest(data.as_bytes())[..16])
        );
        let m = Mapping {
            data: data.into(),
            artifact: path,
            rows: 3,
            size: 22,
            checksum: [8; 32],
            snapshot: "9".into(),
            sequence: 0,
            original: None,
        };
        (b, owner, Slot::of(&m), m)
    }

    #[test]
    fn reservation_and_seal_are_distinct_original_commands() {
        let (b, o, slot, m) = source();
        assert!(slot.in_attempt(&b, &o));
        let i = Intent {
            id: b.id,
            owner: o,
            action: Action::Reserve(slot),
            nonce: [6; 16],
        };
        let seal = Intent {
            action: Action::Seal(m),
            ..i.clone()
        };
        assert_ne!(i.digest().unwrap(), seal.digest().unwrap());
        for command in [i, seal] {
            let mut bytes = vec![];
            command.append(&mut bytes).unwrap();
            let mut r = Cursor::new(&bytes);
            assert_eq!(Intent::read(&mut r).unwrap(), command);
            r.finish().unwrap();
        }
    }

    #[test]
    fn source_cell_roundtrips_and_rejects_a_replaced_path() {
        let (mut b, o, slot, m) = source();
        let a = Artifact {
            id: b.id.clone(),
            owner: o.clone(),
            slot: slot.clone(),
            sealed: Some(m),
            started: None,
        };
        let row = SourceCell::IndexArtifact(Box::new(a.clone()));
        let bytes = row.encode(13).unwrap();
        let restored = SourceCell::decode(&bytes).unwrap();
        assert_eq!(restored.1.key(4).unwrap(), row.key(4).unwrap());
        assert_ne!(a.key(4).unwrap(), a.id.key(4).unwrap());
        let mut other = a.clone();
        other.slot.artifact = "other/file".into();
        assert!(!other.slot.in_attempt(&b, &o));
        assert!(
            SourceCell::IndexArtifact(Box::new(other))
                .encode(13)
                .is_err()
        );
        b.claim = Some(Claim {
            owner: o,
            heartbeat: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            reserved: 1,
            sealed: 1,
            last_object: Some(slot.object_id()),
        });
        let bytes = SourceCell::IndexBuild(Box::new(b.clone()))
            .encode(13)
            .unwrap();
        let (_, SourceCell::IndexBuild(restored)) = SourceCell::decode(&bytes).unwrap() else {
            panic!()
        };
        assert_eq!(*restored, b);
        b.claim.as_mut().unwrap().sealed = 2;
        assert!(SourceCell::IndexBuild(Box::new(b)).encode(13).is_err());
    }
}
