// SPDX-License-Identifier: Apache-2.0
//! The original source hold survives a lost provider acknowledgement, build release or restart.
use super::{
    build::{Id, Owner, TAG},
    *,
};
type Result<T> = std::result::Result<T, CodecError>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Source {
    pub logical: [u8; 32],
    pub physical: [u8; 32],
    pub authorization_revision: u64,
    pub catalog_revision: u64,
    pub directory_revision: u64,
}
impl Source {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        require_hash(&self.logical)?;
        require_hash(&self.physical)?;
        p.extend(self.logical);
        p.extend(self.physical);
        for revision in [
            self.authorization_revision,
            self.catalog_revision,
            self.directory_revision,
        ] {
            if revision == 0 {
                return Err(CodecError::Bounds);
            }
            p.extend(revision.to_be_bytes());
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            logical: hash(r)?,
            physical: hash(r)?,
            authorization_revision: r.u64()?,
            catalog_revision: r.u64()?,
            directory_revision: r.u64()?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Reserved,
    Held,
    Drained,
}

/// A receipt for the complete signed native roster, not a bucket default or a new write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Coverage {
    pub roster: [u8; 32],
    pub through: InstantValue,
}
impl Coverage {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        require_hash(&self.roster)?;
        self.through.validate()?;
        p.extend(self.roster);
        self.through.append(p);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            roster: hash(r)?,
            through: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub id: Id,
    pub owner: Owner,
    pub source: Source,
    pub phase: Phase,
    pub coverage: Option<Coverage>,
}
impl Pin {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        key(g, &self.id, &self.owner)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.id.append(p)?;
        self.owner.append(p)?;
        self.source.append(p)?;
        p.push(match self.phase {
            Phase::Reserved => 1,
            Phase::Held => 2,
            Phase::Drained => 3,
        });
        if let Some(proof) = &self.coverage {
            if self.phase == Phase::Reserved {
                return Err(CodecError::Inconsistent);
            }
            proof.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            id: Id::read(r)?,
            owner: Owner::read(r)?,
            source: Source::read(r)?,
            phase: match r.u8()? {
                1 => Phase::Reserved,
                2 => Phase::Held,
                3 => Phase::Drained,
                _ => return Err(CodecError::Kind),
            },
            coverage: if r.rest.is_empty() {
                None
            } else {
                Some(Coverage::read(r)?)
            },
        })
    }
}
pub fn key(g: u64, id: &Id, owner: &Owner) -> Result<Vec<u8>> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 3]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    id.append(&mut p)?;
    field(&mut p, &owner.attempt, 512)?;
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::publication::SourceCell;

    #[test]
    fn retained_source_and_phases_survive_roundtrip_but_cannot_collide_across_attempts() {
        let mut pin = Pin {
            id: Id {
                index: [1; 16],
                generation: 3,
            },
            owner: Owner {
                coordinator: "c".into(),
                incarnation: "i".into(),
                enrollment: 4,
                certificate: [8; 32],
                attempt: "attempt-one".into(),
            },
            source: Source {
                logical: [1; 32],
                physical: [2; 32],
                authorization_revision: 2,
                catalog_revision: 6,
                directory_revision: 9,
            },
            phase: Phase::Reserved,
            coverage: None,
        };
        let original = pin.key(7).unwrap();
        for phase in [Phase::Reserved, Phase::Held, Phase::Drained] {
            pin.phase = phase;
            let bytes = SourceCell::IndexPin(Box::new(pin.clone()))
                .encode(9)
                .unwrap();
            let (_, SourceCell::IndexPin(restored)) = SourceCell::decode(&bytes).unwrap() else {
                panic!()
            };
            assert_eq!(*restored, pin);
            assert_eq!(restored.key(7).unwrap(), original);
        }
        pin.coverage = Some(Coverage {
            roster: [9; 32],
            through: InstantValue {
                epoch_second: 50,
                nano: 22,
            },
        });
        let bytes = SourceCell::IndexPin(Box::new(pin.clone()))
            .encode(12)
            .unwrap();
        let (_, SourceCell::IndexPin(restored)) = SourceCell::decode(&bytes).unwrap() else {
            panic!()
        };
        assert_eq!(*restored, pin);
        pin.phase = Phase::Reserved;
        assert!(SourceCell::IndexPin(Box::new(pin.clone()))
            .encode(12)
            .is_err());
        pin.phase = Phase::Drained;
        pin.owner.attempt = "attempt-two".into();
        assert_ne!(pin.key(7).unwrap(), original);
        pin.source.authorization_revision = 0;
        assert!(SourceCell::IndexPin(Box::new(pin)).encode(9).is_err());
    }
}
