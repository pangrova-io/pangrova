//! Immutable query evidence is a distinct page domain. A Coordinator can
//! never publish allocation pages and the Shuffle service cannot write proof.
use super::{
    ledger::Page,
    registration::{fixed, Digest, Owner},
};
use crate::codec::{CodecError, Cursor};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Proof {
    pub owner: Owner,
    pub event: [u8; 16],
    pub admission: Digest,
    pub expected: u64,
    pub root: Digest,
    pub issuances: Vec<Issuance>,
    pub recoverable: bool,
}

impl Proof {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.event == [0; 16]
            || self.admission == [0; 32]
            || self.root == [0; 32]
            || self.expected > i64::MAX as u64
        {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        p.extend(self.event);
        p.extend(self.admission);
        p.extend(self.expected.to_be_bytes());
        p.extend(self.root);
        p.push(u8::from(self.recoverable));
        p.extend(self.roster()?);
        Ok(())
    }
    pub fn roster(&self) -> Result<Vec<u8>, CodecError> {
        if self.issuances.len() > 128 {
            return Err(CodecError::Bounds);
        }
        let mut p = vec![self.issuances.len() as u8];
        let mut unique = std::collections::BTreeSet::new();
        for issued in &self.issuances {
            if !unique.insert((issued.stage, issued.partition))
                || issued.owner_token > self.owner.token
            {
                return Err(CodecError::Inconsistent);
            }
            issued.append(&mut p)?;
        }
        Ok(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: Owner::read(r)?,
            event: fixed(r)?,
            admission: fixed(r)?,
            expected: r.u64()?,
            root: fixed(r)?,
            recoverable: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
            issuances: (0..r.u8()?)
                .map(|_| Issuance::read(r))
                .collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Change {
    pub proof: Proof,
    pub page: Option<Page>,
}
impl Change {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(if self.page.is_some() { 5 } else { 6 });
        self.proof.append(p)?;
        if let Some(page) = &self.page {
            if !self.proof.issuances.is_empty()
                || page.digest() != self.proof.root
                || self.proof.owner.query != page.query
            {
                return Err(CodecError::Inconsistent);
            }
            page.append(p)?;
        }
        Ok(())
    }
    pub(super) fn read(tag: u8, r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            proof: Proof::read(r)?,
            page: if tag == 5 { Some(Page::read(r)?) } else { None },
        })
    }
}

/// Independent join key for the original Worker window. The request and
/// compact physical exit stay in the canonical evidence, never a bearer grant.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Issuance {
    pub stage: u32,
    pub partition: u32,
    pub seal: Digest,
    pub owner_token: u64,
    pub exited: bool,
}
impl Issuance {
    pub fn window(&self, query: &str) -> crate::task::window::TaskWindowIdentity {
        let mut window_id = crate::task::window::SHUFFLE_WINDOW_PREFIX.to_vec();
        window_id.extend(self.stage.to_be_bytes());
        window_id.extend(self.partition.to_be_bytes());
        crate::task::window::TaskWindowIdentity {
            execution_id: query.to_owned(),
            window_id,
            attempt_number: 1,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.stage > i32::MAX as u32
            || self.partition > i32::MAX as u32
            || self.seal == [0; 32]
            || !(1..=i64::MAX as u64).contains(&self.owner_token)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.stage.to_be_bytes());
        p.extend(self.partition.to_be_bytes());
        p.extend(self.seal);
        p.extend(self.owner_token.to_be_bytes());
        p.push(u8::from(self.exited));
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            stage: r.u32()?,
            partition: r.u32()?,
            seal: fixed(r)?,
            owner_token: r.u64()?,
            exited: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shuffle::record::{validate_relative_record, Key, Row};

    fn fixture() -> Proof {
        Proof {
            owner: Owner {
                query: "ordinary-query".into(),
                id: "coordinator-a".into(),
                incarnation: "inc-a".into(),
                token: 7,
            },
            event: [1; 16],
            admission: [2; 32],
            expected: 6,
            root: [3; 32],
            recoverable: true,
            issuances: vec![Issuance {
                stage: 4,
                partition: 2,
                seal: [8; 32],
                owner_token: 7,
                exited: false,
            }],
        }
    }

    #[test]
    fn exact_publication_keeps_its_original_receipt_and_relative_key() {
        let row = Row::Proof(fixture(), [9; 16]);
        let raw = row.encode(7).unwrap();
        let key = row.key().encode(12).unwrap();
        let restored = validate_relative_record(false, &key[9..], &raw).unwrap();
        assert_eq!(restored.revision, 7);
        assert_eq!(restored.row, row);
        let other = Key::Proof("other").encode(12).unwrap();
        assert!(validate_relative_record(false, &other[9..], &raw).is_err());
        assert!(row.encode(6).is_err());
        assert!(Row::Proof(fixture(), [0; 16]).encode(7).is_err());
    }

    #[test]
    fn roster_rejects_second_seal_for_a_partition_and_a_future_owner() {
        let mut proof = fixture();
        let original = proof.roster().unwrap();
        let mut other = proof.issuances[0].clone();
        other.seal = [9; 32];
        proof.issuances.push(other);
        assert!(proof.roster().is_err());
        proof.issuances.pop();
        proof.issuances[0].owner_token = 8;
        assert!(proof.roster().is_err());
        proof.issuances[0].owner_token = 7;
        proof.issuances[0].exited = true;
        assert_ne!(proof.roster().unwrap(), original);
    }
}
