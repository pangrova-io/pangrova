//! Typed records of the shuffle scope. Allocation name and logical generation
//! are separate unique keys. Only their owner can prepare the complete batch.
use super::ledger::{Book, Page};
use super::proof::Proof;
use super::registration::{
    identifier, valid_id, Action, Digest, Intent, Namespace, Owner, Registration, REQUIRED_FEATURES,
};
use crate::{
    codec::{CodecError, Cursor},
    command::{framed, read_frame, read_text},
    root::directory::SHUFFLE_CUSTODY_SCOPE,
    state,
    storage::{self, Kind},
};
use serde::{Deserialize, Serialize};

pub const TAG: u8 = 92;
const MAX_ROW_BYTES: usize = 24 * 1024;
const MAX_BIGINT: u64 = i64::MAX as u64;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Allocation {
    pub binding: Registration,
    pub cleanup_expires_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub intent: Intent,
    pub applied_revision: u64,
    pub allocation: Option<Allocation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Refusal {
    Permission,
    StaleRoute,
    ClockRegression,
    Conflict,
    Expired,
    Capacity,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Row {
    Budget(super::budget::ShuffleBudget),
    Namespace(Namespace),
    Scope(Owner, u64),
    Allocation(Registration),
    Generation {
        query: String,
        stage: u32,
        epoch: u64,
        shuffle: String,
    },
    Original(Box<Receipt>),
    Book(Book),
    Page(Page),
    Proof(Proof, [u8; 16]),
    ProofPage(Page),
}

pub enum Key<'a> {
    Budget,
    Namespace,
    Scope(&'a str),
    Allocation(&'a str),
    Generation(&'a str, u32, u64),
    Original(&'a [u8; 16]),
    Book(&'a str),
    Page(&'a str, Digest),
    Proof(&'a str),
    ProofPage(&'a str, Digest),
}

impl Key<'_> {
    pub fn encode(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = state::generation_prefix(g)?;
        p.extend([TAG, 1]);
        framed(&mut p, SHUFFLE_CUSTODY_SCOPE)?;
        match self {
            Key::Budget => return super::budget::key(g),
            Key::Namespace => p.push(1),
            Key::Scope(query) => {
                p.push(2);
                identifier(&mut p, query)?;
            }
            Key::Allocation(shuffle) => {
                if !valid_id(shuffle) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                identifier(&mut p, shuffle)?;
            }
            Key::Generation(query, stage, epoch) => {
                p.push(4);
                identifier(&mut p, query)?;
                if *stage > i32::MAX as u32 || !(1..=MAX_BIGINT).contains(epoch) {
                    return Err(CodecError::Inconsistent);
                }
                p.extend(stage.to_be_bytes());
                p.extend(epoch.to_be_bytes());
            }
            Key::Book(query) => {
                p.push(6);
                identifier(&mut p, query)?;
            }
            Key::Page(query, digest) => {
                p.push(7);
                identifier(&mut p, query)?;
                p.extend(digest);
            }
            Key::Proof(query) => {
                p.push(8);
                identifier(&mut p, query)?;
            }
            Key::ProofPage(query, digest) => {
                p.push(9);
                identifier(&mut p, query)?;
                p.extend(digest);
            }
            Key::Original(operation) => {
                if **operation == [0; 16] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                p.extend(*operation);
            }
        }
        Ok(p)
    }
}

impl Receipt {
    pub fn require_original(
        &self,
        operation: &[u8; 16],
        digest: &Digest,
    ) -> Result<(), CodecError> {
        if &self.intent.operation != operation || &self.intent.digest()? != digest {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

impl Row {
    pub fn key(&self) -> Key<'_> {
        match self {
            Self::Budget(_) => Key::Budget,
            Self::Namespace(_) => Key::Namespace,
            Self::Scope(owner, _) => Key::Scope(&owner.query),
            Self::Allocation(v) => Key::Allocation(&v.shuffle),
            Self::Generation {
                query,
                stage,
                epoch,
                ..
            } => Key::Generation(query, *stage, *epoch),
            Self::Book(book) => Key::Book(&book.query),
            Self::Page(page) => Key::Page(&page.query, page.digest()),
            Self::Proof(v, _) => Key::Proof(&v.owner.query),
            Self::ProofPage(v) => Key::ProofPage(&v.query, v.digest()),
            Self::Original(receipt) => Key::Original(&receipt.intent.operation),
        }
    }

    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        self.key().encode(1)?;
        let mut p = Vec::new();
        match self {
            Self::Budget(b) => return b.encode(revision),
            Self::Namespace(v) => {
                p.push(1);
                v.append(&mut p)?;
            }
            Self::Scope(owner, expires) => {
                p.push(2);
                owner.append(&mut p)?;
                if !(1..=MAX_BIGINT).contains(expires) {
                    return Err(CodecError::Bounds);
                }
                p.extend(expires.to_be_bytes());
            }
            Self::Allocation(v) => {
                p.push(3);
                v.append(&mut p)?;
            }
            Self::Generation {
                query,
                stage,
                epoch,
                shuffle,
            } => {
                p.push(4);
                identifier(&mut p, query)?;
                p.extend(stage.to_be_bytes());
                p.extend(epoch.to_be_bytes());
                if !valid_id(shuffle) {
                    return Err(CodecError::Inconsistent);
                }
                identifier(&mut p, shuffle)?;
            }
            Self::Book(book) => {
                p.push(6);
                book.append(&mut p)?;
            }
            Self::Page(page) => {
                p.push(7);
                page.append(&mut p)?;
            }
            Self::Proof(v, operation) => {
                if v.expected >= revision || operation == &[0; 16] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(8);
                v.append(&mut p)?;
                p.extend(operation);
            }
            Self::ProofPage(v) => {
                p.push(9);
                v.append(&mut p)?;
            }
            Self::Original(receipt) => {
                if receipt.applied_revision != revision {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                framed(&mut p, &receipt.intent.canonical()?)?;
                match (&receipt.intent.action, &receipt.allocation) {
                    (Action::Bind(_) | Action::Ledger(_) | Action::Proof(_), None) => (),
                    (Action::Register(expected), Some(v))
                        if expected.renewed(&v.binding)? == v.binding
                            && (v.binding.expires_ms..=MAX_BIGINT)
                                .contains(&v.cleanup_expires_ms) =>
                    {
                        v.binding.append(&mut p)?;
                        p.extend(v.cleanup_expires_ms.to_be_bytes());
                    }
                    _ => return Err(CodecError::Inconsistent),
                }
            }
        }
        storage::encode(
            Kind::ShuffleCustody,
            revision,
            REQUIRED_FEATURES,
            &p,
            MAX_ROW_BYTES,
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub revision: u64,
    pub row: Row,
}

pub fn validate_relative_record(aux: bool, key: &[u8], value: &[u8]) -> Result<Record, CodecError> {
    if aux {
        return Err(CodecError::Kind);
    }
    if key.first() == Some(&super::budget::TAG) {
        let (revision, budget) = super::budget::ShuffleBudget::decode(value)?;
        if key != &super::budget::key(1)?[9..] {
            return Err(CodecError::Inconsistent);
        }
        return Ok(Record {
            revision,
            row: Row::Budget(budget),
        });
    }
    let (revision, features, raw) = storage::decode(
        Kind::ShuffleCustody,
        value,
        REQUIRED_FEATURES,
        MAX_ROW_BYTES,
    )?;
    if features != REQUIRED_FEATURES {
        return Err(CodecError::Feature);
    }
    let mut r = Cursor::new(raw);
    let row = match r.u8()? {
        1 => Row::Namespace(Namespace::read(&mut r)?),
        2 => Row::Scope(Owner::read(&mut r)?, r.u64()?),
        3 => Row::Allocation(Registration::read(&mut r)?),
        4 => Row::Generation {
            query: read_text(&mut r)?,
            stage: r.u32()?,
            epoch: r.u64()?,
            shuffle: read_text(&mut r)?,
        },
        6 => Row::Book(Book::read(&mut r)?),
        7 => Row::Page(Page::read(&mut r)?),
        8 => Row::Proof(Proof::read(&mut r)?, super::registration::fixed(&mut r)?),
        9 => Row::ProofPage(Page::read(&mut r)?),
        5 => {
            let intent = Intent::decode(&read_frame(&mut r, MAX_ROW_BYTES)?)?;
            let allocation = match &intent.action {
                Action::Bind(_) | Action::Ledger(_) | Action::Proof(_) => None,
                Action::Register(_) => Some(Allocation {
                    binding: Registration::read(&mut r)?,
                    cleanup_expires_ms: r.u64()?,
                }),
            };
            Row::Original(Box::new(Receipt {
                intent,
                applied_revision: revision,
                allocation,
            }))
        }
        _ => return Err(CodecError::Kind),
    };
    r.finish()?;
    if &row.key().encode(1)?[9..] != key || row.encode(revision)? != value {
        return Err(CodecError::Inconsistent);
    }
    Ok(Record { revision, row })
}
