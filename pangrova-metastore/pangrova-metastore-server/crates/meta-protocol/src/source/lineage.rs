// SPDX-License-Identifier: Apache-2.0
//! A deployment owns one delivery stream. Only its first unacknowledged
//! fact owns a ready index. Acknowledgement erases its payload, retaining
//! the digest to reject conflicting publication.
use crate::{
    command::{framed, read_frame, text, InstantValue},
    index::Hash,
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::{
        acl::FEATURE_SOURCE_PUBLICATION,
        session::{hash, require_hash},
    },
    state::generation_prefix,
    storage::{self, CodecError, Cursor, Kind},
};
use sha2::{Digest, Sha256};
mod row;
pub use row::*;

pub const MAX_FACT: usize = 24 * 1024;
fn label(p: &mut Vec<u8>, value: &str) -> Result<(), CodecError> {
    text(value)?;
    if value.len() > 256 || value.contains('\0') || value.trim().is_empty() {
        return Err(CodecError::Bounds);
    }
    framed(p, value.as_bytes())
}
fn string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 256)?).map_err(|_| CodecError::Utf8)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Stream {
    pub namespace: String,
    pub query_id: String,
}
impl Stream {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        label(p, &self.namespace)?;
        label(p, &self.query_id)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            namespace: string(r)?,
            query_id: string(r)?,
        })
    }
    pub fn event(&self, terminal: bool) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-LINEAGE-STREAM-V17\0".to_vec();
        self.append(&mut p)?;
        p.push(if terminal { 2 } else { 1 });
        Ok(Sha256::digest(p).into())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeliveryAction {
    Append(Vec<u8>),
    Claim { expected: u64, millis: u64 },
    Acknowledge(u64),
    Release(u64),
}
impl DeliveryAction {
    pub fn kind(&self) -> u8 {
        match self {
            Self::Append(_) => 1,
            Self::Claim { .. } => 2,
            Self::Acknowledge(_) => 3,
            Self::Release(_) => 4,
        }
    }
    pub fn expiry(&self, now: InstantValue) -> Result<InstantValue, CodecError> {
        match self {
            Self::Claim { millis, .. } if (1..=300000).contains(millis) => {
                now.checked_add_millis(*millis)
            }
            _ => Err(CodecError::Bounds),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LineageIntent {
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
    pub stream: Stream,
    pub terminal: bool,
    pub payload_sha256: Hash,
    pub action: DeliveryAction,
}
fn positive(v: u64) -> Result<(), CodecError> {
    if v == 0 || v > i64::MAX as u64 {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
fn payload(p: &mut Vec<u8>, bytes: &[u8], digest: &Hash) -> Result<(), CodecError> {
    if bytes.is_empty() || bytes.len() > MAX_FACT || &Hash::from(Sha256::digest(bytes)) != digest {
        return Err(CodecError::Inconsistent);
    }
    framed(p, bytes)
}
impl LineageIntent {
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.certificate_sha256,
            Some(self.enrollment_revision),
        )
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate_sha256)?;
        positive(self.enrollment_revision)?;
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        self.stream.append(p)?;
        p.push(self.terminal.into());
        require_hash(&self.payload_sha256)?;
        p.extend(self.payload_sha256);
        p.push(self.action.kind());
        match &self.action {
            DeliveryAction::Append(bytes) => payload(p, bytes, &self.payload_sha256)?,
            DeliveryAction::Claim { expected, millis } => {
                positive(*expected)?;
                if !(1..=300_000).contains(millis) {
                    return Err(CodecError::Bounds);
                }
                p.extend(expected.to_be_bytes());
                p.extend(millis.to_be_bytes());
            }
            DeliveryAction::Acknowledge(token) | DeliveryAction::Release(token) => {
                positive(*token)?;
                p.extend(token.to_be_bytes());
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
            stream: Stream::read(r)?,
            terminal: match r.u8()? {
                1 => true,
                0 => false,
                _ => return Err(CodecError::Kind),
            },
            payload_sha256: hash(r)?,
            action: match r.u8()? {
                1 => DeliveryAction::Append(read_frame(r, MAX_FACT)?),
                2 => DeliveryAction::Claim {
                    expected: r.u64()?,
                    millis: r.u64()?,
                },
                3 => DeliveryAction::Acknowledge(r.u64()?),
                4 => DeliveryAction::Release(r.u64()?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
    pub fn matches_outcome(&self, o: &DeliveryOutcome) -> bool {
        o.action == self.action.kind()
            && self.stream.event(self.terminal) == Ok(o.event_sha256)
            && self.payload_sha256 == o.payload_sha256
            && match self.action {
                DeliveryAction::Acknowledge(v) | DeliveryAction::Release(v) => {
                    o.claim_revision == v
                }
                _ => true,
            }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryOutcome {
    pub action: u8,
    pub event_sha256: Hash,
    pub payload_sha256: Hash,
    pub claim_revision: u64,
    pub expires_at: Option<InstantValue>,
}
impl DeliveryOutcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        require_hash(&self.event_sha256)?;
        require_hash(&self.payload_sha256)?;
        p.push(self.action);
        p.extend(self.event_sha256);
        p.extend(self.payload_sha256);
        p.extend(self.claim_revision.to_be_bytes());
        match (self.action, self.claim_revision, self.expires_at) {
            (1, 0, None) => (),
            (2, v, Some(t)) if v == revision => {
                t.validate_micros()?;
                t.append(p)
            }
            (3 | 4, v, None) if v < revision => positive(v)?,
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        Ok(Self {
            action,
            event_sha256: hash(r)?,
            payload_sha256: hash(r)?,
            claim_revision: r.u64()?,
            expires_at: if action == 2 {
                Some(InstantValue::read(r)?)
            } else {
                None
            },
        })
    }
}

#[test]
fn lineage_claim_vector_binds_the_same_java_identity_revision_and_term() {
    use crate::source::publication::{hex, SourceAuthorityCommand, SourceIntent};
    let i = LineageIntent {
        certificate_sha256: [1; 32],
        enrollment_revision: 3,
        stream: Stream {
            namespace: "ns".into(),
            query_id: "q".into(),
        },
        terminal: false,
        payload_sha256: Sha256::digest(b"fact").into(),
        action: DeliveryAction::Claim {
            expected: 5,
            millis: 30_000,
        },
    };
    assert_eq!(
        hex(&i.stream.event(false).unwrap()),
        "a574f78821141cb9c4c978dcd975ea503e810b4d5c8e387774a6aa48aebac797"
    );
    let id = 0x0123456789abcdef0123456789abcdefu128.to_be_bytes();
    let at = InstantValue {
        epoch_second: 100,
        nano: 0,
    };
    let digest = SourceAuthorityCommand::intent_digest(
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        &id,
        at,
        &SourceIntent::LineageDelivery(Box::new(i)),
    )
    .unwrap();
    assert_eq!(
        hex(&digest),
        "e9657c0dd5ee342d916f7f43c6ddcbafafdf71ad3861362fca4857134740d40b"
    );
}
