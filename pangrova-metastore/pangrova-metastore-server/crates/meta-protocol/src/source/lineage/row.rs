// SPDX-License-Identifier: Apache-2.0
use super::*;
const MAX_CELL: usize = 64 * 1024;
fn prefix(generation: u64, kind: u8, namespace: &str) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(generation)?;
    key.extend([69, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.push(kind);
    label(&mut key, namespace)?;
    Ok(key)
}
impl Stream {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        let mut key = prefix(generation, 1, &self.namespace)?;
        label(&mut key, &self.query_id)?;
        Ok(key)
    }
}
pub fn ready_prefix(generation: u64, namespace: &str) -> Result<Vec<u8>, CodecError> {
    prefix(generation, 2, namespace)
}
pub fn count_key(generation: u64, namespace: &str) -> Result<Vec<u8>, CodecError> {
    prefix(generation, 3, namespace)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Fact {
    pub original: u64,
    pub digest: Hash,
    pub pending: Option<Vec<u8>>,
}
impl Fact {
    fn append(&self, p: &mut Vec<u8>, at: u64) -> Result<(), CodecError> {
        positive(self.original)?;
        if self.original > at {
            return Err(CodecError::Bounds);
        }
        p.extend(self.original.to_be_bytes());
        require_hash(&self.digest)?;
        p.extend(self.digest);
        match &self.pending {
            None => p.push(0),
            Some(bytes) => {
                p.push(1);
                payload(p, bytes, &self.digest)?
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            original: r.u64()?,
            digest: hash(r)?,
            pending: match r.u8()? {
                0 => None,
                1 => Some(read_frame(r, MAX_FACT)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Claim {
    pub actor: Hash,
    pub enrollment: u64,
    pub token: u64,
    pub expires: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryRow {
    pub stream: Stream,
    pub start: Fact,
    pub terminal: Option<Fact>,
    pub claim: Option<Claim>,
}
impl DeliveryRow {
    pub fn first(&self) -> Option<(bool, &Fact)> {
        if self.start.pending.is_some() {
            Some((false, &self.start))
        } else {
            self.terminal
                .as_ref()
                .filter(|fact| fact.pending.is_some())
                .map(|fact| (true, fact))
        }
    }
    pub fn pending(&self) -> u64 {
        u64::from(self.start.pending.is_some())
            + u64::from(self.terminal.as_ref().is_some_and(|v| v.pending.is_some()))
    }
    pub fn ready(&self) -> Option<LineageCell> {
        let (_, fact) = self.first()?;
        Some(LineageCell::Ready(
            self.stream.clone(),
            self.claim.as_ref().map_or(
                InstantValue {
                    epoch_second: 0,
                    nano: 0,
                },
                |claim| claim.expires,
            ),
            fact.original,
        ))
    }
    fn append(&self, p: &mut Vec<u8>, at: u64) -> Result<(), CodecError> {
        self.stream.append(p)?;
        self.start.append(p, at)?;
        match &self.terminal {
            Some(fact) => {
                if fact.original <= self.start.original
                    || fact.pending.is_none() && self.start.pending.is_some()
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                fact.append(p, at)?;
            }
            None => p.push(0),
        }
        match &self.claim {
            Some(claim) => {
                require_hash(&claim.actor)?;
                positive(claim.enrollment)?;
                claim.expires.validate_micros()?;
                if claim.token > at
                    || claim.enrollment >= claim.token
                    || claim.expires.epoch_second < 0
                    || self.first().is_none_or(|(_, f)| claim.token <= f.original)
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                p.extend(claim.actor);
                p.extend(claim.enrollment.to_be_bytes());
                p.extend(claim.token.to_be_bytes());
                claim.expires.append(p);
            }
            None => p.push(0),
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            stream: Stream::read(r)?,
            start: Fact::read(r)?,
            terminal: match r.u8()? {
                0 => None,
                1 => Some(Fact::read(r)?),
                _ => return Err(CodecError::Kind),
            },
            claim: match r.u8()? {
                0 => None,
                1 => Some(Claim {
                    actor: hash(r)?,
                    enrollment: r.u64()?,
                    token: r.u64()?,
                    expires: InstantValue::read(r)?,
                }),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LineageCell {
    Primary(Box<DeliveryRow>),
    Ready(Stream, InstantValue, u64),
    Count(String, u64),
}
impl LineageCell {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Primary(r) => r.stream.key(generation),
            Self::Ready(stream, at, original) => {
                let mut key = ready_prefix(generation, &stream.namespace)?;
                at.append(&mut key);
                key.extend(original.to_be_bytes());
                Ok(key)
            }
            Self::Count(ns, _) => count_key(generation, ns),
        }
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        positive(revision)?;
        let mut p = Vec::new();
        match self {
            Self::Primary(r) => {
                p.push(1);
                r.append(&mut p, revision)?
            }
            Self::Ready(stream, at, original) => {
                at.validate_micros()?;
                positive(*original)?;
                if at.epoch_second < 0 || *original > revision {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                stream.append(&mut p)?;
                at.append(&mut p);
                p.extend(original.to_be_bytes());
            }
            Self::Count(ns, v) => {
                if *v > revision {
                    return Err(CodecError::Bounds);
                }
                p.push(3);
                label(&mut p, ns)?;
                p.extend(v.to_be_bytes());
            }
        }
        storage::encode(
            Kind::SourceLineage,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_CELL,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, _, p) = storage::decode(
            Kind::SourceLineage,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_CELL,
        )?;
        let mut r = Cursor::new(p);
        let v = match r.u8()? {
            1 => Self::Primary(Box::new(DeliveryRow::read(&mut r)?)),
            2 => Self::Ready(Stream::read(&mut r)?, InstantValue::read(&mut r)?, r.u64()?),
            3 => Self::Count(string(&mut r)?, r.u64()?),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if v.encode(revision)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
}
