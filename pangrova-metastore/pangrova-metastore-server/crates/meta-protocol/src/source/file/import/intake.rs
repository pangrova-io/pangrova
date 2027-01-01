// SPDX-License-Identifier: Apache-2.0
//! Intake pages never occupy a dispatch slot. The original deadline follows every prefix.
use super::*;
pub const MAX_EXPIRE: usize = 16;
pub const PAGE: usize = 128;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intake {
    pub total: u16,
    pub digest: Hash,
    pub expires: InstantValue,
}
impl Intake {
    pub fn valid(&self, count: usize) -> bool {
        let total = usize::from(self.total);
        count > 0
            && count <= total
            && total <= 4096
            && (count == total || count.is_multiple_of(PAGE))
            && require_hash(&self.digest).is_ok()
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.expires.validate()?;
        p.extend(self.total.to_be_bytes());
        p.extend(self.digest);
        self.expires.append(p);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            total: r.u16()?,
            digest: hash(r)?,
            expires: InstantValue::read(r)?,
        })
    }
}

impl Submission {
    pub fn extends(&self, prior: &Self) -> bool {
        self.header == prior.header
            && self.canonical[..self.header] == prior.canonical[..prior.header]
            && self.paths.starts_with(&prior.paths)
    }
    pub fn selection_digest(&self) -> Hash {
        fn quoted(h: &mut Sha256, s: &str) {
            h.update(b"\"");
            for b in s.bytes() {
                if matches!(b, b'"' | b'\\') {
                    h.update(b"\\");
                }
                h.update([b]);
            }
            h.update(b"\"");
        }
        let mut h = Sha256::new();
        h.update(b"{\"mode\":");
        quoted(
            &mut h,
            if self.paths[0].expected.is_some() {
                "EXPECTED_EXACT"
            } else {
                "DISCOVER_CURRENT"
            },
        );
        h.update(b",\"sources\":[");
        for (i, path) in self.paths.iter().enumerate() {
            if i != 0 {
                h.update(b",");
            }
            h.update(b"{\"relativePath\":");
            quoted(&mut h, &path.name);
            h.update(b",\"immutableVersionId\":");
            if let Some((version, size)) = &path.expected {
                quoted(&mut h, version);
                h.update(b",\"sizeBytes\":");
                h.update(size.to_string().as_bytes());
            } else {
                h.update(b"null,\"sizeBytes\":null");
            }
            h.update(b"}");
        }
        h.update(b"]}");
        h.finalize().into()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Expiration {
    pub id: [u8; 16],
    pub expires: InstantValue,
    pub closed: bool,
}
impl Expiration {
    pub fn prefix(g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([QUEUE_TAG, 2]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        if self.id == [0; 16] || self.expires.epoch_second < 0 {
            return Err(CodecError::Bounds);
        }
        self.expires.validate()?;
        if self.closed {
            return key(g, &self.id);
        }
        let mut p = Self::prefix(g)?;
        self.expires.append(&mut p);
        p.extend(self.id);
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.key(1)?;
        p.extend(self.id);
        self.expires.append(p);
        p.push(self.closed.into());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            id: id(r)?,
            expires: InstantValue::read(r)?,
            closed: flag(r)?,
        })
    }
}
impl Job {
    pub fn expiration(&self) -> Option<Expiration> {
        self.progress.intake.as_ref().map(|draft| Expiration {
            id: self.original.import_id,
            expires: draft.expires,
            closed: false,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Request {
    Reader(Box<reader::Command>),
    Retain(Box<retained::Selection>),
    Directory(Box<directory::Command>),
    Copy(Box<CopyRequest>),
    Mutation(Intent),
    Expire {
        certificate: Hash,
        enrollment: u64,
        coordinator: String,
        incarnation: String,
        id: [u8; 16],
    },
}
impl Request {
    pub fn issuer(&self) -> (Hash, u64) {
        match self {
            Self::Reader(c) => (c.certificate, c.enrollment),
            Self::Retain(c) => (
                c.owner.coordinator_certificate_sha256,
                c.owner.coordinator_enrollment_revision,
            ),
            Self::Directory(c) => (c.certificate, c.enrollment),
            Self::Copy(c) => (
                c.actor.owner.coordinator_certificate_sha256,
                c.actor.owner.coordinator_enrollment_revision,
            ),
            Self::Mutation(i) => (i.certificate, i.enrollment),
            Self::Expire {
                certificate,
                enrollment,
                ..
            } => (*certificate, *enrollment),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Reader(c) => c.append(p),
            Self::Retain(c) => c.append(p),
            Self::Directory(c) => c.append(p),
            Self::Copy(c) => c.append(p),
            Self::Mutation(i) => i.append(p),
            Self::Expire {
                certificate,
                enrollment,
                coordinator,
                incarnation,
                id,
            } => {
                require_hash(certificate)?;
                if *enrollment == 0 || *enrollment > i64::MAX as u64 || *id == [0; 16] {
                    return Err(CodecError::Bounds);
                }
                p.extend(certificate);
                p.extend(enrollment.to_be_bytes());
                for component in [coordinator, incarnation] {
                    valid_named_text(component, MAX_COORDINATOR_TEXT)?;
                    framed(p, component.as_bytes())?;
                }
                p.extend(u64::MAX.to_be_bytes());
                p.extend(0u16.to_be_bytes());
                p.extend(id);
                Ok(())
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut peek = Cursor::new(r.rest);
        let certificate = hash(&mut peek)?;
        let enrollment = positive(&mut peek)?;
        let coordinator = text(&mut peek, 4096)?;
        let incarnation = text(&mut peek, 4096)?;
        if peek.u64()? == u64::MAX {
            let tag = peek.u16()?;
            if tag == 4 {
                let c = reader::Command::read(
                    &mut peek,
                    certificate,
                    enrollment,
                    coordinator,
                    incarnation,
                )?;
                r.rest = peek.rest;
                return Ok(Self::Reader(Box::new(c)));
            }
            if tag == 3 {
                let c = retained::Selection::read(
                    &mut peek,
                    certificate,
                    enrollment,
                    coordinator,
                    incarnation,
                )?;
                r.rest = peek.rest;
                return Ok(Self::Retain(Box::new(c)));
            }
            if tag == 2 {
                let c = directory::Command::read(
                    &mut peek,
                    certificate,
                    enrollment,
                    coordinator,
                    incarnation,
                )?;
                r.rest = peek.rest;
                return Ok(Self::Directory(Box::new(c)));
            }
            if tag == 1 {
                let c = CopyRequest::read(&mut peek)?;
                let o = &c.actor.owner;
                if o.coordinator_certificate_sha256 != certificate
                    || o.coordinator_enrollment_revision != enrollment
                    || o.owner_id != coordinator
                    || o.owner_incarnation != incarnation
                {
                    return Err(CodecError::Inconsistent);
                }
                r.rest = peek.rest;
                return Ok(Self::Copy(Box::new(c)));
            }
            if tag != 0 {
                return Ok(Self::Mutation(Intent::read(r)?));
            }
            let id = id(&mut peek)?;
            r.rest = peek.rest;
            return Ok(Self::Expire {
                certificate,
                enrollment,
                coordinator,
                incarnation,
                id,
            });
        }
        Ok(Self::Mutation(Intent::read(r)?))
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        if let Self::Mutation(i) = self {
            return i.digest();
        }
        let mut bytes = DOMAIN.to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }
}
