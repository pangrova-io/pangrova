// SPDX-License-Identifier: Apache-2.0
//! Private source + output evidence bound to one original Dataset version, never to a SQL SELECT.
use super::*;
use crate::{
    command::InstantValue, managed::iceberg::GeneratedWork, object::ImmutableObjectRef,
    source::training::Key,
};

/// A sealed, unissued generation page may attest an original subset. Neither
/// the response nor a Dataset declaration read discloses storage capabilities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanceInput {
    pub page: reader::IndexInput,
    pub source: String,
    pub hold: Hash,
    pub manifest: Hash,
    pub complete: u64,
    pub membership: Hash,
    pub data: Vec<Hash>,
}

impl LanceInput {
    pub const TAG: u8 = 0xfe;
    const MAX_SELECTED: usize = 4096;

    pub fn canonical(&self) -> Result<Vec<u8>> {
        if self.page.rank.is_some() || self.source.split('.').count() != 3
            || self.source.split('.').any(|s| s.trim().is_empty() || s == "*")
            || [self.hold, self.manifest, self.membership].contains(&[0; 32])
            || self.complete > i64::MAX as u64 || self.data.len() as u64 > self.complete
            || self.data.is_empty() != (self.complete == 0)
            || self.data.len() > Self::MAX_SELECTED || self.data.contains(&[0; 32])
            || self.data.iter().collect::<BTreeSet<_>>().len() != self.data.len()
        {
            return Err(CodecError::Inconsistent);
        }
        let mut out = vec![Self::TAG];
        framed(&mut out, &self.page.canonical()?)?;
        text(&mut out, &self.source)?;
        out.extend(self.hold);
        out.extend(self.manifest);
        out.extend(self.complete.to_be_bytes());
        out.extend(self.membership);
        out.extend((self.data.len() as u16).to_be_bytes());
        for digest in &self.data {
            out.extend(digest);
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Cursor::new(bytes);
        if r.u8()? != Self::TAG {
            return Err(CodecError::Kind);
        }
        let page = read_frame(&mut r, u16::MAX as usize)?;
        if page.first() != Some(&5) {
            return Err(CodecError::Kind);
        }
        let reader::Selection::IndexInput(page) = reader::Selection::decode(&page)? else {
            return Err(CodecError::Kind);
        };
        let source = string(&mut r)?;
        let hold = digest(&mut r)?;
        let manifest = digest(&mut r)?;
        let complete = r.u64()?;
        let membership = digest(&mut r)?;
        let count = usize::from(r.u16()?);
        if count > Self::MAX_SELECTED {
            return Err(CodecError::Bounds);
        }
        let data = (0..count).map(|_| digest(&mut r)).collect::<Result<Vec<_>>>()?;
        r.finish()?;
        let value = Self { page, source, hold, manifest, complete, membership, data };
        if value.canonical()? != bytes {
            return Err(CodecError::Inconsistent);
        }
        Ok(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub work: GeneratedWork,
    pub metadata: Hash,
    pub owner: Hash,
    pub native: Hash,
    pub reports: Hash,
    pub source_at: u64,
    pub native_at: u64,
    pub at: InstantValue,
    pub object: ImmutableObjectRef,
}
impl Publication {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.source_at <= self.native_at
            || self.native_at == 0
            || [self.metadata, self.owner, self.native, self.reports].contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.work.append(p)?;
        p.extend(self.metadata);
        p.extend(self.owner);
        p.extend(self.native);
        p.extend(self.reports);
        p.extend(self.source_at.to_be_bytes());
        p.extend(self.native_at.to_be_bytes());
        self.at.validate()?;
        self.at.append(p);
        self.object.append(p, 1024 * 1024)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            work: GeneratedWork::read(r)?,
            metadata: digest(r)?,
            owner: digest(r)?,
            native: digest(r)?,
            reports: digest(r)?,
            source_at: r.u64()?,
            native_at: r.u64()?,
            at: InstantValue::read(r)?,
            object: ImmutableObjectRef::read(r, 1024 * 1024)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hold {
    pub dataset: Key,
    pub source: String,
    pub target: String,
    pub source_hold: Hash,
    pub intent: Hash,
    pub publication: Publication,
}
impl Hold {
    pub fn primary(g: u64, d: &Key, s: &str, t: &str) -> Result<Vec<u8>> {
        let mut k = prefix(g, 20)?;
        d.append(&mut k)?;
        text(&mut k, s)?;
        text(&mut k, t)?;
        Ok(k)
    }
    pub fn by_job(g: u64, b: &Binding) -> Result<Vec<u8>> {
        let mut k = prefix(g, 21)?;
        text(&mut k, &b.tenant)?;
        text(&mut k, &b.job)?;
        Ok(k)
    }
    pub fn key(&self, g: u64, b: &Binding, reverse: bool) -> Result<Vec<u8>> {
        if b.tenant != self.dataset.tenant {
            return Err(CodecError::Inconsistent);
        }
        let primary = Self::primary(g, &self.dataset, &self.source, &self.target)?;
        if !reverse {
            return Ok(primary);
        }
        let mut k = Self::by_job(g, b)?;
        k.extend(sha256(&primary));
        Ok(k)
    }
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.dataset.tenant != self.publication.work.tenant
            || [self.source_hold, self.intent].contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.dataset.append(p)?;
        text(p, &self.source)?;
        text(p, &self.target)?;
        p.extend(self.source_hold);
        p.extend(self.intent);
        self.publication.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            dataset: Key::read(r)?,
            source: string(r)?,
            target: string(r)?,
            source_hold: digest(r)?,
            intent: digest(r)?,
            publication: Publication::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    pub certificate: Hash,
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    pub dataset: Key,
    pub principal: String,
    pub revision: u64,
    pub source: String,
    pub target: String,
    pub intent: Hash,
    pub identity: Hash,
    pub rank: Option<u16>,
}
impl Selection {
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = vec![1];
        if [self.certificate, self.intent, self.identity].contains(&[0; 32])
            || self.enrollment == 0
            || self.revision == 0
            || self.rank.is_some_and(|n| usize::from(n) >= MAX_PAGES)
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        text(&mut p, &self.coordinator)?;
        text(&mut p, &self.incarnation)?;
        self.dataset.append(&mut p)?;
        text(&mut p, &self.principal)?;
        p.extend(self.revision.to_be_bytes());
        text(&mut p, &self.source)?;
        text(&mut p, &self.target)?;
        p.extend(self.intent);
        p.extend(self.identity);
        p.push(u8::from(self.rank.is_some()));
        if let Some(n) = self.rank {
            p.extend(n.to_be_bytes());
        }
        Ok(p)
    }
    pub fn decode(data: &[u8]) -> Result<Self> {
        let mut r = Cursor::new(data);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let s = Self {
            certificate: digest(&mut r)?,
            enrollment: r.u64()?,
            coordinator: string(&mut r)?,
            incarnation: string(&mut r)?,
            dataset: Key::read(&mut r)?,
            principal: string(&mut r)?,
            revision: r.u64()?,
            source: string(&mut r)?,
            target: string(&mut r)?,
            intent: digest(&mut r)?,
            identity: digest(&mut r)?,
            rank: match r.u8()? {
                0 => None,
                1 => Some(r.u16()?),
                _ => return Err(CodecError::Kind),
            },
        };
        r.finish()?;
        if s.canonical()? != data {
            return Err(CodecError::NonCanonical);
        }
        Ok(s)
    }
}
