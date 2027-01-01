// SPDX-License-Identifier: Apache-2.0
//! Private source + output evidence bound to one original Dataset version, never to a SQL SELECT.
use super::*;
use crate::{
    command::InstantValue, managed::iceberg::GeneratedWork, object::ImmutableObjectRef,
    source::training::Key,
};

/// Both selectors require the same unissued page. An ordinary Dataset
/// declaration or a generation job identifier cannot disclose the roster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanceInput {
    pub page: reader::IndexInput,
    pub source: String,
    pub hold: Hash,
    pub selection: LanceSelection,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LanceSelection {
    Originals { after: u32 },
    Verify { manifest: Hash, complete: u64, membership: Hash, data: Vec<Hash> },
}

impl LanceInput {
    pub const ORIGINALS: u8 = 0xfd;
    pub const VERIFY: u8 = 0xfe;
    const MAX_SELECTED: usize = 4096;
    // Same receipt bounds as SourceExactClosureAck. One reply stays below
    // 40 KiB even with maximum-length exact keys and versions.
    const MAX_DATA: u64 = 4096 * 512;
    const PAGE_SIZE: u32 = 16;

    pub fn canonical(&self) -> Result<Vec<u8>> {
        if self.page.rank.is_some() || self.source.split('.').count() != 3
            || self.source.split('.').any(|s| s.trim().is_empty() || s == "*")
            || self.hold == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        let mut out = vec![0];
        framed(&mut out, &self.page.canonical()?)?;
        text(&mut out, &self.source)?;
        out.extend(self.hold);
        match &self.selection {
            LanceSelection::Originals { after } => {
                if !after.is_multiple_of(Self::PAGE_SIZE) || u64::from(*after) >= Self::MAX_DATA {
                    return Err(CodecError::Bounds);
                }
                out[0] = Self::ORIGINALS;
                out.extend(after.to_be_bytes());
            }
            LanceSelection::Verify { manifest, complete, membership, data } => {
                if [*manifest, *membership].contains(&[0; 32])
                    || *complete > Self::MAX_DATA || data.len() as u64 > *complete
                    || data.is_empty() != (*complete == 0)
                    || data.len() > Self::MAX_SELECTED || data.contains(&[0; 32])
                    || data.iter().collect::<BTreeSet<_>>().len() != data.len()
                {
                    return Err(CodecError::Inconsistent);
                }
                out[0] = Self::VERIFY;
                out.extend(manifest);
                out.extend(complete.to_be_bytes());
                out.extend(membership);
                out.extend((data.len() as u16).to_be_bytes());
                for digest in data {
                    out.extend(digest);
                }
            }
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Cursor::new(bytes);
        let tag = r.u8()?;
        let page = read_frame(&mut r, u16::MAX as usize)?;
        if page.first() != Some(&5) {
            return Err(CodecError::Kind);
        }
        let reader::Selection::IndexInput(page) = reader::Selection::decode(&page)? else {
            return Err(CodecError::Kind);
        };
        let source = string(&mut r)?;
        let hold = digest(&mut r)?;
        let selection = match tag {
            Self::ORIGINALS => LanceSelection::Originals { after: r.u32()? },
            Self::VERIFY => {
                let manifest = digest(&mut r)?;
                let complete = r.u64()?;
                let membership = digest(&mut r)?;
                let count = usize::from(r.u16()?);
                if count > Self::MAX_SELECTED {
                    return Err(CodecError::Bounds);
                }
                let data = (0..count).map(|_| digest(&mut r)).collect::<Result<Vec<_>>>()?;
                LanceSelection::Verify { manifest, complete, membership, data }
            }
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        let value = Self { page, source, hold, selection };
        if value.canonical()? != bytes {
            return Err(CodecError::Inconsistent);
        }
        Ok(value)
    }

    /// Use only the complete, sorted roster selected under the original grant.
    pub fn originals(&self, manifest: &ImmutableObjectRef, membership: Hash,
        files: &[ImmutableObjectRef]) -> Result<Option<Vec<u8>>> {
        use crate::object::ObjectProvider;
        let LanceSelection::Originals { after } = &self.selection else { return Err(CodecError::Kind) };
        let start = *after as usize;
        if files.len() as u64 > Self::MAX_DATA || start > 0 && start >= files.len()
            || membership == [0; 32] || manifest.provider != ObjectProvider::S3
            || manifest.scope_sha256 == [0; 32]
        {
            return Ok(None);
        }
        let page = &files[start..files.len().min(start + Self::PAGE_SIZE as usize)];
        let mut out = vec![Self::ORIGINALS];
        out.extend(sha256(&self.canonical()?));
        out.extend((files.len() as u64).to_be_bytes());
        out.extend(membership);
        manifest.append(&mut out, i64::MAX as u64)?;
        out.extend(after.to_be_bytes());
        out.extend((page.len() as u16).to_be_bytes());
        for file in page {
            if file.provider != manifest.provider || file.scope_sha256 != manifest.scope_sha256 {
                return Ok(None);
            }
            file.append(&mut out, i64::MAX as u64)?;
        }
        Ok(Some(out))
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
