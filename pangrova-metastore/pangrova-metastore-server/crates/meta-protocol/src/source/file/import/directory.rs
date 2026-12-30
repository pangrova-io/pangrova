// SPDX-License-Identifier: Apache-2.0
//! A bounded Stage listing consists of a generation head and sorted metadata
//! pages. Worker bytes, provider credentials and continuation tokens stay out.
use super::*;

pub const DIRECTORY_TAG: u8 = 114;
pub const MAX_PAGES: u16 = 16;
pub const PAGE_BYTES: usize = 48 * 1024;
pub const MAX_ENTRIES: usize = 8192;
fn check(v: bool) -> Result<(), CodecError> {
    v.then_some(()).ok_or(CodecError::Inconsistent)
}
fn put(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    string(p, s, 4096, true)
}
fn get(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    read_string(r, 4096, true)
}
fn path(s: &str) -> Result<(), CodecError> {
    check(!s.contains(['\\', '%', '#', '?']) && !s.split('/').any(|x| matches!(x, "" | "." | "..")))
}
fn token(p: &mut Vec<u8>, v: Option<Hash>) -> Result<(), CodecError> {
    p.push(v.is_some().into());
    if let Some(h) = v {
        require_hash(&h)?;
        p.extend(h)
    }
    Ok(())
}
fn read_token(r: &mut Cursor<'_>) -> Result<Option<Hash>, CodecError> {
    flag(r)?.then(|| hash(r)).transpose()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub path: String,
    pub size: u64,
    pub modified: InstantValue,
    // ETag, type, provider version, MD5 and exact immutable version.
    pub fields: [Option<String>; 5],
}
impl Entry {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        path(&self.path)?;
        check(self.size <= i64::MAX as u64)?;
        if let Some(id) = &self.fields[4] {
            check(!id.trim().is_empty() && id != "null" && self.fields[2].as_ref() == Some(id))?;
        }
        let mut p = Vec::new();
        put(&mut p, &self.path)?;
        p.extend(self.size.to_be_bytes());
        self.modified.validate()?;
        self.modified.append(&mut p);
        for f in &self.fields {
            p.push(f.is_some().into());
            if let Some(x) = f {
                put(&mut p, x)?;
            }
        }
        Ok(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut v = Self {
            path: get(r)?,
            size: r.u64()?,
            modified: InstantValue::read(r)?,
            fields: Default::default(),
        };
        for field in &mut v.fields {
            if flag(r)? {
                *field = Some(get(r)?);
            }
        }
        v.encode()?;
        Ok(v)
    }
}

fn append_entries(p: &mut Vec<u8>, entries: &[Entry]) -> Result<(), CodecError> {
    check(entries.len() <= MAX_ENTRIES)?;
    p.extend((entries.len() as u16).to_be_bytes());
    for e in entries {
        p.extend(e.encode()?)
    }
    Ok(())
}
fn read_entries(r: &mut Cursor<'_>, limit: usize) -> Result<Vec<Entry>, CodecError> {
    let count = usize::from(r.u16()?);
    check(count <= limit)?;
    (0..count).map(|_| Entry::read(r)).collect()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reader {
    pub tenant: String,
    pub principal: String,
    pub stage: [u8; 16],
}
impl Reader {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        check(self.stage != [0; 16])?;
        for v in [&self.tenant, &self.principal] {
            valid_named_text(v, 1024)?;
            string(p, v, 1024, false)?;
        }
        p.extend(self.stage);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: text(r, 1024)?,
            principal: text(r, 1024)?,
            stage: id(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Begin(InstantValue, String),
    Append(Option<Hash>, Option<Hash>, Vec<Entry>),
    Publish,
    Abort,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub certificate: Hash,
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    pub reader: Reader,
    pub attempt: [u8; 16],
    pub action: Action,
}
impl Command {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        check(self.enrollment > 0 && self.attempt != [0; 16])?;
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        for v in [&self.coordinator, &self.incarnation] {
            valid_named_text(v, 1024)?;
            string(p, v, 1024, false)?;
        }
        p.extend(u64::MAX.to_be_bytes());
        p.extend(2u16.to_be_bytes());
        self.reader.append(p)?;
        p.extend(self.attempt);
        match &self.action {
            Action::Begin(rev, prefix) => {
                p.push(1);
                rev.validate()?;
                rev.append(p);
                if !prefix.is_empty() {
                    path(prefix)?
                }
                put(p, prefix)?;
            }
            Action::Append(expected, next, entries) => {
                p.push(2);
                check(entries.len() <= 1000 && (next.is_none() || expected != next))?;
                token(p, *expected)?;
                token(p, *next)?;
                append_entries(p, entries)?;
            }
            Action::Publish => p.push(3),
            Action::Abort => p.push(4),
        }
        Ok(())
    }
    pub(super) fn read(
        r: &mut Cursor<'_>,
        certificate: Hash,
        enrollment: u64,
        coordinator: String,
        incarnation: String,
    ) -> Result<Self, CodecError> {
        let reader = Reader::read(r)?;
        let attempt = id(r)?;
        let action = match r.u8()? {
            1 => Action::Begin(InstantValue::read(r)?, get(r)?),
            2 => Action::Append(read_token(r)?, read_token(r)?, read_entries(r, 1000)?),
            3 => Action::Publish,
            4 => Action::Abort,
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            certificate,
            enrollment,
            coordinator,
            incarnation,
            reader,
            attempt,
            action,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query {
    pub reader: Reader,
    pub revision: InstantValue,
    pub expected: Option<[u8; 16]>,
    pub after: String,
    pub limit: u16,
    pub digest: Hash,
}
impl Query {
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let reader = Reader::read(&mut r)?;
        let revision = InstantValue::read(&mut r)?;
        let expected = flag(&mut r)?.then(|| id(&mut r)).transpose()?;
        let after = get(&mut r)?;
        if !after.is_empty() {
            path(&after)?
        }
        let limit = r.u16()?;
        check(usize::from(limit) <= MAX_ENTRIES)?;
        r.finish()?;
        Ok(Self {
            reader,
            revision,
            expected,
            after,
            limit,
            digest: Sha256::digest(bytes).into(),
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Scan {
    pub attempt: [u8; 16],
    pub reader: Reader,
    pub revision: InstantValue,
    pub certificate: Hash,
    pub enrollment: u64,
    pub prefix: String,
    pub started: bool,
    pub next: Option<Hash>,
    pub pages: u16,
    pub profile: Option<([u8; 16], u64)>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Published {
    pub generation: [u8; 16],
    pub pages: u16,
    pub complete: bool,
    pub changed: u64,
    pub profile: Option<([u8; 16], u64)>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Head {
    pub stage: [u8; 16],
    pub scan: Option<Scan>,
    pub ready: Option<Published>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub stage: [u8; 16],
    pub pending: bool,
    pub ordinal: u16,
    pub generation: [u8; 16],
    pub entries: Vec<Entry>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Head(Box<Head>),
    Page(Page),
}

pub fn key(g: u64, stage: &[u8; 16], page: Option<(bool, u16)>) -> Result<Vec<u8>, CodecError> {
    let mut k = generation_prefix(g)?;
    check(*stage != [0; 16])?;
    k.extend([DIRECTORY_TAG, 1]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    k.extend(stage);
    if let Some((pending, index)) = page {
        check(index < MAX_PAGES)?;
        k.push(if pending { 2 } else { 1 });
        k.extend(index.to_be_bytes());
    }
    Ok(k)
}

impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Head(h) => key(g, &h.stage, None),
            Self::Page(v) => key(g, &v.stage, Some((v.pending, v.ordinal))),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.key(1)?;
        match self {
            Self::Head(h) => {
                p.push(1);
                p.extend(h.stage);
                p.push(h.ready.is_some().into());
                if let Some(v) = &h.ready {
                    check(
                        v.generation != [0; 16]
                            && v.pages <= MAX_PAGES
                            && v.changed <= MAX_ENTRIES as u64,
                    )?;
                    p.extend(v.generation);
                    p.extend(v.pages.to_be_bytes());
                    p.push(v.complete.into());
                    p.extend(v.changed.to_be_bytes());
                    p.push(v.profile.is_some().into());
                    if let Some((id, revision)) = v.profile {
                        check(id != [0; 16] && revision > 0)?;
                        p.extend(id);
                        p.extend(revision.to_be_bytes());
                    }
                }
                p.push(h.scan.is_some().into());
                if let Some(s) = &h.scan {
                    check(
                        s.pages <= MAX_PAGES
                            && s.reader.stage == h.stage
                            && s.attempt != [0; 16]
                            && s.enrollment > 0
                            && (s.started || s.pages == 0 && s.next.is_none())
                            && h.ready.as_ref().is_none_or(|v| v.generation != s.attempt),
                    )?;
                    p.extend(s.attempt);
                    s.reader.append(p)?;
                    s.revision.validate()?;
                    s.revision.append(p);
                    require_hash(&s.certificate)?;
                    p.extend(s.certificate);
                    p.extend(s.enrollment.to_be_bytes());
                    if !s.prefix.is_empty() {
                        path(&s.prefix)?
                    }
                    put(p, &s.prefix)?;
                    p.push(s.started.into());
                    token(p, s.next)?;
                    p.extend(s.pages.to_be_bytes());
                    p.push(s.profile.is_some().into());
                    if let Some((id, rev)) = s.profile {
                        check(id != [0; 16] && rev > 0)?;
                        p.extend(id);
                        p.extend(rev.to_be_bytes());
                    }
                }
            }
            Self::Page(v) => {
                check(
                    v.generation != [0; 16]
                        && !v.entries.is_empty()
                        && v.entries.windows(2).all(|w| w[0].path < w[1].path),
                )?;
                p.push(2);
                p.extend(v.stage);
                p.push(v.pending.into());
                p.extend(v.ordinal.to_be_bytes());
                p.extend(v.generation);
                let start = p.len();
                append_entries(p, &v.entries)?;
                check(p.len() - start <= PAGE_BYTES)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let t = r.u8()?;
        let stage = id(r)?;
        let row = match t {
            1 => {
                let ready = if flag(r)? {
                    Some(Published {
                        generation: id(r)?,
                        pages: r.u16()?,
                        complete: flag(r)?,
                        changed: r.u64()?,
                        profile: if flag(r)? {
                            Some((id(r)?, positive(r)?))
                        } else {
                            None
                        },
                    })
                } else {
                    None
                };
                let scan = if flag(r)? {
                    Some(Scan {
                        attempt: id(r)?,
                        reader: Reader::read(r)?,
                        revision: InstantValue::read(r)?,
                        certificate: hash(r)?,
                        enrollment: positive(r)?,
                        prefix: get(r)?,
                        started: flag(r)?,
                        next: read_token(r)?,
                        pages: r.u16()?,
                        profile: if flag(r)? {
                            Some((id(r)?, positive(r)?))
                        } else {
                            None
                        },
                    })
                } else {
                    None
                };
                Self::Head(Box::new(Head { stage, scan, ready }))
            }
            2 => Self::Page(Page {
                stage,
                pending: flag(r)?,
                ordinal: r.u16()?,
                generation: id(r)?,
                entries: read_entries(r, MAX_ENTRIES)?,
            }),
            _ => return Err(CodecError::Kind),
        };
        row.append(&mut vec![])?;
        Ok(row)
    }
}
