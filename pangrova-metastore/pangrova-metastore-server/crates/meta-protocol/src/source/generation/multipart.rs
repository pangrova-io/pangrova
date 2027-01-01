// SPDX-License-Identifier: Apache-2.0
//! Ordered immutable provider receipts. Beginning an operation is not its acknowledgement.
use super::*;

pub const PART_BYTES: u64 = 8 * 1024 * 1024;
pub const MAX_PARTS: u16 = 10000;
pub const PAGE_LEDGER: u16 = 1024;
pub const MAX_BYTES: u64 = 64 * 1024 * 1024;
const URI_LIMIT: usize = 8192;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    Reserved = 1,
    Initiating,
    Uploading,
    PartIssued,
    Completing,
    Completed,
    Aborting,
    Aborted,
}
use Phase::*;
fn receipt(p: &mut Vec<u8>, s: &str) -> Result<()> {
    if s.is_empty() || s.len() > URI_LIMIT || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn token(r: &mut Cursor<'_>) -> Result<String> {
    String::from_utf8(read_frame(r, URI_LIMIT)?).map_err(|_| CodecError::Utf8)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct State {
    pub ordinal: u16,
    pub size: u64,
    pub hash: Hash,
    pub target: String,
    pub phase: Phase,
    pub upload: Option<String>,
    pub parts: u16,
    pub completion: Option<(String, String)>,
    pub verified: bool,
}
impl State {
    pub fn count(&self) -> u16 {
        self.size.div_ceil(PART_BYTES) as u16
    }
    pub fn part_size(&self, n: u16) -> u64 {
        if n == 0 || n > self.count() {
            return 0;
        }
        PART_BYTES.min(self.size - (u64::from(n) - 1) * PART_BYTES)
    }
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.ordinal >= 1024
            || self.size <= PART_BYTES
            || self.size > MAX_BYTES
            || self.hash == [0; 32]
            || self.parts > self.count()
            || matches!(self.phase, Reserved | Initiating) != self.upload.is_none()
            || self.upload.is_none() && self.parts != 0
            || (self.phase == PartIssued && self.parts == self.count())
            || (self.phase == Completed) != self.completion.is_some()
            || matches!(self.phase, Completed | Completing) && self.parts != self.count()
            || (self.verified && self.completion.is_none())
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.ordinal.to_be_bytes());
        p.extend(self.size.to_be_bytes());
        p.extend(self.hash);
        receipt(p, &self.target)?;
        p.push(self.phase as u8);
        if let Some(id) = &self.upload {
            receipt(p, id)?;
        }
        p.extend(self.parts.to_be_bytes());
        if let Some((version, etag)) = &self.completion {
            if version == "null" {
                return Err(CodecError::Inconsistent);
            }
            receipt(p, version)?;
            receipt(p, etag)?;
        }
        p.push(u8::from(self.verified));
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let ordinal = r.u16()?;
        let size = r.u64()?;
        let hash = digest(r)?;
        let target = token(r)?;
        let phase = match r.u8()? {
            1 => Reserved,
            2 => Initiating,
            3 => Uploading,
            4 => PartIssued,
            5 => Completing,
            6 => Completed,
            7 => Aborting,
            8 => Aborted,
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            ordinal,
            size,
            hash,
            target,
            phase,
            upload: if matches!(phase, Reserved | Initiating) {
                None
            } else {
                Some(token(r)?)
            },
            parts: r.u16()?,
            completion: if phase == Completed {
                Some((token(r)?, token(r)?))
            } else {
                None
            },
            verified: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::Kind),
            },
        })
    }
    pub fn accepts(&self, next: &Self, part: Option<&str>) -> bool {
        if self.ordinal != next.ordinal
            || self.size != next.size
            || self.hash != next.hash
            || self.target != next.target
            || self.upload.is_some() && self.upload != next.upload
            || self.verified
            || self.completion.is_some() && self.completion != next.completion
        {
            return false;
        }
        if (self.phase, next.phase) == (PartIssued, Uploading) {
            return part.is_some() && next.parts == self.parts + 1;
        }
        if part.is_some() || next.parts != self.parts {
            return false;
        }
        match (self.phase, next.phase) {
            (Reserved, Initiating)
            | (Initiating, Uploading)
            | (Uploading, PartIssued)
            | (Uploading, Completing)
            | (Uploading, Aborting)
            | (Aborting, Aborted) => !next.verified,
            (Completing, Completed) => !next.verified,
            (Completed, Completed) => next.verified,
            _ => false,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mutation {
    pub before: Hash,
    pub expected_reserved: u64,
    pub state: State,
    pub part_etag: Option<String>,
}
impl Mutation {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        p.extend(self.before);
        p.extend(self.expected_reserved.to_be_bytes());
        self.state.append(p)?;
        if let Some(value) = &self.part_etag {
            p.push(1);
            receipt(p, value)?;
        } else {
            p.push(0);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            before: digest(r)?,
            expected_reserved: r.u64()?,
            state: State::read(r)?,
            part_etag: match r.u8()? {
                0 => None,
                1 => Some(token(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ledger(pub Vec<(u16, u64)>);
impl Ledger {
    pub fn bytes(&self) -> u64 {
        self.0.iter().map(|(_, bytes)| *bytes).sum()
    }
    pub fn contains(&self, ordinal: u16, size: u64, cumulative: u64) -> bool {
        let mut total = 0;
        for (n, bytes) in &self.0 {
            total += *bytes;
            if *n == ordinal {
                return *bytes == size && total == cumulative;
            }
        }
        false
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Entry {
    Page(Ledger),
    Upload {
        value: Box<State>,
        reserved: u64,
    },
    Part {
        ordinal: u16,
        number: u16,
        etag: String,
    },
}
impl Entry {
    pub fn coordinates(&self) -> (u16, u16) {
        match self {
            Self::Page(_) => (PAGE_LEDGER, 0),
            Self::Upload { value, .. } => (value.ordinal, 0),
            Self::Part {
                ordinal, number, ..
            } => (*ordinal, *number),
        }
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Page(ledger) => {
                if ledger.0.is_empty() || ledger.0.len() > 1024 {
                    return Err(CodecError::Bounds);
                }
                p.push(3);
                p.extend((ledger.0.len() as u16).to_be_bytes());
                let mut unique = BTreeSet::new();
                for &(n, bytes) in &ledger.0 {
                    if n >= PAGE_LEDGER
                        || bytes <= PART_BYTES
                        || bytes > MAX_BYTES
                        || !unique.insert(n)
                    {
                        return Err(CodecError::Bounds);
                    }
                    p.extend(n.to_be_bytes());
                    p.extend(bytes.to_be_bytes());
                }
            }
            Self::Upload { value, reserved } => {
                if *reserved < value.size || *reserved > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                p.push(1);
                value.append(p)?;
                p.extend(reserved.to_be_bytes());
            }
            Self::Part {
                ordinal,
                number,
                etag,
            } => {
                if *ordinal >= 1024 || !(1..=MAX_PARTS).contains(number) {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                p.extend(ordinal.to_be_bytes());
                p.extend(number.to_be_bytes());
                receipt(p, etag)?;
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        match r.u8()? {
            3 => {
                let count = r.u16()?;
                if count == 0 || count > PAGE_LEDGER {
                    return Err(CodecError::Bounds);
                }
                let rows = (0..count)
                    .map(|_| Ok((r.u16()?, r.u64()?)))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Self::Page(Ledger(rows)))
            }
            1 => Ok(Self::Upload {
                value: Box::new(State::read(r)?),
                reserved: r.u64()?,
            }),
            2 => Ok(Self::Part {
                ordinal: r.u16()?,
                number: r.u16()?,
                etag: token(r)?,
            }),
            _ => Err(CodecError::Kind),
        }
    }
}
pub fn key(g: u64, b: &Binding, position: u16, ordinal: u16, part: u16) -> Result<Vec<u8>> {
    if usize::from(position) >= MAX_PAGES
        || ordinal > PAGE_LEDGER
        || ordinal == PAGE_LEDGER && part != 0
        || part > MAX_PARTS
    {
        return Err(CodecError::Bounds);
    }
    let mut p = prefix(g, 12)?;
    text(&mut p, &b.tenant)?;
    text(&mut p, &b.job)?;
    p.extend(position.to_be_bytes());
    p.extend(ordinal.to_be_bytes());
    p.extend(part.to_be_bytes());
    Ok(p)
}

impl State {
    /// A completed provider request alone does not authorize a page to publish.
    pub fn matches_report(&self, bytes: &[u8]) -> bool {
        use meta_capability::original_v2::pangrova::protocol::v2::TaskReport;
        use prost::Message;
        let Some((version, _)) = &self.completion else {
            return false;
        };
        let Ok(report) = TaskReport::decode(bytes) else {
            return false;
        };
        let Some(work) = report.artifact_work else {
            return false;
        };
        let Some(output) = work.outputs.get(usize::from(self.ordinal)) else {
            return false;
        };
        self.verified
            && output.ordinal == u32::from(self.ordinal)
            && output.size_bytes == self.size
            && output.opaque_uri == self.target
            && output
                .checksum
                .as_ref()
                .is_some_and(|c| c.algorithm == 1 && c.digest.as_slice() == self.hash)
            && output.exact_revision.as_ref().is_some_and(|r| {
                r.version_id == *version
                    && r.size_bytes == Some(self.size)
                    && r.scope_sha256.len() == 32
                    && match r.provider {
                        1 => output.s3_version_id == *version,
                        2 => output.s3_version_id.is_empty(),
                        _ => false,
                    }
            })
    }
}
