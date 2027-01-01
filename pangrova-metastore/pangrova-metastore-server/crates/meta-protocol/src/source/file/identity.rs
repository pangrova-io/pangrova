// SPDX-License-Identifier: Apache-2.0
//! A signed exact grant covers the first occupant only. A later delegation
//! selects its own stable ID. Rename never rewrites a grant's original text.
use super::*;

pub const TAG: u8 = 112;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Identity {
    /// Never reused, even after DROP and receipt compaction.
    Birth(FileSpaceNameIndex, bool),
    /// A single immutable owner of the imported name.
    First(FileSpaceNameIndex),
    /// A different ID subsequently held this name.
    Subsequent(FileSpaceNameIndex),
}

fn prefix(g: u64, kind: u8) -> Result<Vec<u8>, CodecError> {
    let mut k = generation_prefix(g)?;
    k.extend([TAG, kind]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(k)
}

pub fn birth_key(g: u64, id: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut k = prefix(g, 1)?;
    if *id == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    k.extend(id);
    Ok(k)
}

pub fn first_key(
    g: u64,
    t: FileSpaceType,
    c: &str,
    s: &str,
    n: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut k = prefix(g, 2)?;
    k.push(t.as_u8());
    for text in [c, s, n] {
        name(&mut k, text)?;
    }
    Ok(k)
}

impl Identity {
    pub fn index(&self) -> &FileSpaceNameIndex {
        match self {
            Self::Birth(i, _) | Self::First(i) | Self::Subsequent(i) => i,
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let i = self.index();
        i.validate()?;
        match self {
            Self::Birth(_, _) => birth_key(g, &i.file_space_id),
            Self::First(_) => first_key(g, i.space_type, &i.catalog, &i.schema, &i.name),
            Self::Subsequent(_) => {
                let mut k = prefix(g, 3)?;
                i.append(&mut k)?;
                Ok(k)
            }
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(match self {
            Self::Birth(_, false) => 1,
            Self::First(_) => 2,
            Self::Subsequent(_) => 3,
            Self::Birth(_, true) => 4,
        });
        self.index().append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let kind = r.u8()?;
        let i = FileSpaceNameIndex::read(r)?;
        match kind {
            1 | 4 => Ok(Self::Birth(i, kind == 4)),
            2 => Ok(Self::First(i)),
            3 => Ok(Self::Subsequent(i)),
            _ => Err(CodecError::Kind),
        }
    }
}
