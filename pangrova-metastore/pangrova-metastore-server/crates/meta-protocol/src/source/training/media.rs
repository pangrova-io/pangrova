// SPDX-License-Identifier: Apache-2.0
//! The original input authorizes bytes. A predecessor is audit evidence only.
use super::{hash, require_hash, CodecError, Cursor, Hash, Key};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Input {
    pub key: Key,
    pub release: Hash,
    pub required: Vec<Hash>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Media {
    pub release: Hash,
    pub approved: Vec<Hash>,
    pub withdrawn: Vec<Hash>,
    pub inputs: Vec<Input>,
}

fn write_set(out: &mut Vec<u8>, hashes: &[Hash]) -> Result<(), CodecError> {
    if hashes.len() > 1024 || hashes.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(CodecError::Inconsistent);
    }
    out.extend((hashes.len() as u16).to_be_bytes());
    for item in hashes {
        require_hash(item)?;
        out.extend(item);
    }
    Ok(())
}

fn read_set(r: &mut Cursor<'_>) -> Result<Vec<Hash>, CodecError> {
    let count = r.u16()?;
    if count > 1024 {
        return Err(CodecError::Bounds);
    }
    (0..count).map(|_| hash(r)).collect()
}

fn contains(haystack: &[Hash], requested: &[Hash]) -> bool {
    requested.iter().all(|item| haystack.binary_search(item).is_ok())
}

impl Media {
    pub fn authorizes(&self, edge: &Input) -> bool {
        self.release == edge.release
            && contains(&self.approved, &edge.required)
            && edge.required.iter().all(|id| self.withdrawn.binary_search(id).is_err())
    }

    pub fn extends(&self, old: &Self) -> bool {
        self.release == old.release
            && self.inputs == old.inputs
            && contains(&self.approved, &old.approved)
            && contains(&self.withdrawn, &old.withdrawn)
            && (self.approved.len() - old.approved.len()
                + self.withdrawn.len() - old.withdrawn.len()) <= 1
    }

    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.release)?;
        out.extend(self.release);
        write_set(out, &self.approved)?;
        write_set(out, &self.withdrawn)?;
        if !contains(&self.approved, &self.withdrawn) || self.inputs.len() > 2 {
            return Err(CodecError::Inconsistent);
        }
        out.push(self.inputs.len() as u8);
        for (ordinal, input) in self.inputs.iter().enumerate() {
            if ordinal != 0 && !input.required.is_empty() {
                return Err(CodecError::Inconsistent);
            }
            input.key.append(out)?;
            require_hash(&input.release)?;
            out.extend(input.release);
            write_set(out, &input.required)?;
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let release = hash(r)?;
        let approved = read_set(r)?;
        let withdrawn = read_set(r)?;
        let count = r.u8()?;
        if count > 2 {
            return Err(CodecError::Inconsistent);
        }
        let mut inputs = Vec::new();
        for _ in 0..count {
            inputs.push(Input {
                key: Key::read(r)?,
                release: hash(r)?,
                required: read_set(r)?,
            });
        }
        Ok(Self { release, approved, withdrawn, inputs })
    }
}
