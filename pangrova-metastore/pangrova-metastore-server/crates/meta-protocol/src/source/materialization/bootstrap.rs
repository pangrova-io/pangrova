// SPDX-License-Identifier: Apache-2.0
//! One actual CREATE statement may initialize its own newly committed logical
//! declaration without inventing a second foreground SQL statement authority.
use super::*;
use crate::{
    index::Hash,
    source::definition::{Decode, Parameters},
    source::session::hash,
};

pub(super) const BOOTSTRAP: u8 = 19;
const MARKER: u8 = 0x7e;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BootstrapClaim {
    pub original_create: Request,
    pub create_statement_sha256: Hash,
    pub definition_sha256: Hash,
    pub definition_revision: u64,
}

impl BootstrapClaim {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        bootstrap_key(
            g,
            &self.original_create.identity.name.tenant,
            &self.original_create.identity.incarnation,
        )
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.original_create.epoch != 0
            || !(1..=i64::MAX as u64).contains(&self.definition_revision)
        {
            return Err(CodecError::Inconsistent);
        }
        let mut original = Vec::new();
        self.original_create.append(&mut original)?;
        framed(p, &original)?;
        require_hash(&self.create_statement_sha256)?;
        require_hash(&self.definition_sha256)?;
        p.extend(self.create_statement_sha256);
        p.extend(self.definition_sha256);
        p.extend(self.definition_revision.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let bytes = read_frame(r, MAX_CELL)?;
        let mut original = Cursor::new(&bytes);
        let original_create = Request::read(&mut original)?;
        original.finish()?;
        let value = Self {
            original_create,
            create_statement_sha256: hash(r)?,
            definition_sha256: hash(r)?,
            definition_revision: r.u64()?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
    pub fn matches(&self, seed: &Seed, row: &Declaration) -> bool {
        seed.bootstrap_create_sha256 == Some(self.create_statement_sha256)
            && self.original_create.owner == seed.request.owner
            && self.original_create.acceptance == seed.request.acceptance
            && self.original_create.revision == seed.request.revision
            && self.original_create.identity == seed.request.identity
            && self.original_create.identity == row.identity
            && seed.request.epoch == 1
            && row.epoch == 0
            && row.active.is_none()
            && self.definition_sha256 == seed.definition_sha256
            && self.definition_sha256 == row.original.content_sha256
    }
}

pub fn bootstrap_key(g: u64, tenant: &str, incarnation: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    if *incarnation == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut key = scoped(g, BOOTSTRAP, tenant)?;
    key.extend(incarnation);
    Ok(key)
}

/// The optional suffix follows a complete immutable target/object reference.
/// Its discriminator cannot be an original transfer tag or a bounded row key/instant prefix.
pub(super) fn append_bootstrap(
    p: &mut Vec<u8>,
    request: &Request,
    original: Option<Hash>,
) -> Result<(), CodecError> {
    if let Some(original) = original {
        if request.epoch != 1
            || request.identity.incarnation
                != refresh::execution_generation(&request.owner.execution_id)
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&original)?;
        p.push(MARKER);
        p.extend(original);
    }
    Ok(())
}

pub(super) fn read_bootstrap(
    r: &mut Cursor<'_>,
    request: &Request,
) -> Result<Option<Hash>, CodecError> {
    if r.rest.first() != Some(&MARKER) {
        return Ok(None);
    }
    r.u8()?;
    let original = Some(hash(r)?);
    append_bootstrap(&mut Vec::new(), request, original)?;
    Ok(original)
}
