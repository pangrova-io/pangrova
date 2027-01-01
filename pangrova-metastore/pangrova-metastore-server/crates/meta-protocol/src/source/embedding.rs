// SPDX-License-Identifier: Apache-2.0
//! One active embedding revision per exact tenant and model name. The incarnation
//! fences replacement across a later recreation even if both versions are zero.
use crate::{
    command::{framed, read_frame},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub const TAG: u8 = 78;
pub const DIRECTORY_LIMIT: usize = 64;
const MAX: usize = 1024;
type Hash = [u8; 32];
fn text(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    if s.trim().is_empty() || s.len() > MAX || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn read_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, MAX)?).map_err(|_| CodecError::NonCanonical)
}
fn optional(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    if s.len() > MAX || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    p.extend((s.len() as u16).to_be_bytes());
    p.extend(s.as_bytes());
    Ok(())
}
fn read_optional(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let n = u16::from_be_bytes(bytes(r)?) as usize;
    if n > MAX {
        return Err(CodecError::Bounds);
    }
    String::from_utf8(r.take(n)?.to_vec()).map_err(|_| CodecError::NonCanonical)
}
fn bytes<const N: usize>(r: &mut Cursor<'_>) -> Result<[u8; N], CodecError> {
    r.take(N)?.try_into().map_err(|_| CodecError::Truncated)
}
fn read_u32(r: &mut Cursor<'_>) -> Result<u32, CodecError> {
    Ok(u32::from_be_bytes(bytes(r)?))
}

pub fn prefix(generation: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
    let mut k = generation_prefix(generation)?;
    k.extend([TAG, 1]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    text(&mut k, tenant)?;
    Ok(k)
}
pub fn key(generation: u64, tenant: &str, name: &str) -> Result<Vec<u8>, CodecError> {
    let mut k = prefix(generation, tenant)?;
    text(&mut k, name)?;
    if name == "*" {
        return Err(CodecError::NonCanonical);
    }
    Ok(k)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Model {
    pub tenant: String,
    pub name: String,
    pub incarnation: [u8; 16],
    pub version: u32,
    pub provider: String,
    pub endpoint: String,
    pub credential_reference: String,
    pub dimension: u32,
    pub query_prefix: String,
    pub document_prefix: String,
    pub max_batch: u32,
    pub max_rps: u32,
    pub deployment_version: String,
    pub deployment_signature: Hash,
}
fn valid_reference(value: &str) -> bool {
    value.is_empty()
        || value.split_once("://").is_some_and(|(scheme, key)| {
            !scheme.is_empty()
                && scheme
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !key.trim().is_empty()
                && !key.contains(['?', '#', '@'])
                && !key.chars().any(char::is_control)
        })
}
fn valid_endpoint(value: &str, anonymous: bool) -> bool {
    let Some((scheme, rest)) = value.split_once("://") else {
        return false;
    };
    if rest.contains(['?', '#', '@', '\\']) || rest.chars().any(char::is_whitespace) {
        return false;
    }
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.is_empty() {
        return false;
    }
    if scheme.eq_ignore_ascii_case("https") {
        return true;
    }
    anonymous
        && scheme.eq_ignore_ascii_case("http")
        && ["localhost", "127.0.0.1", "[::1]"].iter().any(|host| {
            authority == *host
                || authority
                    .strip_prefix(host)
                    .and_then(|rest| rest.strip_prefix(':'))
                    .is_some_and(|port| port.parse::<u16>().is_ok())
        })
}
impl Model {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        key(generation, &self.tenant, &self.name)
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut input = b"PANGROVA-EMBEDDING-V1\0".to_vec();
        self.append(&mut input)?;
        Ok(Sha256::digest(input).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.name == "*"
            || self.incarnation == [0; 16]
            || self.version > i32::MAX as u32
            || self.deployment_signature == [0; 32]
            || !valid_reference(&self.credential_reference)
            || !valid_endpoint(&self.endpoint, self.credential_reference.is_empty())
            || [self.dimension, self.max_batch, self.max_rps]
                .into_iter()
                .any(|v| !(1..=i32::MAX as u32).contains(&v))
        {
            return Err(CodecError::Bounds);
        }
        text(p, &self.tenant)?;
        text(p, &self.name)?;
        p.extend(self.incarnation);
        p.extend(self.version.to_be_bytes());
        text(p, &self.provider)?;
        text(p, &self.endpoint)?;
        optional(p, &self.credential_reference)?;
        p.extend(self.dimension.to_be_bytes());
        optional(p, &self.query_prefix)?;
        optional(p, &self.document_prefix)?;
        p.extend(self.max_batch.to_be_bytes());
        p.extend(self.max_rps.to_be_bytes());
        text(p, &self.deployment_version)?;
        p.extend(self.deployment_signature);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: read_text(r)?,
            name: read_text(r)?,
            incarnation: bytes(r)?,
            version: read_u32(r)?,
            provider: read_text(r)?,
            endpoint: read_text(r)?,
            credential_reference: read_optional(r)?,
            dimension: read_u32(r)?,
            query_prefix: read_optional(r)?,
            document_prefix: read_optional(r)?,
            max_batch: read_u32(r)?,
            max_rps: read_u32(r)?,
            deployment_version: read_text(r)?,
            deployment_signature: bytes(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub certificate: Hash,
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    pub principal: String,
    pub predecessor: Option<Hash>,
    pub model: Model,
}
impl Intent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.certificate == [0; 32]
            || !(1..=i64::MAX as u64).contains(&self.enrollment)
            || (self.model.version == 0) != self.predecessor.is_none()
            || self.predecessor == Some([0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        text(p, &self.coordinator)?;
        text(p, &self.incarnation)?;
        text(p, &self.principal)?;
        p.push(u8::from(self.predecessor.is_some()));
        if let Some(previous) = self.predecessor {
            p.extend(previous)
        }
        self.model.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate: bytes(r)?,
            enrollment: r.u64()?,
            coordinator: read_text(r)?,
            incarnation: read_text(r)?,
            principal: read_text(r)?,
            predecessor: match r.u8()? {
                0 => None,
                1 => Some(bytes(r)?),
                _ => return Err(CodecError::Kind),
            },
            model: Model::read(r)?,
        })
    }
}

#[derive(Clone, Debug)]
pub struct Query {
    pub tenant: String,
    pub principal: String,
    pub name: Option<String>,
    pub manage: bool,
}
impl Query {
    pub fn valid(&self) -> bool {
        text(&mut Vec::new(), &self.principal).is_ok()
            && match &self.name {
                Some(name) => key(1, &self.tenant, name).is_ok(),
                None => !self.manage && prefix(1, &self.tenant).is_ok(),
            }
    }
}

#[derive(Debug)]
pub enum EmbeddingDirectory {
    Complete {
        models: Vec<Model>,
        managed_iceberg_reference: Option<bool>,
    },
    Capacity,
}
