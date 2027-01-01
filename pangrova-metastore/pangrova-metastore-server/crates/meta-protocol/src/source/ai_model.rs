// SPDX-License-Identifier: Apache-2.0
//! One active AI completion or multimodal revision per exact tenant and model
//! name. The versioned record shares the embedding directory namespace so a
//! logical model name can never identify two different kinds, while the legacy
//! embedding record layout and digest stay unchanged and decodable.
use crate::{
    command::{framed, read_frame},
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub const DIRECTORY_LIMIT: usize = 64;
const MAX: usize = 1024;
const MAX_CAPABILITIES: usize = 64;
const MAX_MEDIA_BYTES: u64 = u32::MAX as u64;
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
fn read_u64(r: &mut Cursor<'_>) -> Result<u64, CodecError> {
    Ok(u64::from_be_bytes(bytes(r)?))
}

pub fn prefix(generation: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
    crate::source::embedding::prefix(generation, tenant)
}
pub fn key(generation: u64, tenant: &str, name: &str) -> Result<Vec<u8>, CodecError> {
    crate::source::embedding::key(generation, tenant, name)
}

/// Exact AI model kind carried by this versioned state record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    AiComplete,
    Multimodal,
}
impl Kind {
    pub fn tag(self) -> u8 {
        match self {
            Self::AiComplete => 2,
            Self::Multimodal => 3,
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            2 => Ok(Self::AiComplete),
            3 => Ok(Self::Multimodal),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Model {
    pub tenant: String,
    pub name: String,
    pub kind: Kind,
    pub incarnation: [u8; 16],
    pub version: u32,
    pub provider: String,
    pub model: String,
    pub endpoint: String,
    pub credential_reference: String,
    pub capabilities: Vec<String>,
    pub max_output_tokens: u32,
    pub max_media_bytes: u64,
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
    fn validate(&self) -> Result<(), CodecError> {
        if self.incarnation == [0; 16]
            || self.version > i32::MAX as u32
            || self.deployment_signature == [0; 32]
            || !valid_reference(&self.credential_reference)
            || !valid_endpoint(&self.endpoint, self.credential_reference.is_empty())
            || [self.max_output_tokens, self.max_batch, self.max_rps]
                .into_iter()
                .any(|v| !(1..=i32::MAX as u32).contains(&v))
            || self.max_media_bytes > MAX_MEDIA_BYTES
            || match self.kind {
                Kind::AiComplete => self.max_media_bytes != 0,
                Kind::Multimodal => self.max_media_bytes == 0,
            }
            || self.capabilities.is_empty()
            || self.capabilities.len() > MAX_CAPABILITIES
        {
            return Err(CodecError::Bounds);
        }
        let mut previous: Option<&[u8]> = None;
        for capability in &self.capabilities {
            if capability.trim().is_empty()
                || capability.len() > MAX
                || capability.chars().any(char::is_control)
                || previous.is_some_and(|value| value >= capability.as_bytes())
            {
                return Err(CodecError::NonCanonical);
            }
            previous = Some(capability.as_bytes());
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut input = b"PANGROVA-AI-MODEL-V1\0".to_vec();
        self.append(&mut input)?;
        Ok(Sha256::digest(input).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        text(p, &self.tenant)?;
        text(p, &self.name)?;
        if self.name == "*" {
            return Err(CodecError::NonCanonical);
        }
        p.push(self.kind.tag());
        p.extend(self.incarnation);
        p.extend(self.version.to_be_bytes());
        text(p, &self.provider)?;
        text(p, &self.model)?;
        text(p, &self.endpoint)?;
        optional(p, &self.credential_reference)?;
        p.extend((self.capabilities.len() as u16).to_be_bytes());
        for capability in &self.capabilities {
            text(p, capability)?;
        }
        p.extend(self.max_output_tokens.to_be_bytes());
        p.extend(self.max_media_bytes.to_be_bytes());
        p.extend(self.max_batch.to_be_bytes());
        p.extend(self.max_rps.to_be_bytes());
        text(p, &self.deployment_version)?;
        p.extend(self.deployment_signature);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tenant = read_text(r)?;
        let name = read_text(r)?;
        let kind = Kind::read(r)?;
        let incarnation = bytes(r)?;
        let version = read_u32(r)?;
        let provider = read_text(r)?;
        let model = read_text(r)?;
        let endpoint = read_text(r)?;
        let credential_reference = read_optional(r)?;
        let count = u16::from_be_bytes(bytes(r)?) as usize;
        if count == 0 || count > MAX_CAPABILITIES {
            return Err(CodecError::Bounds);
        }
        let mut capabilities = Vec::with_capacity(count);
        for _ in 0..count {
            capabilities.push(read_text(r)?);
        }
        let max_output_tokens = read_u32(r)?;
        let max_media_bytes = read_u64(r)?;
        let max_batch = read_u32(r)?;
        let max_rps = read_u32(r)?;
        let deployment_version = read_text(r)?;
        let deployment_signature = bytes(r)?;
        let value = Self {
            tenant,
            name,
            kind,
            incarnation,
            version,
            provider,
            model,
            endpoint,
            credential_reference,
            capabilities,
            max_output_tokens,
            max_media_bytes,
            max_batch,
            max_rps,
            deployment_version,
            deployment_signature,
        };
        value.validate()?;
        if value.name == "*" {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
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
    pub kind: Option<Kind>,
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
pub enum AiModelDirectory {
    Complete { models: Vec<Model> },
    Capacity,
}
