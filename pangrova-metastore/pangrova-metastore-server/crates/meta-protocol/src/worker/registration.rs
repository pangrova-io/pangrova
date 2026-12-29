//! Static registration fields and bounded parsing of the original capability inventory.
use super::codec::{long_text, opt_text, read_long_text};
use super::identity::{read_identity, WorkerIdentity};
use super::{MAX_INVENTORY, MAX_METADATA};
use crate::codec::{CodecError, Cursor};
use crate::command::{framed, read_frame, read_text, text};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerShuffle {
    Native,
    Local,
    Remote(String),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum StageMode {
    ExactVersioned,
    GovernedContent,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StagePreparation {
    pub mode: StageMode,
    pub backend_scope: [u8; 32],
    pub max_source_bytes: i64,
    pub allowed_mime_types: Vec<String>,
}
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerRegistration {
    pub identity: WorkerIdentity,
    pub host: String,
    pub http_port: u16,
    pub transport_port: u16,
    pub protocol_version: u16,
    pub rack_id: Option<String>,
    pub data_locality: Vec<String>,
    pub result_port: u16,
    // Exact canonical original inventory bytes, validated by the original
    // capability parser at trusted ingress; never a caller-attested digest.
    pub capability_inventory: Vec<u8>,
    pub copy_tls_port: u16,
    pub shuffle: Option<WorkerShuffle>,
    pub cdc_ingest_supported: bool,
    pub stage: Option<StagePreparation>,
}
/// Endpoint selected for an outbound task, checked against the current registration
/// in addition to the task's independent admission domain and incarnation digest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerEndpoint {
    pub worker_id: String,
    pub host: String,
    pub http_port: u16,
}
impl From<&WorkerRegistration> for WorkerEndpoint {
    fn from(value: &WorkerRegistration) -> Self {
        Self {
            worker_id: value.identity.worker_id.clone(),
            host: value.host.clone(),
            http_port: value.http_port,
        }
    }
}
impl WorkerEndpoint {
    pub fn matches(&self, registration: &WorkerRegistration) -> bool {
        self.worker_id == registration.identity.worker_id
            && self.host == registration.host
            && self.http_port == registration.http_port
    }
    pub(crate) fn validate(&self) -> Result<(), CodecError> {
        super::identity::validate_worker_id(&self.worker_id)?;
        if !valid_host(&self.host) || self.http_port == 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(out, self.worker_id.as_bytes())?;
        framed(out, self.host.as_bytes())?;
        out.extend(self.http_port.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let endpoint = Self {
            worker_id: read_text(r)?,
            host: read_text(r)?,
            http_port: r.u16()?,
        };
        endpoint.validate()?;
        Ok(endpoint)
    }
}

fn valid_host(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 253
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'.' || c == b'-')
}
fn add_len(total: &mut usize, n: usize) -> Result<(), CodecError> {
    *total = total.checked_add(n).ok_or(CodecError::Bounds)?;
    if *total > MAX_METADATA {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

// The original registration limit charges the fixed allowance, framed
// identity and host, then each variable field. Empty locality entries still
// consume four bytes. Apply the same base on encode and before allocating.
fn metadata_base(
    identity: &WorkerIdentity,
    host: &str,
    protocol_version: u16,
) -> Result<usize, CodecError> {
    if !valid_host(host) || protocol_version != 2 {
        return Err(CodecError::Bounds);
    }

    let mut total = 256usize;
    for s in [
        identity.worker_id.as_str(),
        identity.admission_domain_id.as_str(),
        identity.incarnation_id.as_str(),
        host,
    ] {
        add_len(&mut total, s.len() + 2)?;
    }
    Ok(total)
}

fn check_options(
    mut total: usize,
    shuffle: Option<&WorkerShuffle>,
    stage: Option<&StagePreparation>,
    copy_tls_port: u16,
) -> Result<(), CodecError> {
    if let Some(WorkerShuffle::Remote(p)) = shuffle {
        text(p)?;
        if !p.as_bytes()[0].is_ascii_lowercase()
            || !p
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(CodecError::Bounds);
        }
        add_len(&mut total, p.len() + 2)?;
    }
    if let Some(s) = stage {
        if copy_tls_port == 0
            || s.max_source_bytes <= 0
            || s.allowed_mime_types.is_empty()
            || s.allowed_mime_types.len() > 128
            || !s.allowed_mime_types.windows(2).all(|w| w[0] < w[1])
            || s.allowed_mime_types.iter().any(|m| {
                m.is_empty() || m.len() > 128 || !m.bytes().all(|b| (33..=126).contains(&b))
            })
        {
            return Err(CodecError::Bounds);
        }
        for m in &s.allowed_mime_types {
            add_len(&mut total, m.len() + 2)?;
        }
    }

    Ok(())
}

impl WorkerRegistration {
    pub(super) fn validate(&self) -> Result<(), CodecError> {
        if self.capability_inventory.is_empty() || self.capability_inventory.len() > MAX_INVENTORY {
            return Err(CodecError::Bounds);
        }
        self.identity.validate()?;
        // Preflight all variable metadata bytes before building the canonical value.
        let mut total = metadata_base(&self.identity, &self.host, self.protocol_version)?;
        if let Some(s) = &self.rack_id {
            add_len(
                &mut total,
                s.len().checked_add(4).ok_or(CodecError::Bounds)?,
            )?;
        }
        for s in &self.data_locality {
            add_len(
                &mut total,
                s.len().checked_add(4).ok_or(CodecError::Bounds)?,
            )?;
        }
        check_options(
            total,
            self.shuffle.as_ref(),
            self.stage.as_ref(),
            self.copy_tls_port,
        )
    }
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.identity.append(out)?;
        framed(out, self.host.as_bytes())?;
        for port in [self.http_port, self.transport_port, self.protocol_version] {
            out.extend(port.to_be_bytes());
        }
        opt_text(out, &self.rack_id)?;
        out.extend(
            u32::try_from(self.data_locality.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        for s in &self.data_locality {
            long_text(out, s)?;
        }
        out.extend(self.result_port.to_be_bytes());
        out.extend(self.copy_tls_port.to_be_bytes());
        match &self.shuffle {
            None => out.push(0),
            Some(WorkerShuffle::Native) => out.push(1),
            Some(WorkerShuffle::Local) => out.push(2),
            Some(WorkerShuffle::Remote(p)) => {
                out.push(3);
                framed(out, p.as_bytes())?;
            }
        }
        out.push(u8::from(self.cdc_ingest_supported));
        match &self.stage {
            None => out.push(0),
            Some(s) => {
                out.push(match s.mode {
                    StageMode::ExactVersioned => 1,
                    StageMode::GovernedContent => 2,
                });
                out.extend(s.backend_scope);
                out.extend(s.max_source_bytes.to_be_bytes());
                out.extend((s.allowed_mime_types.len() as u16).to_be_bytes());
                for m in &s.allowed_mime_types {
                    framed(out, m.as_bytes())?;
                }
            }
        }
        out.extend((self.capability_inventory.len() as u32).to_be_bytes());
        out.extend(&self.capability_inventory);
        Ok(())
    }
}
impl std::fmt::Debug for WorkerRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerRegistration")
            .field("inventory_bytes", &self.capability_inventory.len())
            .finish_non_exhaustive()
    }
}

pub(super) fn read_registration(r: &mut Cursor<'_>) -> Result<WorkerRegistration, CodecError> {
    let identity = read_identity(r)?;
    let host = read_text(r)?;
    let http_port = r.u16()?;
    let transport_port = r.u16()?;
    let protocol_version = r.u16()?;

    let mut total = metadata_base(&identity, &host, protocol_version)?;
    let rack_id = match r.u8()? {
        0 => None,
        1 => {
            add_len(&mut total, 4)?;
            let rack = read_long_text(r, MAX_METADATA - total)?;
            add_len(&mut total, rack.len())?;
            Some(rack)
        }
        _ => return Err(CodecError::NonCanonical),
    };
    let count = r.u32()? as usize;
    if count > r.rest.len() / 4 {
        return Err(CodecError::Bounds);
    }
    // Reserve all length prefixes before allocating the first locality string.
    add_len(&mut total, count.checked_mul(4).ok_or(CodecError::Bounds)?)?;
    let mut data_locality = Vec::new();
    for _ in 0..count {
        let locality = read_long_text(r, MAX_METADATA - total)?;
        add_len(&mut total, locality.len())?;
        data_locality.push(locality);
    }
    let result_port = r.u16()?;
    let copy_tls_port = r.u16()?;
    let shuffle = match r.u8()? {
        0 => None,
        1 => Some(WorkerShuffle::Native),
        2 => Some(WorkerShuffle::Local),
        3 => Some(WorkerShuffle::Remote(read_text(r)?)),
        _ => return Err(CodecError::Kind),
    };
    let cdc_ingest_supported = match r.u8()? {
        0 => false,
        1 => true,
        _ => return Err(CodecError::NonCanonical),
    };
    let stage = match r.u8()? {
        0 => None,
        tag @ (1 | 2) => {
            let backend_scope = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
            let max_source_bytes = r.u64()? as i64;
            let count = r.u16()? as usize;
            if count > 128 {
                return Err(CodecError::Bounds);
            }
            let mut allowed_mime_types = Vec::new();
            for _ in 0..count {
                allowed_mime_types
                    .push(String::from_utf8(read_frame(r, 128)?).map_err(|_| CodecError::Utf8)?);
            }
            Some(StagePreparation {
                mode: if tag == 1 {
                    StageMode::ExactVersioned
                } else {
                    StageMode::GovernedContent
                },
                backend_scope,
                max_source_bytes,
                allowed_mime_types,
            })
        }
        _ => return Err(CodecError::Kind),
    };
    check_options(total, shuffle.as_ref(), stage.as_ref(), copy_tls_port)?;
    let len = r.u32()? as usize;
    if len == 0 || len > MAX_INVENTORY {
        return Err(CodecError::Bounds);
    }
    let capability_inventory = r.take(len)?.to_vec();
    Ok(WorkerRegistration {
        identity,
        host,
        http_port,
        transport_port,
        protocol_version,
        rack_id,
        data_locality,
        result_port,
        capability_inventory,
        copy_tls_port,
        shuffle,
        cdc_ingest_supported,
        stage,
    })
}
