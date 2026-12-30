//! Canonical shuffle registrations. Every mutation names the storage namespace,
//! the enrolled process and both colocated routes. No data pages are submitted
//! through this authority and no transport object is persisted here.
use crate::{
    codec::{CodecError, Cursor, InstantValue},
    command::{framed, read_text, text, MetaScopeRoute},
    root::directory::{EXECUTION_OWNER_SCOPE, SHUFFLE_CUSTODY_SCOPE},
    state,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

const INTENT: &[u8] = b"PANGROVA-META-SHUFFLE-REGISTRATION-V1\0";
const NAMESPACE: &[u8] = b"PANGROVA-META-SHUFFLE-NAMESPACE-V1\0";
const MAX_INTENT_BYTES: usize = 16 * 1024;
const MAX_PRODUCERS: u32 = 65_536;
pub const REQUIRED_FEATURES: u64 = crate::root::directory::FEATURE_ROOT_DIRECTORY
    | crate::command::FEATURE_RENEW_OWNED
    | crate::coordinator::FEATURE_COORDINATOR;

pub type Digest = [u8; 32];

fn field(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.contains('\0') {
        return Err(CodecError::NonCanonical);
    }
    framed(p, s.as_bytes())
}

pub(super) fn identifier(p: &mut Vec<u8>, v: &str) -> Result<(), CodecError> {
    if v.trim() != v || v.chars().count() > 128 {
        return Err(CodecError::NonCanonical);
    }
    field(p, v)
}

pub fn valid_id(v: &str) -> bool {
    (1..=128).contains(&v.len())
        && !matches!(v, "." | "..")
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Namespace {
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub endpoint: String,
}

impl Namespace {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.prefix.split('/').any(|s| matches!(s, "" | "." | ".."))
            || self.bucket.contains('/')
            || self.endpoint.contains('@')
            || self.endpoint.contains('?')
            || self.endpoint.contains('#')
        {
            return Err(CodecError::Inconsistent);
        }
        for part in [&self.bucket, &self.prefix, &self.region] {
            field(p, part)?;
        }
        if self.endpoint.is_empty() {
            framed(p, &[])
        } else {
            field(p, &self.endpoint)
        }
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            bucket: read_text(r)?,
            prefix: read_text(r)?,
            region: read_text(r)?,
            endpoint: String::from_utf8(crate::command::read_frame(r, 4096)?)
                .map_err(|_| CodecError::Utf8)?,
        })
    }

    pub fn digest(&self) -> Result<Digest, CodecError> {
        let mut p = NAMESPACE.to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Owner {
    pub query: String,
    pub id: String,
    pub incarnation: String,
    pub token: u64,
}

impl Owner {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if state::execution_owner_scope(&self.query)? != EXECUTION_OWNER_SCOPE
            || !(1..=i64::MAX as u64).contains(&self.token)
        {
            return Err(CodecError::Bounds);
        }
        for v in [&self.query, &self.id, &self.incarnation] {
            identifier(p, v)?;
        }
        p.extend(self.token.to_be_bytes());
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            query: read_text(r)?,
            id: read_text(r)?,
            incarnation: read_text(r)?,
            token: r.u64()?,
        })
    }

    pub fn live(&self, row: &state::AnchorState, at: InstantValue) -> bool {
        let anchor = &row.anchor;
        // ReplaceExpired is admitted only with a positive predecessor
        // drain proof. The successor is still restricted by the selected
        // scope, including exact old task attempts and allocation binds.
        !row.retired
            && (row.recovery_drain_state == 0 || !row.coordinator_work_pending())
            && anchor.execution_id == self.query
            && anchor.owner_id == self.id
            && anchor.owner_incarnation == self.incarnation
            && u64::try_from(anchor.fencing_token) == Ok(self.token)
            && anchor.acquired_at <= at
            && at < anchor.expires_at
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Registration {
    pub shuffle: String,
    pub owner: Owner,
    pub stage: u32,
    pub epoch: u64,
    pub partitions: u32,
    pub producers: u32,
    pub producer_sha256: Digest,
    pub expires_ms: u64,
}

impl Registration {
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        let mut raw = Vec::new();
        self.append(&mut raw)?;
        Ok(raw)
    }
    /// Same ordered logical producer set as ShuffleProducerSetChecksum. Limit
    /// the cost before iterating and never include a retry-specific attempt.
    pub fn producer_digest(&self) -> Result<Digest, CodecError> {
        if !(1..=MAX_PRODUCERS).contains(&self.producers)
            || state::execution_owner_scope(&self.owner.query)? != EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Bounds);
        }
        let mut h = Sha256::new();
        h.update(self.producers.to_be_bytes());
        for i in 0..self.producers {
            h.update((self.owner.query.len() as u32).to_be_bytes());
            h.update(self.owner.query.as_bytes());
            h.update(self.stage.to_be_bytes());
            h.update(i.to_be_bytes());
            h.update(self.epoch.to_be_bytes());
        }
        Ok(h.finalize().into())
    }

    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !valid_id(&self.shuffle)
            || self.stage > i32::MAX as u32
            || !(1..=i64::MAX as u64).contains(&self.epoch)
            || !(1..=i32::MAX as u32).contains(&self.partitions)
            || !(1..=i64::MAX as u64).contains(&self.expires_ms)
            || self.producer_digest()? != self.producer_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        identifier(p, &self.shuffle)?;
        self.owner.append(p)?;
        p.extend(self.stage.to_be_bytes());
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.partitions.to_be_bytes());
        p.extend(self.producers.to_be_bytes());
        p.extend(self.producer_sha256);
        p.extend(self.expires_ms.to_be_bytes());
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            shuffle: read_text(r)?,
            owner: Owner::read(r)?,
            stage: r.u32()?,
            epoch: r.u64()?,
            partitions: r.u32()?,
            producers: r.u32()?,
            producer_sha256: fixed(r)?,
            expires_ms: r.u64()?,
        })
    }

    pub fn renewed(&self, next: &Self) -> Result<Self, CodecError> {
        let mut current = self.clone();
        current.expires_ms = next.expires_ms;
        if current != *next {
            return Err(CodecError::Inconsistent);
        }
        current.expires_ms = self.expires_ms.max(next.expires_ms);
        Ok(current)
    }
}

pub(super) fn fixed<const N: usize>(r: &mut Cursor<'_>) -> Result<[u8; N], CodecError> {
    r.take(N)?.try_into().map_err(|_| CodecError::Truncated)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Authority {
    pub custody: MetaScopeRoute,
    pub execution: MetaScopeRoute,
    pub actor: String,
    pub process: String,
    pub enrollment: u64,
    pub namespace: Digest,
    pub deadline: InstantValue,
}

impl Authority {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.custody.validate()?;
        self.execution.validate()?;
        self.deadline.validate_micros()?;
        if self.custody.scope_id != SHUFFLE_CUSTODY_SCOPE
            || self.execution.scope_id != EXECUTION_OWNER_SCOPE
            || self.custody.cluster_incarnation != self.execution.cluster_incarnation
            || self.custody.group_id != self.execution.group_id
            || self.enrollment == 0
            || self.namespace == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        identifier(&mut Vec::new(), &self.actor)?;
        identifier(&mut Vec::new(), &self.process)
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.custody.append(p)?;
        self.execution.append(p)?;
        identifier(p, &self.actor)?;
        identifier(p, &self.process)?;
        p.extend(self.enrollment.to_be_bytes());
        p.extend(self.namespace);
        self.deadline.append(p);
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            custody: MetaScopeRoute::read(r)?,
            execution: MetaScopeRoute::read(r)?,
            actor: read_text(r)?,
            process: read_text(r)?,
            enrollment: r.u64()?,
            namespace: fixed(r)?,
            deadline: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Bind(Namespace),
    Register(Registration),
    Ledger(super::ledger::Change),
    Proof(super::proof::Change),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Intent {
    pub authority: Authority,
    pub operation: [u8; 16],
    pub action: Action,
}

impl Intent {
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = INTENT.to_vec();
        self.authority.append(&mut p)?;
        if self.operation == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.operation);
        match &self.action {
            Action::Bind(ns) => {
                if ns.digest()? != self.authority.namespace {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                ns.append(&mut p)?;
            }
            Action::Ledger(change) => change.append(&mut p)?,
            Action::Proof(change) => change.append(&mut p)?,
            Action::Register(registration) => {
                p.push(2);
                registration.append(&mut p)?;
            }
        }
        if p.len() > MAX_INTENT_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }

    pub fn digest(&self) -> Result<Digest, CodecError> {
        Ok(Sha256::digest(self.canonical()?).into())
    }

    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_INTENT_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw.strip_prefix(INTENT).ok_or(CodecError::Kind)?);
        let authority = Authority::read(&mut r)?;
        let operation = fixed(&mut r)?;
        let action = match r.u8()? {
            1 => Action::Bind(Namespace::read(&mut r)?),
            2 => Action::Register(Registration::read(&mut r)?),
            tag @ 5..=6 => Action::Proof(super::proof::Change::read(tag, &mut r)?),
            tag @ 3..=4 => Action::Ledger(super::ledger::Change::read(tag, &mut r)?),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        let parsed = Self {
            authority,
            operation,
            action,
        };
        if parsed.canonical()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(parsed)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShuffleCommand {
    pub canonical_intent: Vec<u8>,
    pub intent_sha256: Digest,
    pub certificate: Digest,
    pub observed_at: InstantValue,
    pub activation_version: u64,
}

impl ShuffleCommand {
    pub fn intent(&self) -> Result<Intent, CodecError> {
        let intent = Intent::decode(&self.canonical_intent)?;
        self.observed_at.validate_micros()?;
        if self.activation_version == 0
            || self.certificate == [0; 32]
            || self.observed_at >= intent.authority.deadline
            || Digest::from(Sha256::digest(&self.canonical_intent)) != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(intent)
    }

    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.intent()?;
        let mut p = Vec::new();
        framed(&mut p, &self.canonical_intent)?;
        p.extend(self.intent_sha256);
        p.extend(self.certificate);
        self.observed_at.append(&mut p);
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }

    pub fn decode_payload(
        raw: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if raw.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let value = Self {
            canonical_intent: crate::command::read_frame(&mut r, MAX_INTENT_BYTES)?,
            intent_sha256: fixed(&mut r)?,
            certificate: fixed(&mut r)?,
            observed_at: InstantValue::read(&mut r)?,
            activation_version,
        };
        r.finish()?;
        value.intent()?;
        Ok(value)
    }
}
