//! Canonical physical entry envelope for actual OpenRaft advanced LogId.
//! Only the demonstrated typed command is accepted; no arbitrary KV/JSON payload.
use crate::{
    command::TypedCommand,
    storage::{
        self, CodecError, Cursor, Kind, MembershipLimits, PersistedLogId, PersistedMembership,
    },
};
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EntryBody {
    Blank,
    Membership(PersistedMembership),
    Normal(TypedCommand),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistedEntry {
    pub log_id: PersistedLogId,
    pub body: EntryBody,
}
#[derive(Clone, Copy, Debug)]
pub struct EntryLimits {
    pub max_entry_payload_bytes: usize,
    pub max_command_bytes: usize,
    pub membership: MembershipLimits,
    pub supported_features: u64,
}
impl EntryLimits {
    /// Physical page bounds must accommodate this value plus the exact 8-byte key.
    pub fn max_encoded_entry_bytes(self) -> Result<usize, CodecError> {
        storage::max_encoded_envelope_bytes(self.max_entry_payload_bytes)
    }
}
impl PersistedEntry {
    pub fn encode(&self, limits: EntryLimits) -> Result<Vec<u8>, CodecError> {
        let (kind, features, activation, body) = match &self.body {
            EntryBody::Blank => (0, 0, 0, Vec::new()),
            EntryBody::Membership(m) => (1, 0, 0, m.encode_payload(limits.membership)?),
            EntryBody::Normal(c) => (
                2,
                c.required_features(),
                c.activation_version(),
                c.encode_payload(limits.max_command_bytes)?,
            ),
        };
        if features & !limits.supported_features != 0 {
            return Err(CodecError::Feature);
        }
        let size = 37usize.checked_add(body.len()).ok_or(CodecError::Bounds)?;
        if size > limits.max_entry_payload_bytes {
            return Err(CodecError::Bounds);
        }
        let mut payload = Vec::with_capacity(size);
        self.log_id.append_payload(&mut payload);
        payload.push(kind);
        payload.extend(activation.to_be_bytes());
        payload.extend(
            u32::try_from(body.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        payload.extend(body);
        storage::encode(
            Kind::Entry,
            self.log_id.index,
            features,
            &payload,
            limits.max_entry_payload_bytes,
        )
    }
    pub fn decode(
        expected_index: u64,
        value: &[u8],
        limits: EntryLimits,
    ) -> Result<Self, CodecError> {
        let (revision, features, payload) = storage::decode(
            Kind::Entry,
            value,
            limits.supported_features,
            limits.max_entry_payload_bytes,
        )?;
        let mut r = Cursor::new(payload);
        let log_id = PersistedLogId::read_payload(&mut r)?;
        if expected_index != log_id.index || revision != log_id.index {
            return Err(CodecError::Inconsistent);
        }
        let kind = r.u8()?;
        let activation = r.u64()?;
        let len = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        let p = r.take(len)?;
        r.finish()?;
        let body = match kind {
            0 => {
                if activation != 0 || features != 0 || !p.is_empty() {
                    return Err(CodecError::NonCanonical);
                }
                EntryBody::Blank
            }
            1 => {
                if activation != 0 || features != 0 {
                    return Err(CodecError::NonCanonical);
                }
                EntryBody::Membership(PersistedMembership::decode_payload(p, limits.membership)?)
            }
            2 => EntryBody::Normal(TypedCommand::decode_payload(
                p,
                features,
                activation,
                limits.max_command_bytes,
            )?),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self { log_id, body })
    }
}
