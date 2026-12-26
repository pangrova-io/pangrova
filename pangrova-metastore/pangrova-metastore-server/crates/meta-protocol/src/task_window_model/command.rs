//! Strict canonical intents and their authenticated, routed Raft commands.
use super::action::TaskWindowAction;
use super::codec::read_digest;
use super::identity::TaskWindowIdentity;
use super::{FEATURE_TASK_WINDOW, MAX_TASK_WINDOW_INTENT_BYTES};
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::command_model::{framed, opaque, read_frame, MetaScopeRoute, FEATURE_RENEW_OWNED};
use crate::coordinator_model::{append_fence, read_fence, CoordinatorFence};
use crate::receipt::archive::retention::ArchiveAdmissionEvidence;
use crate::root_directory_model::{EXECUTION_OWNER_SCOPE, FEATURE_ROOT_DIRECTORY};
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};

const INTENT_DOMAIN: &[u8] = b"PANGROVA-META-TASK-WINDOW-INTENT-V1\0";

fn digest_canonical(body: &[u8]) -> [u8; 32] {
    let mut input = Vec::with_capacity(INTENT_DOMAIN.len() + body.len());
    input.extend_from_slice(INTENT_DOMAIN);
    input.extend_from_slice(body);
    sha256(&input)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowIntent {
    pub operation_id: Vec<u8>,
    pub identity: TaskWindowIdentity,
    pub owner: CoordinatorFence,
    pub absolute_deadline: InstantValue,
    pub action: TaskWindowAction,
}
impl TaskWindowIntent {
    pub const MAX_CANONICAL_BODY_BYTES: usize = MAX_TASK_WINDOW_INTENT_BYTES;
    pub fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        self.identity.validate()?;
        append_fence(&self.owner, &mut Vec::new())?;
        self.absolute_deadline.validate_micros()?;
        self.action.validate(&self.identity)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.operation_id)?;
        self.identity.append(p)?;
        append_fence(&self.owner, p)?;
        self.absolute_deadline.append(p);
        self.action.append(p)
    }
    fn read_body(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.is_empty() || raw.len() > Self::MAX_CANONICAL_BODY_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut cursor = Cursor::new(raw);
        let operation_id = read_frame(&mut cursor, crate::command_model::MAX_ID_BYTES)?;
        let identity = TaskWindowIdentity::read(&mut cursor)?;
        let owner = read_fence(&mut cursor)?;
        let absolute_deadline = InstantValue::read(&mut cursor)?;
        let action = TaskWindowAction::read(&mut cursor, &identity)?;
        cursor.finish()?;
        let value = Self {
            operation_id,
            identity,
            owner,
            absolute_deadline,
            action,
        };
        // encode_body validates all fields before the canonical comparison.
        if value.encode_body()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        self.append(&mut out)?;
        if out.len() > Self::MAX_CANONICAL_BODY_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }
    pub fn decode_body(raw: &[u8]) -> Result<Self, CodecError> {
        Self::read_body(raw)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(digest_canonical(&self.encode_body()?))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowCommand {
    pub route: MetaScopeRoute,
    pub canonical_intent: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub certificate_sha256: [u8; 32],
    pub enrollment_revision: u64,
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl TaskWindowCommand {
    pub const REQUIRED_FEATURES: u64 = FEATURE_ROOT_DIRECTORY
        | crate::receipt::archive::retention::FEATURE_ARCHIVE
        | FEATURE_RENEW_OWNED
        | crate::coordinator_model::FEATURE_COORDINATOR
        | FEATURE_TASK_WINDOW;
    pub fn from_intent(
        intent: &TaskWindowIntent,
        route: MetaScopeRoute,
        certificate_sha256: [u8; 32],
        enrollment_revision: u64,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let canonical_intent = intent.encode_body()?;
        let intent_sha256 = digest_canonical(&canonical_intent);
        let value = Self {
            route,
            canonical_intent,
            intent_sha256,
            certificate_sha256,
            enrollment_revision,
            observed_at,
            activation_version,
            archive_evidence,
        };
        value.intent()?;
        Ok(value)
    }
    pub fn intent(&self) -> Result<TaskWindowIntent, CodecError> {
        let intent = TaskWindowIntent::decode_body(&self.canonical_intent)?;
        self.route.validate()?;
        if self.route.scope_id != EXECUTION_OWNER_SCOPE
            || self.certificate_sha256 == [0; 32]
            || self.enrollment_revision == 0
            || self.activation_version == 0
            || self.observed_at.validate_micros().is_err()
            || self.observed_at >= intent.absolute_deadline
            || digest_canonical(&self.canonical_intent) != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(intent)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        // Decode, validate and compare canonical bytes before framing the exact original.
        self.intent()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &self.canonical_intent)?;
        p.extend(self.intent_sha256);
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        self.observed_at.append(&mut p);
        ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(), &mut p, max)?;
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
        let mut cursor = Cursor::new(raw);
        let route = MetaScopeRoute::read(&mut cursor)?;
        let canonical_intent = read_frame(&mut cursor, TaskWindowIntent::MAX_CANONICAL_BODY_BYTES)?;
        let intent_sha256 = read_digest(&mut cursor)?;
        let certificate_sha256 = read_digest(&mut cursor)?;
        let enrollment_revision = cursor.u64()?;
        let observed_at = InstantValue::read(&mut cursor)?;
        let archive_evidence = ArchiveAdmissionEvidence::read_optional(&mut cursor, max)?;
        cursor.finish()?;
        let value = Self {
            route,
            canonical_intent,
            intent_sha256,
            certificate_sha256,
            enrollment_revision,
            observed_at,
            activation_version,
            archive_evidence,
        };
        value.intent()?;
        Ok(value)
    }
}
