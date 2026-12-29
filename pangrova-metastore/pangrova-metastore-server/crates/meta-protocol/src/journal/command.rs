//! One canonical original query journal command36. Physical provider and
//! accepted current auth evidence are never confused with stable user intent.
use crate::{
    command::{framed, read_frame, InstantValue, MetaScopeRoute},
    index::Hash,
    journal::acceptance::{
        JournalProviderActor, QueryJournalDraft, QueryJournalRecord, QueryJournalTerminalDraft,
        QueryWriteDraft, FEATURE_QUERY_JOURNAL,
    },
    object::ImmutableObjectRef,
    receipt::archive::retention::{ArchiveAdmissionEvidence, FEATURE_ARCHIVE},
    root::directory::EXECUTION_OWNER_SCOPE,
    source::publication::DdlExecutionOwner,
    source::qualification::SignedOriginalReleaseRole,
    source::transport::SourceTransportActor,
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

pub const MAX_JOURNAL_COMMAND_BYTES: usize = 128 * 1024;
const MAX_EVENT_BYTES: u64 = crate::journal::provider::MAX_JOURNAL_EVENT_BYTES;
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn event(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(v: &Hash) -> Result<(), CodecError> {
    if *v == [0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn query(p: &mut Vec<u8>, v: &str) -> Result<(), CodecError> {
    if crate::state::execution_owner_scope(v)? != EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    framed(p, v.as_bytes())
}
fn read_query(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?;
    query(&mut Vec::new(), &s)?;
    Ok(s)
}
fn log(p: &mut Vec<u8>, v: PersistedLogId) -> Result<(), CodecError> {
    let bytes = v.encode()?;
    framed(p, &bytes)
}
fn read_log(r: &mut Cursor<'_>) -> Result<PersistedLogId, CodecError> {
    PersistedLogId::decode(&read_frame(r, 128)?)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalEventSelector {
    pub query_id: String,
    pub event_id: [u8; 16],
    pub draft_sha256: Hash,
}
impl JournalEventSelector {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        query(p, &self.query_id)?;
        if self.event_id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        nz(&self.draft_sha256)?;
        p.extend(self.event_id);
        p.extend(self.draft_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            query_id: read_query(r)?,
            event_id: event(r)?,
            draft_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require(
        &self,
        record: &QueryJournalRecord,
        terminal: bool,
        max: u64,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.query_id != record.query_id()
            || record.selected_transfer(terminal, max)? != (self.event_id, self.draft_sha256)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryJournalIntent {
    QualifyProvider {
        scope_policy_sha256: Hash,
        created: PersistedLogId,
        administrator_certificate: [u8; 32],
        administrator_revision: u64,
        evidence: SignedOriginalReleaseRole,
    },
    Reserve(QueryJournalDraft),
    Start {
        selector: JournalEventSelector,
        actor: JournalProviderActor,
        terminal: bool,
    },
    Ack {
        selector: JournalEventSelector,
        actor: JournalProviderActor,
        start_sha256: Hash,
        revision: ImmutableObjectRef,
        terminal: bool,
    },
    Verify {
        selector: JournalEventSelector,
        actor: JournalProviderActor,
        start_sha256: Hash,
        revision: ImmutableObjectRef,
        observed_draft_sha256: Hash,
        terminal: bool,
    },
    Commit {
        selector: JournalEventSelector,
        owner: DdlExecutionOwner,
        terminal: bool,
    },
    ReserveTerminal(QueryJournalTerminalDraft),
    ReserveWrite(QueryWriteDraft),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalTransportRole {
    Administrator,
    Coordinator,
    JournalProvider,
}
impl QueryJournalIntent {
    pub fn tag(&self) -> u8 {
        match self {
            Self::QualifyProvider { .. } => 1,
            Self::Reserve(_) => 2,
            Self::Start {
                terminal: false, ..
            } => 3,
            Self::Ack {
                terminal: false, ..
            } => 4,
            Self::Verify {
                terminal: false, ..
            } => 5,
            Self::Commit {
                terminal: false, ..
            } => 6,
            Self::ReserveTerminal(_) => 7,
            Self::ReserveWrite(_) => 12,
            Self::Start { terminal: true, .. } => 8,
            Self::Ack { terminal: true, .. } => 9,
            Self::Verify { terminal: true, .. } => 10,
            Self::Commit { terminal: true, .. } => 11,
        }
    }
    pub fn transport_subject(&self) -> (JournalTransportRole, Hash, u64) {
        match self {
            Self::QualifyProvider {
                administrator_certificate,
                administrator_revision,
                ..
            } => (
                JournalTransportRole::Administrator,
                *administrator_certificate,
                *administrator_revision,
            ),
            Self::Reserve(v) => (
                JournalTransportRole::Coordinator,
                v.owner.coordinator_certificate_sha256,
                v.owner.coordinator_enrollment_revision,
            ),
            Self::ReserveWrite(v) => (
                JournalTransportRole::Coordinator,
                v.owner.coordinator_certificate_sha256,
                v.owner.coordinator_enrollment_revision,
            ),
            Self::ReserveTerminal(v) => (
                JournalTransportRole::Coordinator,
                v.owner.coordinator_certificate_sha256,
                v.owner.coordinator_enrollment_revision,
            ),
            Self::Commit { owner, .. } => (
                JournalTransportRole::Coordinator,
                owner.coordinator_certificate_sha256,
                owner.coordinator_enrollment_revision,
            ),
            Self::Start { actor, .. } | Self::Ack { actor, .. } | Self::Verify { actor, .. } => (
                JournalTransportRole::JournalProvider,
                actor.certificate_sha256,
                actor.enrollment_revision,
            ),
        }
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-QUERY-JOURNAL-ACTION-V17\0".to_vec();
        p.push(self.tag());
        match self {
            Self::QualifyProvider {
                scope_policy_sha256,
                created,
                ..
            } => {
                nz(scope_policy_sha256)?;
                p.extend(scope_policy_sha256);
                log(&mut p, *created)?;
            }
            Self::Reserve(v) => {
                query(&mut p, &v.owner.execution_id)?;
                p.extend(v.event_id);
            }
            Self::ReserveWrite(v) => {
                query(&mut p, &v.owner.execution_id)?;
                p.extend(v.event_id);
            }
            Self::ReserveTerminal(v) => {
                query(&mut p, &v.owner.execution_id)?;
                p.extend(v.event_id);
            }
            Self::Start { selector, .. }
            | Self::Ack { selector, .. }
            | Self::Verify { selector, .. }
            | Self::Commit { selector, .. } => {
                selector.append(&mut Vec::new())?;
                query(&mut p, &selector.query_id)?;
                p.extend(selector.event_id);
            }
        }
        Ok(Sha256::digest(&p).to_vec())
    }
    pub fn progress_identity(&self) -> Option<(&str, [u8; 16])> {
        match self {
            Self::Reserve(v) => Some((&v.owner.execution_id, v.event_id)),
            Self::ReserveTerminal(v) => Some((&v.owner.execution_id, v.event_id)),
            Self::ReserveWrite(v) => Some((&v.owner.execution_id, v.event_id)),
            Self::Start { selector, .. }
            | Self::Ack { selector, .. }
            | Self::Verify { selector, .. }
            | Self::Commit { selector, .. } => Some((&selector.query_id, selector.event_id)),
            Self::QualifyProvider { .. } => None,
        }
    }
    pub fn require_outcome(&self, outcome: &QueryJournalOutcome) -> Result<(), CodecError> {
        match (self.progress_identity(), outcome) {
            (
                Some((query, event)),
                QueryJournalOutcome::Progress {
                    action,
                    query_id,
                    event_id,
                    ..
                },
            ) if *action == self.tag() && query == query_id && event == *event_id => Ok(()),
            (None, QueryJournalOutcome::Qualified { .. }) => Ok(()),
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub fn may_enter_io(&self) -> bool {
        matches!(self, Self::Start { .. })
    }
    pub fn custody_only(&self) -> bool {
        matches!(self, Self::Ack { .. })
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        match self {
            Self::QualifyProvider {
                scope_policy_sha256,
                created,
                administrator_certificate,
                administrator_revision,
                evidence,
            } => {
                nz(scope_policy_sha256)?;
                nz(administrator_certificate)?;
                if *administrator_revision == 0 {
                    return Err(CodecError::Bounds);
                }
                p.extend(scope_policy_sha256);
                log(p, *created)?;
                p.extend(administrator_certificate);
                p.extend(administrator_revision.to_be_bytes());
                evidence.append(p)?;
            }
            Self::Reserve(v) => v.append(p, MAX_EVENT_BYTES)?,
            Self::ReserveTerminal(v) => v.append(p, MAX_EVENT_BYTES)?,
            Self::ReserveWrite(v) => v.append(p, MAX_EVENT_BYTES)?,
            Self::Start {
                selector, actor, ..
            } => {
                selector.append(p)?;
                actor.append(p)?;
            }
            Self::Ack {
                selector,
                actor,
                start_sha256,
                revision,
                ..
            } => {
                selector.append(p)?;
                actor.append(p)?;
                nz(start_sha256)?;
                p.extend(start_sha256);
                revision.append(p, MAX_EVENT_BYTES)?;
            }
            Self::Verify {
                selector,
                actor,
                start_sha256,
                revision,
                observed_draft_sha256,
                ..
            } => {
                selector.append(p)?;
                actor.append(p)?;
                nz(start_sha256)?;
                p.extend(start_sha256);
                revision.append(p, MAX_EVENT_BYTES)?;
                nz(observed_draft_sha256)?;
                p.extend(observed_draft_sha256);
            }
            Self::Commit {
                selector, owner, ..
            } => {
                selector.append(p)?;
                owner.require_query(selector.query_id.as_bytes())?;
                owner.append(p)?;
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let terminal = tag >= 8;
        let v = match tag {
            1 => Self::QualifyProvider {
                scope_policy_sha256: hash(r)?,
                created: read_log(r)?,
                administrator_certificate: hash(r)?,
                administrator_revision: r.u64()?,
                evidence: SignedOriginalReleaseRole::read(r)?,
            },
            2 => Self::Reserve(QueryJournalDraft::read(r, MAX_EVENT_BYTES)?),
            7 => Self::ReserveTerminal(QueryJournalTerminalDraft::read(r, MAX_EVENT_BYTES)?),
            12 => Self::ReserveWrite(QueryWriteDraft::read(r, MAX_EVENT_BYTES)?),
            3 | 8 => Self::Start {
                selector: JournalEventSelector::read(r)?,
                actor: JournalProviderActor::read(r)?,
                terminal,
            },
            4 | 9 => Self::Ack {
                selector: JournalEventSelector::read(r)?,
                actor: JournalProviderActor::read(r)?,
                start_sha256: hash(r)?,
                revision: ImmutableObjectRef::read(r, MAX_EVENT_BYTES)?,
                terminal,
            },
            5 | 10 => Self::Verify {
                selector: JournalEventSelector::read(r)?,
                actor: JournalProviderActor::read(r)?,
                start_sha256: hash(r)?,
                revision: ImmutableObjectRef::read(r, MAX_EVENT_BYTES)?,
                observed_draft_sha256: hash(r)?,
                terminal,
            },
            6 | 11 => Self::Commit {
                selector: JournalEventSelector::read(r)?,
                owner: DdlExecutionOwner::read(r)?,
                terminal,
            },
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        if p.len() > MAX_JOURNAL_COMMAND_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_body(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_JOURNAL_COMMAND_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let v = Self::read(&mut r)?;
        r.finish()?;
        if v.encode_body()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalCommand {
    pub route: MetaScopeRoute,
    pub intent: QueryJournalIntent,
    pub operation_id: Vec<u8>,
    pub intent_sha256: Hash,
    pub absolute_deadline: InstantValue,
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub transport: SourceTransportActor,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl QueryJournalCommand {
    pub const REQUIRED_FEATURES: u64 = FEATURE_QUERY_JOURNAL | FEATURE_ARCHIVE;
    pub fn intent_digest(
        intent: &QueryJournalIntent,
        deadline: InstantValue,
    ) -> Result<Hash, CodecError> {
        deadline.validate()?;
        let mut p = b"PANGROVA-META-QUERY-JOURNAL-INTENT-V17\0".to_vec();
        framed(&mut p, &intent.operation_id()?)?;
        deadline.append(&mut p);
        framed(&mut p, &intent.encode_body()?)?;
        Ok(Sha256::digest(&p).into())
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        self.absolute_deadline.validate()?;
        self.observed_at.validate()?;
        let (_, certificate, rev) = self.intent.transport_subject();
        self.transport.append(&mut Vec::new())?;
        if self.route.scope_id != EXECUTION_OWNER_SCOPE
            || self.activation_version == 0
            || self.observed_at.nano % 1000 != 0
            || self.operation_id != self.intent.operation_id()?
            || self.intent_sha256 != Self::intent_digest(&self.intent, self.absolute_deadline)?
            || certificate != self.transport.certificate_sha256
            || rev != self.transport.enrollment_revision
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &self.intent.encode_body()?)?;
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        self.observed_at.append(&mut p);
        self.transport.append(&mut p)?;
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
        let mut r = Cursor::new(raw);
        let v = Self {
            route: MetaScopeRoute::read(&mut r)?,
            intent: QueryJournalIntent::decode_body(&read_frame(
                &mut r,
                MAX_JOURNAL_COMMAND_BYTES,
            )?)?,
            operation_id: read_frame(&mut r, 128)?,
            intent_sha256: hash(&mut r)?,
            absolute_deadline: InstantValue::read(&mut r)?,
            observed_at: InstantValue::read(&mut r)?,
            activation_version,
            transport: SourceTransportActor::read(&mut r)?,
            archive_evidence: ArchiveAdmissionEvidence::read_optional(&mut r, max)?,
        };
        r.finish()?;
        v.validate()?;
        if v.encode_payload(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryJournalOutcome {
    Qualified {
        policy_sha256: Hash,
        acceptance_sha256: Hash,
    },
    Progress {
        action: u8,
        query_id: String,
        event_id: [u8; 16],
        primary_sha256: Hash,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: Hash,
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub outcome: QueryJournalOutcome,
}
impl QueryJournalReceipt {
    /// Exact full stored canonical receipt for any progress action on this
    /// query. All action tags have the same fixed-size operation and witness.
    pub fn progress_storage_bytes(query_id: &str, max: usize) -> Result<u64, CodecError> {
        let record = Self {
            operation_id: vec![1; 32],
            intent_sha256: [2; 32],
            absolute_deadline: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            applied_revision: 1,
            outcome: QueryJournalOutcome::Progress {
                action: 2,
                query_id: query_id.to_owned(),
                event_id: [3; 16],
                primary_sha256: [4; 32],
            },
        };
        let key = crate::state::receipt_key(1, EXECUTION_OWNER_SCOPE, &record.operation_id)?;
        let value = record.encode(max)?;
        u64::try_from(
            key.len()
                .checked_add(value.len())
                .ok_or(CodecError::Bounds)?,
        )
        .map_err(|_| CodecError::Bounds)
    }
    pub fn future_receipt_reserve(
        record: &QueryJournalRecord,
        max: usize,
    ) -> Result<(u64, u64), CodecError> {
        let count = record.future_receipt_count();
        Ok((
            count,
            count
                .checked_mul(Self::progress_storage_bytes(record.query_id(), max)?)
                .ok_or(CodecError::Bounds)?,
        ))
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        crate::command::opaque(&self.operation_id)?;
        nz(&self.intent_sha256)?;
        self.absolute_deadline.validate()?;
        if self.applied_revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        match &self.outcome {
            QueryJournalOutcome::Qualified {
                policy_sha256,
                acceptance_sha256,
            } => {
                p.push(1);
                nz(policy_sha256)?;
                nz(acceptance_sha256)?;
                p.extend(policy_sha256);
                p.extend(acceptance_sha256);
            }
            QueryJournalOutcome::Progress {
                action,
                query_id,
                event_id,
                primary_sha256,
            } => {
                if !(2..=12).contains(action) || *event_id == [0; 16] {
                    return Err(CodecError::Bounds);
                }
                p.push(*action);
                query(&mut p, query_id)?;
                p.extend(event_id);
                nz(primary_sha256)?;
                p.extend(primary_sha256);
            }
        }
        storage::encode(
            Kind::QueryJournalReceipt,
            self.applied_revision,
            FEATURE_QUERY_JOURNAL,
            &p,
            max,
        )
    }
    pub fn decode(raw: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, f, p) =
            storage::decode(Kind::QueryJournalReceipt, raw, FEATURE_QUERY_JOURNAL, max)?;
        if f != FEATURE_QUERY_JOURNAL {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let operation_id = read_frame(&mut r, 128)?;
        let intent_sha256 = hash(&mut r)?;
        let absolute_deadline = InstantValue::read(&mut r)?;
        let outcome = match r.u8()? {
            1 => QueryJournalOutcome::Qualified {
                policy_sha256: hash(&mut r)?,
                acceptance_sha256: hash(&mut r)?,
            },
            action @ 2..=12 => QueryJournalOutcome::Progress {
                action,
                query_id: read_query(&mut r)?,
                event_id: event(&mut r)?,
                primary_sha256: hash(&mut r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        let v = Self {
            operation_id,
            intent_sha256,
            absolute_deadline,
            applied_revision: rev,
            outcome,
        };
        if v.encode(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

impl Serialize for QueryJournalCommand {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let bytes = self
            .encode_payload(MAX_JOURNAL_COMMAND_BYTES)
            .map_err(serde::ser::Error::custom)?;
        (self.activation_version, bytes).serialize(s)
    }
}
impl<'de> Deserialize<'de> for QueryJournalCommand {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (activation, bytes) = <(u64, Vec<u8>)>::deserialize(d)?;
        Self::decode_payload(&bytes, activation, MAX_JOURNAL_COMMAND_BYTES)
            .map_err(serde::de::Error::custom)
    }
}
impl Serialize for QueryJournalReceipt {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.encode(MAX_JOURNAL_COMMAND_BYTES)
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }
}
impl<'de> Deserialize<'de> for QueryJournalReceipt {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let bytes = Vec::<u8>::deserialize(d)?;
        Self::decode(&bytes, MAX_JOURNAL_COMMAND_BYTES).map_err(serde::de::Error::custom)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        journal::acceptance::{JournalTransfer, TerminalQueryState},
        object::{ImmutableObjectTarget, ObjectProvider},
        source::session::SqlOwner,
    };
    fn hex(raw: &[u8]) -> String {
        raw.iter().map(|b| format!("{b:02x}")).collect()
    }
    fn target(event: [u8; 16], hash: Hash) -> ImmutableObjectTarget {
        ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [5; 32],
            object_key: format!(
                "journal/{}/{}/{}.json",
                hex(&Sha256::digest(b"query")),
                hex(&event),
                hex(&hash)
            ),
            size_bytes: 42,
            content_sha256: hash,
        }
    }
    fn reference(target: &ImmutableObjectTarget, version: &str) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: version.into(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
        }
    }
    #[test]
    fn actual_ten_original_action_cross_language_golden() {
        let owner = DdlExecutionOwner {
            execution_id: "query".into(),
            owner_id: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 5,
            coordinator_certificate_sha256: [4; 32],
            coordinator_enrollment_revision: 6,
        };
        let actor = JournalProviderActor {
            certificate_sha256: [22; 32],
            enrollment_revision: 3,
        };
        let event = [8; 16];
        let object = target(event, [6; 32]);
        let draft = QueryJournalDraft {
            owner: owner.clone(),
            subject: SqlOwner {
                tenant: "tenant".into(),
                principal: "writer".into(),
            },
            idempotency_key_sha256: [7; 32],
            request_fingerprint: [9; 32],
            sql_admission_sha256: [10; 32],
            assignment_statement_sha256: Some([11; 32]),
            explicit_key: true,
            retention_ms: 600_000,
            event_id: event,
            timestamp_ms: 11_000,
            acceptance_sha256: [12; 32],
            target: object.clone(),
        };
        let selector = JournalEventSelector {
            query_id: "query".into(),
            event_id: event,
            draft_sha256: draft.commitment(MAX_EVENT_BYTES).unwrap(),
        };
        assert_eq!(
            hex(&selector.draft_sha256),
            "109bbd6e71aaf0e73745abfc692744313500505a2d4072129cf87569f7bf91dd"
        );
        let start = QueryJournalIntent::Start {
            selector: selector.clone(),
            actor: actor.clone(),
            terminal: false,
        };
        let start_sha256 = JournalTransfer::start_commitment(
            selector.draft_sha256,
            &start.operation_id().unwrap(),
            &actor,
            &object,
            InstantValue {
                epoch_second: 20,
                nano: 0,
            },
            MAX_EVENT_BYTES,
        )
        .unwrap();
        assert_eq!(
            hex(&start_sha256),
            "d4069802703d7649c43fa8d78cd4525768a19976dda72722d714f00838a8b00f"
        );
        let revision = reference(&object, "v1");
        let event = [36; 16];
        let object = target(event, [37; 32]);
        let terminal = QueryJournalTerminalDraft {
            owner: owner.clone(),
            state: TerminalQueryState::Finished,
            event_id: event,
            timestamp_ms: 20_000,
            target: object.clone(),
        };
        let selected = JournalEventSelector {
            query_id: "query".into(),
            event_id: event,
            draft_sha256: terminal.commitment(MAX_EVENT_BYTES).unwrap(),
        };
        assert_eq!(
            hex(&selected.draft_sha256),
            "c1a8bb9feb216cc6d689df2c691aa70a170ee7dfde8a65f0a84468da99322157"
        );
        let terminal_start = QueryJournalIntent::Start {
            selector: selected.clone(),
            actor: actor.clone(),
            terminal: true,
        };
        let terminal_start_sha = JournalTransfer::start_commitment(
            selected.draft_sha256,
            &terminal_start.operation_id().unwrap(),
            &actor,
            &object,
            InstantValue {
                epoch_second: 20,
                nano: 0,
            },
            MAX_EVENT_BYTES,
        )
        .unwrap();
        assert_eq!(
            hex(&terminal_start_sha),
            "b49f85e7a7ad923e7b85daae85bc5fddd50fa18b212534e8f3c2aff5bd179844"
        );
        let terminal_revision = reference(&object, "v2");
        let actions = [
            QueryJournalIntent::Reserve(draft),
            start,
            QueryJournalIntent::Ack {
                selector: selector.clone(),
                actor: actor.clone(),
                start_sha256,
                revision: revision.clone(),
                terminal: false,
            },
            QueryJournalIntent::Verify {
                selector: selector.clone(),
                actor: actor.clone(),
                start_sha256,
                revision,
                observed_draft_sha256: selector.draft_sha256,
                terminal: false,
            },
            QueryJournalIntent::Commit {
                selector,
                owner: owner.clone(),
                terminal: false,
            },
            QueryJournalIntent::ReserveTerminal(terminal),
            terminal_start,
            QueryJournalIntent::Ack {
                selector: selected.clone(),
                actor: actor.clone(),
                start_sha256: terminal_start_sha,
                revision: terminal_revision.clone(),
                terminal: true,
            },
            QueryJournalIntent::Verify {
                selector: selected.clone(),
                actor: actor.clone(),
                start_sha256: terminal_start_sha,
                revision: terminal_revision,
                observed_draft_sha256: selected.draft_sha256,
                terminal: true,
            },
            QueryJournalIntent::Commit {
                selector: selected,
                owner,
                terminal: true,
            },
        ];
        let golden = [
            (
                528,
                "1ed0efd37a018c28620a66f7747837927231d9db40bc186d4a46abeddcedd9b3",
                "cbddf3ab4a92211f59a1b94ca806c0012e1d679ab7e1596f3b6a49935eb55b85",
            ),
            (
                96,
                "e52da556f0f327044c307469204bd74fbcb5bee2ab66c99857b2828b38c77e39",
                "5e62cd232e2fe621b4d8b9d3262a8cdba34e27ba07f94215810a3bc741de73b1",
            ),
            (
                382,
                "275d7df8c331a3dbfb9e8aa2f836b5ef49bb0ffce99be02ead546a07c941b782",
                "a683e69117dd34d74b082b6cfd95fe291c9cddda97828a0f7b2af2faef18e2f9",
            ),
            (
                414,
                "6745062c20895fc78f7ab29c92299ac6db7983766d0971d4451c2ea24989e515",
                "d63548fc69542c0b06ea6157d92f07f65cd1313c23a4fcb3aefcb75175de0d5e",
            ),
            (
                123,
                "cf7ed6d642bfb28b7e7faf919df66023ee6b6b7af70e95f73df0dcbf1b16c953",
                "a68cd2fb586ca19123539486e90cbbbe0c743c3ebc251bf67ba8341437626eb0",
            ),
            (
                343,
                "ba3d60f30d5a856ed8ae3258b8fbfc62fbf0f7b17dd996c346f3e7158e8e382a",
                "fec19c41d8e63c5cc8ae7b4c1ad4d5dcc97f208720d9c93f870cbceaa9458b79",
            ),
            (
                96,
                "aebc3312b81c441d10d78c87acde17416a512db7e1315ecaf3f6dbcf22abc9fe",
                "9f1f0b64a74f9f17eabe17744d2774aeb84341a64459f8e931e7a7e45c16905f",
            ),
            (
                382,
                "324370ad73f01c57c9c7bd0b607c3ac811d08d6a634e57da2b3ef0fa4b4e8d09",
                "1be86868804fef3c9c9713671e3f6ba4fff6ecc8247a3bdf4fea31550a9bfb33",
            ),
            (
                414,
                "c8049276bf3ebc90d007882d5dad9aaf56e1bdc881f60bf01b8646c7187a8de0",
                "9ce6ffcf4d4a0cd0de8b8defcf7cdad07464380793acc7efe2ee6ed2d8f87a5c",
            ),
            (
                123,
                "4a0a4973a1efd15284c015730c901265d72a241dd4036ed1735aa63ed513d5c4",
                "8dc7d48a633e4646f918a3c30d7c9ce0cc8672c6c662dbca23a00536d59e10bc",
            ),
        ];
        let deadline = InstantValue {
            epoch_second: 20,
            nano: 0,
        };
        for (intent, (size, body, digest)) in actions.iter().zip(golden) {
            let raw = intent.encode_body().unwrap();
            assert_eq!(raw.len(), size);
            assert_eq!(hex(&Sha256::digest(&raw)), body);
            assert_eq!(
                hex(&QueryJournalCommand::intent_digest(intent, deadline).unwrap()),
                digest
            );
            assert_eq!(QueryJournalIntent::decode_body(&raw).unwrap(), *intent);
            let mut malformed = raw;
            malformed.push(0);
            assert!(QueryJournalIntent::decode_body(&malformed).is_err());
        }
    }
}
