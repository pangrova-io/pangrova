//! Original durable archive transfer state. At most one active transfer per
//! scope; highwater never reuses one-shot object keys. START/ACK/VERIFY are
//! separate durable stages, and unknown outcome remains held. Exact current
//! actor is the existing selected execution AnchorState, not a caller boolean.
use super::safety::FixedRetentionEvidence;
use super::*;
use crate::{
    command::{read_text, text, MetaScopeRoute},
    object::{require_object_key, ImmutableObjectTarget, ObjectProvider},
    state::AnchorState,
    storage::PersistedLogId,
};
const MAX_TRANSFER_PAYLOAD: usize = 64 * 1024;
const NAMESPACE_DOMAIN: &[u8] = b"PANGROVA-META-ARCHIVE-OBJECT-KEY-V1\0";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveActor {
    pub execution_id: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fencing_token: i64,
}
impl ArchiveActor {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for s in [&self.execution_id, &self.owner_id, &self.owner_incarnation] {
            text(s)?;
            if s.contains('\0') {
                return Err(CodecError::Bounds);
            }
            framed(p, s.as_bytes())?;
        }
        if self.fencing_token <= 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.fencing_token.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let a = Self {
            execution_id: read_text(r)?,
            owner_id: read_text(r)?,
            owner_incarnation: read_text(r)?,
            fencing_token: r.u64()? as i64,
        };
        let mut p = Vec::new();
        a.append(&mut p)?;
        Ok(a)
    }
    /// Existing exact selected execution lease, with authenticated original actor
    /// role checked separately by the sole ingress. This has no credential power.
    pub fn require_current(
        &self,
        current: &AnchorState,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        clock.validate()?;
        let a = &current.anchor;
        if a.execution_id != self.execution_id
            || a.owner_id != self.owner_id
            || a.owner_incarnation != self.owner_incarnation
            || a.fencing_token != self.fencing_token
            || a.acquired_at > clock
            || a.expires_at <= clock
            || current.recovery_drain_state != 0
            || current.quality_parent.is_some()
            || current.retired
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

/// Exact original authenticated identity frozen into every START/ACK slot.
/// A new role/credential cannot impersonate an old starter. This data has no
/// authorization power until current scoped role/anchor is verified by Apply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveAuthority {
    pub actor: ArchiveActor,
    pub credential_sha256: Hash,
    pub scoped_role_sha256: Hash,
}
impl ArchiveAuthority {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.actor.append(p)?;
        if self.credential_sha256 == [0; 32] || self.scoped_role_sha256 == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.credential_sha256);
        p.extend(self.scoped_role_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            actor: ArchiveActor::read(r)?,
            credential_sha256: hash(r)?,
            scoped_role_sha256: hash(r)?,
        };
        let mut check = Vec::new();
        v.append(&mut check)?;
        Ok(v)
    }
    pub fn require_current(
        &self,
        current: &AnchorState,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        self.actor.require_current(current, clock)
    }
}

/// Original authenticated immutable object location, provisioned by same
/// scope authority. Namespace/provider scope is not derived from user URI.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveNamespace {
    pub provider: ObjectProvider,
    pub scope_sha256: Hash,
    pub key_prefix: String,
}
impl ArchiveNamespace {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_object_key(&self.key_prefix)?;
        p.push(self.provider as u8);
        p.extend(self.scope_sha256);
        framed(p, self.key_prefix.as_bytes())?;
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            provider: ObjectProvider::read(r)?,
            scope_sha256: hash(r)?,
            key_prefix: String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?,
        };
        let mut p = Vec::new();
        v.append(&mut p)?;
        Ok(v)
    }
    pub(super) fn key(
        &self,
        cluster: &[u8],
        scope: &[u8],
        sequence: u64,
        kind: SlotKind,
    ) -> Result<String, CodecError> {
        self.owned_key(
            cluster,
            scope,
            sequence,
            match kind {
                SlotKind::Receipt => "receipt",
                SlotKind::Index => "index",
            },
        )
    }
    pub(crate) fn backup_key(
        &self,
        cluster: &[u8],
        scope: &[u8],
        sequence: u64,
        manifest: bool,
    ) -> Result<String, CodecError> {
        if scope != crate::root::directory::ROOT_DIRECTORY_SCOPE {
            return Err(CodecError::Inconsistent);
        }
        self.owned_key(
            cluster,
            scope,
            sequence,
            if manifest {
                "backup-manifest"
            } else {
                "backup-content"
            },
        )
    }
    fn owned_key(
        &self,
        cluster: &[u8],
        scope: &[u8],
        sequence: u64,
        tail: &str,
    ) -> Result<String, CodecError> {
        if sequence == 0 {
            return Err(CodecError::Bounds);
        }
        opaque(cluster)?;
        opaque(scope)?;
        let mut p = Vec::new();
        framed(&mut p, cluster)?;
        framed(&mut p, scope)?;
        let mut h = Sha256::new();
        h.update(NAMESPACE_DOMAIN);
        h.update(p);
        let digest: Hash = h.finalize().into();
        let hex = meta_common::hex::encode_lower(&digest);
        let key = format!("{}/{}/{}/{}", self.key_prefix, hex, sequence, tail);
        require_object_key(&key)?;
        Ok(key)
    }
    /// Exact original committed namespace, never inferred from an object URL.
    fn require_committed_ref(
        &self,
        cluster: &[u8],
        scope: &[u8],
        max_sequence: u64,
        kind: SlotKind,
        object: &ImmutableObjectRef,
        max: u64,
    ) -> Result<(), CodecError> {
        object.validate(max)?;
        let mut tail = object.object_key.rsplit('/');
        if tail.next()
            != Some(match kind {
                SlotKind::Receipt => "receipt",
                SlotKind::Index => "index",
            })
        {
            return Err(CodecError::Inconsistent);
        }
        let seq = tail
            .next()
            .ok_or(CodecError::Inconsistent)?
            .parse::<u64>()
            .map_err(|_| CodecError::NonCanonical)?;
        if seq == 0
            || seq > max_sequence
            || object.provider != self.provider
            || object.scope_sha256 != self.scope_sha256
            || object.object_key != self.key(cluster, scope, seq, kind)?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(super) fn require_index_ref(
        &self,
        cluster: &[u8],
        scope: &[u8],
        max_sequence: u64,
        object: &ImmutableObjectRef,
        max: u64,
    ) -> Result<(), CodecError> {
        self.require_committed_ref(cluster, scope, max_sequence, SlotKind::Index, object, max)
    }
    pub(super) fn require_receipt_ref(
        &self,
        cluster: &[u8],
        scope: &[u8],
        max_sequence: u64,
        object: &ImmutableObjectRef,
        max: u64,
    ) -> Result<(), CodecError> {
        self.require_committed_ref(cluster, scope, max_sequence, SlotKind::Receipt, object, max)
    }
    fn require_target(
        &self,
        cluster: &[u8],
        scope: &[u8],
        sequence: u64,
        kind: SlotKind,
        target: &ImmutableObjectTarget,
        max: u64,
    ) -> Result<(), CodecError> {
        target.validate(max)?;
        if target.provider != self.provider
            || target.scope_sha256 != self.scope_sha256
            || target.object_key != self.key(cluster, scope, sequence, kind)?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SlotKind {
    Receipt,
    Index,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SlotPhase {
    Reserved,
    Started(ArchiveAuthority),
    Acknowledged(ArchiveAuthority, ImmutableObjectRef),
    Verified(ArchiveAuthority, ImmutableObjectRef, FixedRetentionEvidence),
}
/// Provider actor reports the exact known immutable ACK version, verified
/// whole content and irreversible COMPLIANCE horizon for an already verified slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryVerifiedEvidence {
    pub original: ImmutableObjectRef,
    pub observed_sha256: Hash,
    pub retention: FixedRetentionEvidence,
}
impl RecoveryVerifiedEvidence {
    pub(crate) fn append(&self, p: &mut Vec<u8>, max: u64) -> Result<(), CodecError> {
        self.original.append(p, max)?;
        if self.original.content_sha256 != self.observed_sha256 {
            return Err(CodecError::Checksum);
        }
        p.extend(self.observed_sha256);
        self.retention.require(
            &self.original,
            self.retention.required_through,
            self.retention.observed_at,
            max,
        )?;
        self.retention.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>, max: u64) -> Result<Self, CodecError> {
        let v = Self {
            original: ImmutableObjectRef::read(r, max)?,
            observed_sha256: hash(r)?,
            retention: FixedRetentionEvidence::read(r)?,
        };
        v.append(&mut Vec::new(), max)?;
        Ok(v)
    }
}
/// Original provider process identity is independently authenticated by the
/// fixed host and checked against current exact root enrollment + process
/// index in the same mutation. No authority from these digests alone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProviderIdentity {
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
    pub enrollment_sha256: Hash,
    pub process_sha256: Hash,
}
impl ProviderIdentity {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.enrollment_revision == 0
            || [
                self.certificate_sha256,
                self.enrollment_sha256,
                self.process_sha256,
            ]
            .contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        p.extend(self.enrollment_sha256);
        p.extend(self.process_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
            enrollment_sha256: hash(r)?,
            process_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProviderAdmission {
    pub start_log: PersistedLogId,
    pub admitted_log: PersistedLogId,
    pub provider: ProviderIdentity,
    pub claim_id: Hash,
}
impl ProviderAdmission {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.start_log.index == 0
            || self.start_log.index >= self.admitted_log.index
            || !self.start_log.at_or_before(self.admitted_log)
            || self.claim_id == [0; 32]
            || self.provider.enrollment_revision > self.admitted_log.index
        {
            return Err(CodecError::Inconsistent);
        }
        self.start_log.append_payload(p);
        self.admitted_log.append_payload(p);
        self.provider.append(p)?;
        p.extend(self.claim_id);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            start_log: PersistedLogId::read_payload(r)?,
            admitted_log: PersistedLogId::read_payload(r)?,
            provider: ProviderIdentity::read(r)?,
            claim_id: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProviderDispatch {
    Unstarted,
    Started { start_log: PersistedLogId },
    ProviderAdmitted(ProviderAdmission),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransferSlot {
    pub target: ImmutableObjectTarget,
    pub phase: SlotPhase,
    pub dispatch: ProviderDispatch,
    pub started_deadline: Option<InstantValue>,
    pub started_required_through: Option<InstantValue>,
    pub acknowledged_at: Option<PersistedLogId>,
    pub verified_at: Option<PersistedLogId>,
}
impl TransferSlot {
    pub(crate) fn reserved(target: ImmutableObjectTarget) -> Self {
        Self {
            target,
            phase: SlotPhase::Reserved,
            dispatch: ProviderDispatch::Unstarted,
            started_deadline: None,
            started_required_through: None,
            acknowledged_at: None,
            verified_at: None,
        }
    }
    pub fn target(&self) -> &ImmutableObjectTarget {
        &self.target
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>, max: u64) -> Result<(), CodecError> {
        self.target.append(p, max)?;
        match &self.phase {
            SlotPhase::Reserved => p.push(0),
            SlotPhase::Started(a) => {
                p.push(1);
                a.append(p)?;
            }
            SlotPhase::Acknowledged(a, o) => {
                p.push(2);
                a.append(p)?;
                self.target.require_matches(o, max)?;
                o.append(p, max)?;
            }
            SlotPhase::Verified(a, o, retention) => {
                p.push(3);
                a.append(p)?;
                self.target.require_matches(o, max)?;
                o.append(p, max)?;
                retention.require(o, retention.required_through, retention.observed_at, max)?;
                retention.append(p)?;
            }
        }
        let cuts = self.original_cuts()?;
        cuts.append(self.phase_kind(), p)?;
        match (&self.phase, &self.dispatch) {
            (SlotPhase::Reserved, ProviderDispatch::Unstarted) => p.push(0),
            (SlotPhase::Started(_), ProviderDispatch::Started { .. }) => p.push(1),
            (
                SlotPhase::Started(_) | SlotPhase::Acknowledged(..) | SlotPhase::Verified(..),
                ProviderDispatch::ProviderAdmitted(v),
            ) => {
                cuts.require_admission(
                    v.admitted_log,
                    self.verified_at
                        .or(self.acknowledged_at)
                        .unwrap_or(v.admitted_log),
                )?;
                if v.claim_id == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                v.admitted_log.append_payload(p);
                v.provider.append(p)?;
                p.extend(v.claim_id);
            }
            _ => return Err(CodecError::Inconsistent),
        }
        match (
            &self.phase,
            self.started_deadline,
            self.started_required_through,
        ) {
            (SlotPhase::Reserved, None, None) => (),
            (
                SlotPhase::Started(_) | SlotPhase::Acknowledged(..) | SlotPhase::Verified(..),
                Some(deadline),
                Some(required),
            ) => {
                deadline.validate()?;
                required.validate()?;
                if deadline.nano % 1000 != 0 || required.nano % 1000 != 0 {
                    return Err(CodecError::Bounds);
                }
                if required < deadline {
                    return Err(CodecError::Inconsistent);
                }
                deadline.append(p);
                required.append(p);
            }
            _ => return Err(CodecError::Inconsistent),
        }
        if let SlotPhase::Verified(_, _, retention) = &self.phase {
            if self
                .started_required_through
                .is_none_or(|v| retention.retained_through < v || retention.required_through < v)
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, max: u64) -> Result<Self, CodecError> {
        let target = ImmutableObjectTarget::read(r, max)?;
        let phase = match r.u8()? {
            0 => SlotPhase::Reserved,
            1 => SlotPhase::Started(ArchiveAuthority::read(r)?),
            2 => SlotPhase::Acknowledged(
                ArchiveAuthority::read(r)?,
                ImmutableObjectRef::read(r, max)?,
            ),
            3 => SlotPhase::Verified(
                ArchiveAuthority::read(r)?,
                ImmutableObjectRef::read(r, max)?,
                FixedRetentionEvidence::read(r)?,
            ),
            _ => return Err(CodecError::Kind),
        };
        let cuts = crate::object::transfer::OriginalTransferCuts::read(Self::kind(&phase), r)?;
        let dispatch = match r.u8()? {
            0 => ProviderDispatch::Unstarted,
            1 => ProviderDispatch::Started {
                start_log: cuts.start_cut().ok_or(CodecError::Inconsistent)?,
            },
            2 => ProviderDispatch::ProviderAdmitted(ProviderAdmission {
                start_log: cuts.start_cut().ok_or(CodecError::Inconsistent)?,
                admitted_log: PersistedLogId::read_payload(r)?,
                provider: ProviderIdentity::read(r)?,
                claim_id: hash(r)?,
            }),
            _ => return Err(CodecError::Kind),
        };
        let (started_deadline, started_required_through) = if matches!(&phase, SlotPhase::Reserved)
        {
            (None, None)
        } else {
            (Some(InstantValue::read(r)?), Some(InstantValue::read(r)?))
        };
        let v = Self {
            target,
            phase,
            dispatch,
            started_deadline,
            started_required_through,
            acknowledged_at: cuts.ack_cut(),
            verified_at: cuts.verified_cut(),
        };
        let mut p = Vec::new();
        v.append(&mut p, max)?;
        Ok(v)
    }
    pub fn original_starter(&self) -> Option<&ArchiveAuthority> {
        match &self.phase {
            SlotPhase::Reserved => None,
            SlotPhase::Started(v)
            | SlotPhase::Acknowledged(v, _)
            | SlotPhase::Verified(v, _, _) => Some(v),
        }
    }
    pub fn start_log(&self) -> Option<PersistedLogId> {
        match &self.dispatch {
            ProviderDispatch::Unstarted => None,
            ProviderDispatch::Started { start_log } => Some(*start_log),
            ProviderDispatch::ProviderAdmitted(v) => Some(v.start_log),
        }
    }
    fn kind(phase: &SlotPhase) -> crate::object::transfer::OriginalTransferPhase {
        use crate::object::transfer::OriginalTransferPhase as P;
        match phase {
            SlotPhase::Reserved => P::Reserved,
            SlotPhase::Started(_) => P::Started,
            SlotPhase::Acknowledged(..) => P::Acknowledged,
            SlotPhase::Verified(..) => P::Verified,
        }
    }
    fn phase_kind(&self) -> crate::object::transfer::OriginalTransferPhase {
        Self::kind(&self.phase)
    }
    pub fn original_cuts(
        &self,
    ) -> Result<crate::object::transfer::OriginalTransferCuts, CodecError> {
        crate::object::transfer::OriginalTransferCuts::new(
            self.phase_kind(),
            self.start_log(),
            self.acknowledged_at,
            self.verified_at,
        )
    }
    pub(crate) fn require_reserved_at(
        &self,
        reserved: PersistedLogId,
        boundary: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.original_cuts()?
            .require_reservation(reserved, boundary)
    }
    fn require_original_reservation(&self, reserved: PersistedLogId) -> Result<(), CodecError> {
        self.require_reserved_at(
            reserved,
            self.verified_at
                .or(self.acknowledged_at)
                .or(self.start_log())
                .unwrap_or(reserved),
        )
    }
    pub fn require_applied(
        &self,
        revision: u64,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        let cuts = self.original_cuts()?;
        cuts.require_at(applied)?;
        let admitted = if let ProviderDispatch::ProviderAdmitted(v) = &self.dispatch {
            cuts.require_admission(v.admitted_log, applied)?;
            Some(v.admitted_log)
        } else {
            None
        };
        if [
            self.start_log(),
            admitted,
            self.acknowledged_at,
            self.verified_at,
        ]
        .into_iter()
        .flatten()
        .any(|id| id.index > revision)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn require_starter(&self, current: &ArchiveAuthority) -> Result<(), CodecError> {
        let starter = match &self.phase {
            SlotPhase::Reserved => return Ok(()),
            SlotPhase::Started(a)
            | SlotPhase::Acknowledged(a, _)
            | SlotPhase::Verified(a, _, _) => a,
        };
        if starter.actor.execution_id != current.actor.execution_id
            || starter.actor.fencing_token > current.actor.fencing_token
            || (starter.actor.fencing_token == current.actor.fencing_token && starter != current)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn start_exact(
        &mut self,
        actor: &ArchiveAuthority,
        clock: InstantValue,
        deadline: InstantValue,
        required: InstantValue,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        deadline.validate()?;
        clock.validate()?;
        required.validate()?;
        if deadline.nano % 1000 != 0
            || required.nano % 1000 != 0
            || deadline <= clock
            || required < deadline
            || applied.index == 0
            || !matches!(self.phase, SlotPhase::Reserved)
            || self.dispatch != ProviderDispatch::Unstarted
        {
            return Err(CodecError::Inconsistent);
        }
        self.phase = SlotPhase::Started(actor.clone());
        self.dispatch = ProviderDispatch::Started { start_log: applied };
        self.started_deadline = Some(deadline);
        self.started_required_through = Some(required);
        Ok(())
    }
    /// A higher fence may preserve known exact custody, never obtain first
    /// physical permission under a previous actor's unadmitted START.
    pub(crate) fn admit_exact(
        &mut self,
        actor: &ArchiveAuthority,
        clock: InstantValue,
        start_log: PersistedLogId,
        provider: ProviderIdentity,
        claim_id: Hash,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        if self.started_deadline.is_none_or(|d| clock >= d)
            || self.dispatch != (ProviderDispatch::Started { start_log })
            || !matches!(&self.phase,SlotPhase::Started(starter) if starter==actor)
        {
            return Err(CodecError::Inconsistent);
        }
        let admission = ProviderAdmission {
            start_log,
            admitted_log: applied,
            provider,
            claim_id,
        };
        admission.append(&mut Vec::new())?;
        self.dispatch = ProviderDispatch::ProviderAdmitted(admission);
        Ok(())
    }
    pub(crate) fn acknowledge_exact(
        &mut self,
        starter: &ArchiveAuthority,
        claim: &ProviderAdmission,
        original: ImmutableObjectRef,
        applied: PersistedLogId,
        max: u64,
    ) -> Result<(), CodecError> {
        self.target.require_matches(&original, max)?;
        if !matches!(&self.dispatch,ProviderDispatch::ProviderAdmitted(v) if v==claim) {
            return Err(CodecError::Inconsistent);
        }
        match &self.phase {
            SlotPhase::Started(a)
                if a == starter
                    && self.acknowledged_at.is_none()
                    && claim.admitted_log.index < applied.index
                    && claim.admitted_log.at_or_before(applied) =>
            {
                self.phase = SlotPhase::Acknowledged(starter.clone(), original);
                self.acknowledged_at = Some(applied);
            }
            SlotPhase::Acknowledged(a, o) | SlotPhase::Verified(a, o, _)
                if a == starter
                    && o == &original
                    && self
                        .acknowledged_at
                        .is_some_and(|id| id.at_or_before(applied)) =>
            {
                ()
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(crate) fn confirm_exact(
        &mut self,
        original: &ImmutableObjectRef,
        observed_sha256: Hash,
        retention: FixedRetentionEvidence,
        required: InstantValue,
        clock: InstantValue,
        applied: PersistedLogId,
        max: u64,
    ) -> Result<(), CodecError> {
        self.target.require_matches(original, max)?;
        if observed_sha256 != original.content_sha256 {
            return Err(CodecError::Checksum);
        }
        retention.require(
            original,
            required.max(
                self.started_required_through
                    .ok_or(CodecError::Inconsistent)?,
            ),
            clock,
            max,
        )?;
        if !matches!(self.dispatch, ProviderDispatch::ProviderAdmitted(_)) {
            return Err(CodecError::Inconsistent);
        }
        let ack = self.acknowledged_at.ok_or(CodecError::Inconsistent)?;
        match &self.phase {
            SlotPhase::Acknowledged(a, o)
                if o == original
                    && self.verified_at.is_none()
                    && ack.index < applied.index
                    && ack.at_or_before(applied) =>
            {
                self.phase = SlotPhase::Verified(a.clone(), o.clone(), retention);
                self.verified_at = Some(applied);
            }
            SlotPhase::Verified(_, o, prior)
                if o == original
                    && prior == &retention
                    && self.verified_at.is_some_and(|id| id.at_or_before(applied)) =>
            {
                ()
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub fn retention(&self) -> Result<&FixedRetentionEvidence, CodecError> {
        match &self.phase {
            SlotPhase::Verified(_, _, e) => Ok(e),
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub(crate) fn verified(&self) -> Result<&ImmutableObjectRef, CodecError> {
        match &self.phase {
            SlotPhase::Verified(_, o, _) => Ok(o),
            _ => Err(CodecError::Inconsistent),
        }
    }
}
/// One original provider claim domain, four disjoint physical purposes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OriginalProviderSlotKind {
    Receipt,
    Index,
    BackupManifest,
    BackupContent,
}
impl OriginalProviderSlotKind {
    pub fn backup_kind(self) -> Option<super::backup::BackupSlotKind> {
        match self {
            Self::BackupManifest => Some(super::backup::BackupSlotKind::Manifest),
            Self::BackupContent => Some(super::backup::BackupSlotKind::Content),
            _ => None,
        }
    }
    pub fn archive_kind(self) -> Option<SlotKind> {
        match self {
            Self::Receipt => Some(SlotKind::Receipt),
            Self::Index => Some(SlotKind::Index),
            _ => None,
        }
    }
}
impl From<super::backup::BackupSlotKind> for OriginalProviderSlotKind {
    fn from(v: super::backup::BackupSlotKind) -> Self {
        match v {
            super::backup::BackupSlotKind::Manifest => Self::BackupManifest,
            super::backup::BackupSlotKind::Content => Self::BackupContent,
        }
    }
}
impl From<SlotKind> for OriginalProviderSlotKind {
    fn from(v: SlotKind) -> Self {
        match v {
            SlotKind::Receipt => Self::Receipt,
            SlotKind::Index => Self::Index,
        }
    }
}
pub(crate) fn derive_provider_claim(
    route: &MetaScopeRoute,
    sequence: u64,
    kind: OriginalProviderSlotKind,
    operation: Option<&[u8]>,
    slot: &TransferSlot,
    reserved: PersistedLogId,
    start_log: PersistedLogId,
    provider: &ProviderIdentity,
    max: u64,
) -> Result<Hash, CodecError> {
    if sequence == 0 || start_log.index == 0 || slot.start_log() != Some(start_log) {
        return Err(CodecError::Inconsistent);
    }
    slot.require_original_reservation(reserved)?;
    let starter = slot.original_starter().ok_or(CodecError::Inconsistent)?;
    let mut p = b"PANGROVA-META-ORIGINAL-PROVIDER-SLOT-CLAIM-V1\0".to_vec();
    route.append(&mut p)?;
    p.extend(sequence.to_be_bytes());
    p.push(match kind {
        OriginalProviderSlotKind::Receipt => 1,
        OriginalProviderSlotKind::Index => 2,
        OriginalProviderSlotKind::BackupManifest => 3,
        OriginalProviderSlotKind::BackupContent => 4,
    });
    match (kind.archive_kind(), operation) {
        (Some(_), Some(op)) => {
            opaque(op)?;
            p.push(1);
            framed(&mut p, op)?;
        }
        (None, None) => p.push(0),
        _ => return Err(CodecError::Inconsistent),
    }
    slot.target.append(&mut p, max)?;
    starter.append(&mut p)?;
    reserved.append_payload(&mut p);
    start_log.append_payload(&mut p);
    slot.started_deadline
        .ok_or(CodecError::Inconsistent)?
        .append(&mut p);
    slot.started_required_through
        .ok_or(CodecError::Inconsistent)?
        .append(&mut p);
    provider.append(&mut p)?;
    Ok(sha(&p))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveArchiveTransfer {
    pub route: MetaScopeRoute,
    pub sequence: u64,
    pub created: PersistedLogId,
    pub actor: ArchiveAuthority,
    pub root_commitment: Hash,
    pub operation_id: Vec<u8>,
    pub receipt_sha256: Hash,
    pub receipt: TransferSlot,
    pub index: Option<TransferSlot>,
    pub index_reserved_at: Option<PersistedLogId>,
}
impl ActiveArchiveTransfer {
    /// Remaining original committed phases, including retirement. The durable
    /// slot itself owns the reservation; no second progress/capacity ledger.
    pub fn remaining_log_controls(&self) -> Result<u64, CodecError> {
        fn remaining(slot: &TransferSlot) -> Result<u64, CodecError> {
            match (&slot.phase, &slot.dispatch) {
                (SlotPhase::Reserved, ProviderDispatch::Unstarted) => Ok(4),
                (SlotPhase::Started(_), ProviderDispatch::Started { .. }) => Ok(3),
                (SlotPhase::Started(_), ProviderDispatch::ProviderAdmitted(_)) => Ok(2),
                (SlotPhase::Acknowledged(..), ProviderDispatch::ProviderAdmitted(_)) => Ok(1),
                (SlotPhase::Verified(..), ProviderDispatch::ProviderAdmitted(_)) => Ok(0),
                _ => Err(CodecError::Inconsistent),
            }
        }
        let receipt = remaining(&self.receipt)?;
        match &self.index {
            None => Ok(receipt + 6),
            Some(index) if receipt == 0 => Ok(remaining(index)? + 1),
            Some(_) => Err(CodecError::Inconsistent),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
// The selected active original receipt is large; root/idle states must not
// reserve its full two-slot stack footprint in every nested state owner.
pub enum ArchiveActiveTransfer {
    Idle,
    Receipt(Box<ActiveArchiveTransfer>),
    RootBackup { sequence: u64 },
}
impl ArchiveActiveTransfer {
    pub fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }
    pub fn receipt(&self) -> Option<&ActiveArchiveTransfer> {
        if let Self::Receipt(v) = self {
            Some(v)
        } else {
            None
        }
    }
    fn receipt_mut(&mut self) -> Option<&mut ActiveArchiveTransfer> {
        if let Self::Receipt(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub fn backup_sequence(&self) -> Option<u64> {
        if let Self::RootBackup { sequence } = self {
            Some(*sequence)
        } else {
            None
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveTransferState {
    pub cluster_incarnation: Vec<u8>,
    pub scope_id: Vec<u8>,
    pub namespace: ArchiveNamespace,
    pub highwater: u64,
    pub active: ArchiveActiveTransfer,
}
impl ArchiveTransferState {
    fn payload(&self, max: u64) -> Result<Vec<u8>, CodecError> {
        opaque(&self.cluster_incarnation)?;
        opaque(&self.scope_id)?;
        let mut p = Vec::new();
        framed(&mut p, &self.cluster_incarnation)?;
        framed(&mut p, &self.scope_id)?;
        self.namespace.append(&mut p)?;
        p.extend(self.highwater.to_be_bytes());
        match &self.active {
            ArchiveActiveTransfer::Idle => p.push(0),
            ArchiveActiveTransfer::RootBackup { sequence } => {
                if *sequence == 0
                    || *sequence != self.highwater
                    || self.scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                p.extend(sequence.to_be_bytes())
            }
            ArchiveActiveTransfer::Receipt(a) => {
                if a.created.index == 0
                    || a.route.directory_revision > a.created.index
                    || a.sequence == 0
                    || a.sequence != self.highwater
                    || a.receipt.target.content_sha256 != a.receipt_sha256
                    || a.route.cluster_incarnation != self.cluster_incarnation
                    || a.route.scope_id != self.scope_id
                {
                    return Err(CodecError::Inconsistent);
                }
                opaque(&a.operation_id)?;
                a.receipt.require_original_reservation(a.created)?;
                match (&a.index, a.index_reserved_at) {
                    (None, None) => (),
                    (Some(slot), Some(reserved)) => {
                        let verified = a.receipt.verified_at.ok_or(CodecError::Inconsistent)?;
                        if verified.index >= reserved.index || !verified.at_or_before(reserved) {
                            return Err(CodecError::Inconsistent);
                        }
                        slot.require_original_reservation(reserved)?;
                    }
                    _ => return Err(CodecError::Inconsistent),
                }
                for (kind, slot) in [
                    (SlotKind::Receipt, Some(&a.receipt)),
                    (SlotKind::Index, a.index.as_ref()),
                ] {
                    if let Some(slot) = slot {
                        if let ProviderDispatch::ProviderAdmitted(v) = &slot.dispatch {
                            if v.claim_id
                                != self.receipt_provider_claim_id(
                                    a.sequence,
                                    kind,
                                    v.start_log,
                                    &v.provider,
                                    max,
                                )?
                            {
                                return Err(CodecError::Inconsistent);
                            }
                        }
                    }
                }
                if let Some(start) = a.index.as_ref().and_then(TransferSlot::start_log) {
                    let verified = a.receipt.verified_at.ok_or(CodecError::Inconsistent)?;
                    if verified.index >= start.index || !verified.at_or_before(start) {
                        return Err(CodecError::Inconsistent);
                    }
                }
                self.namespace.require_target(
                    &self.cluster_incarnation,
                    &self.scope_id,
                    a.sequence,
                    SlotKind::Receipt,
                    &a.receipt.target,
                    max,
                )?;
                a.receipt.require_starter(&a.actor)?;
                p.push(1);
                a.route.append(&mut p)?;
                p.extend(a.sequence.to_be_bytes());
                a.created.append_payload(&mut p);
                a.actor.append(&mut p)?;
                p.extend(a.root_commitment);
                framed(&mut p, &a.operation_id)?;
                p.extend(a.receipt_sha256);
                a.receipt.append(&mut p, max)?;
                match &a.index {
                    None => p.push(0),
                    Some(v) => {
                        a.receipt.verified()?;
                        v.require_starter(&a.actor)?;
                        self.namespace.require_target(
                            &self.cluster_incarnation,
                            &self.scope_id,
                            a.sequence,
                            SlotKind::Index,
                            &v.target,
                            max,
                        )?;
                        p.push(1);
                        a.index_reserved_at
                            .ok_or(CodecError::Inconsistent)?
                            .append_payload(&mut p);
                        v.append(&mut p, max)?;
                    }
                }
            }
        }
        if p.len() > MAX_TRANSFER_PAYLOAD {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn required_features(&self) -> u64 {
        super::retention::FEATURE_ARCHIVE
            | if self.active.backup_sequence().is_some() {
                crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            } else {
                0
            }
    }
    pub fn encode(&self, revision: u64, max: u64) -> Result<Vec<u8>, CodecError> {
        storage::encode(
            Kind::ArchiveTransferState,
            revision,
            self.required_features(),
            &self.payload(max)?,
            MAX_TRANSFER_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8], max: u64) -> Result<(u64, Self), CodecError> {
        let (revision, features, p) = storage::decode(
            Kind::ArchiveTransferState,
            bytes,
            super::retention::FEATURE_ARCHIVE
                | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            MAX_TRANSFER_PAYLOAD,
        )?;
        let mut r = Cursor::new(p);
        let cluster_incarnation = read_frame(&mut r, MAX_OP_ID)?;
        let scope_id = read_frame(&mut r, MAX_OP_ID)?;
        let namespace = ArchiveNamespace::read(&mut r)?;
        let highwater = r.u64()?;
        let active = match r.u8()? {
            0 => ArchiveActiveTransfer::Idle,
            1 => {
                let route = MetaScopeRoute::read(&mut r)?;
                let sequence = r.u64()?;
                let created = PersistedLogId::read_payload(&mut r)?;
                let actor = ArchiveAuthority::read(&mut r)?;
                let root_commitment = hash(&mut r)?;
                let operation_id = read_frame(&mut r, MAX_OP_ID)?;
                let receipt_sha256 = hash(&mut r)?;
                let receipt = TransferSlot::read(&mut r, max)?;
                let (index_reserved_at, index) = match r.u8()? {
                    0 => (None, None),
                    1 => (
                        Some(PersistedLogId::read_payload(&mut r)?),
                        Some(TransferSlot::read(&mut r, max)?),
                    ),
                    _ => return Err(CodecError::Kind),
                };
                ArchiveActiveTransfer::Receipt(Box::new(ActiveArchiveTransfer {
                    route,
                    sequence,
                    created,
                    actor,
                    root_commitment,
                    operation_id,
                    receipt_sha256,
                    receipt,
                    index,
                    index_reserved_at,
                }))
            }
            2 => ArchiveActiveTransfer::RootBackup { sequence: r.u64()? },
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        let v = Self {
            cluster_incarnation,
            scope_id,
            namespace,
            highwater,
            active,
        };
        if features != v.required_features() {
            return Err(CodecError::Feature);
        }
        if v.payload(max)? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
    pub(super) fn prior_committed_sequence(&self) -> Result<u64, CodecError> {
        match &self.active {
            ArchiveActiveTransfer::Idle => Ok(self.highwater),
            ArchiveActiveTransfer::Receipt(a) if a.sequence == self.highwater => self
                .highwater
                .checked_sub(1)
                .ok_or(CodecError::Inconsistent),
            ArchiveActiveTransfer::RootBackup { sequence } if *sequence == self.highwater => self
                .highwater
                .checked_sub(1)
                .ok_or(CodecError::Inconsistent),
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub(crate) fn reserve_root_backup(&self, max: u64) -> Result<Self, CodecError> {
        if self.scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE || !self.active.is_idle() {
            return Err(CodecError::Inconsistent);
        }
        let mut n = self.checked(max)?;
        n.highwater = n.highwater.checked_add(1).ok_or(CodecError::Bounds)?;
        n.active = ArchiveActiveTransfer::RootBackup {
            sequence: n.highwater,
        };
        n.checked(max)
    }
    /// Original next reservation preview only: no physical write permission.
    pub fn require_next_root_backup_target(
        &self,
        sequence: u64,
        kind: super::backup::BackupSlotKind,
        target: &ImmutableObjectTarget,
        max_archive_object: u64,
    ) -> Result<(), CodecError> {
        let next = self.reserve_root_backup(max_archive_object)?;
        target.validate(i64::MAX as u64)?;
        if next.highwater != sequence
            || target.provider != self.namespace.provider
            || target.scope_sha256 != self.namespace.scope_sha256
            || target.object_key
                != self.namespace.backup_key(
                    &self.cluster_incarnation,
                    &self.scope_id,
                    sequence,
                    kind == super::backup::BackupSlotKind::Manifest,
                )?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn complete_root_backup(&self, sequence: u64, max: u64) -> Result<Self, CodecError> {
        if self.active.backup_sequence() != Some(sequence) {
            return Err(CodecError::Inconsistent);
        }
        let mut n = self.checked(max)?;
        n.active = ArchiveActiveTransfer::Idle;
        n.checked(max)
    }
    pub fn next_key(&self, kind: SlotKind) -> Result<String, CodecError> {
        let sequence = match kind {
            SlotKind::Receipt => {
                if !self.active.is_idle() {
                    return Err(CodecError::Inconsistent);
                }
                self.highwater.checked_add(1).ok_or(CodecError::Bounds)?
            }
            SlotKind::Index => {
                self.active
                    .receipt()
                    .ok_or(CodecError::Inconsistent)?
                    .sequence
            }
        };
        self.namespace
            .key(&self.cluster_incarnation, &self.scope_id, sequence, kind)
    }
    fn checked(&self, max: u64) -> Result<Self, CodecError> {
        self.payload(max)?;
        Ok(self.clone())
    }
    pub fn require_applied(
        &self,
        revision: u64,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        if revision > applied.index {
            return Err(CodecError::Inconsistent);
        }
        if let Some(a) = self.active.receipt() {
            if a.route.directory_revision > revision
                || a.created.index > revision
                || !a.created.at_or_before(applied)
            {
                return Err(CodecError::Inconsistent);
            }
            a.receipt.require_reserved_at(a.created, applied)?;
            a.receipt.require_applied(revision, applied)?;
            if let Some(slot) = &a.index {
                let reserved = a.index_reserved_at.ok_or(CodecError::Inconsistent)?;
                if reserved.index > revision {
                    return Err(CodecError::Inconsistent);
                }
                slot.require_reserved_at(reserved, applied)?;
                slot.require_applied(revision, applied)?;
            }
        }
        Ok(())
    }
    pub fn require_current_route(&self, route: &MetaScopeRoute) -> Result<(), CodecError> {
        if route.cluster_incarnation != self.cluster_incarnation
            || route.scope_id != self.scope_id
            || self.active.receipt().is_some_and(|a| a.route != *route)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn receipt_provider_claim_id(
        &self,
        sequence: u64,
        kind: SlotKind,
        start_log: PersistedLogId,
        provider: &ProviderIdentity,
        max: u64,
    ) -> Result<Hash, CodecError> {
        let a = self.active.receipt().ok_or(CodecError::Inconsistent)?;
        if a.sequence != sequence {
            return Err(CodecError::Inconsistent);
        }
        let (slot, purpose) = match kind {
            SlotKind::Receipt => (&a.receipt, OriginalProviderSlotKind::Receipt),
            SlotKind::Index => (
                a.index.as_ref().ok_or(CodecError::Inconsistent)?,
                OriginalProviderSlotKind::Index,
            ),
        };
        let reserved = match kind {
            SlotKind::Receipt => a.created,
            SlotKind::Index => a.index_reserved_at.ok_or(CodecError::Inconsistent)?,
        };
        derive_provider_claim(
            &a.route,
            sequence,
            purpose,
            Some(&a.operation_id),
            slot,
            reserved,
            start_log,
            provider,
            max,
        )
    }

    fn current_active(
        &self,
        actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
    ) -> Result<&ActiveArchiveTransfer, CodecError> {
        actor.require_current(anchor, clock)?;
        let a = self.active.receipt().ok_or(CodecError::Inconsistent)?;
        if &a.actor != actor {
            return Err(CodecError::Inconsistent);
        }
        Ok(a)
    }
    fn slot_mut(
        active: &mut ActiveArchiveTransfer,
        kind: SlotKind,
    ) -> Result<&mut TransferSlot, CodecError> {
        match kind {
            SlotKind::Receipt => Ok(&mut active.receipt),
            SlotKind::Index => active.index.as_mut().ok_or(CodecError::Inconsistent),
        }
    }
    pub fn begin(
        &self,
        route: &MetaScopeRoute,
        actor: ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        root: &ArchiveRoot,
        hot_receipt: &[u8],
        target: ImmutableObjectTarget,
        created: PersistedLogId,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        self.require_current_route(route)?;
        actor.require_current(anchor, clock)?;
        let mut next = self.checked(limits.max_object_bytes)?;
        if !next.active.is_idle() || root.scope_id != self.scope_id {
            return Err(CodecError::Inconsistent);
        }
        let receipt = decode_operation_receipt(
            hot_receipt,
            limits.max_receipt_payload,
            limits.max_roster_anchors,
        )?;
        operation_receipt_storage_bytes(&self.scope_id, &receipt, limits.max_receipt_payload)?;
        if target.size_bytes != i64::try_from(hot_receipt.len()).map_err(|_| CodecError::Bounds)?
            || target.content_sha256 != sha(hot_receipt)
        {
            return Err(CodecError::Checksum);
        }
        let sequence = self.highwater.checked_add(1).ok_or(CodecError::Bounds)?;
        self.namespace.require_target(
            &self.cluster_incarnation,
            &self.scope_id,
            sequence,
            SlotKind::Receipt,
            &target,
            limits.max_object_bytes,
        )?;
        next.highwater = sequence;
        next.active = ArchiveActiveTransfer::Receipt(Box::new(ActiveArchiveTransfer {
            route: route.clone(),
            sequence,
            created,
            actor,
            root_commitment: root.commitment(limits)?,
            operation_id: receipt.operation_id()?.to_vec(),
            receipt_sha256: sha(hot_receipt),
            receipt: TransferSlot::reserved(target),
            index: None,
            index_reserved_at: None,
        }));
        next.checked(limits.max_object_bytes)
    }
    /// Recovery only of same original execution anchor and strictly newer fence.
    /// Never changes an already STARTED slot back to RESERVED.
    pub fn claim_recovery(
        &self,
        actor: ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        max: u64,
    ) -> Result<Self, CodecError> {
        actor.require_current(anchor, clock)?;
        let mut n = self.checked(max)?;
        let a = n.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
        if actor.actor.execution_id != a.actor.actor.execution_id
            || actor.actor.fencing_token <= a.actor.actor.fencing_token
        {
            return Err(CodecError::Inconsistent);
        }
        a.actor = actor;
        n.checked(max)
    }
    /// Explicit custody handoff to the newly qualified scoped role, with
    /// the same exact higher-fence actor and certificate. Actual Apply must
    /// independently authorize the original root maintenance holder, the
    /// current scoped role, and the new whole-voter recovery floor.
    pub fn handoff_recovery_role(
        &self,
        maintenance: &ArchiveAuthority,
        scoped: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        max: u64,
    ) -> Result<Self, CodecError> {
        maintenance.require_current(anchor, clock)?;
        scoped.require_current(anchor, clock)?;
        if maintenance.actor != scoped.actor
            || maintenance.credential_sha256 != scoped.credential_sha256
            || maintenance.scoped_role_sha256 == scoped.scoped_role_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let mut out = self.checked(max)?;
        let a = out.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
        if a.actor != *maintenance
            || [Some(&a.receipt), a.index.as_ref()]
                .into_iter()
                .flatten()
                .any(|s| matches!(s.phase, SlotPhase::Started(_)))
        {
            return Err(CodecError::Inconsistent);
        }
        a.actor = scoped.clone();
        out.checked(max)
    }
    /// New authority may rebind only a held sequence whose exact original
    /// provider outcomes are all known (or not STARTED). A VERIFIED slot must
    /// be rechecked against the new horizon; original ACK/starter never changes.
    pub fn rebind_recovery(
        &self,
        actor: &ArchiveAuthority,
        prior_actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        minimum_observed_at: InstantValue,
        seq: u64,
        root: &ArchiveRoot,
        hot_receipt: &[u8],
        required: InstantValue,
        receipt: Option<&RecoveryVerifiedEvidence>,
        index: Option<&RecoveryVerifiedEvidence>,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        let active = self.current_active(actor, anchor, clock)?;
        minimum_observed_at.validate()?;
        if minimum_observed_at > clock {
            return Err(CodecError::Inconsistent);
        }
        if active.sequence != seq
            || active.actor.actor.execution_id != prior_actor.actor.execution_id
            || active.actor.actor.fencing_token <= prior_actor.actor.fencing_token
            || active.root_commitment != root.commitment(limits)?
            || active.receipt_sha256 != sha(hot_receipt)
        {
            return Err(CodecError::Inconsistent);
        }
        let original = decode_operation_receipt(
            hot_receipt,
            limits.max_receipt_payload,
            limits.max_roster_anchors,
        )?;
        if original.operation_id()? != active.operation_id
            || active.receipt.target.content_sha256 != sha(hot_receipt)
            || active.receipt.target.size_bytes
                != i64::try_from(hot_receipt.len()).map_err(|_| CodecError::Bounds)?
        {
            return Err(CodecError::Inconsistent);
        }
        operation_receipt_storage_bytes(&self.scope_id, &original, limits.max_receipt_payload)?;
        fn known(
            slot: &mut TransferSlot,
            evidence: Option<&RecoveryVerifiedEvidence>,
            required: InstantValue,
            clock: InstantValue,
            minimum_observed_at: InstantValue,
            max: u64,
        ) -> Result<(), CodecError> {
            match &mut slot.phase {
                SlotPhase::Reserved | SlotPhase::Acknowledged(_, _) if evidence.is_none() => Ok(()),
                SlotPhase::Verified(_, o, e) => {
                    let observed = evidence.ok_or(CodecError::Inconsistent)?;
                    if &observed.original != o || observed.observed_sha256 != o.content_sha256 {
                        return Err(CodecError::Inconsistent);
                    }
                    observed.retention.require(o, required, clock, max)?;
                    if observed.retention.observed_at <= e.observed_at
                        || observed.retention.observed_at < minimum_observed_at
                        || observed.retention.retained_through < e.retained_through
                    {
                        return Err(CodecError::Inconsistent);
                    }
                    *e = observed.retention.clone();
                    Ok(())
                }
                _ => Err(CodecError::Inconsistent),
            }
        }
        let mut next = self.checked(limits.max_object_bytes)?;
        let a = next.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
        known(
            &mut a.receipt,
            receipt,
            required,
            clock,
            minimum_observed_at,
            limits.max_object_bytes,
        )?;
        match &mut a.index {
            Some(slot) => known(
                slot,
                index,
                required,
                clock,
                minimum_observed_at,
                limits.max_object_bytes,
            )?,
            None if index.is_none() => (),
            None => return Err(CodecError::Inconsistent),
        }
        next.checked(limits.max_object_bytes)
    }
    /// Retention-only commitment rebind AFTER the exact original known-custody
    /// recovery transition. The immutable physical tree and every slot/ACK
    /// stay unchanged; caller must bind actual completed all-voter floor proof.
    pub fn rebind_retention_root(
        &self,
        sequence: u64,
        old: &ArchiveRoot,
        minimum: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<(Self, ArchiveRoot), CodecError> {
        let mut next = self.checked(limits.max_object_bytes)?;
        let active = next.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
        if active.sequence != sequence
            || active.root_commitment != old.commitment(limits)?
            || old.scope_id != self.scope_id
            || old.count == 0
            || old.min_retained_through.is_none_or(|v| minimum < v)
            || [Some(&active.receipt), active.index.as_ref()]
                .into_iter()
                .flatten()
                .any(|s| matches!(s.phase, SlotPhase::Started(_)))
        {
            return Err(CodecError::Inconsistent);
        }
        let mut root = old.clone();
        root.min_retained_through = Some(minimum);
        active.root_commitment = root.commitment(limits)?;
        Ok((next.checked(limits.max_object_bytes)?, root))
    }
    pub fn start(
        &self,
        actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        kind: SlotKind,
        absolute_deadline: InstantValue,
        required_through: InstantValue,
        applied: PersistedLogId,
        max: u64,
    ) -> Result<Self, CodecError> {
        self.current_active(actor, anchor, clock)?;
        if absolute_deadline > anchor.anchor.expires_at {
            return Err(CodecError::Inconsistent);
        }
        let mut n = self.checked(max)?;
        let slot = Self::slot_mut(
            n.active.receipt_mut().ok_or(CodecError::Inconsistent)?,
            kind,
        )?;
        slot.start_exact(actor, clock, absolute_deadline, required_through, applied)?;
        n.checked(max)
    }
    /// First actual durable CAS only. Repeated/superseded START or lost
    /// admission response is UNKNOWN and cannot authorize a physical retry.
    pub fn admit_provider(
        &self,
        actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
        kind: SlotKind,
        start_log: PersistedLogId,
        provider: ProviderIdentity,
        claim_id: Hash,
        applied: PersistedLogId,
        max: u64,
    ) -> Result<Self, CodecError> {
        self.current_active(actor, anchor, clock)?;
        if claim_id != self.receipt_provider_claim_id(sequence, kind, start_log, &provider, max)? {
            return Err(CodecError::Inconsistent);
        }
        let mut n = self.checked(max)?;
        let slot = Self::slot_mut(
            n.active.receipt_mut().ok_or(CodecError::Inconsistent)?,
            kind,
        )?;
        if slot
            .started_deadline
            .is_none_or(|v| v > anchor.anchor.expires_at)
        {
            return Err(CodecError::Inconsistent);
        }
        slot.admit_exact(actor, clock, start_log, provider, claim_id, applied)?;
        n.checked(max)
    }
    /// Original exact ACK only. The actual authenticated original starter can
    /// preserve a late one-shot provider ACK after its lease expired/rebound.
    /// No inferred HEAD, caller-supplied new identity or repeat PUT is allowed.
    pub fn acknowledge(
        &self,
        starter: &ArchiveAuthority,
        kind: SlotKind,
        claim: &ProviderAdmission,
        original: ImmutableObjectRef,
        applied: PersistedLogId,
        max: u64,
    ) -> Result<Self, CodecError> {
        let mut n = self.checked(max)?;
        let slot = Self::slot_mut(
            n.active.receipt_mut().ok_or(CodecError::Inconsistent)?,
            kind,
        )?;
        slot.acknowledge_exact(starter, claim, original, applied, max)?;
        n.checked(max)
    }
    pub fn confirm(
        &self,
        actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        kind: SlotKind,
        original: &ImmutableObjectRef,
        observed_sha256: Hash,
        retention: FixedRetentionEvidence,
        required_through: InstantValue,
        applied: PersistedLogId,
        max: u64,
    ) -> Result<Self, CodecError> {
        self.current_active(actor, anchor, clock)?;
        let mut n = self.checked(max)?;
        let slot = Self::slot_mut(
            n.active.receipt_mut().ok_or(CodecError::Inconsistent)?,
            kind,
        )?;
        slot.confirm_exact(
            original,
            observed_sha256,
            retention,
            required_through,
            clock,
            applied,
            max,
        )?;
        n.checked(max)
    }
    pub fn reserve_index(
        &self,
        actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        root: &ArchiveRoot,
        path: &super::index::OriginalPath,
        leaf: &ArchiveLeaf,
        target: ImmutableObjectTarget,
        reserved: PersistedLogId,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        let a = self.current_active(actor, anchor, clock)?;
        if a.index.is_some()
            || a.root_commitment != root.commitment(limits)?
            || leaf.scope_id != self.scope_id
            || leaf.operation_id != a.operation_id
            || leaf.receipt_sha256 != a.receipt_sha256
            || leaf.object != *a.receipt.verified()?
            || leaf.offset != 0
            || leaf.length != leaf.object.size_bytes as u64
        {
            return Err(CodecError::Inconsistent);
        }
        path.require_original_namespace(self, limits)?;
        let page = super::index::prepare_page(root, path, leaf, limits)?;
        self.namespace.require_target(
            &self.cluster_incarnation,
            &self.scope_id,
            a.sequence,
            SlotKind::Index,
            &target,
            limits.max_object_bytes,
        )?;
        if target.size_bytes != i64::try_from(page.len()).map_err(|_| CodecError::Bounds)?
            || target.content_sha256 != sha(&page)
        {
            return Err(CodecError::Checksum);
        }
        let mut n = self.checked(limits.max_object_bytes)?;
        let active = n.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
        active.index = Some(TransferSlot::reserved(target));
        active.index_reserved_at = Some(reserved);
        n.checked(limits.max_object_bytes)
    }
    /// Prepare cleared state ONLY for the same atomic terminal root/counter/hot
    /// receipt batch. The caller must publish this together, never separately.
    pub fn finish_verified(
        &self,
        actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        root: &ArchiveRoot,
        leaf: &ArchiveLeaf,
        index: &ImmutableObjectRef,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        let a = self.current_active(actor, anchor, clock)?;
        if a.root_commitment != root.commitment(limits)?
            || leaf.scope_id != self.scope_id
            || leaf.operation_id != a.operation_id
            || leaf.receipt_sha256 != a.receipt_sha256
            || leaf.object != *a.receipt.verified()?
            || leaf.offset != 0
            || leaf.length != leaf.object.size_bytes as u64
            || a.index
                .as_ref()
                .ok_or(CodecError::Inconsistent)?
                .verified()?
                != index
        {
            return Err(CodecError::Inconsistent);
        }
        let mut n = self.checked(limits.max_object_bytes)?;
        n.active = ArchiveActiveTransfer::Idle;
        n.checked(limits.max_object_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::super::index::{prepare_page, read_path};
    use super::*;
    use crate::command::AnchorReceipt;
    use crate::index::pages::{OriginalIndexReader, PathReadLimits, MAX_PAGE_BYTES};
    fn time(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn id(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn route(state: &ArchiveTransferState) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: state.cluster_incarnation.clone(),
            group_id: b"group".to_vec(),
            scope_id: state.scope_id.clone(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        }
    }
    fn provider() -> ProviderIdentity {
        ProviderIdentity {
            certificate_sha256: [11; 32],
            enrollment_revision: 1,
            enrollment_sha256: [12; 32],
            process_sha256: [13; 32],
        }
    }
    fn admit(
        state: &ArchiveTransferState,
        actor: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        kind: SlotKind,
        start: u64,
        at: u64,
    ) -> (ArchiveTransferState, ProviderAdmission) {
        let provider = provider();
        let sequence = state.active.receipt().unwrap().sequence;
        let claim_id = state
            .receipt_provider_claim_id(
                sequence,
                kind,
                id(start),
                &provider,
                limits().max_object_bytes,
            )
            .unwrap();
        let claim = ProviderAdmission {
            start_log: id(start),
            admitted_log: id(at),
            provider: provider.clone(),
            claim_id,
        };
        let next = state
            .admit_provider(
                actor,
                anchor,
                clock,
                sequence,
                kind,
                id(start),
                provider,
                claim_id,
                id(at),
                limits().max_object_bytes,
            )
            .unwrap();
        (next, claim)
    }
    fn limits() -> ArchiveLimits {
        ArchiveLimits {
            max_object_bytes: 1024 * 1024,
            max_receipt_payload: 32768,
            max_roster_anchors: 16,
            max_leaf_bytes: 8192,
        }
    }
    fn actor(n: i64) -> ArchiveAuthority {
        ArchiveAuthority {
            actor: ArchiveActor {
                execution_id: "archive-owner".into(),
                owner_id: format!("owner-{n}"),
                owner_incarnation: format!("inc-{n}"),
                fencing_token: n,
            },
            credential_sha256: [7; 32],
            scoped_role_sha256: [8; 32],
        }
    }
    fn anchor(actor: &ArchiveAuthority, expiry: i64) -> AnchorState {
        AnchorState {
            shuffle_sealed: false,
            publication_revision: None,
            anchor: AnchorReceipt {
                execution_id: actor.actor.execution_id.clone(),
                owner_id: actor.actor.owner_id.clone(),
                owner_incarnation: actor.actor.owner_incarnation.clone(),
                fencing_token: actor.actor.fencing_token,
                acquired_at: time(1),
                expires_at: time(expiry),
            },
            version: actor.actor.fencing_token,
            recovery_drain_state: 0,
            retired: false,
            query_tenant: None,
            coordinator_work: None,
            quality_parent: None,
        }
    }
    #[test]
    fn borrowed_quality_execution_is_not_an_archive_grant() {
        let authority = actor(2);
        let mut child = anchor(&authority, 30);
        authority.actor.require_current(&child, time(5)).unwrap();
        child.query_tenant = Some("tenant".into());
        child.quality_parent = Some(("parent".into(), 1));
        child.encode(1).unwrap();
        assert!(authority.actor.require_current(&child, time(5)).is_err());
    }
    fn target(state: &ArchiveTransferState, kind: SlotKind, bytes: &[u8]) -> ImmutableObjectTarget {
        ImmutableObjectTarget {
            provider: state.namespace.provider,
            scope_sha256: state.namespace.scope_sha256,
            object_key: state.next_key(kind).unwrap(),
            size_bytes: bytes.len() as i64,
            content_sha256: sha(bytes),
        }
    }
    fn ack(v: &ImmutableObjectTarget, version: &str) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: v.provider,
            scope_sha256: v.scope_sha256,
            object_key: v.object_key.clone(),
            version_id: version.into(),
            size_bytes: v.size_bytes,
            content_sha256: v.content_sha256,
        }
    }
    fn retained(object: &ImmutableObjectRef, observed: i64) -> FixedRetentionEvidence {
        FixedRetentionEvidence::from_provider_observation(
            object,
            time(observed),
            time(200),
            time(300),
            limits().max_object_bytes,
        )
        .unwrap()
    }
    fn initial() -> (ArchiveTransferState, ArchiveRoot, Vec<u8>) {
        let scope = crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec();
        let state = ArchiveTransferState {
            cluster_incarnation: b"cluster".to_vec(),
            scope_id: scope.clone(),
            namespace: ArchiveNamespace {
                provider: ObjectProvider::S3,
                scope_sha256: [1; 32],
                key_prefix: "archive/qualified".into(),
            },
            highwater: 0,
            active: ArchiveActiveTransfer::Idle,
        };
        let root = ArchiveRoot::empty(scope).unwrap();
        let raw =
            crate::execution::owner::fixture_bulk_capacity(b"op".to_vec(), [3; 32], 8, time(100))
                .encode(32768)
                .unwrap();
        (state, root, raw)
    }
    struct Empty;
    impl OriginalIndexReader for Empty {
        fn read_original(&mut self, _: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            panic!("explicit empty archive")
        }
    }
    #[test]
    fn exact_original_start_late_ack_recovery_and_index_finish() {
        let (state, root, raw) = initial();
        let a = actor(1);
        let aa = anchor(&a, 10);
        let b = actor(2);
        let bb = anchor(&b, 1000);
        let chunk_target = target(&state, SlotKind::Receipt, &raw);
        let state = state
            .begin(
                &route(&state),
                a.clone(),
                &aa,
                time(2),
                &root,
                &raw,
                chunk_target.clone(),
                id(9),
                limits(),
            )
            .unwrap();
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            10
        );
        assert!(state.require_applied(9, id(8)).is_err());
        let state = state
            .start(
                &a,
                &aa,
                time(3),
                SlotKind::Receipt,
                time(9),
                time(200),
                id(10),
                limits().max_object_bytes,
            )
            .unwrap();
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            9
        );
        assert!(state
            .start(
                &a,
                &aa,
                time(4),
                SlotKind::Receipt,
                time(9),
                time(200),
                id(11),
                limits().max_object_bytes
            )
            .is_err());
        assert!(state
            .confirm(
                &a,
                &aa,
                time(4),
                SlotKind::Receipt,
                &ack(&chunk_target, "v1"),
                sha(&raw),
                retained(&ack(&chunk_target, "v1"), 4),
                time(200),
                id(13),
                limits().max_object_bytes
            )
            .is_err());
        let unadmitted = state
            .claim_recovery(b.clone(), &bb, time(11), limits().max_object_bytes)
            .unwrap();
        let p = provider();
        let claim_id = unadmitted
            .receipt_provider_claim_id(1, SlotKind::Receipt, id(10), &p, limits().max_object_bytes)
            .unwrap();
        assert!(unadmitted
            .admit_provider(
                &b,
                &bb,
                time(11),
                1,
                SlotKind::Receipt,
                id(10),
                p,
                claim_id,
                id(11),
                limits().max_object_bytes
            )
            .is_err());
        let (state, claim) = admit(&state, &a, &aa, time(4), SlotKind::Receipt, 10, 11);
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            8
        );
        let state = state
            .claim_recovery(b.clone(), &bb, time(11), limits().max_object_bytes)
            .unwrap();
        assert!(state
            .start(
                &b,
                &bb,
                time(11),
                SlotKind::Receipt,
                time(50),
                time(200),
                id(12),
                limits().max_object_bytes
            )
            .is_err());
        let chunk = ack(&chunk_target, "v1");
        assert!(state
            .acknowledge(
                &b,
                SlotKind::Receipt,
                &claim,
                chunk.clone(),
                id(12),
                limits().max_object_bytes
            )
            .is_err());
        let mut transplant = a.clone();
        transplant.credential_sha256 = [9; 32];
        assert!(state
            .acknowledge(
                &transplant,
                SlotKind::Receipt,
                &claim,
                chunk.clone(),
                id(12),
                limits().max_object_bytes
            )
            .is_err());
        let state = state
            .acknowledge(
                &a,
                SlotKind::Receipt,
                &claim,
                chunk.clone(),
                id(12),
                limits().max_object_bytes,
            )
            .unwrap();
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            7
        );
        assert!(state
            .acknowledge(
                &a,
                SlotKind::Receipt,
                &claim,
                ack(&chunk_target, "v2"),
                id(12),
                limits().max_object_bytes
            )
            .is_err());
        assert!(state
            .confirm(
                &a,
                &aa,
                time(12),
                SlotKind::Receipt,
                &chunk,
                sha(&raw),
                retained(&chunk, 12),
                time(200),
                id(13),
                limits().max_object_bytes
            )
            .is_err());
        let state = state
            .confirm(
                &b,
                &bb,
                time(12),
                SlotKind::Receipt,
                &chunk,
                sha(&raw),
                retained(&chunk, 12),
                time(200),
                id(13),
                limits().max_object_bytes,
            )
            .unwrap();
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            6
        );
        let leaf = ArchiveLeaf {
            scope_id: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            operation_id: b"op".to_vec(),
            kind: ReceiptKind::ExecutionOwner,
            intent_sha256: [3; 32],
            absolute_deadline: time(100),
            applied_revision: 8,
            object: chunk,
            offset: 0,
            length: raw.len() as u64,
            receipt_sha256: sha(&raw),
        };
        let path = read_path(
            &root,
            &state,
            crate::root::directory::EXECUTION_OWNER_SCOPE,
            b"op",
            &mut Empty,
            limits(),
            PathReadLimits {
                max_page_reads: 1,
                max_total_bytes: MAX_PAGE_BYTES as u64,
            },
        )
        .unwrap();
        let page = prepare_page(&root, &path, &leaf, limits()).unwrap();
        let page_target = target(&state, SlotKind::Index, &page);
        let page_object = ack(&page_target, "index-v1");
        assert!(state
            .finish_verified(&b, &bb, time(12), &root, &leaf, &page_object, limits())
            .is_err());
        assert!(state
            .reserve_index(
                &b,
                &bb,
                time(12),
                &root,
                &path,
                &leaf,
                page_target.clone(),
                id(13),
                limits()
            )
            .is_err());
        let state = state
            .reserve_index(
                &b,
                &bb,
                time(12),
                &root,
                &path,
                &leaf,
                page_target,
                id(14),
                limits(),
            )
            .unwrap();
        assert!(state
            .require_applied(
                14,
                PersistedLogId {
                    node_id: 2,
                    ..id(14)
                }
            )
            .is_err());
        assert!(state
            .start(
                &b,
                &bb,
                time(13),
                SlotKind::Index,
                time(50),
                time(200),
                id(14),
                limits().max_object_bytes
            )
            .is_err());
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            5
        );
        let state = state
            .start(
                &b,
                &bb,
                time(13),
                SlotKind::Index,
                time(50),
                time(200),
                id(15),
                limits().max_object_bytes,
            )
            .unwrap();
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            4
        );
        let (state, index_claim) = admit(&state, &b, &bb, time(13), SlotKind::Index, 15, 16);
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            3
        );
        let state = state
            .acknowledge(
                &b,
                SlotKind::Index,
                &index_claim,
                page_object.clone(),
                id(17),
                limits().max_object_bytes,
            )
            .unwrap();
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            2
        );
        let state = state
            .confirm(
                &b,
                &bb,
                time(14),
                SlotKind::Index,
                &page_object,
                sha(&page),
                retained(&page_object, 14),
                time(200),
                id(18),
                limits().max_object_bytes,
            )
            .unwrap();
        assert_eq!(
            state
                .active
                .receipt()
                .unwrap()
                .remaining_log_controls()
                .unwrap(),
            1
        );
        let encoded = state.encode(18, limits().max_object_bytes).unwrap();
        assert_eq!(
            ArchiveTransferState::decode(&encoded, limits().max_object_bytes).unwrap(),
            (18, state.clone())
        );
        let finished = state
            .finish_verified(&b, &bb, time(14), &root, &leaf, &page_object, limits())
            .unwrap();
        assert!(finished.active.is_idle());
        assert_eq!(finished.highwater, 1);
        assert_ne!(
            finished.next_key(SlotKind::Receipt).unwrap(),
            chunk_target.object_key
        );
    }
    #[test]
    fn captured_recovery_custody_never_infers_unknown_start() {
        use super::super::{
            index::OriginalReadUse,
            roster::{CapturedArchiveMode, CapturedArchiveScope},
        };
        let (state, root, raw) = initial();
        let a = actor(1);
        let aa = anchor(&a, 1000);
        let target = target(&state, SlotKind::Receipt, &raw);
        let object = ack(&target, "exact-v1");
        let reserved = state
            .begin(
                &route(&state),
                a.clone(),
                &aa,
                time(2),
                &root,
                &raw,
                target,
                id(9),
                limits(),
            )
            .unwrap();
        let capture = |transfer: ArchiveTransferState| CapturedArchiveScope {
            route: crate::command::MetaScopeRoute {
                cluster_incarnation: transfer.cluster_incarnation.clone(),
                group_id: b"group".to_vec(),
                scope_id: transfer.scope_id.clone(),
                owner_epoch: 1,
                directory_revision: 1,
                authority_epoch: 1,
            },
            root: root.clone(),
            transfer,
            limits: limits(),
            mode: CapturedArchiveMode::KnownReceiptCustody,
            coverage: None,
            route_raw_sha256: [1; 32],
            root_raw_sha256: [2; 32],
            transfer_raw_sha256: [3; 32],
            budget_raw_sha256: [4; 32],
            policy_raw_sha256: [5; 32],
        };
        assert!(capture(reserved.clone())
            .known_custody_objects()
            .unwrap()
            .is_empty());
        let started = reserved
            .start(
                &a,
                &aa,
                time(3),
                SlotKind::Receipt,
                time(9),
                time(200),
                id(10),
                limits().max_object_bytes,
            )
            .unwrap();
        assert!(capture(started.clone()).known_custody_objects().is_err());
        let (started, claim) = admit(&started, &a, &aa, time(4), SlotKind::Receipt, 10, 11);
        assert!(capture(started.clone()).known_custody_objects().is_err());
        let acked = started
            .acknowledge(
                &a,
                SlotKind::Receipt,
                &claim,
                object.clone(),
                id(12),
                limits().max_object_bytes,
            )
            .unwrap();
        let selected = capture(acked.clone());
        assert_eq!(
            selected.known_custody_objects().unwrap(),
            vec![(SlotKind::Receipt, object.clone())]
        );
        let proof = retained(&object, 4);
        assert_eq!(
            selected
                .verify_custody_readback(
                    1,
                    SlotKind::Receipt,
                    &object,
                    &raw,
                    &proof,
                    time(200),
                    time(4)
                )
                .unwrap(),
            time(300)
        );
        assert!(selected
            .verify_custody_readback(
                1,
                SlotKind::Receipt,
                &object,
                &raw[..raw.len() - 1],
                &proof,
                time(200),
                time(4)
            )
            .is_err());
        assert!(selected
            .verify_custody_readback(
                1,
                SlotKind::Receipt,
                &object,
                &raw,
                &proof,
                time(301),
                time(4)
            )
            .is_err());
        assert!(selected
            .require_custody_target(
                2,
                SlotKind::Receipt,
                &object,
                OriginalReadUse::FixedRetention
            )
            .is_err());
        let mut foreign = object.clone();
        foreign.version_id = "other".into();
        assert!(selected
            .require_custody_target(
                1,
                SlotKind::Receipt,
                &foreign,
                OriginalReadUse::FixedRetention
            )
            .is_err());
        let confirmed = acked
            .confirm(
                &a,
                &aa,
                time(5),
                SlotKind::Receipt,
                &object,
                sha(&raw),
                retained(&object, 5),
                time(200),
                id(13),
                limits().max_object_bytes,
            )
            .unwrap();
        assert!(capture(confirmed)
            .verify_custody_readback(
                1,
                SlotKind::Receipt,
                &object,
                &raw,
                &proof,
                time(200),
                time(5)
            )
            .is_err());
    }
    #[test]
    fn explicit_recovery_requires_original_ack_current_higher_fence_and_fresh_exact_retention() {
        let (state, root, raw) = initial();
        let a = actor(1);
        let aa = anchor(&a, 10);
        let b = actor(2);
        let bb = anchor(&b, 1000);
        let target = target(&state, SlotKind::Receipt, &raw);
        let chunk = ack(&target, "v1");
        let state = state
            .begin(
                &route(&state),
                a.clone(),
                &aa,
                time(2),
                &root,
                &raw,
                target,
                id(9),
                limits(),
            )
            .unwrap();
        let state = state
            .start(
                &a,
                &aa,
                time(3),
                SlotKind::Receipt,
                time(9),
                time(200),
                id(10),
                limits().max_object_bytes,
            )
            .unwrap();
        let (state, claim) = admit(&state, &a, &aa, time(4), SlotKind::Receipt, 10, 11);
        let held = state
            .claim_recovery(b.clone(), &bb, time(11), limits().max_object_bytes)
            .unwrap();
        let mut scoped = b.clone();
        scoped.scoped_role_sha256 = [19; 32];
        assert!(held
            .handoff_recovery_role(&b, &scoped, &bb, time(11), limits().max_object_bytes)
            .is_err());
        let rebind = |state: &ArchiveTransferState,
                      prior: &ArchiveAuthority,
                      evidence: Option<&RecoveryVerifiedEvidence>| {
            state.rebind_recovery(
                &b,
                prior,
                &bb,
                time(13),
                time(12),
                1,
                &root,
                &raw,
                time(220),
                evidence,
                None,
                limits(),
            )
        };
        assert!(rebind(&held, &a, None).is_err());
        assert!(held
            .start(
                &b,
                &bb,
                time(12),
                SlotKind::Receipt,
                time(50),
                time(200),
                id(12),
                limits().max_object_bytes
            )
            .is_err());
        let acknowledged = held
            .acknowledge(
                &a,
                SlotKind::Receipt,
                &claim,
                chunk.clone(),
                id(12),
                limits().max_object_bytes,
            )
            .unwrap();
        assert_eq!(rebind(&acknowledged, &a, None).unwrap(), acknowledged);
        assert!(rebind(&acknowledged, &b, None).is_err());
        assert!(acknowledged
            .rebind_recovery(
                &b,
                &a,
                &bb,
                time(13),
                time(12),
                2,
                &root,
                &raw,
                time(220),
                None,
                None,
                limits()
            )
            .is_err());
        let verified = acknowledged
            .confirm(
                &b,
                &bb,
                time(12),
                SlotKind::Receipt,
                &chunk,
                sha(&raw),
                retained(&chunk, 12),
                time(200),
                id(13),
                limits().max_object_bytes,
            )
            .unwrap();
        let stale = RecoveryVerifiedEvidence {
            original: chunk.clone(),
            observed_sha256: sha(&raw),
            retention: retained(&chunk, 12),
        };
        assert!(rebind(&verified, &a, None).is_err());
        assert!(rebind(&verified, &a, Some(&stale)).is_err());
        let fresh = RecoveryVerifiedEvidence {
            retention: FixedRetentionEvidence::from_provider_observation(
                &chunk,
                time(13),
                time(220),
                time(300),
                limits().max_object_bytes,
            )
            .unwrap(),
            ..stale.clone()
        };
        let mut wrong = fresh.clone();
        wrong.original.version_id = "foreign".into();
        assert!(rebind(&verified, &a, Some(&wrong)).is_err());
        let rebound = rebind(&verified, &a, Some(&fresh)).unwrap();
        let active = rebound.active.receipt().unwrap();
        assert_eq!(active.actor, b);
        assert!(
            matches!(&active.receipt.phase,SlotPhase::Verified(starter,original,evidence) if starter==&a&&original==&chunk&&evidence==&fresh.retention)
        );
    }
    #[test]
    fn unknown_started_is_not_replayed_or_reused_and_foreign_actor_rejected() {
        let (state, root, raw) = initial();
        let a = actor(1);
        let aa = anchor(&a, 10);
        let target = target(&state, SlotKind::Receipt, &raw);
        let mut wrong = target.clone();
        wrong.object_key.push('x');
        assert!(state
            .begin(
                &route(&state),
                a.clone(),
                &aa,
                time(2),
                &root,
                &raw,
                wrong,
                id(9),
                limits()
            )
            .is_err());
        let state = state
            .begin(
                &route(&state),
                a.clone(),
                &aa,
                time(2),
                &root,
                &raw,
                target.clone(),
                id(9),
                limits(),
            )
            .unwrap();
        let state = state
            .start(
                &a,
                &aa,
                time(3),
                SlotKind::Receipt,
                time(9),
                time(200),
                id(10),
                limits().max_object_bytes,
            )
            .unwrap();
        assert!(state
            .begin(
                &route(&state),
                a.clone(),
                &aa,
                time(4),
                &root,
                &raw,
                target,
                id(9),
                limits()
            )
            .is_err());
        assert!(state.next_key(SlotKind::Receipt).is_err());
        let mut foreign = actor(2);
        foreign.actor.execution_id = "foreign".into();
        let foreign_anchor = anchor(&foreign, 100);
        assert!(state
            .claim_recovery(
                foreign,
                &foreign_anchor,
                time(11),
                limits().max_object_bytes
            )
            .is_err());
        let raw = state.encode(10, limits().max_object_bytes).unwrap();
        let recovered = ArchiveTransferState::decode(&raw, limits().max_object_bytes)
            .unwrap()
            .1;
        assert_eq!(recovered, state);
        assert!(matches!(
            &recovered.active.receipt().unwrap().receipt.phase,
            SlotPhase::Started(_)
        ));
    }
}

#[cfg(test)]
#[test]
fn original_receipt_active_owner_has_bounded_inline_storage() {
    assert!(std::mem::size_of::<ArchiveActiveTransfer>() <= 32);
    assert!(std::mem::size_of::<ArchiveTransferState>() <= 256);
}
