//! Typed original active SDK reservations and external checkpoint domain.
//! Model precursor only: selected original QueryJournal/elected worker,
//! current signed native producer/provider/observer and durable batch gates
//! must authorize every action before any actual SDK operation.
use crate::{
    command::{framed, read_frame, InstantValue},
    index::pages::{self as pages, DomainLeaf, NodeRef, OriginalPath, PageChange, MAX_PAGE_BYTES},
    index::{self as index, Hash, IndexDomain},
    managed::format::{self as format, ManagedFormat, ManagedFormatWrite},
    object::{
        self, ImmutableObjectRef, ImmutableObjectTarget, ImmutableRootRef, RootLimits, RootOwner,
        RootType,
    },
    storage::{CodecError, Cursor, PersistedLogId},
};
use sha2::{Digest, Sha256};
pub mod effects;
pub(super) const MAX_OBJECT_BYTES: u64 = i64::MAX as u64;
pub const MAX_ACTIVE_WINDOW_SLOTS: usize = 128;
pub const MAX_ACTIVE_WINDOW_BYTES: usize = 768 * 1024;
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nonzero(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn digest(domain: &[u8], bytes: &[u8]) -> Hash {
    let mut h = Sha256::new();
    h.update(domain);
    h.update(bytes);
    h.finalize().into()
}
fn later(a: PersistedLogId, b: PersistedLogId) -> bool {
    a.index < b.index && a.at_or_before(b)
}
fn uuid(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct NativeSlotId(pub [u8; 16]);
impl NativeSlotId {
    /// Provisional same-source global issuance; never use this codec alone as
    /// permission. Native slot namespace is disjoint from Paimon references.
    pub fn from_sequence(n: u64) -> Result<Self, CodecError> {
        if n == 0 {
            return Err(CodecError::Bounds);
        }
        let mut v = [0; 16];
        v[..8].copy_from_slice(&[b'P', b'A', b'N', b'G', b'S', b'L', 0x80, (n >> 62) as u8]);
        v[8..].copy_from_slice(&(n & ((1u64 << 62) - 1)).to_be_bytes());
        v[8] |= 0x80;
        Ok(Self(v))
    }
    pub fn sequence(self) -> Result<Option<u64>, CodecError> {
        if self.0[6] >> 4 == 4 && self.0[8] >> 6 == 2 {
            return Ok(None);
        }
        if self.0[..7] != [b'P', b'A', b'N', b'G', b'S', b'L', 0x80]
            || self.0[7] > 3
            || self.0[8] >> 6 != 2
        {
            return Err(CodecError::Inconsistent);
        }
        let mut low: [u8; 8] = self.0[8..].try_into().map_err(|_| CodecError::Truncated)?;
        low[0] &= 0x3f;
        let n = (u64::from(self.0[7]) << 62) | u64::from_be_bytes(low);
        if Self::from_sequence(n)? != self {
            return Err(CodecError::NonCanonical);
        }
        Ok(Some(n))
    }
    fn append(self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.sequence()?;
        p.extend(self.0);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self(uuid(r)?);
        v.sequence()?;
        Ok(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeSlotKind {
    IcebergOriginal,
    PaimonOrdinary,
    CheckpointPage,
    GlobalNamePage,
    IcebergMembershipArchive,
}
impl NativeSlotKind {
    fn tag(self) -> u8 {
        match self {
            Self::IcebergOriginal => 1,
            Self::PaimonOrdinary => 2,
            Self::CheckpointPage => 3,
            Self::GlobalNamePage => 4,
            Self::IcebergMembershipArchive => 5,
        }
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::IcebergOriginal),
            2 => Ok(Self::PaimonOrdinary),
            3 => Ok(Self::CheckpointPage),
            4 => Ok(Self::GlobalNamePage),
            5 => Ok(Self::IcebergMembershipArchive),
            _ => Err(CodecError::Kind),
        }
    }
    pub fn is_private_page(self) -> bool {
        matches!(self, Self::CheckpointPage | Self::GlobalNamePage)
    }
    pub fn is_private_proof(self) -> bool {
        self.is_private_page() || self == Self::IcebergMembershipArchive
    }
    fn original_kind_for_key(write: &ManagedFormatWrite, key: &str) -> Result<Self, CodecError> {
        object::require_object_key(key)?;
        let (_, _, prefix) = format::canonical_root(&write.identity.table_root)?;
        let relative = key
            .strip_prefix(prefix)
            .and_then(|r| r.strip_prefix('/'))
            .filter(|r| !r.is_empty())
            .ok_or(CodecError::Inconsistent)?;
        if relative.starts_with("_pangrova/") {
            return Err(CodecError::Inconsistent);
        }
        match write.format {
            ManagedFormat::Iceberg => Ok(Self::IcebergOriginal),
            ManagedFormat::Paimon => {
                let first = relative.split('/').next().ok_or(CodecError::Inconsistent)?;
                if [
                    "snapshot",
                    "tag",
                    "branch",
                    "changelog",
                    "statistics",
                    "index",
                ]
                .contains(&first)
                    || relative.ends_with("/LATEST")
                    || relative.ends_with("/EARLIEST")
                {
                    return Err(CodecError::Inconsistent);
                }
                Ok(Self::PaimonOrdinary)
            }
        }
    }
    pub(super) fn require_target(
        self,
        write: &ManagedFormatWrite,
        target: &ImmutableObjectTarget,
    ) -> Result<(), CodecError> {
        target.validate_native_slot(MAX_OBJECT_BYTES)?;
        if target.size_bytes == 0 && target.content_sha256 != <[u8; 32]>::from(Sha256::digest([])) {
            return Err(CodecError::Checksum);
        }
        match self {
            Self::IcebergOriginal | Self::PaimonOrdinary => {
                let (provider, _, _) = format::canonical_root(&write.identity.table_root)?;
                if provider != target.provider
                    || target.scope_sha256 != write.identity.storage_namespace_sha256
                    || Self::original_kind_for_key(write, &target.object_key)? != self
                {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
            Self::IcebergMembershipArchive => {
                let ns=&write.proof_namespace;
                let (provider,_,_)=format::canonical_root(&ns.root_uri)?;
                if write.format!=ManagedFormat::Iceberg || target.provider!=provider
                        || target.scope_sha256!=ns.provider_scope_sha256 || target.size_bytes<=0
                        || target.size_bytes as u64>format::MAX_NATIVE_MEMBERSHIP_BYTES
                        || target.object_key!=ns.membership_key(&write.identity,write.format,write.fingerprint)? {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
            Self::GlobalNamePage => {
                write.proof_namespace.require_disjoint(&write.identity)?;
                let (provider, _, prefix) =
                    format::canonical_root(&write.proof_namespace.root_uri)?;
                if target.provider != provider
                    || target.scope_sha256 != write.proof_namespace.provider_scope_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                let relative = target
                    .object_key
                    .strip_prefix(prefix)
                    .and_then(|r| r.strip_prefix("/native-name-custody/"))
                    .ok_or(CodecError::Inconsistent)?;
                let (domain, rest) = relative.split_once('/').ok_or(CodecError::Inconsistent)?;
                if domain.len() != 64
                    || !domain
                        .bytes()
                        .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
                {
                    return Err(CodecError::NonCanonical);
                }
                let (n, name) = rest.split_once('/').ok_or(CodecError::Inconsistent)?;
                let seq = n.parse::<u64>().map_err(|_| CodecError::NonCanonical)?;
                if seq == 0
                    || n != seq.to_string()
                    || target.size_bytes <= 0
                    || target.size_bytes as u64 > MAX_PAGE_BYTES as u64
                    || name
                        != format!(
                            "{}.bin",
                            crate::source::publication::hex(&target.content_sha256)
                        )
                {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
            Self::CheckpointPage => {
                write.proof_namespace.require_disjoint(&write.identity)?;
                let (provider, _, prefix) =
                    format::canonical_root(&write.proof_namespace.root_uri)?;
                if target.provider != provider
                    || target.scope_sha256 != write.proof_namespace.provider_scope_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                let relative = target
                    .object_key
                    .strip_prefix(prefix)
                    .and_then(|r| r.strip_prefix('/'))
                    .ok_or(CodecError::Inconsistent)?;
                let p = format!(
                    "slots/{}/{}/",
                    crate::source::publication::hex(&write.identity.stable_identity(write.format)?),
                    crate::source::publication::hex(&write.fingerprint)
                );
                let rest = relative.strip_prefix(&p).ok_or(CodecError::Inconsistent)?;
                let (n, name) = rest.split_once('/').ok_or(CodecError::Inconsistent)?;
                let seq = n.parse::<u64>().map_err(|_| CodecError::NonCanonical)?;
                if seq == 0
                    || n != seq.to_string()
                    || target.size_bytes <= 0
                    || target.size_bytes as u64 > MAX_PAGE_BYTES as u64
                    || name
                        != format!(
                            "{}.bin",
                            crate::source::publication::hex(&target.content_sha256)
                        )
                {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotPlan {
    pub reservation: NativeSlotId,
    pub ordinal: u64,
    pub write_sha256: Hash,
    pub kind: NativeSlotKind,
    pub target: ImmutableObjectTarget,
}
impl NativeSlotPlan {
    fn require_write(&self, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        if self.write_sha256 != write.commitment()?
            || !self.kind.is_private_proof() && self.ordinal > write.format.max_members()
        {
            return Err(CodecError::Inconsistent);
        }
        self.kind.require_target(write, &self.target)
    }
    fn append_structural(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nonzero(&self.write_sha256)?;
        if self.ordinal == 0 {
            return Err(CodecError::Inconsistent);
        }
        self.target.validate_native_slot(MAX_OBJECT_BYTES)?;
        if self.target.size_bytes == 0
            && self.target.content_sha256 != <[u8; 32]>::from(Sha256::digest([]))
        {
            return Err(CodecError::Checksum);
        }
        if self.kind.is_private_page() {
            let seq = self
                .target
                .object_key
                .rsplit('/')
                .nth(1)
                .ok_or(CodecError::Inconsistent)?
                .parse::<u64>()
                .map_err(|_| CodecError::Inconsistent)?;
            if self.reservation.sequence()? != Some(seq)
                || self.target.size_bytes <= 0
                || self.target.size_bytes as u64 > MAX_PAGE_BYTES as u64
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.kind==NativeSlotKind::IcebergMembershipArchive
                && (self.reservation.sequence()?.is_none() || self.target.size_bytes<=0
                    || self.target.size_bytes as u64>format::MAX_NATIVE_MEMBERSHIP_BYTES) {
            return Err(CodecError::Inconsistent);
        }
        self.reservation.append(p)?;
        p.extend(self.ordinal.to_be_bytes());
        p.extend(self.write_sha256);
        p.push(self.kind.tag());
        self.target.append_native_slot(p, MAX_OBJECT_BYTES)
    }
    fn append(&self, p: &mut Vec<u8>, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        self.require_write(write)?;
        self.append_structural(p)
    }
    fn read_structural(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            reservation: NativeSlotId::read(r)?,
            ordinal: r.u64()?,
            write_sha256: hash(r)?,
            kind: NativeSlotKind::read(r)?,
            target: ImmutableObjectTarget::read_native_slot(r, MAX_OBJECT_BYTES)?,
        };
        v.append_structural(&mut Vec::new())?;
        Ok(v)
    }
    fn structural_commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append_structural(&mut p)?;
        Ok(digest(b"PANGROVA-META-NATIVE-ORIGINAL-SLOT-V17\0", &p))
    }
    pub fn commitment(&self, write: &ManagedFormatWrite) -> Result<Hash, CodecError> {
        self.require_write(write)?;
        self.structural_commitment()
    }
    pub(super) fn require_original_structural(&self, original: &ImmutableObjectRef) -> Result<(), CodecError> {
        self.append_structural(&mut Vec::new())?;
        original.validate_native_slot(MAX_OBJECT_BYTES)?;
        if original.provider != self.target.provider
            || original.scope_sha256 != self.target.scope_sha256
            || original.object_key != self.target.object_key
            || original.size_bytes != self.target.size_bytes
            || original.content_sha256 != self.target.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotActor {
    pub certificate_sha256: Hash,
    pub permanent_process_sha256: Hash,
    pub enrollment_revision: u64,
}
impl NativeSlotActor {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nonzero(&self.certificate_sha256)?;
        nonzero(&self.permanent_process_sha256)?;
        if self.enrollment_revision == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate_sha256);
        p.extend(self.permanent_process_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            certificate_sha256: hash(r)?,
            permanent_process_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotStart {
    pub actor: NativeSlotActor,
    pub at: PersistedLogId,
    pub deadline: InstantValue,
}
impl NativeSlotStart {
    fn require_write_owner(&self, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        if self.actor.certificate_sha256 != write.owner.coordinator_certificate_sha256
            || self.actor.enrollment_revision != write.owner.coordinator_enrollment_revision
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.actor.append(p)?;
        if self.at.index == 0 || self.actor.enrollment_revision > self.at.index {
            return Err(CodecError::Inconsistent);
        }
        self.at.append_payload(p);
        self.deadline.validate()?;
        self.deadline.append(p);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            actor: NativeSlotActor::read(r)?,
            at: PersistedLogId::read_payload(r)?,
            deadline: InstantValue::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn structural_claim(
        &self,
        plan: &NativeSlotPlan,
        provider: &NativeSlotActor,
    ) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        p.extend(plan.structural_commitment()?);
        self.append(&mut p)?;
        provider.append(&mut p)?;
        Ok(digest(b"PANGROVA-META-NATIVE-SLOT-ONCE-V17\0", &p))
    }
    pub fn claim(
        &self,
        write: &ManagedFormatWrite,
        plan: &NativeSlotPlan,
        provider: &NativeSlotActor,
    ) -> Result<Hash, CodecError> {
        self.require_write_owner(write)?;
        plan.require_write(write)?;
        self.structural_claim(plan, provider)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotAdmission {
    pub start: NativeSlotStart,
    pub provider: NativeSlotActor,
    pub at: PersistedLogId,
    pub claim_sha256: Hash,
}
impl NativeSlotAdmission {
    fn append_structural(&self, p: &mut Vec<u8>, plan: &NativeSlotPlan) -> Result<(), CodecError> {
        if !later(self.start.at, self.at)
            || self.provider.enrollment_revision > self.at.index
            || self.claim_sha256 != self.start.structural_claim(plan, &self.provider)?
        {
            return Err(CodecError::Inconsistent);
        }
        self.start.append(p)?;
        self.provider.append(p)?;
        self.at.append_payload(p);
        p.extend(self.claim_sha256);
        Ok(())
    }
    fn read_structural(r: &mut Cursor<'_>, plan: &NativeSlotPlan) -> Result<Self, CodecError> {
        let v = Self {
            start: NativeSlotStart::read(r)?,
            provider: NativeSlotActor::read(r)?,
            at: PersistedLogId::read_payload(r)?,
            claim_sha256: hash(r)?,
        };
        v.append_structural(&mut Vec::new(), plan)?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotAck {
    pub admission: NativeSlotAdmission,
    pub original: ImmutableObjectRef,
    pub at: PersistedLogId,
}
impl NativeSlotAck {
    fn append_structural(&self, p: &mut Vec<u8>, plan: &NativeSlotPlan) -> Result<(), CodecError> {
        if !later(self.admission.at, self.at) {
            return Err(CodecError::Inconsistent);
        }
        self.admission.append_structural(p, plan)?;
        plan.require_original_structural(&self.original)?;
        self.original.append_native_slot(p, MAX_OBJECT_BYTES)?;
        self.at.append_payload(p);
        Ok(())
    }
    fn read_structural(r: &mut Cursor<'_>, plan: &NativeSlotPlan) -> Result<Self, CodecError> {
        let v = Self {
            admission: NativeSlotAdmission::read_structural(r, plan)?,
            original: ImmutableObjectRef::read_native_slot(r, MAX_OBJECT_BYTES)?,
            at: PersistedLogId::read_payload(r)?,
        };
        v.append_structural(&mut Vec::new(), plan)?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotVerified {
    pub ack: NativeSlotAck,
    pub observer: NativeSlotActor,
    pub at: PersistedLogId,
    pub independent_read_sha256: Hash,
}
impl NativeSlotVerified {
    fn append_structural(&self, p: &mut Vec<u8>, plan: &NativeSlotPlan) -> Result<(), CodecError> {
        if !later(self.ack.at, self.at)
            || self.observer.enrollment_revision > self.at.index
            || self.observer.certificate_sha256 == self.ack.admission.start.actor.certificate_sha256
            || self.observer.permanent_process_sha256
                == self.ack.admission.start.actor.permanent_process_sha256
            || self.observer.certificate_sha256 == self.ack.admission.provider.certificate_sha256
            || self.observer.permanent_process_sha256
                == self.ack.admission.provider.permanent_process_sha256
            || self.independent_read_sha256 != plan.target.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        self.ack.append_structural(p, plan)?;
        self.observer.append(p)?;
        self.at.append_payload(p);
        p.extend(self.independent_read_sha256);
        Ok(())
    }
    fn read_structural(r: &mut Cursor<'_>, plan: &NativeSlotPlan) -> Result<Self, CodecError> {
        let v = Self {
            ack: NativeSlotAck::read_structural(r, plan)?,
            observer: NativeSlotActor::read(r)?,
            at: PersistedLogId::read_payload(r)?,
            independent_read_sha256: hash(r)?,
        };
        v.append_structural(&mut Vec::new(), plan)?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeSlotPhase {
    Reserved,
    Started(NativeSlotStart),
    Admitted(NativeSlotAdmission),
    Acknowledged(NativeSlotAck),
    Verified(NativeSlotVerified),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlot {
    pub plan: NativeSlotPlan,
    pub reserved_at: PersistedLogId,
    pub phase: NativeSlotPhase,
}
impl NativeSlot {
    pub fn reserve(
        write: &ManagedFormatWrite,
        plan: NativeSlotPlan,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if at.index == 0 || plan.reservation.sequence()?.is_none() {
            return Err(CodecError::Inconsistent);
        }
        plan.append(&mut Vec::new(), write)?;
        Ok(Self {
            plan,
            reserved_at: at,
            phase: NativeSlotPhase::Reserved,
        })
    }
    /// The canonical structural parser can reconstruct only typed evidence;
    /// never grants permission. Every selected journal/read/restore calls
    /// require_selected_write, including both original and global page slots.
    pub(crate) fn require_selected_write(
        &self,
        write: &ManagedFormatWrite,
    ) -> Result<(), CodecError> {
        self.plan.require_write(write)?;
        match &self.phase {
            NativeSlotPhase::Reserved => {}
            NativeSlotPhase::Started(v) => v.require_write_owner(write)?,
            NativeSlotPhase::Admitted(v) => v.start.require_write_owner(write)?,
            NativeSlotPhase::Acknowledged(v) => v.admission.start.require_write_owner(write)?,
            NativeSlotPhase::Verified(v) => v.ack.admission.start.require_write_owner(write)?,
        }
        Ok(())
    }
    pub fn append(&self, p: &mut Vec<u8>, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        self.require_selected_write(write)?;
        self.append_structural(p)
    }
    pub(crate) fn append_structural(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.plan.append_structural(p)?;
        if self.reserved_at.index == 0 {
            return Err(CodecError::Inconsistent);
        }
        self.reserved_at.append_payload(p);
        match &self.phase {
            NativeSlotPhase::Reserved => p.push(1),
            NativeSlotPhase::Started(v) => {
                if !later(self.reserved_at, v.at) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                v.append(p)?;
            }
            NativeSlotPhase::Admitted(v) => {
                if !later(self.reserved_at, v.start.at) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                v.append_structural(p, &self.plan)?;
            }
            NativeSlotPhase::Acknowledged(v) => {
                if !later(self.reserved_at, v.admission.start.at) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(4);
                v.append_structural(p, &self.plan)?;
            }
            NativeSlotPhase::Verified(v) => {
                if !later(self.reserved_at, v.ack.admission.start.at) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                v.append_structural(p, &self.plan)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read_structural(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let plan = NativeSlotPlan::read_structural(r)?;
        let reserved_at = PersistedLogId::read_payload(r)?;
        let phase = match r.u8()? {
            1 => NativeSlotPhase::Reserved,
            2 => NativeSlotPhase::Started(NativeSlotStart::read(r)?),
            3 => NativeSlotPhase::Admitted(NativeSlotAdmission::read_structural(r, &plan)?),
            4 => NativeSlotPhase::Acknowledged(NativeSlotAck::read_structural(r, &plan)?),
            5 => NativeSlotPhase::Verified(NativeSlotVerified::read_structural(r, &plan)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            plan,
            reserved_at,
            phase,
        };
        v.append_structural(&mut Vec::new())?;
        Ok(v)
    }
    pub(crate) fn read(r: &mut Cursor<'_>, write: &ManagedFormatWrite) -> Result<Self, CodecError> {
        let v = Self::read_structural(r)?;
        v.require_selected_write(write)?;
        Ok(v)
    }
    pub fn commitment(&self, write: &ManagedFormatWrite) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p, write)?;
        Ok(digest(b"PANGROVA-META-NATIVE-SLOT-STATE-V17\0", &p))
    }
    pub fn start(
        &self,
        write: &ManagedFormatWrite,
        actor: NativeSlotActor,
        at: PersistedLogId,
        now: InstantValue,
        deadline: InstantValue,
    ) -> Result<Self, CodecError> {
        now.validate()?;
        if !matches!(self.phase, NativeSlotPhase::Reserved)
            || now >= deadline
            || now.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            phase: NativeSlotPhase::Started(NativeSlotStart {
                actor,
                at,
                deadline,
            }),
            ..self.clone()
        };
        v.append(&mut Vec::new(), write)?;
        Ok(v)
    }
    pub fn admit(
        &self,
        write: &ManagedFormatWrite,
        expected_start: PersistedLogId,
        provider: NativeSlotActor,
        claim_sha256: Hash,
        at: PersistedLogId,
        now: InstantValue,
    ) -> Result<Self, CodecError> {
        let NativeSlotPhase::Started(start) = &self.phase else {
            return Err(CodecError::Inconsistent);
        };
        now.validate()?;
        if start.at != expected_start || now >= start.deadline || now.nano % 1000 != 0 {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            phase: NativeSlotPhase::Admitted(NativeSlotAdmission {
                start: start.clone(),
                provider,
                claim_sha256,
                at,
            }),
            ..self.clone()
        };
        v.append(&mut Vec::new(), write)?;
        Ok(v)
    }
    pub fn acknowledge(
        &self,
        write: &ManagedFormatWrite,
        admission: &NativeSlotAdmission,
        provider: &NativeSlotActor,
        original: ImmutableObjectRef,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let NativeSlotPhase::Admitted(selected) = &self.phase else {
            return Err(CodecError::Inconsistent);
        };
        if selected != admission || &selected.provider != provider {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            phase: NativeSlotPhase::Acknowledged(NativeSlotAck {
                admission: selected.clone(),
                original,
                at,
            }),
            ..self.clone()
        };
        v.append(&mut Vec::new(), write)?;
        Ok(v)
    }
    pub fn verify(
        &self,
        write: &ManagedFormatWrite,
        ack: &NativeSlotAck,
        original: &ImmutableObjectRef,
        observer: NativeSlotActor,
        digest: Hash,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let NativeSlotPhase::Acknowledged(selected) = &self.phase else {
            return Err(CodecError::Inconsistent);
        };
        if selected != ack || &selected.original != original {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            phase: NativeSlotPhase::Verified(NativeSlotVerified {
                ack: selected.clone(),
                observer,
                at,
                independent_read_sha256: digest,
            }),
            ..self.clone()
        };
        v.append(&mut Vec::new(), write)?;
        Ok(v)
    }
    pub fn current_applied(&self) -> PersistedLogId {
        match &self.phase {
            NativeSlotPhase::Reserved => self.reserved_at,
            NativeSlotPhase::Started(v) => v.at,
            NativeSlotPhase::Admitted(v) => v.at,
            NativeSlotPhase::Acknowledged(v) => v.at,
            NativeSlotPhase::Verified(v) => v.at,
        }
    }
    pub fn require_transition(
        &self,
        next: &Self,
        write: &ManagedFormatWrite,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new(), write)?;
        next.append(&mut Vec::new(), write)?;
        if self.plan != next.plan || self.reserved_at != next.reserved_at {
            return Err(CodecError::Inconsistent);
        }
        let lawful = match (&self.phase, &next.phase) {
            (NativeSlotPhase::Reserved, NativeSlotPhase::Started(_)) => true,
            (NativeSlotPhase::Started(a), NativeSlotPhase::Admitted(b)) => a == &b.start,
            (NativeSlotPhase::Admitted(a), NativeSlotPhase::Acknowledged(b)) => a == &b.admission,
            (NativeSlotPhase::Acknowledged(a), NativeSlotPhase::Verified(b)) => a == &b.ack,
            _ => false,
        };
        if !lawful {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_verified(
        &self,
        write: &ManagedFormatWrite,
    ) -> Result<&NativeSlotVerified, CodecError> {
        self.append(&mut Vec::new(), write)?;
        let NativeSlotPhase::Verified(v) = &self.phase else {
            return Err(CodecError::Inconsistent);
        };
        Ok(v)
    }
}

/// The one external original verified-slot index. Primary slot leaf is the
/// original complete immutable receipt; a second typed target leaf is only
/// its derived uniqueness index inside the SAME root. Neither authorizes
/// writes. The authoritative journal compare and actual provider proof do.
pub struct NativeSlotDomain<'a> {
    pub write: &'a ManagedFormatWrite,
}
#[derive(Clone, Debug, Eq, PartialEq)]
enum SlotIndexIdentity {
    Primary(NativeSlotId),
    Target(String),
}
impl NativeSlotDomain<'_> {
    fn identity(&self, id: SlotIndexIdentity) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        p.extend(self.write.commitment()?);
        match id {
            SlotIndexIdentity::Primary(v) => {
                p.push(1);
                v.append(&mut p)?;
            }
            SlotIndexIdentity::Target(v) => {
                NativeSlotKind::original_kind_for_key(self.write, &v)?;
                p.push(2);
                framed(&mut p, v.as_bytes())?;
            }
        }
        Ok(p)
    }
    fn parse_identity(&self, bytes: &[u8]) -> Result<SlotIndexIdentity, CodecError> {
        let mut r = Cursor::new(bytes);
        if hash(&mut r)? != self.write.commitment()? {
            return Err(CodecError::Inconsistent);
        }
        let v = match r.u8()? {
            1 => SlotIndexIdentity::Primary(NativeSlotId::read(&mut r)?),
            2 => SlotIndexIdentity::Target(
                String::from_utf8(read_frame(&mut r, 1024)?).map_err(|_| CodecError::Utf8)?,
            ),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if self.identity(v.clone())? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn primary_identity(&self, id: NativeSlotId) -> Result<Vec<u8>, CodecError> {
        self.identity(SlotIndexIdentity::Primary(id))
    }
    pub fn target_identity(&self, key: &str) -> Result<Vec<u8>, CodecError> {
        self.identity(SlotIndexIdentity::Target(key.into()))
    }
    fn verified_body(&self, slot: &NativeSlot) -> Result<Vec<u8>, CodecError> {
        slot.require_verified(self.write)?;
        if slot.plan.kind.is_private_proof() {
            return Err(CodecError::Kind);
        }
        let mut p = Vec::new();
        slot.append(&mut p, self.write)?;
        Ok(p)
    }
    fn target_body(&self, slot: &NativeSlot) -> Result<Vec<u8>, CodecError> {
        slot.require_verified(self.write)?;
        let mut p = Vec::new();
        slot.plan.reservation.append(&mut p)?;
        p.extend(slot.commitment(self.write)?);
        framed(&mut p, slot.plan.target.object_key.as_bytes())?;
        Ok(p)
    }
    pub fn decode_primary(&self, identity: &[u8], body: &[u8]) -> Result<NativeSlot, CodecError> {
        let SlotIndexIdentity::Primary(reservation) = self.parse_identity(identity)? else {
            return Err(CodecError::Kind);
        };
        let mut r = Cursor::new(body);
        let v = NativeSlot::read(&mut r, self.write)?;
        r.finish()?;
        if v.plan.reservation != reservation || self.verified_body(&v)? != body {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn require_target_pair(
        &self,
        identity: &[u8],
        body: &[u8],
        slot: &NativeSlot,
    ) -> Result<(), CodecError> {
        if identity != self.target_identity(&slot.plan.target.object_key)?
            || body != self.target_body(slot)?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
impl DomainLeaf for NativeSlotDomain<'_> {
    const DOMAIN: IndexDomain = IndexDomain::NativeFormatSlots;
    fn max_page_bytes(&self) -> usize {
        MAX_PAGE_BYTES
    }
    fn permits_empty_pivot(&self) -> bool {
        false
    }
    fn require_object(&self, obj: &ImmutableObjectRef) -> Result<(), CodecError> {
        NativeSlotKind::CheckpointPage.require_target(
            self.write,
            &ImmutableObjectTarget {
                provider: obj.provider,
                scope_sha256: obj.scope_sha256,
                object_key: obj.object_key.clone(),
                size_bytes: obj.size_bytes,
                content_sha256: obj.content_sha256,
            },
        )
    }
    fn require_identity(&self, id: &[u8]) -> Result<(), CodecError> {
        self.parse_identity(id)?;
        Ok(())
    }
    fn require_body(&self, id: &[u8], body: &[u8]) -> Result<(), CodecError> {
        match self.parse_identity(id)? {
            SlotIndexIdentity::Primary(_) => {
                self.decode_primary(id, body)?;
            }
            SlotIndexIdentity::Target(key) => {
                let mut r = Cursor::new(body);
                NativeSlotId::read(&mut r)?;
                nonzero(&hash(&mut r)?)?;
                let target =
                    String::from_utf8(read_frame(&mut r, 1024)?).map_err(|_| CodecError::Utf8)?;
                r.finish()?;
                if target != key {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotCheckpoint {
    pub original_verified_count: u64,
    pub original_verified_bytes: u64,
    pub issued_highwater: u64,
    pub first_reserved_at: Option<PersistedLogId>,
    pub completed_at: Option<PersistedLogId>,
    pub root: Option<ImmutableRootRef>,
}
impl NativeSlotCheckpoint {
    pub fn empty() -> Self {
        Self {
            original_verified_count: 0,
            original_verified_bytes: 0,
            issued_highwater: 0,
            first_reserved_at: None,
            completed_at: None,
            root: None,
        }
    }
    fn limits(write: &ManagedFormatWrite) -> RootLimits {
        RootLimits {
            max_object_bytes: MAX_PAGE_BYTES as u64,
            max_member_count: write.format.max_members(),
            activated_features: format::MANAGED_SOURCE_FEATURES,
        }
    }
    pub fn node(&self, write: &ManagedFormatWrite) -> Result<Option<NodeRef>, CodecError> {
        if self.original_verified_count > write.format.max_members()
            || self.original_verified_count == 0
                && (self.original_verified_bytes != 0
                    || self.issued_highwater != 0
                    || self.first_reserved_at.is_some()
                    || self.completed_at.is_some()
                    || self.root.is_some())
            || self.original_verified_count > 0
                && (self.root.is_none()
                    || self.issued_highwater == 0
                    || self.first_reserved_at.is_none_or(|first| {
                        first.index == 0 || self.completed_at.is_none_or(|last| !later(first, last))
                    }))
        {
            return Err(CodecError::Inconsistent);
        }
        let Some(root) = &self.root else {
            return Ok(None);
        };
        root.encode(Self::limits(write))?;
        let owner = RootOwner::ManagedFormat {
            scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            format: write.format.tag(),
            stable_table_sha256: write.identity.stable_identity(write.format)?,
        };
        if root.root_type != RootType::NativeFormatSlotRoster
            || root.owner != owner
            || root.member_count != self.original_verified_count
            || root.accepted_source_sha256 != write.fingerprint
            || root.ancestor_sha256.is_some()
            || root.required_features != format::MANAGED_SOURCE_FEATURES
        {
            return Err(CodecError::Inconsistent);
        }
        let d = NativeSlotDomain { write };
        d.require_object(&root.object)?;
        let seq = root
            .object
            .object_key
            .rsplit('/')
            .nth(1)
            .ok_or(CodecError::Inconsistent)?
            .parse::<u64>()
            .map_err(|_| CodecError::Inconsistent)?;
        if seq > self.issued_highwater {
            return Err(CodecError::Inconsistent);
        }
        let node = NodeRef {
            object: root.object.clone(),
            height: index::DEPTH as u16,
            tree_sha256: root.semantic_root_sha256,
        };
        node.require(IndexDomain::NativeFormatSlots, index::DEPTH)?;
        Ok(Some(node))
    }
    pub fn append(&self, p: &mut Vec<u8>, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        self.node(write)?;
        p.extend(self.original_verified_count.to_be_bytes());
        p.extend(self.original_verified_bytes.to_be_bytes());
        p.extend(self.issued_highwater.to_be_bytes());
        match self.first_reserved_at {
            None => p.push(0),
            Some(at) => {
                p.push(1);
                at.append_payload(p);
            }
        }
        match self.completed_at {
            None => p.push(0),
            Some(at) => {
                p.push(1);
                at.append_payload(p);
            }
        }
        match &self.root {
            None => p.push(0),
            Some(root) => {
                p.push(1);
                let body = root.encode(Self::limits(write))?;
                framed(p, &body)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, write: &ManagedFormatWrite) -> Result<Self, CodecError> {
        let v = Self {
            original_verified_count: r.u64()?,
            original_verified_bytes: r.u64()?,
            issued_highwater: r.u64()?,
            first_reserved_at: match r.u8()? {
                0 => None,
                1 => Some(PersistedLogId::read_payload(r)?),
                _ => return Err(CodecError::Kind),
            },
            completed_at: match r.u8()? {
                0 => None,
                1 => Some(PersistedLogId::read_payload(r)?),
                _ => return Err(CodecError::Kind),
            },
            root: match r.u8()? {
                0 => None,
                1 => Some(ImmutableRootRef::decode(
                    &read_frame(r, MAX_PAGE_BYTES.min(u16::MAX as usize))?,
                    Self::limits(write),
                )?),
                _ => return Err(CodecError::Kind),
            },
        };
        v.node(write)?;
        Ok(v)
    }
    pub fn commitment(&self, write: &ManagedFormatWrite) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p, write)?;
        Ok(digest(b"PANGROVA-META-NATIVE-SLOT-CHECKPOINT-V17\0", &p))
    }
    /// Logical exact absence under selected current checkpoint. Authoritative
    /// caller must also establish the real original bounded physical read.
    pub fn require_absent(
        &self,
        write: &ManagedFormatWrite,
        plan: &NativeSlotPlan,
        primary: &OriginalPath,
        target: &OriginalPath,
    ) -> Result<(), CodecError> {
        let d = NativeSlotDomain { write };
        let root = self.node(write)?;
        if primary.root() != root.as_ref()
            || target.root() != root.as_ref()
            || primary.identity() != d.primary_identity(plan.reservation)?
            || target.identity() != d.target_identity(&plan.target.object_key)?
            || primary.body().is_some()
            || target.body().is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        primary.proof(&d)?;
        target.proof(&d)?;
        Ok(())
    }
}
/// Active transient original SDK slot window; no historical per-file Meta
/// row. Max active bytes conservatively includes every future original ACK,
/// actor and provider version. Total original inventory is format maximum,
/// not this window size; external checkpoint advances across windows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotWindow {
    pub maximum_slots: u16,
    pub maximum_bytes: u64,
    pub checkpoint: NativeSlotCheckpoint,
    pub active: Vec<NativeSlot>,
    pub reserved_phase_bytes: u64,
}
impl NativeSlotWindow {
    pub fn new(maximum_slots: u16, maximum_bytes: u64) -> Result<Self, CodecError> {
        if maximum_slots == 0
            || usize::from(maximum_slots) > MAX_ACTIVE_WINDOW_SLOTS
            || maximum_bytes == 0
            || maximum_bytes > MAX_ACTIVE_WINDOW_BYTES as u64
        {
            return Err(CodecError::Bounds);
        }
        Ok(Self {
            maximum_slots,
            maximum_bytes,
            checkpoint: NativeSlotCheckpoint::empty(),
            active: Vec::new(),
            reserved_phase_bytes: 0,
        })
    }
    // Exact canonical maximum: 622 fixed fields, original key twice, and
    // original immutable version maximum1024. All phase preimages included.
    pub fn slot_reserved_bytes(plan: &NativeSlotPlan) -> Result<u64, CodecError> {
        622u64
            .checked_add(1024)
            .and_then(|n| n.checked_add((plan.target.object_key.len() as u64).checked_mul(2)?))
            .ok_or(CodecError::Bounds)
    }
    pub(crate) fn maximum_checkpoint_key_bytes(
        write: &ManagedFormatWrite,
    ) -> Result<usize, CodecError> {
        write.proof_namespace.require_disjoint(&write.identity)?;
        let (_, _, prefix) = format::canonical_root(&write.proof_namespace.root_uri)?;
        let n = prefix.len() + 1 + "slots/".len() + 64 + 1 + 64 + 1 + 20 + 1 + 64 + 4;
        object::native_object_ref_max_bytes(n)?;
        Ok(n)
    }
    fn maximum_fold_bytes(write: &ManagedFormatWrite) -> Result<u64, CodecError> {
        let key = Self::maximum_checkpoint_key_bytes(write)?;
        let node = object::native_object_ref_max_bytes(key)? + 2 + 32;
        let slot = 622 + 2 * key + 1024;
        Ok((32 + 2 + 8 + 24 + 1 + 24 + 2 * (1 + node) + 1 + slot) as u64)
    }
    pub fn validate(&self, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        Self::new(self.maximum_slots, self.maximum_bytes)?;
        self.checkpoint.node(write)?;
        Self::maximum_checkpoint_key_bytes(write)?;

        if self.active.len() > usize::from(self.maximum_slots)
            || self
                .checkpoint
                .original_verified_count
                .checked_add(self.active.len() as u64)
                .ok_or(CodecError::Bounds)?
                > write.format.max_members()
        {
            return Err(CodecError::Bounds);
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut targets = std::collections::BTreeSet::new();
        let mut sum = 0u64;
        let mut high = self.checkpoint.issued_highwater;
        let mut prior_reserved = self.checkpoint.completed_at;
        for (i, v) in self.active.iter().enumerate() {
            let mut raw = Vec::new();
            v.append(&mut raw, write)?;
            let seq = v
                .plan
                .reservation
                .sequence()?
                .ok_or(CodecError::Inconsistent)?;
            if seq <= high {
                return Err(CodecError::Inconsistent);
            }
            high = seq;
            if prior_reserved.is_some_and(|a| !later(a, v.reserved_at)) {
                return Err(CodecError::Inconsistent);
            }
            prior_reserved = Some(v.reserved_at);
            let reserved = Self::slot_reserved_bytes(&v.plan)?;
            if raw.len() as u64 > reserved
                || v.plan.kind.is_private_proof()
                || v.plan.ordinal != self.checkpoint.original_verified_count + i as u64 + 1
                || !ids.insert(v.plan.reservation)
                || !targets.insert(v.plan.target.object_key.as_str())
            {
                return Err(CodecError::Inconsistent);
            }
            sum = sum.checked_add(reserved).ok_or(CodecError::Bounds)?;
        }
        if sum != self.reserved_phase_bytes || sum > self.maximum_bytes {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn issued_highwater(&self) -> Result<u64, CodecError> {
        Ok(self
            .active
            .last()
            .map(|slot| slot.plan.reservation.sequence())
            .transpose()?
            .flatten()
            .unwrap_or(self.checkpoint.issued_highwater))
    }
    /// Per-write window planner ONLY. Original global retained/never-reused
    /// physical name custody (scope/key and provider/full URI), active global
    /// reservations, current original role and both signed budgets must be
    /// compared/staged in the same actual source batch before any SDK START.
    pub fn reserve(
        &self,
        write: &ManagedFormatWrite,
        plan: NativeSlotPlan,
        primary: &OriginalPath,
        target: &OriginalPath,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.validate(write)?;
        self.checkpoint
            .require_absent(write, &plan, primary, target)?;
        if self
            .active
            .iter()
            .any(|slot| !later(slot.current_applied(), at))
            || self
                .checkpoint
                .completed_at
                .is_some_and(|old| !later(old, at))
        {
            return Err(CodecError::Inconsistent);
        }
        let reserved = Self::slot_reserved_bytes(&plan)?;
        let mut v = self.clone();
        v.reserved_phase_bytes = v
            .reserved_phase_bytes
            .checked_add(reserved)
            .ok_or(CodecError::Bounds)?;
        v.active.push(NativeSlot::reserve(write, plan, at)?);
        v.validate(write)?;
        Ok(v)
    }
    pub fn replace(
        &self,
        write: &ManagedFormatWrite,
        expected: &NativeSlot,
        next: NativeSlot,
    ) -> Result<Self, CodecError> {
        self.validate(write)?;
        if next.plan != expected.plan || next.reserved_at != expected.reserved_at {
            return Err(CodecError::Inconsistent);
        }
        let mut v = self.clone();
        let slot = v
            .active
            .iter_mut()
            .find(|s| s.plan.reservation == expected.plan.reservation)
            .ok_or(CodecError::Inconsistent)?;
        if slot != expected {
            return Err(CodecError::Inconsistent);
        }
        slot.require_transition(&next, write)?;
        *slot = next;
        v.validate(write)?;
        Ok(v)
    }
    /// Additional bytes which the same signed SourceDomainBudget must reserve
    /// before any original SDK or checkpoint page effect. No caller estimate.
    pub fn future_growth(
        &self,
        write: &ManagedFormatWrite,
        fold: Option<&NativeSlotFold>,
    ) -> Result<u64, CodecError> {
        self.validate(write)?;
        let mut current_slots = 0u64;
        for slot in &self.active {
            let mut raw = Vec::new();
            slot.append(&mut raw, write)?;
            current_slots = current_slots
                .checked_add(raw.len() as u64)
                .ok_or(CodecError::Bounds)?;
        }
        let mut future = self
            .reserved_phase_bytes
            .checked_sub(current_slots)
            .ok_or(CodecError::Inconsistent)?;
        if !self.active.is_empty() {
            let max_fold = Self::maximum_fold_bytes(write)?;
            let current_fold = if let Some(fold) = fold {
                let mut raw = Vec::new();
                fold.append(&mut raw, write, self)?;
                raw.len() as u64
            } else {
                0
            };
            future = future
                .checked_add(
                    max_fold
                        .checked_sub(current_fold)
                        .ok_or(CodecError::Inconsistent)?,
                )
                .ok_or(CodecError::Bounds)?;
            let max_checkpoint = 77
                + object::native_slot_checkpoint_root_max_bytes(
                    Self::maximum_checkpoint_key_bytes(write)?,
                )? as u64;
            let mut raw = Vec::new();
            self.checkpoint.append(&mut raw, write)?;
            future = future
                .checked_add(
                    max_checkpoint
                        .checked_sub(raw.len() as u64)
                        .ok_or(CodecError::Inconsistent)?,
                )
                .ok_or(CodecError::Bounds)?;
        } else if fold.is_some() {
            return Err(CodecError::Inconsistent);
        }
        Ok(future)
    }
    /// Remaining shared durable operation receipts, including both original
    /// leaf-page reserve/start/admit/ack/verify/confirm sequences and one
    /// final original seal/publication. Exact first START must consume a
    /// reserved slot, not a new unbounded ledger.
    pub fn future_receipts(
        &self,
        write: &ManagedFormatWrite,
        fold: Option<&NativeSlotFold>,
    ) -> Result<u64, CodecError> {
        self.validate(write)?;
        let remaining = |phase: &NativeSlotPhase| -> u64 {
            match phase {
                NativeSlotPhase::Reserved => 4,
                NativeSlotPhase::Started(_) => 3,
                NativeSlotPhase::Admitted(_) => 2,
                NativeSlotPhase::Acknowledged(_) => 1,
                NativeSlotPhase::Verified(_) => 0,
            }
        };
        let mut actions = 2u64; // final original Seal and Publish
        if let Some(fold) = fold {
            fold.validate(write, self)?;
            let done = 2 * u64::from(fold.folded) + u64::from(fold.primary_pending.is_some());
            let mut pages = 2 * self.active.len() as u64 - done;
            actions = actions.checked_add(1).ok_or(CodecError::Bounds)?; // complete fold
            if let Some(pending) = &fold.pending_page {
                pages = pages.checked_sub(1).ok_or(CodecError::Inconsistent)?;
                actions = actions
                    .checked_add(remaining(&pending.phase) + 1)
                    .ok_or(CodecError::Bounds)?;
            }
            actions = actions
                .checked_add(pages.checked_mul(6).ok_or(CodecError::Bounds)?)
                .ok_or(CodecError::Bounds)?;
        } else if !self.active.is_empty() {
            actions = actions
                .checked_add(2 + 12 * self.active.len() as u64)
                .ok_or(CodecError::Bounds)?; // begin/complete plus two page objects
            for slot in &self.active {
                actions = actions
                    .checked_add(remaining(&slot.phase))
                    .ok_or(CodecError::Bounds)?;
            }
        }
        Ok(actions)
    }
    pub fn append(&self, p: &mut Vec<u8>, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        self.validate(write)?;
        p.extend(self.maximum_slots.to_be_bytes());
        p.extend(self.maximum_bytes.to_be_bytes());
        self.checkpoint.append(p, write)?;
        p.extend(self.reserved_phase_bytes.to_be_bytes());
        p.extend((self.active.len() as u16).to_be_bytes());
        for v in &self.active {
            v.append(p, write)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, write: &ManagedFormatWrite) -> Result<Self, CodecError> {
        let maximum_slots = r.u16()?;
        let maximum_bytes = r.u64()?;
        Self::new(maximum_slots, maximum_bytes)?;
        let checkpoint = NativeSlotCheckpoint::read(r, write)?;
        let reserved_phase_bytes = r.u64()?;
        let count = usize::from(r.u16()?);
        if count > usize::from(maximum_slots) || reserved_phase_bytes > maximum_bytes {
            return Err(CodecError::Bounds);
        }
        let mut active = Vec::with_capacity(count);
        for _ in 0..count {
            active.push(NativeSlot::read(r, write)?)
        }
        let v = Self {
            maximum_slots,
            maximum_bytes,
            checkpoint,
            active,
            reserved_phase_bytes,
        };
        v.validate(write)?;
        Ok(v)
    }
    pub fn commitment(&self, write: &ManagedFormatWrite) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p, write)?;
        Ok(digest(b"PANGROVA-META-NATIVE-SLOT-WINDOW-V17\0", &p))
    }
}

/// One pending window-fold cursor and at most one physical checkpoint page
/// attempt. Working roots are never selected for original recoverPage;
/// the prior committed root and every active receipt remain intact until
/// all primary/derived leaves and all actual original page ACKs are proven.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotFold {
    pub window_sha256: Hash,
    pub folded: u16,
    pub issued_highwater: u64,
    pub begun_at: PersistedLogId,
    pub last_confirmed: Option<PersistedLogId>,
    pub working: Option<NodeRef>,
    pub primary_pending: Option<NodeRef>,
    pub pending_page: Option<NativeSlot>,
}
impl NativeSlotFold {
    pub fn begin(
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        begun_at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        window.validate(write)?;
        if window.active.is_empty() {
            return Err(CodecError::Inconsistent);
        }
        for slot in &window.active {
            if !later(slot.require_verified(write)?.at, begun_at) {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(Self {
            window_sha256: window.commitment(write)?,
            folded: 0,
            issued_highwater: window.issued_highwater()?,
            begun_at,
            last_confirmed: None,
            working: window.checkpoint.node(write)?,
            primary_pending: None,
            pending_page: None,
        })
    }
    fn validate(
        &self,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
    ) -> Result<(), CodecError> {
        if self.window_sha256 != window.commitment(write)?
            || self.issued_highwater < window.issued_highwater()?
            || usize::from(self.folded) > window.active.len()
            || window.active.is_empty()
            || usize::from(self.folded) == window.active.len()
                && (self.primary_pending.is_some() || self.pending_page.is_some())
        {
            return Err(CodecError::Inconsistent);
        }
        for s in &window.active {
            if !later(s.require_verified(write)?.at, self.begun_at) {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.begun_at.index == 0
            || (self.folded > 0 || self.primary_pending.is_some()) != self.last_confirmed.is_some()
            || self
                .last_confirmed
                .is_some_and(|at| !later(self.begun_at, at))
        {
            return Err(CodecError::Inconsistent);
        }

        let d = NativeSlotDomain { write };
        for n in [&self.working, &self.primary_pending].into_iter().flatten() {
            n.require(IndexDomain::NativeFormatSlots, index::DEPTH)?;
            d.require_object(&n.object)?;
            let seq = n
                .object
                .object_key
                .rsplit('/')
                .nth(1)
                .ok_or(CodecError::Inconsistent)?
                .parse::<u64>()
                .map_err(|_| CodecError::Inconsistent)?;
            if seq > self.issued_highwater {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.folded == 0 && self.working != window.checkpoint.node(write)?
            || self.folded > 0 && self.working.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(p) = &self.pending_page {
            if p.plan.kind != NativeSlotKind::CheckpointPage
                || !later(self.last_confirmed.unwrap_or(self.begun_at), p.reserved_at)
                || p.plan.reservation.sequence()? != Some(self.issued_highwater)
            {
                return Err(CodecError::Kind);
            }
            p.append(&mut Vec::new(), write)?;
        }
        Ok(())
    }
    pub(super) fn desired_change(
        &self,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        path: &OriginalPath,
    ) -> Result<PageChange, CodecError> {
        self.validate(write, window)?;
        let slot = window
            .active
            .get(usize::from(self.folded))
            .ok_or(CodecError::Bounds)?;
        let d = NativeSlotDomain { write };
        let (root, id, body) = if let Some(primary) = &self.primary_pending {
            (
                Some(primary),
                d.target_identity(&slot.plan.target.object_key)?,
                d.target_body(slot)?,
            )
        } else {
            (
                self.working.as_ref(),
                d.primary_identity(slot.plan.reservation)?,
                d.verified_body(slot)?,
            )
        };
        if path.root() != root || path.identity() != id || path.body().is_some() {
            return Err(CodecError::Inconsistent);
        }
        pages::prepare_change(&d, root, path, None, Some(&body))
    }
    pub fn prepare_page(
        &self,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        path: &OriginalPath,
    ) -> Result<PageChange, CodecError> {
        if self.pending_page.is_some() {
            return Err(CodecError::Inconsistent);
        }
        self.desired_change(write, window, path)
    }
    pub fn reserve_page(
        &self,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        path: &OriginalPath,
        plan: NativeSlotPlan,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let change = self.prepare_page(write, window, path)?;
        let bytes = change.bytes().ok_or(CodecError::Inconsistent)?;
        if plan.kind != NativeSlotKind::CheckpointPage
            || i64::try_from(bytes.len()).map_err(|_| CodecError::Bounds)? != plan.target.size_bytes
            || <[u8; 32]>::from(Sha256::digest(bytes)) != plan.target.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let issued_highwater = plan
            .reservation
            .sequence()?
            .ok_or(CodecError::Inconsistent)?;
        if issued_highwater <= self.issued_highwater
            || !later(self.last_confirmed.unwrap_or(self.begun_at), at)
        {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            pending_page: Some(NativeSlot::reserve(write, plan, at)?),
            issued_highwater,
            ..self.clone()
        };
        v.validate(write, window)?;
        Ok(v)
    }
    pub fn replace_page(
        &self,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        expected: &NativeSlot,
        next: NativeSlot,
    ) -> Result<Self, CodecError> {
        self.validate(write, window)?;
        if self.pending_page.as_ref() != Some(expected)
            || expected.plan != next.plan
            || expected.reserved_at != next.reserved_at
        {
            return Err(CodecError::Inconsistent);
        }
        expected.require_transition(&next, write)?;
        let v = Self {
            pending_page: Some(next),
            ..self.clone()
        };
        v.validate(write, window)?;
        Ok(v)
    }
    /// Actual independent original immutable readback must be supplied, and
    /// the same exact pending page slot must already be positively Verified.
    /// An admitted unknown is never folded, canceled, or retried.
    pub fn confirm_page(
        &self,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        path: &OriginalPath,
        raw_readback: &[u8],
        confirmed_at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.validate(write, window)?;
        let pending = self.pending_page.as_ref().ok_or(CodecError::Inconsistent)?;
        let verified = pending.require_verified(write)?;
        if !later(verified.at, confirmed_at) {
            return Err(CodecError::Inconsistent);
        }
        let change = self.desired_change(write, window, path)?;
        let d = NativeSlotDomain { write };
        let node = change
            .verify_readback(&d, Some(verified.ack.original.clone()), Some(raw_readback))?
            .ok_or(CodecError::Inconsistent)?;
        let mut v = self.clone();
        v.pending_page = None;
        v.last_confirmed = Some(confirmed_at);
        if v.primary_pending.is_some() {
            v.primary_pending = None;
            v.working = Some(node);
            v.folded = v.folded.checked_add(1).ok_or(CodecError::Bounds)?;
        } else {
            v.primary_pending = Some(node);
        }
        v.validate(write, window)?;
        Ok(v)
    }
    pub fn append(
        &self,
        p: &mut Vec<u8>,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
    ) -> Result<(), CodecError> {
        self.validate(write, window)?;
        p.extend(self.window_sha256);
        p.extend(self.folded.to_be_bytes());
        p.extend(self.issued_highwater.to_be_bytes());
        self.begun_at.append_payload(p);
        match self.last_confirmed {
            None => p.push(0),
            Some(at) => {
                p.push(1);
                at.append_payload(p);
            }
        }
        let d = NativeSlotDomain { write };
        for root in [&self.working, &self.primary_pending] {
            match root {
                None => p.push(0),
                Some(root) => {
                    p.push(1);
                    root.append(p, &d, index::DEPTH)?;
                }
            }
        }
        match &self.pending_page {
            None => p.push(0),
            Some(slot) => {
                p.push(1);
                slot.append(p, write)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(
        r: &mut Cursor<'_>,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
    ) -> Result<Self, CodecError> {
        let window_sha256 = hash(r)?;
        let folded = r.u16()?;
        let issued_highwater = r.u64()?;
        let begun_at = PersistedLogId::read_payload(r)?;
        let last_confirmed = match r.u8()? {
            0 => None,
            1 => Some(PersistedLogId::read_payload(r)?),
            _ => return Err(CodecError::Kind),
        };
        let d = NativeSlotDomain { write };
        let root = |r: &mut Cursor<'_>| -> Result<Option<NodeRef>, CodecError> {
            match r.u8()? {
                0 => Ok(None),
                1 => Ok(Some(NodeRef::read(r, &d, index::DEPTH)?)),
                _ => Err(CodecError::Kind),
            }
        };
        let working = root(r)?;
        let primary_pending = root(r)?;
        let pending_page = match r.u8()? {
            0 => None,
            1 => Some(NativeSlot::read(r, write)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            window_sha256,
            folded,
            issued_highwater,
            begun_at,
            last_confirmed,
            working,
            primary_pending,
            pending_page,
        };
        v.validate(write, window)?;
        Ok(v)
    }
    /// Pure checkpoint promotion plan. Actual source owner must atomically
    /// retain global original name tombstones and verified external custody
    /// before dropping active rows; no physical delete or receipt retirement
    /// follows from this model alone.
    pub fn complete(
        &self,
        write: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        completed_at: PersistedLogId,
    ) -> Result<NativeSlotWindow, CodecError> {
        self.validate(write, window)?;
        if usize::from(self.folded) != window.active.len()
            || self.primary_pending.is_some()
            || self.pending_page.is_some()
            || self
                .last_confirmed
                .is_none_or(|last| !later(last, completed_at))
        {
            return Err(CodecError::Inconsistent);
        }
        let node = self.working.as_ref().ok_or(CodecError::Inconsistent)?;
        let count = window
            .checkpoint
            .original_verified_count
            .checked_add(window.active.len() as u64)
            .ok_or(CodecError::Bounds)?;
        let bytes =
            window
                .active
                .iter()
                .try_fold(window.checkpoint.original_verified_bytes, |n, s| {
                    n.checked_add(s.plan.target.size_bytes as u64)
                        .ok_or(CodecError::Bounds)
                })?;
        let root = ImmutableRootRef {
            root_type: RootType::NativeFormatSlotRoster,
            owner: RootOwner::ManagedFormat {
                scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                format: write.format.tag(),
                stable_table_sha256: write.identity.stable_identity(write.format)?,
            },
            writer_schema_version: 1,
            format_version: 1,
            semantic_root_sha256: node.tree_sha256,
            object: node.object.clone(),
            member_count: count,
            required_features: format::MANAGED_SOURCE_FEATURES,
            accepted_source_sha256: write.fingerprint,
            ancestor_sha256: None,
        };
        let checkpoint = NativeSlotCheckpoint {
            original_verified_count: count,
            original_verified_bytes: bytes,
            issued_highwater: self.issued_highwater,
            first_reserved_at: Some(
                window
                    .checkpoint
                    .first_reserved_at
                    .unwrap_or(window.active[0].reserved_at),
            ),
            completed_at: Some(completed_at),
            root: Some(root),
        };
        let v = NativeSlotWindow {
            checkpoint,
            active: Vec::new(),
            reserved_phase_bytes: 0,
            ..window.clone()
        };
        v.validate(write)?;
        Ok(v)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        managed::format::{ManagedFormatIdentity, PaimonReferenceRevision},
        object::ObjectProvider,
        source::acl::TableIdentity,
        source::publication::DdlExecutionOwner,
    };
    use std::collections::BTreeMap;
    pub(crate) fn write() -> ManagedFormatWrite {
        ManagedFormatWrite {
            format: ManagedFormat::Paimon,
            identity: ManagedFormatIdentity {
                table: TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "native".into(),
                    schema: "db".into(),
                    table: "t".into(),
                },
                deployment_incarnation: "inc".into(),
                deployment_revision: 1,
                table_uuid: [4; 16],
                table_root: "s3://bucket/db/t".into(),
                storage_namespace_sha256: [7; 32],
                native_catalog_namespace_id: b"original-sdk".to_vec(),
            },
            proof_namespace: format::NativeProofNamespace {
                root_uri: "s3://control/private/native-proof".into(),
                provider_scope_sha256: [90; 32],
                exclusive_namespace_sha256: [92; 32],
                signed_policy_sha256: [91; 32],
                original_signed_policy: ImmutableObjectRef {
                    provider: ObjectProvider::S3,
                    scope_sha256: [90; 32],
                    object_key: format!(
                        "private/native-proof/native-policy/{}.bin",
                        crate::source::publication::hex(&[91; 32])
                    ),
                    version_id: "original-signed-policy-version".into(),
                    size_bytes: 100,
                    content_sha256: [93; 32],
                },
            },
            owner: DdlExecutionOwner {
                execution_id: "query".into(),
                owner_id: "coordinator".into(),
                owner_incarnation: "process".into(),
                fence: 1,
                coordinator_certificate_sha256: [1; 32],
                coordinator_enrollment_revision: 1,
            },
            principal: "writer".into(),
            fingerprint: [8; 32],
            subject_attestation_sha256: [9; 32],
            query_admission_sha256: [10; 32],
            authorization_receipt_sha256: [11; 32],
            declaration_sha256: [12; 32],
            elected_fragments_sha256: [13; 32],
            write_output_binding_sha256: [14; 32],
            base_head_sha256: [15; 32],
            base_head_revision: 1,
        }
    }
    fn actor(n: u8) -> NativeSlotActor {
        NativeSlotActor {
            certificate_sha256: [n; 32],
            permanent_process_sha256: [n + 10; 32],
            enrollment_revision: 1,
        }
    }
    fn log(n: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: n,
        }
    }
    fn time(n: i64) -> InstantValue {
        InstantValue {
            epoch_second: n,
            nano: 0,
        }
    }
    fn target(key: String, raw: &[u8]) -> ImmutableObjectTarget {
        ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            object_key: key,
            size_bytes: raw.len() as i64,
            content_sha256: Sha256::digest(raw).into(),
        }
    }
    fn plan(
        w: &ManagedFormatWrite,
        id: u64,
        ordinal: u64,
        key: &str,
        raw: &[u8],
    ) -> NativeSlotPlan {
        NativeSlotPlan {
            reservation: NativeSlotId::from_sequence(id).unwrap(),
            ordinal,
            write_sha256: w.commitment().unwrap(),
            kind: NativeSlotKind::PaimonOrdinary,
            target: ImmutableObjectTarget {
                scope_sha256: w.identity.storage_namespace_sha256,
                ..target(format!("db/t/{key}"), raw)
            },
        }
    }
    fn reference(t: &ImmutableObjectTarget, version: u64) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: t.provider,
            scope_sha256: t.scope_sha256,
            object_key: t.object_key.clone(),
            version_id: format!("v{version}"),
            size_bytes: t.size_bytes,
            content_sha256: t.content_sha256,
        }
    }
    pub(crate) fn verify_slot(
        w: &ManagedFormatWrite,
        reserved: &NativeSlot,
        idx: u64,
    ) -> NativeSlot {
        assert!(reserved
            .start(w, actor(2), log(idx), time(1), time(100))
            .is_err());
        let starter = NativeSlotActor {
            certificate_sha256: w.owner.coordinator_certificate_sha256,
            permanent_process_sha256: [31; 32],
            enrollment_revision: w.owner.coordinator_enrollment_revision,
        };
        let started = reserved
            .start(w, starter, log(idx), time(1), time(100))
            .unwrap();
        let NativeSlotPhase::Started(start) = &started.phase else {
            panic!()
        };
        let claim = start.claim(w, &started.plan, &actor(2)).unwrap();
        assert!(started
            .admit(w, start.at, actor(2), [88; 32], log(idx + 1), time(2))
            .is_err());
        assert!(started
            .admit(w, start.at, actor(2), claim, log(idx + 1), time(100))
            .is_err());
        let admitted = started
            .admit(w, start.at, actor(2), claim, log(idx + 1), time(2))
            .unwrap();
        assert!(admitted
            .admit(w, start.at, actor(2), claim, log(idx + 2), time(2))
            .is_err());
        assert!(admitted.require_verified(w).is_err());
        let NativeSlotPhase::Admitted(admission) = &admitted.phase else {
            panic!()
        };
        let original = reference(&admitted.plan.target, idx);
        assert!(admitted
            .acknowledge(w, admission, &actor(3), original.clone(), log(idx + 2))
            .is_err());
        let ack = admitted
            .acknowledge(w, admission, &actor(2), original.clone(), log(idx + 2))
            .unwrap();
        let NativeSlotPhase::Acknowledged(acknowledged) = &ack.phase else {
            panic!()
        };
        assert!(ack
            .verify(
                w,
                acknowledged,
                &original,
                actor(2),
                ack.plan.target.content_sha256,
                log(idx + 3)
            )
            .is_err());
        ack.verify(
            w,
            acknowledged,
            &original,
            actor(3),
            ack.plan.target.content_sha256,
            log(idx + 3),
        )
        .unwrap()
    }
    #[derive(Default)]
    struct Provider(BTreeMap<String, (ImmutableObjectRef, Vec<u8>)>);
    impl pages::OriginalIndexReader for Provider {
        fn read_original(&mut self, obj: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            let (actual, raw) = self
                .0
                .get(&obj.version_id)
                .ok_or(CodecError::Inconsistent)?;
            if actual != obj {
                return Err(CodecError::Inconsistent);
            }
            Ok(raw.clone())
        }
    }
    fn path(
        w: &ManagedFormatWrite,
        root: Option<&NodeRef>,
        identity: &[u8],
        provider: &mut Provider,
    ) -> OriginalPath {
        pages::read_path(
            &NativeSlotDomain { write: w },
            root,
            identity,
            provider,
            pages::PathReadLimits {
                max_page_reads: 257,
                max_total_bytes: 257 * 1024 * 1024,
            },
        )
        .unwrap()
    }
    fn complete_slot(
        w: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        plan: NativeSlotPlan,
        provider: &mut Provider,
        idx: u64,
    ) -> NativeSlotWindow {
        let d = NativeSlotDomain { write: w };
        let root = window.checkpoint.node(w).unwrap();
        let primary = path(
            w,
            root.as_ref(),
            &d.primary_identity(plan.reservation).unwrap(),
            provider,
        );
        let target = path(
            w,
            root.as_ref(),
            &d.target_identity(&plan.target.object_key).unwrap(),
            provider,
        );
        let mut window = window
            .reserve(w, plan, &primary, &target, log(idx))
            .unwrap();
        let original = window.active[0].clone();
        let reserved_growth = window.future_growth(w, None).unwrap();
        assert!(reserved_growth > 0);
        assert_eq!(window.future_receipts(w, None).unwrap(), 20);
        assert!(NativeSlotFold::begin(w, &window, log(idx + 1)).is_err());
        let verified = verify_slot(w, &original, idx + 1);
        // A caller cannot leap selected phase by presenting a well-formed later state.
        assert!(window.replace(w, &original, verified.clone()).is_err());
        let NativeSlotPhase::Verified(evidence) = &verified.phase else {
            panic!()
        };
        let started = NativeSlot {
            phase: NativeSlotPhase::Started(evidence.ack.admission.start.clone()),
            ..original.clone()
        };
        let admitted = NativeSlot {
            phase: NativeSlotPhase::Admitted(evidence.ack.admission.clone()),
            ..original.clone()
        };
        let ack = NativeSlot {
            phase: NativeSlotPhase::Acknowledged(evidence.ack.clone()),
            ..original.clone()
        };
        window = window.replace(w, &original, started.clone()).unwrap();
        window = window.replace(w, &started, admitted.clone()).unwrap();
        window = window.replace(w, &admitted, ack.clone()).unwrap();
        let complete = window.replace(w, &ack, verified).unwrap();
        assert!(complete.future_growth(w, None).unwrap() < reserved_growth);
        assert_eq!(complete.future_receipts(w, None).unwrap(), 16);
        complete
    }
    fn fold_window(
        w: &ManagedFormatWrite,
        window: &NativeSlotWindow,
        provider: &mut Provider,
        idx: u64,
    ) -> NativeSlotWindow {
        let d = NativeSlotDomain { write: w };
        let slot = &window.active[0];
        let mut fold = NativeSlotFold::begin(w, window, log(idx - 1)).unwrap();
        assert_eq!(window.future_receipts(w, Some(&fold)).unwrap(), 15);
        assert!(fold.complete(w, window, log(idx + 20)).is_err());
        for step in 0..2u64 {
            let identity = if step == 0 {
                d.primary_identity(slot.plan.reservation).unwrap()
            } else {
                d.target_identity(&slot.plan.target.object_key).unwrap()
            };
            let root = if step == 0 {
                fold.working.as_ref()
            } else {
                fold.primary_pending.as_ref()
            };
            let original_path = path(w, root, &identity, provider);
            let raw = fold
                .prepare_page(w, window, &original_path)
                .unwrap()
                .bytes()
                .unwrap()
                .to_vec();
            let sequence = idx + step;
            let content: Hash = Sha256::digest(&raw).into();
            let key = w
                .proof_namespace
                .key(&format!(
                    "slots/{}/{}/{}/{}.bin",
                    crate::source::publication::hex(&w.identity.stable_identity(w.format).unwrap()),
                    crate::source::publication::hex(&w.fingerprint),
                    sequence,
                    crate::source::publication::hex(&content)
                ))
                .unwrap();
            let mut proof_target = target(key, &raw);
            proof_target.scope_sha256 = w.proof_namespace.provider_scope_sha256;
            let plan = NativeSlotPlan {
                reservation: NativeSlotId::from_sequence(sequence).unwrap(),
                ordinal: sequence,
                write_sha256: w.commitment().unwrap(),
                kind: NativeSlotKind::CheckpointPage,
                target: proof_target,
            };
            let reserved = fold
                .reserve_page(w, window, &original_path, plan, log(idx + step * 10))
                .unwrap();
            assert_eq!(
                window.future_receipts(w, Some(&reserved)).unwrap(),
                14 - 6 * step
            );
            assert!(reserved
                .confirm_page(w, window, &original_path, &raw, log(idx + step * 10 + 5))
                .is_err());
            assert!(reserved.complete(w, window, log(idx + 20)).is_err());
            let pending = reserved.pending_page.as_ref().unwrap().clone();
            let final_slot = verify_slot(w, &pending, idx + step * 10 + 1);
            let NativeSlotPhase::Verified(evidence) = &final_slot.phase else {
                panic!()
            };
            let started = NativeSlot {
                phase: NativeSlotPhase::Started(evidence.ack.admission.start.clone()),
                ..pending.clone()
            };
            let admitted = NativeSlot {
                phase: NativeSlotPhase::Admitted(evidence.ack.admission.clone()),
                ..pending.clone()
            };
            let ack = NativeSlot {
                phase: NativeSlotPhase::Acknowledged(evidence.ack.clone()),
                ..pending.clone()
            };
            let next = reserved
                .replace_page(w, window, &pending, started.clone())
                .unwrap()
                .replace_page(w, window, &started, admitted.clone())
                .unwrap();
            assert!(next
                .confirm_page(w, window, &original_path, &raw, log(idx + step * 10 + 5))
                .is_err());
            let next = next
                .replace_page(w, window, &admitted, ack.clone())
                .unwrap()
                .replace_page(w, window, &ack, final_slot.clone())
                .unwrap();
            let mut persisted = Vec::new();
            next.append(&mut persisted, w, window).unwrap();
            let mut r = Cursor::new(&persisted);
            assert_eq!(NativeSlotFold::read(&mut r, w, window).unwrap(), next);
            r.finish().unwrap();
            let original = final_slot.require_verified(w).unwrap().ack.original.clone();
            provider
                .0
                .insert(original.version_id.clone(), (original, raw.clone()));
            let mut corrupt = raw.clone();
            corrupt[0] ^= 1;
            assert!(next
                .confirm_page(
                    w,
                    window,
                    &original_path,
                    &corrupt,
                    log(idx + step * 10 + 5)
                )
                .is_err());
            fold = next
                .confirm_page(w, window, &original_path, &raw, log(idx + step * 10 + 5))
                .unwrap();
            assert_eq!(
                window.future_receipts(w, Some(&fold)).unwrap(),
                9 - 6 * step
            );
            if step == 0 {
                assert!(fold.complete(w, window, log(idx + 20)).is_err());
                assert_eq!(
                    window.checkpoint.original_verified_count,
                    slot.plan.ordinal - 1
                );
            }
        }
        fold.complete(w, window, log(idx + 20)).unwrap()
    }
    pub(crate) fn verified_checkpoint_fixture(w: &ManagedFormatWrite) -> NativeSlotCheckpoint {
        let mut provider = Provider::default();
        let window = NativeSlotWindow::new(1, 4096).unwrap();
        let mut initial = plan(w, 1, 1, "data-1", b"original");
        initial.kind = NativeSlotKind::original_kind_for_key(w, &initial.target.object_key).unwrap();
        let window = complete_slot(w, &window, initial, &mut provider, 2);
        fold_window(w, &window, &mut provider, 100).checkpoint
    }
    fn substitute_start_raw(w: &ManagedFormatWrite, slot: &NativeSlot) -> Vec<u8> {
        let mut raw = Vec::new();
        slot.append(&mut raw, w).unwrap();
        let (old_start, admission) = match &slot.phase {
            NativeSlotPhase::Started(s) => (s, None),
            NativeSlotPhase::Admitted(a) => (&a.start, Some(a)),
            NativeSlotPhase::Acknowledged(a) => (&a.admission.start, Some(&a.admission)),
            NativeSlotPhase::Verified(v) => (&v.ack.admission.start, Some(&v.ack.admission)),
            _ => panic!("requires started slot"),
        };
        let mut foreign = old_start.clone();
        foreign.actor.certificate_sha256 = [99; 32];
        let selected = raw
            .windows(32)
            .position(|v| v == old_start.actor.certificate_sha256)
            .unwrap();
        raw[selected..selected + 32].copy_from_slice(&foreign.actor.certificate_sha256);
        if let Some(admission) = admission {
            let mut p = Vec::new();
            p.extend(slot.plan.commitment(w).unwrap());
            foreign.append(&mut p).unwrap();
            admission.provider.append(&mut p).unwrap();
            let forged = digest(b"PANGROVA-META-NATIVE-SLOT-ONCE-V17\0", &p);
            let offset = raw
                .windows(32)
                .position(|v| v == admission.claim_sha256)
                .unwrap();
            raw[offset..offset + 32].copy_from_slice(&forged);
        }
        raw
    }
    #[test]
    fn persisted_slot_start_owner_never_substitutable_even_with_rebuilt_claim() {
        let w = write();
        let plan = plan(&w, 1, 1, "data", b"content");
        let reserved = NativeSlot::reserve(&w, plan, log(1)).unwrap();
        let started = reserved
            .start(&w, actor(1), log(2), time(1), time(100))
            .unwrap();
        let NativeSlotPhase::Started(start) = &started.phase else {
            panic!()
        };
        let claim = start.claim(&w, &started.plan, &actor(2)).unwrap();
        let admitted = started
            .admit(&w, start.at, actor(2), claim, log(3), time(2))
            .unwrap();
        let NativeSlotPhase::Admitted(a) = &admitted.phase else {
            panic!()
        };
        let original = reference(&admitted.plan.target, 4);
        let ack = admitted
            .acknowledge(&w, a, &actor(2), original.clone(), log(4))
            .unwrap();
        let NativeSlotPhase::Acknowledged(a) = &ack.phase else {
            panic!()
        };
        let verified = ack
            .verify(
                &w,
                a,
                &original,
                actor(3),
                ack.plan.target.content_sha256,
                log(5),
            )
            .unwrap();
        for slot in [&started, &admitted, &ack, &verified] {
            let raw = substitute_start_raw(&w, slot);
            assert!(NativeSlot::read(&mut Cursor::new(&raw), &w).is_err());
        }
    }
    #[test]
    fn exact_empty_native_object_and_disjoint_global_slot_namespace() {
        let w = write();
        let plan = plan(&w, 1, 1, "data-empty", b"");
        let slot = NativeSlot::reserve(&w, plan, log(1)).unwrap();
        let verified = verify_slot(&w, &slot, 2);
        let original = &verified.require_verified(&w).unwrap().ack.original;
        assert!(original.validate(MAX_OBJECT_BYTES).is_err());
        original.validate_native_slot(MAX_OBJECT_BYTES).unwrap();
        for n in [1, (1u64 << 62) - 1, 1u64 << 62, u64::MAX] {
            let id = NativeSlotId::from_sequence(n).unwrap();
            assert_eq!(id.sequence().unwrap(), Some(n));
            assert_ne!(id.0, PaimonReferenceRevision::from_sequence(n).unwrap().0);
        }
        let mut forbidden = slot.plan.clone();
        forbidden.target.object_key = "db/t/snapshot/snapshot-1".into();
        assert!(NativeSlot::reserve(&w, forbidden, log(1)).is_err());
    }
    #[test]
    fn bounded_window_cross_checkpoint_target_uniqueness_and_unknown_held() {
        let w = write();
        let mut provider = Provider::default();
        let window = NativeSlotWindow::new(1, 4096).unwrap();
        let p1 = plan(&w, 1, 1, "data-1", b"first");
        let window = complete_slot(&w, &window, p1.clone(), &mut provider, 2);
        let old_slot = window.active[0].clone();
        let current = fold_window(&w, &window, &mut provider, 100);
        assert_eq!(current.checkpoint.original_verified_count, 1);
        assert!(current.active.is_empty());
        assert_eq!(current.future_growth(&w, None).unwrap(), 0);
        assert_eq!(current.future_receipts(&w, None).unwrap(), 2);
        let domain = NativeSlotDomain { write: &w };
        let root = current.checkpoint.node(&w).unwrap();
        let old_primary = path(
            &w,
            root.as_ref(),
            &domain.primary_identity(p1.reservation).unwrap(),
            &mut provider,
        );
        assert_eq!(
            domain
                .decode_primary(old_primary.identity(), old_primary.body().unwrap())
                .unwrap(),
            old_slot
        );
        let old_target = path(
            &w,
            root.as_ref(),
            &domain.target_identity(&p1.target.object_key).unwrap(),
            &mut provider,
        );
        domain
            .require_target_pair(old_target.identity(), old_target.body().unwrap(), &old_slot)
            .unwrap();
        // Full typed leaf identity is checked independently of hashed path. Even
        // a hypothetical same-partition hash collision cannot alias these bodies.
        assert!(domain
            .require_body(
                &domain
                    .primary_identity(NativeSlotId::from_sequence(99).unwrap())
                    .unwrap(),
                old_primary.body().unwrap()
            )
            .is_err());
        assert!(domain
            .require_body(
                &domain.target_identity("db/t/other-key").unwrap(),
                old_target.body().unwrap()
            )
            .is_err());

        let duplicate = plan(&w, 201, 2, "data-1", b"other");
        let absent_primary = path(
            &w,
            root.as_ref(),
            &domain.primary_identity(duplicate.reservation).unwrap(),
            &mut provider,
        );
        assert!(current
            .reserve(&w, duplicate, &absent_primary, &old_target, log(200))
            .is_err());
        let p2 = plan(&w, 202, 2, "data-2", b"second");
        let window = complete_slot(&w, &current, p2, &mut provider, 210);
        let final_window = fold_window(&w, &window, &mut provider, 300);
        assert_eq!(final_window.checkpoint.original_verified_count, 2);
        assert_eq!(final_window.checkpoint.original_verified_bytes, 11);
        assert!(final_window.active.is_empty());
        let limits = NativeRecoverLimits {
            maximum_records: 1,
            maximum_page_reads: 769,
            maximum_bytes: 769 * 1024 * 1024,
        };
        let first = final_window
            .recover_page(&w, None, &mut provider, limits)
            .unwrap();
        assert_eq!(first.len(), 1);
        let second = final_window
            .recover_page(&w, Some(first[0].plan.reservation), &mut provider, limits)
            .unwrap();
        assert_eq!(second.len(), 1);
        assert_ne!(first[0].plan.reservation, second[0].plan.reservation);
        assert!(final_window
            .recover_page(&w, Some(second[0].plan.reservation), &mut provider, limits)
            .unwrap()
            .is_empty());
        assert!(final_window
            .recover_page(
                &w,
                Some(NativeSlotId::from_sequence(99).unwrap()),
                &mut provider,
                limits
            )
            .is_err());
        let primary = index::key(
            IndexDomain::NativeFormatSlots,
            &domain.primary_identity(p1.reservation).unwrap(),
        )
        .unwrap()
        .path();
        let derived = index::key(
            IndexDomain::NativeFormatSlots,
            &domain.target_identity(&p1.target.object_key).unwrap(),
        )
        .unwrap()
        .path();
        assert_eq!(primary[0] & 0x80, 0);
        assert_eq!(derived[0] & 0x80, 0x80);
        assert_ne!(primary, derived);
        assert!(final_window
            .recover_page(
                &w,
                None,
                &mut provider,
                NativeRecoverLimits {
                    maximum_page_reads: 1,
                    maximum_bytes: 1,
                    ..limits
                }
            )
            .is_err());
        struct Witnessed<'a> {
            original: &'a mut Provider,
            reads: usize,
        }
        impl pages::OriginalIndexReader for Witnessed<'_> {
            fn read_original(&mut self, _: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
                Err(CodecError::Inconsistent)
            }
            fn read_subtree(
                &mut self,
                node: &NodeRef,
                prefix: Option<Hash>,
            ) -> Result<Vec<u8>, CodecError> {
                if prefix.is_none() {
                    return Err(CodecError::Inconsistent);
                }
                self.reads += 1;
                pages::OriginalIndexReader::read_original(self.original, &node.object)
            }
        }
        let mut witnessed = Witnessed {
            original: &mut provider,
            reads: 0,
        };
        assert_eq!(
            final_window
                .recover_page(&w, None, &mut witnessed, limits)
                .unwrap()
                .len(),
            1
        );
        assert!(witnessed.reads > 0);

        let mut raw = Vec::new();
        final_window.append(&mut raw, &w).unwrap();
        let mut r = Cursor::new(&raw);
        assert_eq!(NativeSlotWindow::read(&mut r, &w).unwrap(), final_window);
        r.finish().unwrap();
    }
}

/// Original opaque UUID cursor, primary0 subtree only, exact ordered
/// current published checkpoint + still-active original slots. Pending
/// working fold pages never become visible here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NativeRecoverLimits {
    pub maximum_records: usize,
    pub maximum_page_reads: usize,
    pub maximum_bytes: u64,
}
impl NativeRecoverLimits {
    fn validate(self) -> Result<(), CodecError> {
        if self.maximum_records == 0
            || self.maximum_records > 256
            || self.maximum_page_reads == 0
            || self.maximum_page_reads > 2 * index::DEPTH + 257
            || self.maximum_bytes == 0
            || self.maximum_bytes > (self.maximum_page_reads as u64) * MAX_PAGE_BYTES as u64
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}
struct ChargedProvider<'a, R> {
    original: &'a mut R,
    remaining_reads: usize,
    remaining_bytes: u64,
}
impl<R> ChargedProvider<'_, R> {
    fn charge(&mut self, obj: &ImmutableObjectRef) -> Result<(), CodecError> {
        let size = u64::try_from(obj.size_bytes).map_err(|_| CodecError::Bounds)?;
        self.remaining_reads = self
            .remaining_reads
            .checked_sub(1)
            .ok_or(CodecError::Bounds)?;
        self.remaining_bytes = self
            .remaining_bytes
            .checked_sub(size)
            .ok_or(CodecError::Bounds)?;
        Ok(())
    }
}
impl<R: pages::OriginalIndexReader> pages::OriginalIndexReader for ChargedProvider<'_, R> {
    fn read_original(&mut self, obj: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        self.charge(obj)?;
        self.original.read_original(obj)
    }
    fn read_subtree(
        &mut self,
        node: &NodeRef,
        prefix: Option<Hash>,
    ) -> Result<Vec<u8>, CodecError> {
        self.charge(&node.object)?;
        // Preserve the actual original provider's witnessed height/prefix
        // authorization; a quota wrapper must not turn it into naked key IO.
        self.original.read_subtree(node, prefix)
    }
}
#[derive(Clone, Debug)]
enum RecoverItem {
    Node { object: NodeRef, prefix: Hash },
    Slot(NativeSlot),
}
fn max_subtree_path(mut prefix: Hash, height: usize) -> Hash {
    for n in index::DEPTH - height..index::DEPTH {
        prefix[n / 8] |= 0x80 >> (n % 8);
    }
    prefix
}
impl NativeSlotWindow {
    /// Exact current bounded recovery, returns empty ONLY on genuine selected
    /// EOF. Budget exhaustion is unavailable, not a shortened empty roster.
    pub fn recover_page(
        &self,
        write: &ManagedFormatWrite,
        after: Option<NativeSlotId>,
        provider: &mut impl pages::OriginalIndexReader,
        limits: NativeRecoverLimits,
    ) -> Result<Vec<NativeSlot>, CodecError> {
        self.validate(write)?;
        limits.validate()?;
        let d = NativeSlotDomain { write };
        let root = self.checkpoint.node(write)?;
        let mut io = ChargedProvider {
            original: provider,
            remaining_reads: limits.maximum_page_reads,
            remaining_bytes: limits.maximum_bytes,
        };
        let after_path = if let Some(id) = after {
            let identity = d.primary_identity(id)?;
            let key = index::key(IndexDomain::NativeFormatSlots, &identity)
                .map_err(|_| CodecError::Inconsistent)?
                .path();
            if !self.active.iter().any(|s| s.plan.reservation == id) {
                let path = pages::read_path(
                    &d,
                    root.as_ref(),
                    &identity,
                    &mut io,
                    pages::PathReadLimits {
                        max_page_reads: limits.maximum_page_reads.min(index::DEPTH + 1),
                        max_total_bytes: limits
                            .maximum_bytes
                            .min((index::DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64),
                    },
                )?;
                let body = path.body().ok_or(CodecError::Inconsistent)?;
                d.decode_primary(&identity, body)?;
            }
            Some(key)
        } else {
            None
        };
        let mut frontier = std::collections::BTreeMap::<(Hash, u8), RecoverItem>::new();
        if let Some(node) = root {
            frontier.insert(
                ([0; 32], 0),
                RecoverItem::Node {
                    object: node,
                    prefix: [0; 32],
                },
            );
        }
        for slot in &self.active {
            let key = index::key(
                IndexDomain::NativeFormatSlots,
                &d.primary_identity(slot.plan.reservation)?,
            )
            .map_err(|_| CodecError::Inconsistent)?
            .path();
            if after_path.is_none_or(|after| key > after)
                && frontier
                    .insert((key, 1), RecoverItem::Slot(slot.clone()))
                    .is_some()
            {
                return Err(CodecError::Inconsistent);
            }
        }
        let mut result = Vec::with_capacity(limits.maximum_records);
        while result.len() < limits.maximum_records {
            let Some(((low, _), item)) = frontier.pop_first() else {
                break;
            };
            match item {
                RecoverItem::Slot(slot) => result.push(slot),
                RecoverItem::Node { object, prefix } => {
                    let height = usize::from(object.height);
                    if height < index::DEPTH && prefix[0] & 0x80 != 0
                        || after_path.is_some_and(|after| max_subtree_path(prefix, height) <= after)
                    {
                        continue;
                    }
                    let page = pages::read_verified_subtree(
                        &d,
                        &object,
                        Some(prefix),
                        &mut io,
                        limits.maximum_bytes,
                    )?;
                    let path = page.key().path();
                    if path[0] & 0x80 == 0 && after_path.is_none_or(|after| path > after) {
                        let body = page.body().ok_or(CodecError::Inconsistent)?;
                        let slot = d.decode_primary(page.pivot(), body)?;
                        if frontier
                            .insert((path, 1), RecoverItem::Slot(slot))
                            .is_some()
                        {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                    for h in 0..height {
                        if let Some(child) = page.sibling(h) {
                            let child_prefix = page.sibling_prefix(h)?;
                            if child_prefix[0] & 0x80 != 0
                                || after_path
                                    .is_some_and(|after| max_subtree_path(child_prefix, h) <= after)
                            {
                                continue;
                            }
                            if frontier
                                .insert(
                                    (child_prefix, 0),
                                    RecoverItem::Node {
                                        object: child.clone(),
                                        prefix: child_prefix,
                                    },
                                )
                                .is_some()
                            {
                                return Err(CodecError::Inconsistent);
                            }
                        }
                    }
                    // A depth-first ordered subtree frontier is at most depth+1, plus the
                    // separately bounded active window. An extra node means corrupt proof.
                    if frontier.len() > index::DEPTH + 1 + MAX_ACTIVE_WINDOW_SLOTS {
                        return Err(CodecError::Bounds);
                    }
                    if low != prefix {
                        return Err(CodecError::Inconsistent);
                    }
                }
            }
        }
        if after.is_none()
            && frontier.is_empty()
            && result.len() as u64
                != self.checkpoint.original_verified_count + self.active.len() as u64
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(result)
    }
}
