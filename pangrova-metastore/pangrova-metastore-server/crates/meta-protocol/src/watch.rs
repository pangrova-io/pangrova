//! One bounded committed watch journal for a selected Meta scope. Event order
//! is dense per scope, independent from Raft index gaps due to other commands.
//! This is state/cursor arithmetic only; no auth, clock, storage or transport.
use crate::command::{framed, read_frame, text, MetaScopeRoute};
use crate::state::generation_prefix;
use crate::storage::{
    decode, encode, max_encoded_envelope_bytes, CodecError, Cursor, Kind, PersistedLogId,
};
use crate::worker::{self, WorkerLeaseRecord, FEATURE_WORKER_REGISTRY, MAX_WORKER_SMALL_PAYLOAD};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use crate::{
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE, source::acl::FEATURE_SOURCE_PUBLICATION,
};
pub const FEATURE_WATCH_JOURNAL: u64 = 32;
fn require_watch_scope(scope: &[u8]) -> Result<(), CodecError> {
    if scope == SECURITY_SOURCE_PUBLICATION_SCOPE {
        Ok(())
    } else {
        worker::require_worker_registry_scope(scope)
    }
}
pub const MAX_WATCH_EVENTS: u64 = 4096;
pub const MAX_WATCH_EVENT_PAYLOAD: usize = 8 + 24 + 1 + 64 + 4 + MAX_WORKER_SMALL_PAYLOAD;
const MAX_WATERMARK_PAYLOAD: usize = 8 * 4 + 2 * (1 + 8 + 24);
const MAX_SCOPE_KEY_BYTES: usize = 9 + 2 + 2 + 128 + 2 + 8;
fn bad() -> CodecError {
    CodecError::Inconsistent
}
fn event_log(id: PersistedLogId) -> Result<(), CodecError> {
    if id.index == 0 {
        return Err(bad());
    }
    Ok(())
}
fn later(old: PersistedLogId, new: PersistedLogId) -> bool {
    new.index > old.index && (new.term, new.node_id) >= (old.term, old.node_id)
}
fn covers(old: PersistedLogId, new: PersistedLogId) -> bool {
    old == new || later(old, new)
}
fn follows(old: Option<WatchPosition>, new: WatchPosition) -> bool {
    old.is_none_or(|p| later(p.log, new.log))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WatchPosition {
    pub sequence: u64,
    pub log: PersistedLogId,
}
impl WatchPosition {
    fn append(self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.sequence == 0 {
            return Err(bad());
        }
        event_log(self.log)?;
        out.extend(self.sequence.to_be_bytes());
        self.log.append_payload(out);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            sequence: r.u64()?,
            log: PersistedLogId::read_payload(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
fn optional_position(v: Option<WatchPosition>, out: &mut Vec<u8>) -> Result<(), CodecError> {
    match v {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            v.append(out)?
        }
    }
    Ok(())
}
fn read_position(r: &mut Cursor<'_>) -> Result<Option<WatchPosition>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(WatchPosition::read(r)?)),
        _ => Err(CodecError::NonCanonical),
    }
}
fn seq(v: Option<WatchPosition>) -> u64 {
    v.map_or(0, |x| x.sequence)
}
fn rev(v: Option<WatchPosition>) -> u64 {
    v.map_or(0, |x| x.log.index)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WatchChange {
    Worker {
        lease: WorkerLeaseRecord,
        static_changed: bool,
    },
    WorkerTransportFenced {
        lease: WorkerLeaseRecord,
        certificate_sha256: [u8; 32],
        revoked_actor_sha256: [u8; 32],
    },
    Catalog {
        catalog_name: String,
        incarnation: String,
        descriptor_revision: u64,
        descriptor_sha256: [u8; 32],
    },
}
fn catalog_identity(
    out: &mut Vec<u8>,
    name: &str,
    incarnation: &str,
    revision: u64,
    sha: [u8; 32],
) -> Result<(), CodecError> {
    for v in [name, incarnation] {
        text(v)?;
        if v.len() > 2048 || v.contains('\0') {
            return Err(CodecError::Bounds);
        }
        framed(out, v.as_bytes())?;
    }
    if revision == 0 || revision > i64::MAX as u64 || sha == [0; 32] {
        return Err(bad());
    }
    out.extend(revision.to_be_bytes());
    out.extend(sha);
    Ok(())
}
fn catalog_digest(
    name: &str,
    incarnation: &str,
    revision: u64,
    sha: [u8; 32],
) -> Result<[u8; 32], CodecError> {
    let mut p = b"pangrova.meta.watch.catalog.v1\0".to_vec();
    catalog_identity(&mut p, name, incarnation, revision, sha)?;
    Ok(Sha256::digest(p).into())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WatchEvent {
    pub position: WatchPosition,
    pub change: WatchChange,
}
impl WatchEvent {
    pub fn worker(
        position: WatchPosition,
        lease: WorkerLeaseRecord,
        static_changed: bool,
    ) -> Result<Self, CodecError> {
        let v = Self {
            position,
            change: WatchChange::Worker {
                lease,
                static_changed,
            },
        };
        v.encode()?;
        Ok(v)
    }
    pub fn catalog(
        position: WatchPosition,
        catalog_name: String,
        incarnation: String,
        descriptor_revision: u64,
        descriptor_sha256: [u8; 32],
    ) -> Result<Self, CodecError> {
        let v = Self {
            position,
            change: WatchChange::Catalog {
                catalog_name,
                incarnation,
                descriptor_revision,
                descriptor_sha256,
            },
        };
        v.encode()?;
        Ok(v)
    }
    fn feature(&self) -> u64 {
        match &self.change {
            WatchChange::Worker { .. } => FEATURE_WATCH_JOURNAL | FEATURE_WORKER_REGISTRY,
            WatchChange::WorkerTransportFenced { .. } => {
                FEATURE_WATCH_JOURNAL
                    | FEATURE_WORKER_REGISTRY
                    | crate::root::directory::FEATURE_ROOT_DIRECTORY
            }
            WatchChange::Catalog { .. } => FEATURE_WATCH_JOURNAL | FEATURE_SOURCE_PUBLICATION,
        }
    }
    pub fn require_scope(&self, scope: &[u8]) -> Result<(), CodecError> {
        match &self.change {
            WatchChange::Worker { .. } | WatchChange::WorkerTransportFenced { .. } => {
                worker::require_worker_registry_scope(scope)
            }
            WatchChange::Catalog { .. } if scope == SECURITY_SOURCE_PUBLICATION_SCOPE => Ok(()),
            _ => Err(bad()),
        }
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.position.append(&mut p)?;
        match &self.change {
            WatchChange::Worker {
                lease,
                static_changed,
            } => {
                if lease.revision != self.position.log.index
                    || *static_changed != (lease.registration_revision == lease.revision)
                {
                    return Err(bad());
                }
                let raw = lease.canonical_bytes()?;
                if raw.len() > MAX_WORKER_SMALL_PAYLOAD {
                    return Err(CodecError::Bounds);
                }
                p.push(1);
                p.push(u8::from(*static_changed));
                p.extend(
                    u32::try_from(raw.len())
                        .map_err(|_| CodecError::Bounds)?
                        .to_be_bytes(),
                );
                p.extend(raw);
            }
            WatchChange::WorkerTransportFenced {
                lease,
                certificate_sha256,
                revoked_actor_sha256,
            } => {
                if lease.revision >= self.position.log.index
                    || [*certificate_sha256, *revoked_actor_sha256].contains(&[0; 32])
                {
                    return Err(bad());
                }
                let raw = lease.canonical_bytes()?;
                if raw.len() > MAX_WORKER_SMALL_PAYLOAD {
                    return Err(CodecError::Bounds);
                }
                p.push(3);
                p.extend(certificate_sha256);
                p.extend(revoked_actor_sha256);
                p.extend(
                    u32::try_from(raw.len())
                        .map_err(|_| CodecError::Bounds)?
                        .to_be_bytes(),
                );
                p.extend(raw);
            }
            WatchChange::Catalog {
                catalog_name,
                incarnation,
                descriptor_revision,
                descriptor_sha256,
            } => {
                p.push(2);
                catalog_identity(
                    &mut p,
                    catalog_name,
                    incarnation,
                    *descriptor_revision,
                    *descriptor_sha256,
                )?;
            }
        }
        encode(
            Kind::WatchEvent,
            self.position.log.index,
            self.feature(),
            &p,
            MAX_WATCH_EVENT_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (revision, features, p) = decode(
            Kind::WatchEvent,
            bytes,
            FEATURE_WATCH_JOURNAL
                | FEATURE_WORKER_REGISTRY
                | FEATURE_SOURCE_PUBLICATION
                | crate::root::directory::FEATURE_ROOT_DIRECTORY,
            MAX_WATCH_EVENT_PAYLOAD,
        )?;
        let mut r = Cursor::new(p);
        let position = WatchPosition::read(&mut r)?;
        let change = match r.u8()? {
            1 => {
                let static_changed = match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(CodecError::NonCanonical),
                };
                let len = r.u32()? as usize;
                if len > MAX_WORKER_SMALL_PAYLOAD {
                    return Err(CodecError::Bounds);
                }
                let lease = WorkerLeaseRecord::decode_canonical(r.take(len)?)?;
                WatchChange::Worker {
                    lease,
                    static_changed,
                }
            }
            3 => {
                let certificate_sha256 =
                    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
                let revoked_actor_sha256 =
                    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
                let len = r.u32()? as usize;
                if len > MAX_WORKER_SMALL_PAYLOAD {
                    return Err(CodecError::Bounds);
                }
                let lease = WorkerLeaseRecord::decode_canonical(r.take(len)?)?;
                WatchChange::WorkerTransportFenced {
                    lease,
                    certificate_sha256,
                    revoked_actor_sha256,
                }
            }
            2 => WatchChange::Catalog {
                catalog_name: String::from_utf8(read_frame(&mut r, 2048)?)
                    .map_err(|_| CodecError::Utf8)?,
                incarnation: String::from_utf8(read_frame(&mut r, 2048)?)
                    .map_err(|_| CodecError::Utf8)?,
                descriptor_revision: r.u64()?,
                descriptor_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            },
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        let v = Self { position, change };
        if revision != position.log.index
            || features != v.feature()
            || v.encode()?.as_slice() != bytes
        {
            return Err(bad());
        }
        Ok(v)
    }
    /// Validate a retained transport-fence event against the exact durable
    /// revoked enrollment and its permanent Worker process identity.
    pub fn require_worker_transport_revocation(
        &self,
        actor_raw: &[u8],
        process_raw: &[u8],
    ) -> Result<(), CodecError> {
        use crate::root::directory::{RootActorEnrollment, RootActorProcess, RootActorRole};
        let WatchChange::WorkerTransportFenced {
            lease,
            certificate_sha256,
            revoked_actor_sha256,
        } = &self.change
        else {
            return Err(bad());
        };
        let (rev, actor) = RootActorEnrollment::decode(actor_raw)?;
        let (pr, index) = RootActorProcess::decode(process_raw)?;
        let i = &lease.fence.identity;
        if actor.active
            || actor.role != RootActorRole::Worker
            || actor.certificate_sha256 != *certificate_sha256
            || rev != self.position.log.index
            || pr > rev
            || actor.logical_id != i.worker_id
            || actor.process_incarnation != i.incarnation_id
            || actor.worker_admission_domain_id.as_deref() != Some(i.admission_domain_id.as_str())
            || <[u8; 32]>::from(Sha256::digest(actor_raw)) != *revoked_actor_sha256
            || index != RootActorProcess::for_actor(&actor)?
        {
            return Err(bad());
        }
        Ok(())
    }
    pub fn storage_bytes(&self, scope: &[u8]) -> Result<u64, CodecError> {
        self.require_scope(scope)?;
        worker::actual_record_bytes(
            &event_key(1, scope, self.position.sequence)?,
            &self.encode()?,
        )
    }
}
fn key(
    generation: u64,
    tag: u8,
    scope: &[u8],
    sequence: Option<u64>,
) -> Result<Vec<u8>, CodecError> {
    // This initial typed domain is the sole Worker scope; future typed families
    // extend the same journal after their own scope/placement qualification.
    require_watch_scope(scope)?;
    let mut k = generation_prefix(generation)?;
    k.extend([tag, 1]);
    framed(&mut k, scope)?;
    if let Some(seq) = sequence {
        if seq == 0 {
            return Err(bad());
        }
        framed(&mut k, &seq.to_be_bytes())?;
    }
    Ok(k)
}
pub fn event_key(generation: u64, scope: &[u8], sequence: u64) -> Result<Vec<u8>, CodecError> {
    key(generation, 21, scope, Some(sequence))
}
pub fn watermark_key(generation: u64, scope: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(generation, 22, scope, None)
}
pub fn event_range(generation: u64, scope: &[u8]) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let lo = key(generation, 21, scope, None)?;
    let hi = crate::state::prefix_upper_bound(&lo)?;
    Ok((lo, hi))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WatchRelativeValue {
    Event(WatchEvent),
    Watermark(WatchWatermark),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WatchRelativeRecord {
    pub scope_id: Vec<u8>,
    pub revision: u64,
    pub required_features: u64,
    pub value: WatchRelativeValue,
}
pub fn validate_watch_relative_record(
    auxiliary: bool,
    relative: &[u8],
    value: &[u8],
) -> Result<WatchRelativeRecord, CodecError> {
    let mut r = Cursor::new(relative);
    let tag = r.u8()?;
    if r.u8()? != 1 {
        return Err(CodecError::NonCanonical);
    }
    let scope = read_frame(&mut r, 128)?;
    require_watch_scope(&scope)?;
    let (canonical, revision, features, value) = match (tag, auxiliary) {
        (21, true) => {
            let raw = read_frame(&mut r, 8)?;
            let seq = u64::from_be_bytes(
                raw.as_slice()
                    .try_into()
                    .map_err(|_| CodecError::NonCanonical)?,
            );
            let event = WatchEvent::decode(value)?;
            event.require_scope(&scope)?;
            if event.position.sequence != seq {
                return Err(bad());
            }
            (
                event_key(1, &scope, seq)?,
                event.position.log.index,
                event.feature(),
                WatchRelativeValue::Event(event),
            )
        }
        (22, false) => {
            let watermark = WatchWatermark::decode(value)?;
            (
                watermark_key(1, &scope)?,
                watermark.revision(),
                FEATURE_WATCH_JOURNAL,
                WatchRelativeValue::Watermark(watermark),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    r.finish()?;
    if canonical.get(9..) != Some(relative) {
        return Err(CodecError::NonCanonical);
    }
    Ok(WatchRelativeRecord {
        scope_id: scope,
        revision,
        required_features: features,
        value,
    })
}
/// One committed policy has fixed slots and a deterministic byte ceiling.
/// The actual occupancy is also counted exactly so snapshot closure detects
/// missing, duplicate or malformed records. At most one eviction per append.
pub fn max_slot_bytes() -> Result<u64, CodecError> {
    u64::try_from(
        MAX_SCOPE_KEY_BYTES
            .checked_add(max_encoded_envelope_bytes(MAX_WATCH_EVENT_PAYLOAD)?)
            .ok_or(CodecError::Bounds)?,
    )
    .map_err(|_| CodecError::Bounds)
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WatchWatermark {
    pub max_events: u64,
    pub max_bytes: u64,
    pub used_bytes: u64,
    pub compacted: Option<WatchPosition>,
    pub newest: Option<WatchPosition>,
}
impl WatchWatermark {
    pub fn initial(max_events: u64) -> Result<Self, CodecError> {
        let v = Self {
            max_events,
            max_bytes: max_events
                .checked_mul(max_slot_bytes()?)
                .ok_or(CodecError::Bounds)?,
            used_bytes: 0,
            compacted: None,
            newest: None,
        };
        v.validate()?;
        Ok(v)
    }
    pub fn count(&self) -> Result<u64, CodecError> {
        seq(self.newest)
            .checked_sub(seq(self.compacted))
            .ok_or_else(bad)
    }
    pub fn revision(&self) -> u64 {
        rev(self.newest)
    }
    pub fn require_applied(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        self.validate()?;
        if self.newest.is_some_and(|p| !covers(p.log, applied)) {
            return Err(bad());
        }
        Ok(())
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        let mut p = Vec::new();
        optional_position(self.compacted, &mut p)?;
        optional_position(self.newest, &mut p)?;
        let count = self.count()?;
        if self.max_events == 0
            || self.max_events > MAX_WATCH_EVENTS
            || self.max_bytes
                != self
                    .max_events
                    .checked_mul(max_slot_bytes()?)
                    .ok_or(CodecError::Bounds)?
            || count > self.max_events
            || self.used_bytes > self.max_bytes
            || self.used_bytes
                > count
                    .checked_mul(max_slot_bytes()?)
                    .ok_or(CodecError::Bounds)?
            || (count == 0) != (self.used_bytes == 0)
            || (count == 0) != (self.newest.is_none())
            || self.compacted.is_some() && self.newest.is_none_or(|v| !follows(self.compacted, v))
        {
            return Err(bad());
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        for v in [self.max_events, self.max_bytes, self.used_bytes] {
            p.extend(v.to_be_bytes())
        }
        optional_position(self.compacted, &mut p)?;
        optional_position(self.newest, &mut p)?;
        encode(
            Kind::WatchWatermark,
            self.revision(),
            FEATURE_WATCH_JOURNAL,
            &p,
            MAX_WATERMARK_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (revision, features, p) = decode(
            Kind::WatchWatermark,
            bytes,
            FEATURE_WATCH_JOURNAL,
            MAX_WATERMARK_PAYLOAD,
        )?;
        let mut r = Cursor::new(p);
        let v = Self {
            max_events: r.u64()?,
            max_bytes: r.u64()?,
            used_bytes: r.u64()?,
            compacted: read_position(&mut r)?,
            newest: read_position(&mut r)?,
        };
        r.finish()?;
        v.validate()?;
        if revision != v.revision()
            || features != FEATURE_WATCH_JOURNAL
            || v.encode()?.as_slice() != bytes
        {
            return Err(bad());
        }
        Ok(v)
    }
    pub fn oldest_required_for_append(&self) -> Result<Option<u64>, CodecError> {
        self.validate()?;
        Ok((self.count()? == self.max_events).then_some(
            seq(self.compacted)
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
        ))
    }
    pub fn append_worker(
        &self,
        scope: &[u8],
        log: PersistedLogId,
        lease: WorkerLeaseRecord,
        static_changed: bool,
        oldest: Option<&WatchEvent>,
    ) -> Result<WatchAppend, CodecError> {
        self.append_change(
            scope,
            log,
            WatchChange::Worker {
                lease,
                static_changed,
            },
            oldest,
        )
    }
    pub fn append_catalog(
        &self,
        scope: &[u8],
        log: PersistedLogId,
        catalog_name: String,
        incarnation: String,
        descriptor_revision: u64,
        descriptor_sha256: [u8; 32],
        oldest: Option<&WatchEvent>,
    ) -> Result<WatchAppend, CodecError> {
        self.append_change(
            scope,
            log,
            WatchChange::Catalog {
                catalog_name,
                incarnation,
                descriptor_revision,
                descriptor_sha256,
            },
            oldest,
        )
    }
    pub fn append_change(
        &self,
        scope: &[u8],
        log: PersistedLogId,
        change: WatchChange,
        oldest: Option<&WatchEvent>,
    ) -> Result<WatchAppend, CodecError> {
        self.validate()?;
        require_watch_scope(scope)?;
        event_log(log)?;
        if self.newest.is_some_and(|p| !later(p.log, log)) {
            return Err(bad());
        }
        let event = WatchEvent {
            position: WatchPosition {
                sequence: seq(self.newest).checked_add(1).ok_or(CodecError::Bounds)?,
                log,
            },
            change,
        };
        event.require_scope(scope)?;
        event.encode()?;
        let mut next = *self;
        let evict = match (self.oldest_required_for_append()?, oldest) {
            (None, None) => None,
            (Some(expected), Some(old)) => {
                if old.position.sequence != expected
                    || !follows(self.compacted, old.position)
                    || old.position.log.index > self.revision()
                    || self.newest.is_some_and(|p| {
                        old.position.log.index < p.log.index && !later(old.position.log, p.log)
                    })
                    || self.count()? == 1 && Some(old.position) != self.newest
                {
                    return Err(bad());
                }
                next.used_bytes = next
                    .used_bytes
                    .checked_sub(old.storage_bytes(scope)?)
                    .ok_or_else(bad)?;
                next.compacted = Some(old.position);
                Some(old.position)
            }
            _ => return Err(bad()),
        };
        next.newest = Some(event.position);
        next.used_bytes = next
            .used_bytes
            .checked_add(event.storage_bytes(scope)?)
            .ok_or(CodecError::Bounds)?;
        next.validate()?;
        Ok(WatchAppend { next, event, evict })
    }
    /// Strict closure over the retained exact small history in canonical order.
    pub fn verify_retained<'a>(
        &self,
        scope: &[u8],
        events: impl IntoIterator<Item = &'a WatchEvent>,
    ) -> Result<(), CodecError> {
        self.validate()?;
        require_watch_scope(scope)?;
        let mut position = self.compacted;
        let mut bytes = 0u64;
        let mut count = 0u64;
        for e in events {
            count = count.checked_add(1).ok_or(CodecError::Bounds)?;
            if count > self.max_events
                || e.position.sequence != seq(position).checked_add(1).ok_or(CodecError::Bounds)?
                || !follows(position, e.position)
            {
                return Err(bad());
            }
            bytes = bytes
                .checked_add(e.storage_bytes(scope)?)
                .ok_or(CodecError::Bounds)?;
            position = Some(e.position);
        }
        if position != self.newest || count != self.count()? || bytes != self.used_bytes {
            return Err(bad());
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WatchAppend {
    pub next: WatchWatermark,
    pub event: WatchEvent,
    pub evict: Option<WatchPosition>,
}
/// One incremental bounded snapshot proof for a watch-qualified scope. The
/// sole generation scan feeds ordered event records, then the same selected
/// current lease rows. No separate history copy or state authority.
pub struct WatchClosure {
    scope: Vec<u8>,
    watermark: WatchWatermark,
    position: Option<WatchPosition>,
    bytes: u64,
    count: u64,
    latest: BTreeMap<String, (u64, [u8; 32], Option<(u64, [u8; 32], [u8; 32])>)>,
    events_finished: bool,
}
fn lease_digest(lease: &WorkerLeaseRecord) -> Result<[u8; 32], CodecError> {
    let mut digest = Sha256::new();
    digest.update(b"pangrova.meta.watch.lease.v1\0");
    digest.update(lease.canonical_bytes()?);
    Ok(digest.finalize().into())
}
impl WatchClosure {
    pub fn new(scope: &[u8], watermark: WatchWatermark) -> Result<Self, CodecError> {
        require_watch_scope(scope)?;
        watermark.validate()?;
        Ok(Self {
            scope: scope.to_vec(),
            watermark,
            position: watermark.compacted,
            bytes: 0,
            count: 0,
            latest: BTreeMap::new(),
            events_finished: false,
        })
    }
    pub fn event(&mut self, event: &WatchEvent) -> Result<(), CodecError> {
        if self.events_finished {
            return Err(bad());
        }
        event.require_scope(&self.scope)?;
        let count = self.count.checked_add(1).ok_or(CodecError::Bounds)?;
        if count > self.watermark.max_events
            || event.position.sequence
                != seq(self.position)
                    .checked_add(1)
                    .ok_or(CodecError::Bounds)?
            || !follows(self.position, event.position)
        {
            return Err(bad());
        }
        let bytes = self
            .bytes
            .checked_add(event.storage_bytes(&self.scope)?)
            .ok_or(CodecError::Bounds)?;
        if bytes > self.watermark.max_bytes {
            return Err(bad());
        }
        match &event.change {
            WatchChange::Worker { lease, .. } => {
                self.latest.insert(
                    lease.fence.identity.worker_id.clone(),
                    (lease.revision, lease_digest(lease)?, None),
                );
            }
            WatchChange::WorkerTransportFenced {
                lease,
                certificate_sha256,
                revoked_actor_sha256,
            } => {
                self.latest.insert(
                    lease.fence.identity.worker_id.clone(),
                    (
                        lease.revision,
                        lease_digest(lease)?,
                        Some((
                            event.position.log.index,
                            *certificate_sha256,
                            *revoked_actor_sha256,
                        )),
                    ),
                );
            }
            WatchChange::Catalog {
                catalog_name,
                incarnation,
                descriptor_revision,
                descriptor_sha256,
            } => {
                self.latest.insert(
                    catalog_name.clone(),
                    (
                        event.position.log.index,
                        catalog_digest(
                            catalog_name,
                            incarnation,
                            *descriptor_revision,
                            *descriptor_sha256,
                        )?,
                        None,
                    ),
                );
            }
        }
        self.count = count;
        self.bytes = bytes;
        self.position = Some(event.position);
        Ok(())
    }
    pub fn finish_events(&mut self) -> Result<(), CodecError> {
        if self.position != self.watermark.newest
            || self.count != self.watermark.count()?
            || self.bytes != self.watermark.used_bytes
        {
            return Err(bad());
        }
        self.events_finished = true;
        Ok(())
    }
    #[cfg(test)]
    fn current_lease(&mut self, lease: &WorkerLeaseRecord) -> Result<(), CodecError> {
        if !self.events_finished || self.scope != worker::WORKER_REGISTRY_SCOPE {
            return Err(bad());
        }
        let id = &lease.fence.identity.worker_id;
        match self.latest.remove(id) {
            Some((revision, sha, fence)) => {
                if revision != lease.revision || sha != lease_digest(lease)? || fence.is_some() {
                    return Err(bad());
                }
            }
            None => {
                if lease.revision > rev(self.watermark.compacted) {
                    return Err(bad());
                }
            }
        }
        Ok(())
    }
    /// Join current physical Worker membership to its exact permanent root
    /// actor. A valid image cannot omit the latest still-retained revocation
    /// even with a rechecksummed dense watermark and unchanged lease.
    pub fn current_worker_lease(
        &mut self,
        lease: &WorkerLeaseRecord,
        actor_raw: &[u8],
        process_raw: &[u8],
    ) -> Result<(), CodecError> {
        use crate::root::directory::{RootActorEnrollment, RootActorProcess, RootActorRole};
        if !self.events_finished || self.scope != worker::WORKER_REGISTRY_SCOPE {
            return Err(bad());
        }
        let (rev, actor) = RootActorEnrollment::decode(actor_raw)?;
        let (pr, index) = RootActorProcess::decode(process_raw)?;
        let id = &lease.fence.identity;
        if actor.role != RootActorRole::Worker
            || actor.logical_id != id.worker_id
            || actor.process_incarnation != id.incarnation_id
            || actor.worker_admission_domain_id.as_deref() != Some(id.admission_domain_id.as_str())
            || pr > rev
            || index != RootActorProcess::for_actor(&actor)?
            || actor.active && rev > lease.revision
            || !actor.active && rev <= lease.revision
        {
            return Err(bad());
        }
        let expected = if actor.active {
            None
        } else {
            Some((
                rev,
                actor.certificate_sha256,
                <[u8; 32]>::from(Sha256::digest(actor_raw)),
            ))
        };
        match self.latest.remove(&id.worker_id) {
            Some((revision, sha, fence)) => {
                if revision != lease.revision || sha != lease_digest(lease)? || fence != expected {
                    return Err(bad());
                }
            }
            None => {
                if lease.revision.max(if actor.active { 0 } else { rev })
                    > crate::watch::rev(self.watermark.compacted)
                {
                    return Err(bad());
                }
            }
        }
        Ok(())
    }
    pub fn current_catalog(
        &mut self,
        name: &str,
        incarnation: &str,
        descriptor_revision: u64,
        descriptor_sha256: [u8; 32],
        current_record_revision: u64,
    ) -> Result<(), CodecError> {
        self.current_catalog_with_initial(
            name,
            incarnation,
            descriptor_revision,
            descriptor_sha256,
            current_record_revision,
            0,
        )
    }
    /// Initial imported catalog revision is authorized only by the independently
    /// verified immutable bootstrap roster cutoff. Any retained event must still
    /// match the exact current row, including a later conflicting event.
    pub fn current_catalog_with_initial(
        &mut self,
        name: &str,
        incarnation: &str,
        descriptor_revision: u64,
        descriptor_sha256: [u8; 32],
        current_record_revision: u64,
        verified_initial_through: u64,
    ) -> Result<(), CodecError> {
        if !self.events_finished
            || self.scope != SECURITY_SOURCE_PUBLICATION_SCOPE
            || current_record_revision == 0
        {
            return Err(bad());
        }
        let digest = catalog_digest(name, incarnation, descriptor_revision, descriptor_sha256)?;
        match self.latest.remove(name) {
            Some((revision, sha, fence)) => {
                if revision != current_record_revision || sha != digest || fence.is_some() {
                    return Err(bad());
                }
            }
            None => {
                if current_record_revision
                    > rev(self.watermark.compacted).max(verified_initial_through)
                {
                    return Err(bad());
                }
            }
        }
        Ok(())
    }
    pub fn finish(self) -> Result<(), CodecError> {
        if !self.events_finished || !self.latest.is_empty() {
            return Err(bad());
        }
        Ok(())
    }
}
/// A cursor is not an authorization or a client-chosen read barrier. A future
/// service authenticates route/actor and seals this value from the exact list
/// or last complete page. Election may change leader without changing scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WatchCursor {
    pub route: MetaScopeRoute,
    pub generation: u64,
    pub applied: PersistedLogId,
    pub after: Option<WatchPosition>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WatchResume {
    Continue,
    ResyncRequired,
}
impl WatchCursor {
    pub fn from_snapshot(
        route: MetaScopeRoute,
        generation: u64,
        applied: PersistedLogId,
        watermark: &WatchWatermark,
    ) -> Result<Self, CodecError> {
        route.validate()?;
        require_watch_scope(&route.scope_id)?;
        watermark.require_applied(applied)?;
        if generation == 0 {
            return Err(bad());
        }
        Ok(Self {
            route,
            generation,
            applied,
            after: watermark.newest,
        })
    }
    pub fn required_anchor(&self, watermark: &WatchWatermark) -> Option<u64> {
        let after = seq(self.after);
        (after > seq(watermark.compacted) && after <= seq(watermark.newest)).then_some(after)
    }
    pub fn preflight_resume(
        &self,
        route: &MetaScopeRoute,
        generation: u64,
        applied: PersistedLogId,
        watermark: &WatchWatermark,
    ) -> Result<WatchResume, CodecError> {
        watermark.validate()?;
        route.validate()?;
        require_watch_scope(&route.scope_id)?;
        watermark.require_applied(applied)?;
        if generation == 0 {
            return Err(bad());
        }
        if self.route != *route
            || self.generation != generation
            || self.applied != applied && !later(self.applied, applied)
            || self.after.is_some_and(|p| !covers(p.log, self.applied))
            || seq(self.after) < seq(watermark.compacted)
            || seq(self.after) > seq(watermark.newest)
        {
            return Ok(WatchResume::ResyncRequired);
        }
        Ok(WatchResume::Continue)
    }
    pub fn check_resume(
        &self,
        route: &MetaScopeRoute,
        generation: u64,
        applied: PersistedLogId,
        watermark: &WatchWatermark,
        anchor: Option<&WatchEvent>,
    ) -> Result<WatchResume, CodecError> {
        if self.preflight_resume(route, generation, applied, watermark)? != WatchResume::Continue {
            return Ok(WatchResume::ResyncRequired);
        }
        let expected = if seq(self.after) == seq(watermark.compacted) {
            watermark.compacted
        } else {
            let Some(a) = anchor else { return Err(bad()) };
            a.require_scope(&route.scope_id)?;
            if a.position.sequence != seq(self.after) {
                return Err(bad());
            }
            Some(a.position)
        };
        if expected != self.after {
            return Ok(WatchResume::ResyncRequired);
        }
        Ok(WatchResume::Continue)
    }
    pub fn advance(&self, event: &WatchEvent) -> Result<Self, CodecError> {
        event.require_scope(&self.route.scope_id)?;
        if event.position.sequence != seq(self.after).checked_add(1).ok_or(CodecError::Bounds)?
            || !later(self.applied, event.position.log)
        {
            return Err(bad());
        }
        Ok(Self {
            applied: event.position.log,
            after: Some(event.position),
            ..self.clone()
        })
    }
    /// Only after exhausting the exact selected journal range, not after a page
    /// with additional events. No event sequence is fabricated for Raft gaps.
    pub fn complete(
        &self,
        applied: PersistedLogId,
        watermark: &WatchWatermark,
    ) -> Result<Self, CodecError> {
        watermark.require_applied(applied)?;
        if self.after != watermark.newest || !covers(self.applied, applied) {
            return Err(bad());
        }
        Ok(Self {
            applied,
            ..self.clone()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::InstantValue;
    use crate::worker::{WorkerFence, WorkerIdentity, WorkerLifecycle, WORKER_REGISTRY_SCOPE};
    fn log(index: u64, term: u64, node_id: u64) -> PersistedLogId {
        PersistedLogId {
            term,
            node_id,
            index,
        }
    }
    fn lease(revision: u64, registration_revision: u64) -> WorkerLeaseRecord {
        WorkerLeaseRecord {
            fence: WorkerFence {
                identity: WorkerIdentity {
                    worker_id: "ordinary-worker".into(),
                    admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
                    incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
                },
                generation: 1,
                token: 1,
            },
            revision,
            registration_revision,
            registration_record_sha256: [3; 32],
            lifecycle: WorkerLifecycle::Ready,
            expires_at: InstantValue {
                epoch_second: 100,
                nano: 0,
            },
        }
    }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"system".to_vec(),
            scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        }
    }
    #[test]
    fn transport_fence_requires_positive_current_root_revocation_and_cannot_be_omitted() {
        use crate::root::directory::{RootActorEnrollment, RootActorProcess, RootActorRole};
        let scope = WORKER_REGISTRY_SCOPE;
        let l = lease(2, 2);
        let i = &l.fence.identity;
        let mut actor = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: b"cluster".to_vec(),
            certificate_sha256: [7; 32],
            role: RootActorRole::Worker,
            logical_id: i.worker_id.clone(),
            process_incarnation: i.incarnation_id.clone(),
            worker_admission_domain_id: Some(i.admission_domain_id.clone()),
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![scope.to_vec()],
        };
        let process = RootActorProcess::for_actor(&actor)
            .unwrap()
            .encode(1)
            .unwrap();
        let active = actor.encode(1).unwrap();
        actor.active = false;
        let revoked = actor.encode(4).unwrap();
        let digest = Sha256::digest(&revoked).into();
        let initial = WatchWatermark::initial(2).unwrap();
        let a = initial
            .append_worker(scope, log(2, 1, 1), l.clone(), true, None)
            .unwrap();
        let b = a
            .next
            .append_change(
                scope,
                log(4, 1, 1),
                WatchChange::WorkerTransportFenced {
                    lease: l.clone(),
                    certificate_sha256: [7; 32],
                    revoked_actor_sha256: digest,
                },
                None,
            )
            .unwrap();
        assert_eq!(
            WatchEvent::decode(&b.event.encode().unwrap()).unwrap(),
            b.event
        );
        b.event
            .require_worker_transport_revocation(&revoked, &process)
            .unwrap();
        assert!(b
            .event
            .require_worker_transport_revocation(&active, &process)
            .is_err());
        assert!(b
            .event
            .require_scope(SECURITY_SOURCE_PUBLICATION_SCOPE)
            .is_err());
        let mut c = WatchClosure::new(scope, b.next).unwrap();
        c.event(&a.event).unwrap();
        c.event(&b.event).unwrap();
        c.finish_events().unwrap();
        c.current_worker_lease(&l, &revoked, &process).unwrap();
        c.finish().unwrap();
        let mut omitted = WatchClosure::new(scope, a.next).unwrap();
        omitted.event(&a.event).unwrap();
        omitted.finish_events().unwrap();
        assert!(omitted
            .current_worker_lease(&l, &revoked, &process)
            .is_err());
        let mut active_closure = WatchClosure::new(scope, b.next).unwrap();
        active_closure.event(&a.event).unwrap();
        active_closure.event(&b.event).unwrap();
        active_closure.finish_events().unwrap();
        assert!(active_closure
            .current_worker_lease(&l, &active, &process)
            .is_err());
        let mut bad_event = b.event.clone();
        if let WatchChange::WorkerTransportFenced { lease, .. } = &mut bad_event.change {
            lease.revision = 4
        }
        assert!(bad_event.encode().is_err());
    }
    #[test]
    fn ring_retains_dense_events_despite_unrelated_raft_revisions() {
        let scope = WORKER_REGISTRY_SCOPE;
        let m = WatchWatermark::initial(2).unwrap();
        let a = m
            .append_worker(scope, log(2, 1, 1), lease(2, 2), true, None)
            .unwrap();
        let b = a
            .next
            .append_worker(scope, log(9, 1, 1), lease(9, 2), false, None)
            .unwrap();
        assert_eq!(b.next.count().unwrap(), 2);
        assert_eq!(b.next.oldest_required_for_append().unwrap(), Some(1));
        assert!(b
            .next
            .append_worker(scope, log(12, 2, 2), lease(12, 2), false, None)
            .is_err());
        let c = b
            .next
            .append_worker(scope, log(12, 2, 2), lease(12, 2), false, Some(&a.event))
            .unwrap();
        assert_eq!(c.evict, Some(a.event.position));
        assert_eq!(c.event.position.sequence, 3);
        c.next.verify_retained(scope, [&b.event, &c.event]).unwrap();
        assert!(c.next.verify_retained(scope, [&c.event]).is_err());
        assert!(c.next.verify_retained(scope, [&c.event, &b.event]).is_err());
        assert_eq!(
            WatchWatermark::decode(&c.next.encode().unwrap()).unwrap(),
            c.next
        );
        assert_eq!(
            WatchEvent::decode(&c.event.encode().unwrap()).unwrap(),
            c.event
        );
    }
    #[test]
    fn expired_history_or_changed_route_resync_but_new_leader_continues() {
        let scope = WORKER_REGISTRY_SCOPE;
        let m = WatchWatermark::initial(1).unwrap();
        let zero = WatchCursor::from_snapshot(route(), 1, log(1, 1, 1), &m).unwrap();
        let a = m
            .append_worker(scope, log(2, 1, 1), lease(2, 2), true, None)
            .unwrap();
        let after = zero.advance(&a.event).unwrap();
        let b = a
            .next
            .append_worker(scope, log(6, 2, 2), lease(6, 2), false, Some(&a.event))
            .unwrap();
        assert_eq!(
            zero.check_resume(&route(), 1, log(7, 2, 2), &b.next, None)
                .unwrap(),
            WatchResume::ResyncRequired
        );
        assert_eq!(
            after
                .check_resume(&route(), 1, log(7, 2, 2), &b.next, None)
                .unwrap(),
            WatchResume::Continue
        );
        let finished = after
            .advance(&b.event)
            .unwrap()
            .complete(log(7, 2, 2), &b.next)
            .unwrap();
        assert_eq!(finished.after, Some(b.event.position));
        assert_eq!(
            finished
                .check_resume(&route(), 2, log(8, 2, 2), &b.next, Some(&b.event))
                .unwrap(),
            WatchResume::ResyncRequired
        );
        let mut moved = route();
        moved.owner_epoch += 1;
        assert_eq!(
            finished
                .check_resume(&moved, 1, log(8, 2, 2), &b.next, Some(&b.event))
                .unwrap(),
            WatchResume::ResyncRequired
        );
        assert_eq!(
            finished
                .check_resume(&route(), 1, log(7, 3, 3), &b.next, Some(&b.event))
                .unwrap(),
            WatchResume::ResyncRequired
        );
    }
    #[test]
    fn malformed_and_gap_are_not_empty_success() {
        let scope = WORKER_REGISTRY_SCOPE;
        let m = WatchWatermark::initial(2).unwrap();
        let a = m
            .append_worker(scope, log(2, 1, 1), lease(2, 2), true, None)
            .unwrap();
        let b = a
            .next
            .append_worker(scope, log(7, 1, 1), lease(7, 2), false, None)
            .unwrap();
        let cursor = WatchCursor::from_snapshot(route(), 1, log(1, 1, 1), &m).unwrap();
        assert!(cursor.advance(&b.event).is_err());
        assert!(cursor.complete(log(8, 1, 1), &b.next).is_err());
        assert!(b
            .next
            .append_worker(scope, log(8, 1, 1), lease(8, 8), false, Some(&a.event))
            .is_err());
        assert!(WatchWatermark::initial(0).is_err());
        let mut raw = b.event.encode().unwrap();
        raw[28] ^= 1;
        assert!(WatchEvent::decode(&raw).is_err());
        let mut cursor = cursor.advance(&a.event).unwrap();
        assert!(cursor
            .check_resume(&route(), 1, log(8, 1, 1), &b.next, None)
            .is_err());
        cursor.after.as_mut().unwrap().log.node_id = 99;
        assert_eq!(
            cursor
                .check_resume(&route(), 1, log(8, 1, 1), &b.next, Some(&a.event))
                .unwrap(),
            WatchResume::ResyncRequired
        );
    }
    #[test]
    fn exact_relative_records_and_snapshot_current_lease_closure() {
        let s = WORKER_REGISTRY_SCOPE;
        let initial = WatchWatermark::initial(2).unwrap();
        let a = initial
            .append_worker(s, log(2, 1, 1), lease(2, 2), true, None)
            .unwrap();
        let b = a
            .next
            .append_worker(s, log(6, 2, 2), lease(6, 2), false, None)
            .unwrap();
        let raw = a.event.encode().unwrap();
        let key = event_key(9, s, 1).unwrap();
        assert!(matches!(
            validate_watch_relative_record(true, &key[9..], &raw)
                .unwrap()
                .value,
            WatchRelativeValue::Event(_)
        ));
        assert!(validate_watch_relative_record(false, &key[9..], &raw).is_err());
        assert!(
            validate_watch_relative_record(true, &event_key(9, s, 2).unwrap()[9..], &raw).is_err()
        );
        let wm = watermark_key(9, s).unwrap();
        assert!(matches!(
            validate_watch_relative_record(false, &wm[9..], &b.next.encode().unwrap())
                .unwrap()
                .value,
            WatchRelativeValue::Watermark(_)
        ));
        let mut closure = WatchClosure::new(s, b.next).unwrap();
        closure.event(&a.event).unwrap();
        closure.event(&b.event).unwrap();
        closure.finish_events().unwrap();
        closure.current_lease(&lease(6, 2)).unwrap();
        closure.finish().unwrap();
        let mut wrong = WatchClosure::new(s, b.next).unwrap();
        wrong.event(&a.event).unwrap();
        wrong.event(&b.event).unwrap();
        wrong.finish_events().unwrap();
        assert!(wrong.current_lease(&lease(7, 2)).is_err());
        assert!(a
            .next
            .append_worker(s, log(7, 0, 1), lease(7, 2), false, None)
            .is_err());
    }

    #[test]
    fn exact_selected_full_log_identity_and_same_term_advanced_node() {
        let s = WORKER_REGISTRY_SCOPE;
        let a = WatchWatermark::initial(2)
            .unwrap()
            .append_worker(s, log(2, 1, 1), lease(2, 2), true, None)
            .unwrap();
        assert!(a.next.require_applied(log(2, 1, 2)).is_err());
        assert!(a.next.require_applied(log(3, 0, 99)).is_err());
        assert!(a.next.require_applied(log(3, 1, 2)).is_ok());
        let b = a
            .next
            .append_worker(s, log(3, 1, 2), lease(3, 2), false, None)
            .unwrap();
        assert!(b.next.require_applied(log(3, 1, 1)).is_err());
        assert!(b
            .next
            .append_worker(s, log(4, 1, 1), lease(4, 2), false, Some(&a.event))
            .is_err());
    }

    #[test]
    fn catalog_events_share_same_ring_but_exact_scope_and_current_descriptor() {
        let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
        let m = WatchWatermark::initial(2).unwrap();
        let a = m
            .append_catalog(
                scope,
                log(2, 1, 1),
                "catalog".into(),
                "incarnation".into(),
                1,
                [1; 32],
                None,
            )
            .unwrap();
        let b = a
            .next
            .append_catalog(
                scope,
                log(4, 1, 1),
                "catalog".into(),
                "incarnation".into(),
                2,
                [2; 32],
                None,
            )
            .unwrap();
        assert_eq!(
            WatchEvent::decode(&b.event.encode().unwrap()).unwrap(),
            b.event
        );
        assert!(b.event.require_scope(WORKER_REGISTRY_SCOPE).is_err());
        assert!(m
            .append_worker(scope, log(2, 1, 1), lease(2, 2), true, None)
            .is_err());
        let c = b
            .next
            .append_catalog(
                scope,
                log(9, 1, 1),
                "other".into(),
                "other-inc".into(),
                1,
                [3; 32],
                Some(&a.event),
            )
            .unwrap();
        assert_eq!(c.evict, Some(a.event.position));
        let mut closure = WatchClosure::new(scope, c.next).unwrap();
        closure.event(&b.event).unwrap();
        closure.event(&c.event).unwrap();
        closure.finish_events().unwrap();
        assert!(closure.current_lease(&lease(9, 9)).is_err());
        closure
            .current_catalog("catalog", "incarnation", 2, [2; 32], 4)
            .unwrap();
        closure
            .current_catalog("other", "other-inc", 1, [3; 32], 9)
            .unwrap();
        closure.finish().unwrap();
        let mut bad = WatchClosure::new(scope, c.next).unwrap();
        bad.event(&b.event).unwrap();
        bad.event(&c.event).unwrap();
        bad.finish_events().unwrap();
        assert!(bad
            .current_catalog("catalog", "incarnation", 2, [9; 32], 4)
            .is_err());
        assert!(validate_watch_relative_record(
            true,
            &event_key(1, WORKER_REGISTRY_SCOPE, 2).unwrap()[9..],
            &b.event.encode().unwrap()
        )
        .is_err());
        assert!(validate_watch_relative_record(
            true,
            &event_key(1, scope, 2).unwrap()[9..],
            &b.event.encode().unwrap()
        )
        .is_ok());
    }
}
#[cfg(test)]
mod catalog_java_fixture_golden {
    use super::*;
    #[test]
    fn exact_catalog_event_golden() {
        let hash = [0x44; 32];
        let event = WatchEvent::catalog(
            WatchPosition {
                sequence: 5,
                log: PersistedLogId {
                    term: 2,
                    node_id: 3,
                    index: 19,
                },
            },
            "lake-地".into(),
            "catalog-inc".into(),
            7,
            hash,
        )
        .unwrap();
        let raw = event.encode().unwrap();
        println!(
            "EVENT={}",
            raw.iter().map(|b| format!("{b:02x}")).collect::<String>()
        );
        assert_eq!(WatchEvent::decode(&raw).unwrap(), event);
    }
}
