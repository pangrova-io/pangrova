//! Exact complete initial catalog cache observation, same physical group
//! revision and original dense catalog invalidation watermark. This does
//! not grant readiness unless actual qualified cache owner completed the
//! selected roster and the same state-machine apply rechecks current cut.
use crate::{
    command::MetaScopeRoute,
    coordinator::{
        CoordinatorFence, CoordinatorInvalidationMark, CoordinatorMember,
        VerifiedInvalidationBaseline, COORDINATOR_REGISTRY_SCOPE,
    },
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    storage::{CodecError, Cursor, PersistedLogId},
    watch::{WatchPosition, WatchWatermark},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatorCacheBaseline {
    pub catalog_route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub generation: u64,
    pub activation_version: u64,
    pub newest: Option<WatchPosition>,
    pub registration_revision: u64,
    pub registration_sha256: [u8; 32],
    pub catalog_count: u64,
    pub catalog_roster_sha256: [u8; 32],
}
impl CoordinatorCacheBaseline {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.catalog_route.validate()?;
        if self.catalog_route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.generation == 0
            || self.activation_version == 0
            || self.registration_revision == 0
            || self.registration_revision > self.applied.index
            || [self.registration_sha256, self.catalog_roster_sha256].contains(&[0; 32])
            || self.newest.is_some_and(|x| {
                x.sequence == 0 || x.sequence > i64::MAX as u64 || !x.log.at_or_before(self.applied)
            })
        {
            return Err(CodecError::Inconsistent);
        }
        self.catalog_route.append(p)?;
        self.applied.append_payload(p);
        p.extend(self.generation.to_be_bytes());
        p.extend(self.activation_version.to_be_bytes());
        match self.newest {
            None => p.push(0),
            Some(w) => {
                p.push(1);
                p.extend(w.sequence.to_be_bytes());
                w.log.append_payload(p)
            }
        }
        p.extend(self.registration_revision.to_be_bytes());
        p.extend(self.registration_sha256);
        p.extend(self.catalog_count.to_be_bytes());
        p.extend(self.catalog_roster_sha256);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            catalog_route: MetaScopeRoute::read(c)?,
            applied: PersistedLogId::read_payload(c)?,
            generation: c.u64()?,
            activation_version: c.u64()?,
            newest: match c.u8()? {
                0 => None,
                1 => Some(WatchPosition {
                    sequence: c.u64()?,
                    log: PersistedLogId::read_payload(c)?,
                }),
                _ => return Err(CodecError::NonCanonical),
            },
            registration_revision: c.u64()?,
            registration_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            catalog_count: c.u64()?,
            catalog_roster_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-COORDINATOR-CATALOG-BASELINE-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(Sha256::digest(self.canonical_bytes()?).into())
    }
    pub fn decode(p: &[u8]) -> Result<Self, CodecError> {
        let mut c = Cursor::new(p);
        let d = b"PANGROVA-META-COORDINATOR-CATALOG-BASELINE-V1\0";
        if c.take(d.len())? != d {
            return Err(CodecError::Schema);
        }
        let v = Self::read(&mut c)?;
        c.finish()?;
        if v.canonical_bytes()? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    /// Actual Apply caller passes exact selected catalog watermark and raw
    /// route/generation from the same physical root/registry group. No index
    /// comparison across independent groups. Complete proof authorizer is the
    /// original current enrolled Coordinator and server's fixed roster seal.
    pub fn require_current(
        &self,
        member: &CoordinatorMember,
        expected: &CoordinatorFence,
        registry: &MetaScopeRoute,
        current_catalog: &MetaScopeRoute,
        generation: u64,
        activation: u64,
        previous: PersistedLogId,
        watermark: &WatchWatermark,
    ) -> Result<VerifiedInvalidationBaseline, CodecError> {
        self.canonical_bytes()?;
        registry.validate()?;
        watermark.require_applied(previous)?;
        if registry.scope_id != COORDINATOR_REGISTRY_SCOPE
            || registry.cluster_incarnation != self.catalog_route.cluster_incarnation
            || registry.group_id != self.catalog_route.group_id
            || current_catalog != &self.catalog_route
            || self.generation != generation
            || self.activation_version != activation
            || self.newest != watermark.newest
            || !self.applied.at_or_before(previous)
            || member.fence != *expected
            || member.registration_revision != self.registration_revision
            || member.registration.digest() != Ok(self.registration_sha256)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(VerifiedInvalidationBaseline {
            fence: expected.clone(),
            registration_sha256: self.registration_sha256,
            registration_revision: self.registration_revision,
            position: self.newest.map_or(
                CoordinatorInvalidationMark::Empty,
                CoordinatorInvalidationMark::Position,
            ),
            baseline_applied_revision: self.applied.index,
        })
    }
}

impl Serialize for CoordinatorCacheBaseline {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.canonical_bytes().map_err(serde::ser::Error::custom)?)
    }
}
impl<'de> Deserialize<'de> for CoordinatorCacheBaseline {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let bytes = Vec::<u8>::deserialize(deserializer)?;
        Self::decode(&bytes).map_err(serde::de::Error::custom)
    }
}
/// One bounded contiguous original catalog invalidation page, not a fresh
/// roster or independent journal. From/to are full exact producing LogIds.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorInvalidationProgress {
    pub catalog_route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub generation: u64,
    pub activation_version: u64,
    pub from: Option<WatchPosition>,
    pub to: Option<WatchPosition>,
    pub events_sha256: [u8; 32],
    pub event_count: u16,
    pub registration_revision: u64,
    pub registration_sha256: [u8; 32],
}
fn append_position(p: &mut Vec<u8>, value: Option<WatchPosition>) -> Result<(), CodecError> {
    match value {
        None => p.push(0),
        Some(v) => {
            CoordinatorInvalidationMark::Position(v).validate()?;
            p.push(1);
            p.extend(v.sequence.to_be_bytes());
            v.log.append_payload(p)
        }
    }
    Ok(())
}
fn read_position(c: &mut Cursor<'_>) -> Result<Option<WatchPosition>, CodecError> {
    match c.u8()? {
        0 => Ok(None),
        1 => Ok(Some(WatchPosition {
            sequence: c.u64()?,
            log: PersistedLogId::read_payload(c)?,
        })),
        _ => Err(CodecError::NonCanonical),
    }
}
impl CoordinatorInvalidationProgress {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.catalog_route.validate()?;
        let from = self.from.map_or(0, |v| v.sequence);
        let to = self.to.map_or(0, |v| v.sequence);
        if self.catalog_route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.generation == 0
            || self.activation_version == 0
            || self.registration_revision == 0
            || self.registration_revision > self.applied.index
            || self.event_count > 128
            || to.checked_sub(from) != Some(u64::from(self.event_count))
            || [self.events_sha256, self.registration_sha256].contains(&[0; 32])
            || self.from.is_some_and(|v| !v.log.at_or_before(self.applied))
            || self.to.is_some_and(|v| !v.log.at_or_before(self.applied))
            || match (self.from, self.to) {
                (Some(a), Some(b)) => {
                    !a.log.at_or_before(b.log)
                        || (a.sequence == b.sequence && a != b)
                        || (a.sequence < b.sequence && a.log.index >= b.log.index)
                }
                (Some(_), None) => true,
                _ => false,
            }
        {
            return Err(CodecError::Inconsistent);
        }
        self.catalog_route.append(p)?;
        self.applied.append_payload(p);
        p.extend(self.generation.to_be_bytes());
        p.extend(self.activation_version.to_be_bytes());
        append_position(p, self.from)?;
        append_position(p, self.to)?;
        p.extend(self.events_sha256);
        p.extend(self.event_count.to_be_bytes());
        p.extend(self.registration_revision.to_be_bytes());
        p.extend(self.registration_sha256);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            catalog_route: MetaScopeRoute::read(c)?,
            applied: PersistedLogId::read_payload(c)?,
            generation: c.u64()?,
            activation_version: c.u64()?,
            from: read_position(c)?,
            to: read_position(c)?,
            events_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            event_count: c.u16()?,
            registration_revision: c.u64()?,
            registration_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-COORDINATOR-CATALOG-PROGRESS-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn require_current(
        &self,
        member: &CoordinatorMember,
        expected: &CoordinatorFence,
        registry: &MetaScopeRoute,
        catalog: &MetaScopeRoute,
        generation: u64,
        activation: u64,
        previous: PersistedLogId,
        watermark: &WatchWatermark,
    ) -> Result<CoordinatorInvalidationMark, CodecError> {
        self.canonical_bytes()?;
        watermark.require_applied(previous)?;
        let from_sequence = self.from.map_or(0, |x| x.sequence);
        if !member.invalidation_qualified
            || member.invalidation_mark.is_none()
            || member.watch_position() != self.from
            || member.fence != *expected
            || member.registration_revision != self.registration_revision
            || member.registration.digest() != Ok(self.registration_sha256)
            || registry.scope_id != COORDINATOR_REGISTRY_SCOPE
            || registry.cluster_incarnation != catalog.cluster_incarnation
            || registry.group_id != catalog.group_id
            || catalog != &self.catalog_route
            || generation != self.generation
            || activation != self.activation_version
            || !self.applied.at_or_before(previous)
            || self.to != watermark.newest
            || watermark.compacted.is_some_and(|old| {
                from_sequence < old.sequence
                    || (from_sequence == old.sequence && self.from != Some(old))
            })
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(self.to.map_or(
            CoordinatorInvalidationMark::Empty,
            CoordinatorInvalidationMark::Position,
        ))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        coordinator::{
            mark_ready, register, update_invalidation, CoordinatorIdentity, CoordinatorPolicy,
            CoordinatorRegistration,
        },
    };
    fn id(i: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: i,
        }
    }
    fn pos(seq: u64, i: u64) -> WatchPosition {
        WatchPosition {
            sequence: seq,
            log: id(i),
        }
    }
    fn route(s: &[u8]) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: s.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        }
    }
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn wm(newest: Option<WatchPosition>) -> WatchWatermark {
        let mut w = WatchWatermark::initial(128).unwrap();
        w.newest = newest;
        w.used_bytes = newest.map_or(0, |v| v.sequence);
        w.validate().unwrap();
        w
    }
    #[test]
    fn actual_baseline_exact_same_group_and_latest_full_watermark() {
        let registry = route(COORDINATOR_REGISTRY_SCOPE);
        let catalog = route(SECURITY_SOURCE_PUBLICATION_SCOPE);
        let registration = CoordinatorRegistration {
            identity: CoordinatorIdentity {
                coordinator_id: "coord".into(),
                incarnation: "inc".into(),
            },
            host: "host".into(),
            http_port: 1,
            capabilities: None,
        };
        let member = register(
            &registry,
            None,
            None,
            registration,
            false,
            t(10),
            5000,
            CoordinatorPolicy {
                max_lease_ms: 10000,
            },
            3,
        )
        .unwrap()
        .member;
        let baseline = CoordinatorCacheBaseline {
            catalog_route: catalog.clone(),
            applied: id(8),
            generation: 1,
            activation_version: 1,
            newest: Some(pos(1, 5)),
            registration_revision: 3,
            registration_sha256: member.registration.digest().unwrap(),
            catalog_count: 1,
            catalog_roster_sha256: [5; 32],
        };
        assert_eq!(
            CoordinatorCacheBaseline::decode(&baseline.canonical_bytes().unwrap()).unwrap(),
            baseline
        );
        let verified = baseline
            .require_current(
                &member,
                &member.fence,
                &registry,
                &catalog,
                1,
                1,
                id(9),
                &wm(Some(pos(1, 5))),
            )
            .unwrap();
        let ready = mark_ready(&member, &member.fence, t(11), &verified).unwrap();
        assert_eq!(ready.watch_position(), Some(pos(1, 5)));
        let mut foreign = registry.clone();
        foreign.group_id = b"other".to_vec();
        assert!(baseline
            .require_current(
                &member,
                &member.fence,
                &foreign,
                &catalog,
                1,
                1,
                id(9),
                &wm(Some(pos(1, 5)))
            )
            .is_err());
        assert!(baseline
            .require_current(
                &member,
                &member.fence,
                &registry,
                &catalog,
                2,
                1,
                id(9),
                &wm(Some(pos(1, 5)))
            )
            .is_err());
        let mut other = pos(1, 5);
        other.log.node_id = 2;
        assert!(baseline
            .require_current(
                &member,
                &member.fence,
                &registry,
                &catalog,
                1,
                1,
                id(9),
                &wm(Some(other))
            )
            .is_err());
        let progress = CoordinatorInvalidationProgress {
            catalog_route: catalog.clone(),
            applied: id(10),
            generation: 1,
            activation_version: 1,
            from: Some(pos(1, 5)),
            to: Some(pos(3, 9)),
            events_sha256: [8; 32],
            event_count: 2,
            registration_revision: 3,
            registration_sha256: ready.registration.digest().unwrap(),
        };
        let mark = progress
            .require_current(
                &ready,
                &ready.fence,
                &registry,
                &catalog,
                1,
                1,
                id(10),
                &wm(Some(pos(3, 9))),
            )
            .unwrap();
        let current = update_invalidation(&ready, &ready.fence, t(12), mark).unwrap();
        assert_eq!(current.watch_position(), Some(pos(3, 9)));
        assert_eq!(current.invalidation_watermark(), Some(3));
        assert!(progress
            .require_current(
                &current,
                &current.fence,
                &registry,
                &catalog,
                1,
                1,
                id(10),
                &wm(Some(pos(3, 9)))
            )
            .is_err());
        let mut compacted = wm(Some(pos(3, 9)));
        compacted.compacted = Some(pos(2, 7));
        compacted.used_bytes = 1;
        assert!(progress
            .require_current(
                &ready,
                &ready.fence,
                &registry,
                &catalog,
                1,
                1,
                id(10),
                &compacted
            )
            .is_err());
        let mut bad = progress;
        bad.event_count = 1;
        assert!(bad.canonical_bytes().is_err());
    }
}
