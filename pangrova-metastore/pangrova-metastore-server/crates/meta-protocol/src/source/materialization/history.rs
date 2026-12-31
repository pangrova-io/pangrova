// SPDX-License-Identifier: Apache-2.0
//! Canonical materialization history payloads. These are ordinary business facts,
//! not execution claims, publication evidence, commands, or independent storage keys.
//! The authoritative lifecycle supplies their original identities and outcomes.
use super::{
    framed, identifier, read_frame, string, CodecError, Cursor, InstantValue, TableIdentity,
    MAX_CELL, MAX_IDENTIFIER_BYTES,
};

pub mod selection;
pub mod index;

const VERSION: u8 = 1;

macro_rules! tags {
    ($name:ident { $($variant:ident = $tag:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        #[repr(u8)]
        pub enum $name {
            $($variant = $tag),+
        }
        impl $name {
            fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
                match r.u8()? {
                    $($tag => Ok(Self::$variant),)+
                    _ => Err(CodecError::Kind),
                }
            }
        }
    };
}

tags!(RefreshKind { Full = 1, AppendOnly = 2, PartitionReplace = 3, AffectedKey = 4, Cdc = 5 });
impl RefreshKind {
    /// Every kind representable by an original accepted refresh: FULL without
    /// an interval, or one of the four original interval kinds.
    pub const ALL: [Self; 5] = [
        Self::Full,
        Self::AppendOnly,
        Self::PartitionReplace,
        Self::AffectedKey,
        Self::Cdc,
    ];
}
tags!(Trigger { Manual = 1, Scheduled = 2, Repair = 3, Creation = 4 });
tags!(AttemptState {
    Preparing = 1, Building = 2, Committed = 3, Published = 4,
    Failed = 5, Abandoned = 6, Quarantined = 7, Superseded = 8
});
/// Selected at the real original query-origin and definition cut, never a caller label.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttemptOrigin {
    pub definition_revision: u64,
    pub trigger: Trigger,
}
impl AttemptOrigin {
    pub(crate) fn require_refresh(self,refresh:&super::Refresh,revision:u64)->Result<(),CodecError>{
        if self.definition_revision>=revision || (self.trigger==Trigger::Creation)!=refresh.bootstrap_create_sha256.is_some() {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn append_optional(value: Option<Self>,p:&mut Vec<u8>)->Result<(),CodecError>{
        if let Some(value)=value {
            if !(1..=i64::MAX as u64).contains(&value.definition_revision)
                || !matches!(value.trigger,Trigger::Manual|Trigger::Scheduled|Trigger::Creation) {
                return Err(CodecError::Inconsistent);
            }
            p.push(0x7c);
            p.extend(value.definition_revision.to_be_bytes());
            p.push(value.trigger as u8);
        }
        Ok(())
    }
    pub(crate) fn read_optional(r:&mut Cursor<'_>)->Result<Option<Self>,CodecError>{
        if r.rest.is_empty() {return Ok(None);}
        if r.u8()?!=0x7c {return Err(CodecError::Kind);}
        let value=Some(Self{definition_revision:r.u64()?,trigger:Trigger::read(r)?});
        Self::append_optional(value,&mut Vec::new())?;
        Ok(value)
    }
}
tags!(DependencyKind { Direct = 1, Indirect = 2 });
tags!(GcDecision { Retain = 1, Collect = 2, Defer = 3 });
tags!(GcState { Pending = 1, Applied = 2, Failed = 3 });

/// Logical object identity, including the original incarnation across same-name recreation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryObject {
    pub name: TableIdentity,
    pub catalog_incarnation: String,
    pub incarnation: [u8; 16],
}

impl HistoryObject {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.name.append(p)?;
        identifier(&self.catalog_incarnation)?;
        framed(p, self.catalog_incarnation.as_bytes())?;
        append_id(p, self.incarnation)
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: TableIdentity::read(r)?,
            catalog_incarnation: string(r)?,
            incarnation: read_id(r)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryTime {
    pub created: InstantValue,
    pub updated: InstantValue,
}

impl HistoryTime {
    fn append(self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.created.validate()?;
        self.updated.validate()?;
        if self.updated < self.created {
            return Err(CodecError::Inconsistent);
        }
        self.created.append(p);
        self.updated.append(p);
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            created: InstantValue::read(r)?,
            updated: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RefreshHistory {
    pub attempt_id: [u8; 16],
    pub object: HistoryObject,
    pub definition_revision: u64,
    pub kind: RefreshKind,
    pub trigger: Trigger,
    pub state: AttemptState,
    pub error_code: Option<String>,
    pub requesting: String,
    pub definer: String,
    pub time: HistoryTime,
}

impl RefreshHistory {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        append_id(p, self.attempt_id)?;
        self.object.append(p)?;
        append_revision(p, self.definition_revision)?;
        p.extend([self.kind as u8, self.trigger as u8, self.state as u8]);
        if self.state == AttemptState::Failed && self.error_code.is_none() {
            return Err(CodecError::Inconsistent);
        }
        match &self.error_code {
            None => p.push(0),
            Some(code) => {
                p.push(1);
                append_text(p, code, MAX_IDENTIFIER_BYTES)?;
            }
        }
        identifier(&self.requesting)?;
        framed(p, self.requesting.as_bytes())?;
        identifier(&self.definer)?;
        framed(p, self.definer.as_bytes())?;
        self.time.append(p)
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            attempt_id: read_id(r)?,
            object: HistoryObject::read(r)?,
            definition_revision: r.u64()?,
            kind: RefreshKind::read(r)?,
            trigger: Trigger::read(r)?,
            state: AttemptState::read(r)?,
            error_code: match r.u8()? {
                0 => None,
                1 => Some(read_text(r, MAX_IDENTIFIER_BYTES)?),
                _ => return Err(CodecError::NonCanonical),
            },
            requesting: string(r)?,
            definer: string(r)?,
            time: HistoryTime::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DependencyHistory {
    pub downstream: HistoryObject,
    pub downstream_definition_revision: u64,
    pub upstream: HistoryObject,
    pub kind: DependencyKind,
}

impl DependencyHistory {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.upstream.name.tenant != self.downstream.name.tenant
            || self.upstream.name == self.downstream.name
        {
            return Err(CodecError::Inconsistent);
        }
        self.downstream.append(p)?;
        append_revision(p, self.downstream_definition_revision)?;
        self.upstream.append(p)?;
        p.push(self.kind as u8);
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            downstream: HistoryObject::read(r)?,
            downstream_definition_revision: r.u64()?,
            upstream: HistoryObject::read(r)?,
            kind: DependencyKind::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GcHistory {
    pub entry_id: [u8; 16],
    pub object: HistoryObject,
    pub generation_id: [u8; 16],
    pub decision: GcDecision,
    pub state: GcState,
    pub evidence: String,
    pub time: HistoryTime,
}

impl GcHistory {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        append_id(p, self.entry_id)?;
        self.object.append(p)?;
        append_id(p, self.generation_id)?;
        p.extend([self.decision as u8, self.state as u8]);
        append_text(p, &self.evidence, MAX_CELL)?;
        self.time.append(p)
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            entry_id: read_id(r)?,
            object: HistoryObject::read(r)?,
            generation_id: read_id(r)?,
            decision: GcDecision::read(r)?,
            state: GcState::read(r)?,
            evidence: read_text(r, MAX_CELL)?,
            time: HistoryTime::read(r)?,
        })
    }
}

/// Versioned payload to be embedded in the lifecycle's authoritative history record.
/// Decoding a payload confers no authority and does not resolve or create any history.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HistoryFact {
    Refresh(RefreshHistory),
    Dependency(DependencyHistory),
    Gc(GcHistory),
}

impl HistoryFact {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = vec![VERSION];
        match self {
            Self::Refresh(row) => {
                p.push(1);
                row.append(&mut p)?;
            }
            Self::Dependency(row) => {
                p.push(2);
                row.append(&mut p)?;
            }
            Self::Gc(row) => {
                p.push(3);
                row.append(&mut p)?;
            }
        }
        if p.len() > MAX_CELL {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }

    pub fn decode(p: &[u8]) -> Result<Self, CodecError> {
        if p.len() > MAX_CELL {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(p);
        if r.u8()? != VERSION {
            return Err(CodecError::Schema);
        }
        let value = match r.u8()? {
            1 => Self::Refresh(RefreshHistory::read(&mut r)?),
            2 => Self::Dependency(DependencyHistory::read(&mut r)?),
            3 => Self::Gc(GcHistory::read(&mut r)?),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if value.encode()? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
}

fn append_id(p: &mut Vec<u8>, id: [u8; 16]) -> Result<(), CodecError> {
    if id == [0; 16] {
        return Err(CodecError::Bounds);
    }
    p.extend(id);
    Ok(())
}

fn read_id(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}

fn append_revision(p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
    if revision == 0 || revision > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    p.extend(revision.to_be_bytes());
    Ok(())
}

fn append_text(p: &mut Vec<u8>, value: &str, max: usize) -> Result<(), CodecError> {
    if value.len() > max {
        return Err(CodecError::Bounds);
    }
    framed(p, value.as_bytes())
}

fn read_text(r: &mut Cursor<'_>, max: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, max)?).map_err(|_| CodecError::Utf8)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REVISION: u64 = 9_007_199_254_740_993;

    fn object(table: &str, incarnation: u8) -> HistoryObject {
        HistoryObject {
            name: TableIdentity {
                tenant: "tenant-a".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: table.into(),
            },
            catalog_incarnation: "catalog-1".into(),
            incarnation: [incarnation; 16],
        }
    }

    fn time() -> HistoryTime {
        HistoryTime {
            created: InstantValue {
                epoch_second: -1,
                nano: 999_999_999,
            },
            updated: InstantValue {
                epoch_second: 2,
                nano: 123_456_789,
            },
        }
    }

    fn refresh(state: AttemptState, error_code: Option<String>) -> RefreshHistory {
        RefreshHistory {
            attempt_id: [4; 16],
            object: object("totals", 1),
            definition_revision: REVISION,
            kind: RefreshKind::Full,
            trigger: Trigger::Manual,
            state,
            error_code,
            requesting: "bob".into(),
            definer: "alice".into(),
            time: time(),
        }
    }

    fn roundtrip(value: HistoryFact) -> Vec<u8> {
        let encoded = value.encode().unwrap();
        assert_eq!(HistoryFact::decode(&encoded), Ok(value));
        encoded
    }

    #[test]
    fn fixed_version_one_payload_vectors_preserve_business_values() {
        use sha2::{Digest, Sha256};
        let refresh = HistoryFact::Refresh(refresh(AttemptState::Preparing, None));
        let dependency = HistoryFact::Dependency(DependencyHistory {
            downstream: object("totals", 1),
            downstream_definition_revision: REVISION,
            upstream: object("input", 2),
            kind: DependencyKind::Direct,
        });
        let gc = HistoryFact::Gc(GcHistory {
            entry_id: [5; 16],
            object: object("totals", 1),
            generation_id: [6; 16],
            decision: GcDecision::Retain,
            state: GcState::Applied,
            evidence: "retained: 已引用".into(),
            time: time(),
        });
        for (fact, len, digest) in [
            (
                refresh,
                122,
                "eb2db68fbfef1d69c8c41494be22a06b88c1263948d10982ead52a95fd59413e",
            ),
            (
                dependency,
                122,
                "f7ae87131b1405dcc0048c353f76744de207d70faaab8b4ce481b717f09084ca",
            ),
            (
                gc,
                137,
                "2701693d601d4cd73da0c6d9b72ebce316ba9fdaec021cee6c0f4c545968c9d4",
            ),
        ] {
            let payload = roundtrip(fact);
            assert_eq!(payload.len(), len);
            assert_eq!(format!("{:x}", Sha256::digest(payload)), digest);
        }
    }

    #[test]
    fn refresh_kinds_preserve_all_five_exact_tags_and_reject_unknown_values() {
        for (tag, kind) in [
            (1u8, RefreshKind::Full),
            (2, RefreshKind::AppendOnly),
            (3, RefreshKind::PartitionReplace),
            (4, RefreshKind::AffectedKey),
            (5, RefreshKind::Cdc),
        ] {
            let mut row = refresh(AttemptState::Published, None);
            row.kind = kind;
            let payload = roundtrip(HistoryFact::Refresh(row.clone()));
            let HistoryFact::Refresh(decoded) = HistoryFact::decode(&payload).unwrap() else {
                panic!("expected refresh");
            };
            assert_eq!(decoded.kind, kind);
            let mut object_bytes = Vec::new();
            row.object.append(&mut object_bytes).unwrap();
            let kind_offset = 2 + 16 + object_bytes.len() + 8;
            assert_eq!(payload[kind_offset], tag);
            let mut invalid = payload;
            invalid[kind_offset] = 0;
            assert_eq!(HistoryFact::decode(&invalid), Err(CodecError::Kind));
            invalid[kind_offset] = 6;
            assert_eq!(HistoryFact::decode(&invalid), Err(CodecError::Kind));
        }
    }

    #[test]
    fn refresh_states_and_exact_revision_roundtrip_without_inventing_an_outcome() {
        let preparing = roundtrip(HistoryFact::Refresh(refresh(AttemptState::Preparing, None)));
        let failed = roundtrip(HistoryFact::Refresh(refresh(
            AttemptState::Failed,
            Some("FAILED_REFRESH".into()),
        )));
        let published = roundtrip(HistoryFact::Refresh(refresh(AttemptState::Published, None)));
        assert_ne!(preparing, failed);
        assert_ne!(preparing, published);
        assert_ne!(failed, published);
    }

    #[test]
    fn logical_dependency_and_gc_facts_preserve_original_identities_and_evidence() {
        let edge = DependencyHistory {
            downstream: object("totals", 1),
            downstream_definition_revision: REVISION,
            upstream: object("input", 2),
            kind: DependencyKind::Direct,
        };
        let original = roundtrip(HistoryFact::Dependency(edge.clone()));
        let recreated = roundtrip(HistoryFact::Dependency(DependencyHistory {
            upstream: object("input", 3),
            ..edge
        }));
        assert_ne!(original, recreated);
        let event = GcHistory {
            entry_id: [5; 16],
            object: object("totals", 1),
            generation_id: [6; 16],
            decision: GcDecision::Retain,
            state: GcState::Applied,
            evidence: "retained: 已引用".into(),
            time: time(),
        };
        roundtrip(HistoryFact::Gc(event));
    }

    #[test]
    fn rejects_incomplete_or_noncanonical_history_records() {
        assert!(HistoryFact::Refresh(refresh(AttemptState::Failed, None))
            .encode()
            .is_err());
        let mut row = refresh(AttemptState::Preparing, None);
        row.definition_revision = i64::MAX as u64 + 1;
        assert!(HistoryFact::Refresh(row).encode().is_err());
        let valid = roundtrip(HistoryFact::Refresh(refresh(AttemptState::Preparing, None)));
        let mut trailing = valid.clone();
        trailing.push(0);
        assert_eq!(
            HistoryFact::decode(&trailing),
            Err(CodecError::NonCanonical)
        );
        let mut future_version = valid;
        future_version[0] = 2;
        assert_eq!(
            HistoryFact::decode(&future_version),
            Err(CodecError::Schema)
        );
    }
}
