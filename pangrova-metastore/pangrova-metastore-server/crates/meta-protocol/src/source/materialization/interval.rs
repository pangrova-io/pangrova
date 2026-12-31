// SPDX-License-Identifier: Apache-2.0
//! An explicitly requested, independently SDK-proved interval, never a FULL
//! refresh marked incremental after an ordinary current-snapshot scan.
use super::*;
use crate::{index::Hash, source::session::hash};
use sha2::{Digest, Sha256};
const MARKER: u8 = 0x7b;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum IntervalKind {
    AppendOnly = 1,
    PartitionReplace = 2,
    AffectedKey = 3,
    Cdc = 4,
}
impl IntervalKind {
    pub fn history(self) -> history::RefreshKind {
        match self {
            Self::AppendOnly => history::RefreshKind::AppendOnly,
            Self::PartitionReplace => history::RefreshKind::PartitionReplace,
            Self::AffectedKey => history::RefreshKind::AffectedKey,
            Self::Cdc => history::RefreshKind::Cdc,
        }
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::AppendOnly),
            2 => Ok(Self::PartitionReplace),
            3 => Ok(Self::AffectedKey),
            4 => Ok(Self::Cdc),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Interval {
    pub kind: IntervalKind,
    pub base_generation: [u8; 16],
    pub before_retained_use_sha256: Hash,
    pub before_snapshot: u64,
    pub target_snapshot: u64,
    pub exact_sdk_interval_sha256: Hash,
    pub preparation_sha256: Hash,
}
impl Interval {
    fn append(&self, p: &mut Vec<u8>, request: &Request) -> Result<(), CodecError> {
        if request.epoch < 2
            || request.identity.sources.len() != 1
            || request.identity.sources[0].ordinary().is_none()
            || self.base_generation == [0; 16]
            || self.base_generation == refresh::execution_generation(&request.owner.execution_id)
            || self.before_snapshot == self.target_snapshot
            || !(1..=i64::MAX as u64).contains(&self.before_snapshot)
            || !(1..=i64::MAX as u64).contains(&self.target_snapshot)
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(self.kind as u8);
        p.extend(self.base_generation);
        require_hash(&self.before_retained_use_sha256)?;
        p.extend(self.before_retained_use_sha256);
        p.extend(self.before_snapshot.to_be_bytes());
        p.extend(self.target_snapshot.to_be_bytes());
        require_hash(&self.exact_sdk_interval_sha256)?;
        p.extend(self.exact_sdk_interval_sha256);
        require_hash(&self.preparation_sha256)?;
        p.extend(self.preparation_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            kind: IntervalKind::read(r)?,
            base_generation: id(r)?,
            before_retained_use_sha256: hash(r)?,
            before_snapshot: r.u64()?,
            target_snapshot: r.u64()?,
            exact_sdk_interval_sha256: hash(r)?,
            preparation_sha256: hash(r)?,
        })
    }
}

pub(super) fn append_interval(
    p: &mut Vec<u8>,
    request: &Request,
    bootstrap: Option<Hash>,
    interval: Option<&Interval>,
) -> Result<(), CodecError> {
    if let Some(interval) = interval {
        if bootstrap.is_some() {
            return Err(CodecError::Inconsistent);
        }
        p.push(MARKER);
        interval.append(p, request)?;
    }
    Ok(())
}
pub(super) fn read_interval(
    r: &mut Cursor<'_>,
    request: &Request,
    bootstrap: Option<Hash>,
) -> Result<Option<Interval>, CodecError> {
    if r.rest.first() != Some(&MARKER) {
        return Ok(None);
    }
    r.u8()?;
    let interval = Interval::read(r)?;
    append_interval(&mut Vec::new(), request, bootstrap, Some(&interval))?;
    Ok(Some(interval))
}

/// Primary immutable commitment to every actual retained read role selected in
/// the original freeze. Role order is explicit and no subset is a valid seal.
pub fn retained_interval_roster(
    target: &RetainedSourceUse,
    before: &RetainedSourceUse,
    base: &RetainedSourceUse,
) -> Result<Hash, CodecError> {
    if target.role != RetainedRole::Target
        || before.role != RetainedRole::Before
        || base.role != RetainedRole::BasePhysical
        || target.owner != before.owner
        || target.owner != base.owner
        || target.acceptance != before.acceptance
        || target.acceptance != base.acceptance
        || target.subject != before.subject
        || target.subject != base.subject
        || target.incarnation != before.incarnation
        || target.incarnation != base.incarnation
        || target.definition_revision != before.definition_revision
        || target.definition_revision != base.definition_revision
        || target.held_at != before.held_at
        || target.held_at != base.held_at
        || target.source != before.source
        || target.snapshot == before.snapshot
        || target.snapshot.is_none()
        || before.snapshot.is_none()
        || base.snapshot.is_none()
        || base.source.table_uuid == target.source.table_uuid
    {
        return Err(CodecError::Inconsistent);
    }
    let mut b = b"PANGROVA-META-MATERIALIZATION-INTERVAL-RETAINED-ROSTER-V17\0".to_vec();
    b.extend(target.original_digest()?);
    b.extend(before.original_digest()?);
    b.extend(base.original_digest()?);
    Ok(Sha256::digest(b).into())
}

/// A frozen interval has every original role. Older FULL rows have neither
/// this extension nor an interval mode, and keep their original bytes.
pub(super) fn append_roster(
    value: Option<Hash>,
    interval: Option<&Interval>,
    p: &mut Vec<u8>,
) -> Result<(), CodecError> {
    if value.is_some() != interval.is_some() {
        return Err(CodecError::Inconsistent);
    }
    if let Some(value) = value {
        require_hash(&value)?;
        p.push(0x79);
        p.extend(value);
    }
    Ok(())
}
pub(super) fn read_roster(r: &mut Cursor<'_>) -> Result<Option<Hash>, CodecError> {
    if r.rest.is_empty() {
        return Ok(None);
    }
    if r.u8()? != 0x79 {
        return Err(CodecError::Kind);
    }
    let value = hash(r)?;
    require_hash(&value)?;
    Ok(Some(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interval_kinds_preserve_original_tags_and_map_exactly_to_history() {
        for (tag, kind, expected) in [
            (1u8, IntervalKind::AppendOnly, history::RefreshKind::AppendOnly),
            (2, IntervalKind::PartitionReplace, history::RefreshKind::PartitionReplace),
            (3, IntervalKind::AffectedKey, history::RefreshKind::AffectedKey),
            (4, IntervalKind::Cdc, history::RefreshKind::Cdc),
        ] {
            assert_eq!(kind as u8, tag);
            assert_eq!(kind.history(), expected);
            let bytes = [tag];
            let mut cursor = Cursor::new(&bytes);
            assert_eq!(IntervalKind::read(&mut cursor).unwrap(), kind);
        }
        for invalid in [0u8, 5, 255] {
            let bytes = [invalid];
            let mut cursor = Cursor::new(&bytes);
            assert_eq!(IntervalKind::read(&mut cursor), Err(CodecError::Kind));
        }
    }
}
