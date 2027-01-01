// SPDX-License-Identifier: Apache-2.0
//! An explicitly requested, independently SDK-proved interval, never a FULL
//! refresh marked incremental after an ordinary current-snapshot scan.
use super::*;
use crate::{index::Hash, source::session::hash};
use sha2::{Digest, Sha256};
const MARKER: u8 = 0x7b;
const GROUPED_MARKER: u8 = 0x7a;
const GROUPED_DOMAIN: &[u8] = b"PANGROVA-META-MATERIALIZATION-GROUPED-MEMBERSHIP-V17\0";
const MAX_GROUPING_FIELDS: usize = 16;
const MAX_GROUPING_KEYS: usize = 16_384;
const MAX_GROUPING_NAME: usize = 128;
const MAX_GROUPING_VALUE: usize = 4096;
const MAX_GROUPING_BYTES: usize = 8 * 1024 * 1024;

impl IntervalKind {
    /// Grouped kinds must present exact grouping-key membership; append and
    /// partition replacement must never carry it.
    pub fn grouped(self) -> bool {
        matches!(self, Self::AffectedKey | Self::Cdc)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum GroupedScalar {
    Boolean = 1,
    Integer = 2,
    Long = 3,
    String = 4,
    Date = 5,
}
impl GroupedScalar {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Boolean),
            2 => Ok(Self::Integer),
            3 => Ok(Self::Long),
            4 => Ok(Self::String),
            5 => Ok(Self::Date),
            _ => Err(CodecError::Kind),
        }
    }
    fn require_canonical(self, value: &str) -> bool {
        match self {
            Self::Boolean => value == "true" || value == "false",
            Self::Integer => value.parse::<i32>().map(|v| v.to_string() == value).unwrap_or(false),
            Self::Long => value.parse::<i64>().map(|v| v.to_string() == value).unwrap_or(false),
            Self::String => !value.contains('\0') && value.len() <= MAX_GROUPING_VALUE,
            Self::Date => canonical_date(value),
        }
    }
}

/// Stable source field identity of one directly exposed grouping key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupedField {
    pub id: u32,
    pub name: String,
    pub scalar: GroupedScalar,
}

/// Exact connector-proven grouping membership of one keyed interval. It is
/// carried, not re-derived: the connector owns the comparison rules and binds
/// the same tuples through its own proof. Meta only validates shape and
/// commits the tuples to a Meta-owned digest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupedMembership {
    pub fields: Vec<GroupedField>,
    pub keys: Vec<Vec<Option<String>>>,
    pub membership_sha256: Hash,
}
impl GroupedMembership {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.require_shape()?;
        p.push(GROUPED_MARKER);
        p.extend((self.fields.len() as u16).to_be_bytes());
        for field in &self.fields {
            p.extend(field.id.to_be_bytes());
            p.push(field.scalar as u8);
            framed(p, field.name.as_bytes())?;
        }
        p.extend((self.keys.len() as u32).to_be_bytes());
        for key in &self.keys {
            for value in key {
                match value {
                    None => p.push(0),
                    Some(text) => {
                        p.push(1);
                        framed(p, text.as_bytes())?;
                    }
                }
            }
        }
        require_hash(&self.membership_sha256)?;
        p.extend(self.membership_sha256);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != GROUPED_MARKER {
            return Err(CodecError::Kind);
        }
        let count = r.u16()? as usize;
        if count == 0 || count > MAX_GROUPING_FIELDS {
            return Err(CodecError::Bounds);
        }
        let mut fields = Vec::with_capacity(count);
        for _ in 0..count {
            let id = r.u32()?;
            let scalar = GroupedScalar::read(r)?;
            let name = string(r)?;
            fields.push(GroupedField { id, name, scalar });
        }
        let keys = r.u32()? as usize;
        if keys > MAX_GROUPING_KEYS {
            return Err(CodecError::Bounds);
        }
        let mut tuples = Vec::with_capacity(keys);
        for _ in 0..keys {
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                values.push(match r.u8()? {
                    0 => None,
                    1 => Some(grouped_text(r)?),
                    _ => return Err(CodecError::Kind),
                });
            }
            tuples.push(values);
        }
        let membership_sha256 = hash(r)?;
        let value = Self {
            fields,
            keys: tuples,
            membership_sha256,
        };
        value.require_shape()?;
        Ok(value)
    }
    fn require_shape(&self) -> Result<(), CodecError> {
        if self.fields.is_empty() || self.fields.len() > MAX_GROUPING_FIELDS || self.keys.len() > MAX_GROUPING_KEYS {
            return Err(CodecError::Bounds);
        }
        let mut names = std::collections::HashSet::new();
        let mut previous = 0u32;
        for field in &self.fields {
            if field.id == 0
                || field.id <= previous
                || field.name.is_empty()
                || field.name.len() > MAX_GROUPING_NAME
                || field.name.contains('\0')
                || !names.insert(field.name.to_ascii_lowercase())
            {
                return Err(CodecError::Inconsistent);
            }
            previous = field.id;
        }
        let mut bytes = 0usize;
        let mut prior: Option<&Vec<Option<String>>> = None;
        for key in &self.keys {
            if key.len() != self.fields.len() {
                return Err(CodecError::Inconsistent);
            }
            for (field, value) in self.fields.iter().zip(key) {
                let Some(text) = value else { continue };
                if text.len() > MAX_GROUPING_VALUE || !field.scalar.require_canonical(text) {
                    return Err(CodecError::Inconsistent);
                }
                bytes = bytes.checked_add(text.len()).ok_or(CodecError::Bounds)?;
                if bytes > MAX_GROUPING_BYTES {
                    return Err(CodecError::Bounds);
                }
            }
            if prior.is_some_and(|previous| previous >= key) {
                return Err(CodecError::Inconsistent);
            }
            prior = Some(key);
        }
        require_hash(&self.membership_sha256)
    }
    /// Meta-owned commitment over the exact tuples, kind, endpoints and source.
    /// It is deliberately not the connector proof digest, so a coordinator
    /// cannot relabel an append-shaped fingerprint as grouped membership.
    pub fn digest(
        kind: IntervalKind,
        base_generation: [u8; 16],
        before_snapshot: u64,
        target_snapshot: u64,
        source: &ManagedTableTarget,
        fields: &[GroupedField],
        keys: &[Vec<Option<String>>],
    ) -> Result<Hash, CodecError> {
        let value = Self {
            fields: fields.to_vec(),
            keys: keys.to_vec(),
            membership_sha256: [1; 32],
        };
        value.require_shape()?;
        let mut sha = Sha256::new();
        sha.update(GROUPED_DOMAIN);
        sha.update([kind as u8]);
        sha.update(base_generation);
        sha.update(before_snapshot.to_be_bytes());
        sha.update(target_snapshot.to_be_bytes());
        for text in [&source.tenant, &source.catalog, &source.schema, &source.table] {
            let bytes = text.as_bytes();
            sha.update((bytes.len() as u32).to_be_bytes());
            sha.update(bytes);
        }
        sha.update(source.table_uuid);
        sha.update((fields.len() as u16).to_be_bytes());
        for field in fields {
            sha.update(field.id.to_be_bytes());
            sha.update([field.scalar as u8]);
            sha.update((field.name.len() as u32).to_be_bytes());
            sha.update(field.name.as_bytes());
        }
        sha.update((keys.len() as u32).to_be_bytes());
        for key in keys {
            for value in key {
                match value {
                    None => sha.update([0]),
                    Some(text) => {
                        sha.update([1]);
                        sha.update((text.len() as u32).to_be_bytes());
                        sha.update(text.as_bytes());
                    }
                }
            }
        }
        Ok(sha.finalize().into())
    }
    pub fn require_digest(
        &self,
        kind: IntervalKind,
        base_generation: [u8; 16],
        before_snapshot: u64,
        target_snapshot: u64,
        source: &ManagedTableTarget,
    ) -> Result<(), CodecError> {
        let actual = Self::digest(kind, base_generation, before_snapshot, target_snapshot,
            source, &self.fields, &self.keys)?;
        if actual != self.membership_sha256 {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

fn grouped_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, MAX_GROUPING_VALUE)?).map_err(|_| CodecError::Utf8)
}

fn canonical_date(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    if !bytes.iter().enumerate().all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit()) {
        return false;
    }
    let number = |range: std::ops::Range<usize>| value[range].parse::<u32>().ok();
    let (Some(year), Some(month), Some(day)) = (number(0..4), number(5..7), number(8..10)) else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    day >= 1 && day <= days
}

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
    /// Exact grouped change-set evidence. Required for keyed/CDC kinds and
    /// never present for append or partition replacement, whose original
    /// durable bytes stay unchanged.
    pub grouped: Option<GroupedMembership>,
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
        let source = request.identity.sources[0].ordinary().ok_or(CodecError::Inconsistent)?;
        if self.grouped.is_some() != self.kind.grouped() {
            return Err(CodecError::Inconsistent);
        }
        if let Some(grouped) = &self.grouped {
            if grouped.membership_sha256 == self.exact_sdk_interval_sha256 {
                return Err(CodecError::Inconsistent);
            }
            grouped.require_digest(self.kind, self.base_generation, self.before_snapshot,
                self.target_snapshot, source)?;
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
        if let Some(grouped) = &self.grouped {
            grouped.append(p)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let kind = IntervalKind::read(r)?;
        let base_generation = id(r)?;
        let before_retained_use_sha256 = hash(r)?;
        let before_snapshot = r.u64()?;
        let target_snapshot = r.u64()?;
        let exact_sdk_interval_sha256 = hash(r)?;
        let preparation_sha256 = hash(r)?;
        let grouped = if kind.grouped() {
            Some(GroupedMembership::read(r)?)
        } else {
            None
        };
        Ok(Self {
            kind,
            base_generation,
            before_retained_use_sha256,
            before_snapshot,
            target_snapshot,
            exact_sdk_interval_sha256,
            preparation_sha256,
            grouped,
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

    fn source() -> ManagedTableTarget {
        ManagedTableTarget {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "lake-1".into(),
            schema: "raw".into(),
            table: "items".into(),
            table_uuid: [3; 16],
        }
    }

    fn membership(kind: IntervalKind) -> GroupedMembership {
        let fields = vec![
            GroupedField { id: 1, name: "region".into(), scalar: GroupedScalar::String },
            GroupedField { id: 2, name: "day".into(), scalar: GroupedScalar::Date },
        ];
        let keys = vec![
            vec![None, Some("2026-02-28".into())],
            vec![Some("eu".into()), Some("2027-01-01".into())],
        ];
        let membership_sha256 =
            GroupedMembership::digest(kind, [0x66; 16], 17, 23, &source(), &fields, &keys).unwrap();
        GroupedMembership { fields, keys, membership_sha256 }
    }

    #[test]
    fn grouped_membership_round_trips_exact_tuples_and_meta_owned_digest() {
        for kind in [IntervalKind::AffectedKey, IntervalKind::Cdc] {
            let value = membership(kind);
            let mut bytes = Vec::new();
            value.append(&mut bytes).unwrap();
            let mut cursor = Cursor::new(&bytes);
            assert_eq!(GroupedMembership::read(&mut cursor).unwrap(), value);
            cursor.finish().unwrap();
            value
                .require_digest(kind, [0x66; 16], 17, 23, &source())
                .unwrap();
            // The same tuples under a different kind, base, endpoint or source
            // are not the admitted grouped change set.
            assert!(value.require_digest(
                if kind == IntervalKind::AffectedKey { IntervalKind::Cdc } else { IntervalKind::AffectedKey },
                [0x66; 16], 17, 23, &source()).is_err());
            assert!(value.require_digest(kind, [0x67; 16], 17, 23, &source()).is_err());
            assert!(value.require_digest(kind, [0x66; 16], 17, 24, &source()).is_err());
            let mut other = source();
            other.table_uuid = [4; 16];
            assert!(value.require_digest(kind, [0x66; 16], 17, 23, &other).is_err());
        }
    }

    #[test]
    fn grouped_membership_rejects_non_canonical_or_unsorted_tuples() {
        let mut unsorted = membership(IntervalKind::AffectedKey);
        unsorted.keys.swap(0, 1);
        assert!(unsorted.append(&mut Vec::new()).is_err());
        let mut duplicate = membership(IntervalKind::AffectedKey);
        duplicate.keys[1] = duplicate.keys[0].clone();
        assert!(duplicate.append(&mut Vec::new()).is_err());
        let mut non_canonical = membership(IntervalKind::AffectedKey);
        non_canonical.keys[1][1] = Some("2027-1-1".into());
        assert!(non_canonical.append(&mut Vec::new()).is_err());
        let mut wide = membership(IntervalKind::AffectedKey);
        wide.keys[1][0] = Some("0".repeat(MAX_GROUPING_VALUE + 1));
        assert!(wide.append(&mut Vec::new()).is_err());
        let mut wrong_width = membership(IntervalKind::AffectedKey);
        wrong_width.keys[1].pop();
        assert!(wrong_width.append(&mut Vec::new()).is_err());
        let mut zero_digest = membership(IntervalKind::AffectedKey);
        zero_digest.membership_sha256 = [0; 32];
        assert!(zero_digest.append(&mut Vec::new()).is_err());
    }

    #[test]
    fn grouped_membership_is_required_exactly_for_keyed_kinds() {
        assert!(!IntervalKind::AppendOnly.grouped());
        assert!(!IntervalKind::PartitionReplace.grouped());
        assert!(IntervalKind::AffectedKey.grouped());
        assert!(IntervalKind::Cdc.grouped());
        // A keyed interval always consumes an exact grouped section; append
        // and partition replacement must never carry one.
        let mut bytes = Vec::new();
        membership(IntervalKind::Cdc).append(&mut bytes).unwrap();
        let mut cursor = Cursor::new(&bytes);
        assert!(GroupedMembership::read(&mut cursor).is_ok());
        let mut absent = Cursor::new(&[0u8; 8]);
        assert!(GroupedMembership::read(&mut absent).is_err());
    }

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
