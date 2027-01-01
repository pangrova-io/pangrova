// SPDX-License-Identifier: Apache-2.0
//! Immutable enrollment and mutable committed progress use separate keyed rows.
use super::*;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Point {
    pub topic: String,
    pub partition: u32,
    pub next: u64,
    pub maximum: Option<InstantValue>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Progress {
    pub identity: Identity,
    pub table_uuid: Id,
    pub fingerprint: Hash,
    pub applied: u64,
    pub ordinal: u64,
    pub last_event: Option<Hash>,
    pub points: Vec<Point>,
    pub blocked: bool,
    pub frontier: Option<InstantValue>,
}
fn instant(value: Option<InstantValue>, p: &mut Vec<u8>) -> Result<(), CodecError> {
    p.push(u8::from(value.is_some()));
    if let Some(t) = value {
        t.validate()?;
        t.append(p);
    }
    Ok(())
}
fn optional(r: &mut Cursor<'_>) -> Result<Option<InstantValue>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(InstantValue::read(r)?)),
        _ => Err(CodecError::Kind),
    }
}
impl Progress {
    /// New partitions may still have only an initial offset until the next commit.
    /// Membership is frozen for a watermark policy.
    pub fn matches_enrollment(&self, initial: &checkpoint::Enrollment) -> bool {
        self.identity == initial.identity
            && (if initial.watermark.is_some() {
                self.points.len() == initial.partitions.len()
            } else {
                self.blocked && self.frontier.is_none()
            })
            && self.points.iter().all(|point| {
                initial
                    .partitions
                    .binary_search_by(|p| {
                        (&p.topic, p.partition).cmp(&(&point.topic, point.partition))
                    })
                    .is_ok_and(|index| point.next >= initial.partitions[index].next)
                    && self
                        .frontier
                        .is_none_or(|floor| point.maximum.is_some_and(|maximum| floor <= maximum))
            })
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.append(p)?;
        if self.table_uuid == [0; 16]
            || !(1..=128).contains(&self.points.len())
            || self
                .points
                .windows(2)
                .any(|w| (&w[0].topic, w[0].partition) >= (&w[1].topic, w[1].partition))
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.table_uuid);
        require_hash(&self.fingerprint)?;
        p.extend(self.fingerprint);
        positive(self.applied)?;
        p.extend(self.applied.to_be_bytes());
        positive(self.ordinal)?;
        p.extend(self.ordinal.to_be_bytes());
        if let Some(d) = self.last_event {
            require_hash(&d)?;
        }
        p.extend(self.last_event.unwrap_or_default());
        p.extend((self.points.len() as u16).to_be_bytes());
        for point in &self.points {
            if point.partition > i32::MAX as u32 || point.next > i64::MAX as u64 {
                return Err(CodecError::Bounds);
            }
            name(p, &point.topic)?;
            p.extend(point.partition.to_be_bytes());
            p.extend(point.next.to_be_bytes());
            instant(point.maximum, p)?;
        }
        p.push(u8::from(self.blocked));
        instant(self.frontier, p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = Identity::read(r)?;
        let table_uuid = id(r)?;
        let fingerprint = hash(r)?;
        let applied = r.u64()?;
        let ordinal = r.u64()?;
        let last = hash(r)?;
        let count = r.u16()?;
        if !(1..=128).contains(&count) {
            return Err(CodecError::Bounds);
        }
        let mut points = Vec::with_capacity(count.into());
        for _ in 0..count {
            points.push(Point {
                topic: read_name(r)?,
                partition: r.u32()?,
                next: r.u64()?,
                maximum: optional(r)?,
            });
        }
        let blocked = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(CodecError::Kind),
        };
        let frontier = optional(r)?;
        Ok(Self {
            identity,
            table_uuid,
            fingerprint,
            applied,
            ordinal,
            last_event: (last != [0; 32]).then_some(last),
            points,
            blocked,
            frontier,
        })
    }
}
