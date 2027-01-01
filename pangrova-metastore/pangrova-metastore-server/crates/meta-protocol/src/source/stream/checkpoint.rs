// SPDX-License-Identifier: Apache-2.0
//! Immutable source enrollment. An observation is never a commit receipt.
use super::*;
use crate::coordinator::{append_fence, read_fence, CoordinatorFence};
pub const KEY_TAG: u8 = 80;
const PARTITIONS: usize = 128;
const MAX_ENROLLMENT: usize = 48 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Partition {
    pub topic: String,
    pub partition: u32,
    pub begin: u64,
    pub end: u64,
    pub origin: u8,
    pub next: u64,
}
impl Partition {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        name(p, &self.topic)?;
        if self.partition > i32::MAX as u32
            || self.begin > self.next
            || self.next > self.end
            || self.end > i64::MAX as u64
            || !match self.origin {
                1 => self.next == self.begin,
                2 => self.next == self.end,
                3 => true,
                _ => false,
            }
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.partition.to_be_bytes());
        p.extend(self.begin.to_be_bytes());
        p.extend(self.end.to_be_bytes());
        p.push(self.origin);
        p.extend(self.next.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            topic: read_name(r)?,
            partition: u32::from_be_bytes(
                r.take(4)?.try_into().map_err(|_| CodecError::Truncated)?,
            ),
            begin: r.u64()?,
            end: r.u64()?,
            origin: r.u8()?,
            next: r.u64()?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WatermarkPolicy {
    pub policy_id: Id,
    pub seconds: u64,
    pub nanos: u32,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Enrollment {
    pub identity: Identity,
    pub provider: String,
    pub incarnation: String,
    pub partitions: Vec<Partition>,
    pub watermark: Option<WatermarkPolicy>,
}
pub fn key(g: u64, checkpoint: &Id) -> Result<Vec<u8>, CodecError> {
    if checkpoint == &[0; 16] {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([KEY_TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(checkpoint);
    Ok(p)
}
impl Enrollment {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        key(g, &self.identity.checkpoint)
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut Vec::new())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let start = p.len();
        self.identity.append(p)?;
        name(p, &self.provider)?;
        if self.incarnation.trim().is_empty()
            || self.incarnation.len() > 1024
            || self.incarnation.chars().any(char::is_control)
        {
            return Err(CodecError::Bounds);
        }
        framed(p, self.incarnation.as_bytes())?;
        if !(1..=PARTITIONS).contains(&self.partitions.len())
            || self
                .partitions
                .windows(2)
                .any(|w| (&w[0].topic, w[0].partition) >= (&w[1].topic, w[1].partition))
        {
            return Err(CodecError::NonCanonical);
        }
        p.extend((self.partitions.len() as u16).to_be_bytes());
        for partition in &self.partitions {
            partition.append(p)?;
        }
        p.push(u8::from(self.watermark.is_some()));
        if let Some(w) = &self.watermark {
            if self.partitions.iter().any(|p| p.next != 0)
                || w.policy_id == [0; 16]
                || w.seconds > i64::MAX as u64
                || w.nanos >= 1_000_000_000
            {
                return Err(CodecError::Bounds);
            }
            p.extend(w.policy_id);
            p.extend(w.seconds.to_be_bytes());
            p.extend(w.nanos.to_be_bytes());
        }
        if p.len() - start > MAX_ENROLLMENT {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = Identity::read(r)?;
        let provider = read_name(r)?;
        let incarnation = String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?;
        let n =
            u16::from_be_bytes(r.take(2)?.try_into().map_err(|_| CodecError::Truncated)?) as usize;
        if !(1..=PARTITIONS).contains(&n) {
            return Err(CodecError::Bounds);
        }
        let partitions = (0..n)
            .map(|_| Partition::read(r))
            .collect::<Result<_, _>>()?;
        let watermark = match r.u8()? {
            0 => None,
            1 => Some(WatermarkPolicy {
                policy_id: id(r)?,
                seconds: r.u64()?,
                nanos: u32::from_be_bytes(
                    r.take(4)?.try_into().map_err(|_| CodecError::Truncated)?,
                ),
            }),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            identity,
            provider,
            incarnation,
            partitions,
            watermark,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Freeze {
    pub certificate: Hash,
    pub enrollment: u64,
    pub holder: CoordinatorFence,
    pub term: i64,
    pub revision: u64,
    pub epoch: u64,
    pub row: Enrollment,
}
impl Freeze {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        positive(self.enrollment)?;
        positive(self.term as u64)?;
        positive(self.revision)?;
        if self.epoch > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        append_fence(&self.holder, p)?;
        p.extend(self.term.to_be_bytes());
        p.extend(self.revision.to_be_bytes());
        p.extend(self.epoch.to_be_bytes());
        self.row.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate: hash(r)?,
            enrollment: r.u64()?,
            holder: read_fence(r)?,
            term: r.u64()? as i64,
            revision: r.u64()?,
            epoch: r.u64()?,
            row: Enrollment::read(r)?,
        })
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-STREAM-FREEZE-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).to_vec())
    }
}
