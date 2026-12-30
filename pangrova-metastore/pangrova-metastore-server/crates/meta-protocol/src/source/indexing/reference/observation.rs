// SPDX-License-Identifier: Apache-2.0
//! The enrolled native observer knows the specific START beforehand. There is no pending-object enumeration.
use super::*;
use crate::managed::{policy::SignedNativeProofPolicy, slots::NativeSlotActor};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lookup {
    pub id: Id,
    pub attempt: [u8; 16],
    pub attach: bool,
    pub started_at: u64,
}
impl Lookup {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 46 {
            return Err(CodecError::NonCanonical);
        }
        let mut r = Cursor::new(bytes);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let id = Id::read(&mut r)?;
        let attempt = super::super::bytes(&mut r)?;
        let attach = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(CodecError::Kind),
        };
        let started_at = r.u64()?;
        r.finish()?;
        id.append(&mut Vec::new())?;
        if attempt == [0; 16] || started_at == 0 {
            return Err(CodecError::Bounds);
        }
        Ok(Self {
            id,
            attempt,
            attach,
            started_at,
        })
    }
    pub fn matches(&self, row: &Transfer) -> bool {
        self.id == row.id
            && crate::source::compaction::uuid(&self.attempt) == row.owner.attempt
            && self.attach == row.draft.attach
            && self.started_at == row.started_at
    }
}
/// Send both *immutable* objects and the exact existing qualification, not credentials or permission to publish.
pub fn original(row: &Transfer, policy: &SignedNativeProofPolicy) -> Result<Vec<u8>> {
    original_with(
        row,
        &policy.original,
        &policy.body.writer,
        &policy.body.observer,
    )
}
fn original_with(
    row: &Transfer,
    original: &ImmutableObjectRef,
    writer: &NativeSlotActor,
    observer: &NativeSlotActor,
) -> Result<Vec<u8>> {
    if row.acknowledged.is_none()
        || row.published.is_some()
        || row.owner.certificate != writer.certificate_sha256
        || row.owner.enrollment != writer.enrollment_revision
    {
        return Err(CodecError::Inconsistent);
    }
    let mut out = vec![1];
    row.id.append(&mut out)?;
    row.owner.append(&mut out)?;
    row.draft.append(&mut out)?;
    out.extend(row.started_at.to_be_bytes());
    let (ack, revision) = row.acknowledged.as_ref().ok_or(CodecError::Inconsistent)?;
    out.extend(ack.to_be_bytes());
    revision.append(&mut out, MAX)?;
    original.append(&mut out, super::MAX)?;
    for a in [writer, observer] {
        a.append(&mut out)?;
    }
    Ok(out)
}
pub fn observer_is(
    actor: &crate::source::transport::SourceTransportActor,
    expected: &NativeSlotActor,
) -> bool {
    actor.certificate_sha256 == expected.certificate_sha256
        && actor.enrollment_revision == expected.enrollment_revision
        && actor.permanent_process_sha256 == expected.permanent_process_sha256
}

/// A report from the *other* qualified process, not a signature from the original file writer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Witness {
    pub attach: bool,
    pub started: u64,
    pub acknowledged: u64,
    pub policy: ImmutableObjectRef,
    pub writer: NativeSlotActor,
    pub observer: NativeSlotActor,
    pub original: Hash,
}
impl Witness {
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.started == 0
            || self.acknowledged <= self.started
            || self.writer.certificate_sha256 == self.observer.certificate_sha256
            || self.writer.permanent_process_sha256 == self.observer.permanent_process_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.original)?;
        out.push(u8::from(self.attach));
        out.extend(self.started.to_be_bytes());
        out.extend(self.acknowledged.to_be_bytes());
        self.policy.append(out, MAX)?;
        self.writer.append(out)?;
        self.observer.append(out)?;
        out.extend(self.original);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let row = Self {
            attach: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::Kind),
            },
            started: r.u64()?,
            acknowledged: r.u64()?,
            policy: ImmutableObjectRef::read(r, MAX)?,
            writer: NativeSlotActor::read(r)?,
            observer: NativeSlotActor::read(r)?,
            original: hash(r)?,
        };
        row.append(&mut Vec::new())?;
        Ok(row)
    }
    pub fn matches(&self, row: &Transfer) -> Result<bool> {
        if row.draft.attach != self.attach
            || row.started_at != self.started
            || row.acknowledged.as_ref().map(|a| a.0) != Some(self.acknowledged)
            || row.owner.certificate != self.writer.certificate_sha256
            || row.owner.enrollment != self.writer.enrollment_revision
        {
            return Ok(false);
        }
        let mut h = Sha256::new();
        h.update(b"PANGROVA-NATIVE-INDEX-REFERENCE-OBSERVATION-V1\0");
        h.update(original_with(
            row,
            &self.policy,
            &self.writer,
            &self.observer,
        )?);
        Ok(<[u8; 32]>::from(h.finalize()) == self.original)
    }
    pub fn selected(&self, p: &SignedNativeProofPolicy) -> bool {
        self.policy == p.original
            && self.writer == p.body.writer
            && self.observer == p.body.observer
    }
}
