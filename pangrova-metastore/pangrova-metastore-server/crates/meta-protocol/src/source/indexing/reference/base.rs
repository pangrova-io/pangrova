// SPDX-License-Identifier: Apache-2.0
//! Known original live writer only; this is not an observer, publication or enumeration request.
use super::*;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lookup {
    pub id: Id,
    pub attempt: [u8; 16],
    pub claim: u64,
    pub pin: u64,
}
impl Lookup {
    pub fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 53 {
            return Err(CodecError::NonCanonical);
        }
        let mut r = Cursor::new(raw);
        if r.u8()? != 2 {
            return Err(CodecError::Kind);
        }
        let q = Self {
            id: Id::read(&mut r)?,
            attempt: bytes(&mut r)?,
            claim: r.u64()?,
            pin: r.u64()?,
        };
        r.finish()?;
        q.id.append(&mut Vec::new())?;
        if q.attempt == [0; 16] || q.claim == 0 || q.pin == 0 {
            return Err(CodecError::Bounds);
        }
        Ok(q)
    }
    pub fn observed(
        &self,
        table: &crate::managed::iceberg::ManagedIcebergTable,
        snapshot: u64,
        version: &ImmutableObjectRef,
        policy: &crate::managed::policy::SignedNativeProofPolicy,
    ) -> Result<Vec<u8>> {
        let mut p = vec![2];
        self.id.append(&mut p)?;
        p.extend(self.attempt);
        p.extend(self.claim.to_be_bytes());
        p.extend(self.pin.to_be_bytes());
        p.extend(table.table_uuid);
        field(&mut p, &table.location, 4096)?;
        p.extend(table.head_revision.to_be_bytes());
        p.extend(snapshot.to_be_bytes());
        field(&mut p, &table.metadata_location, 8192)?;
        version.append(&mut p, MAX)?;
        policy.original.append(&mut p, MAX)?;
        policy.body.writer.append(&mut p)?;
        policy.body.observer.append(&mut p)?;
        Ok(p)
    }
}
