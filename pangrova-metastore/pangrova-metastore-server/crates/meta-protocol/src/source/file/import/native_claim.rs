// SPDX-License-Identifier: Apache-2.0
//! Immutable native writer placement, distinct from a physical output proof or query admission.
use super::*;
use crate::worker::{WorkerIdentity, WorkerRegistration};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeClaim {
    pub child: [u8; 16],
    pub read_event: [u8; 16],
    pub rows: Hash,
    pub projection: Hash,
    pub acceptance: Hash,
    pub inventory: Hash,
    pub worker: String,
    pub domain: [u8; 16],
    pub incarnation: [u8; 16],
}
impl NativeClaim {
    pub fn digest(&self) -> Result<Hash, CodecError> {
        Ok(Sha256::digest(self.bytes()?).into())
    }

    pub fn identity(&self) -> WorkerIdentity {
        WorkerIdentity {
            worker_id: self.worker.clone(),
            admission_domain_id: id_text(&self.domain),
            incarnation_id: id_text(&self.incarnation),
        }
    }
    pub fn matches_worker(&self, member: &WorkerRegistration) -> bool {
        self.identity() == member.identity
            && Sha256::digest(&member.capability_inventory).as_slice() == self.inventory
    }
    pub fn require_original(&self, job: &Job) -> Result<(), CodecError> {
        let binding = job
            .progress
            .lifecycle
            .binding
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let read = job
            .progress
            .frozen_read
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        if !job.original.exact
            || read.phase != 3
            || read.issue.event != self.read_event
            || binding.child != id_text(&self.child)
            || self.rows != binding.rows
            || read.issue.rows != self.rows
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.identity().validate()?;
        valid_named_text(&self.worker, 64)?;
        if [self.child, self.read_event, self.domain, self.incarnation].contains(&[0; 16]) {
            return Err(CodecError::Bounds);
        }
        let mut p = vec![1];
        p.extend(self.child);
        p.extend(self.read_event);
        for v in [
            &self.rows,
            &self.projection,
            &self.acceptance,
            &self.inventory,
        ] {
            require_hash(v)?;
            p.extend(v);
        }
        framed(&mut p, self.worker.as_bytes())?;
        p.extend(self.domain);
        p.extend(self.incarnation);
        Ok(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let claim = Self {
            child: id(r)?,
            read_event: id(r)?,
            rows: hash(r)?,
            projection: hash(r)?,
            acceptance: hash(r)?,
            inventory: hash(r)?,
            worker: text(r, 64)?,
            domain: id(r)?,
            incarnation: id(r)?,
        };
        claim.bytes()?;
        Ok(claim)
    }
}

/// Same canonical immutable FILE values as StageExactRowInventory; multiplicities are preserved.
pub fn native_row_digest(
    locator: &str,
    mime: &str,
    size: u64,
    checksum: Hash,
    discovered: InstantValue,
) -> Hash {
    fn frame(h: &mut Sha256, value: &str) {
        h.update((value.len() as u32).to_be_bytes());
        h.update(value.as_bytes());
    }
    let mut h = Sha256::new();
    h.update(b"PANGROVA_STAGE_EXACT_ROW_V1");
    frame(&mut h, locator);
    frame(&mut h, mime);
    h.update(size.to_be_bytes());
    frame(&mut h, &encode_lower(&checksum));
    h.update(discovered.epoch_second.to_be_bytes());
    h.update((discovered.nano / 1000 * 1000).to_be_bytes());
    h.finalize().into()
}
pub fn native_projection(mut rows: Vec<Hash>) -> Result<Hash, CodecError> {
    if !(1..=4096).contains(&rows.len()) {
        return Err(CodecError::Bounds);
    }
    rows.sort_unstable();
    let mut h = Sha256::new();
    h.update(b"PANGROVA_STAGE_EXACT_ROW_MULTISET_V1");
    h.update((rows.len() as u32).to_be_bytes());
    for v in rows {
        h.update(v);
    }
    Ok(h.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn immutable_row_projection_preserves_multiplicity_and_microsecond_precision() {
        let at = InstantValue {
            epoch_second: 1_700_000_000,
            nano: 123_456_999,
        };
        let a = native_row_digest("pangrova-blob://exact/a", "text/plain", 15, [6; 32], at);
        let b = native_row_digest("pangrova-blob://exact/b", "text/plain", 15, [6; 32], at);
        assert_eq!(
            encode_lower(&a),
            "8f78df25e45b30a23a779fe51a56361b7c49ab327c082e3b00d636c4c483549a"
        );
        assert_eq!(
            encode_lower(&native_projection(vec![a, b, a]).unwrap()),
            "d3e2bd742e7679277f75750a954c8cba172ba01d3c1c24460e873e78438e63cf"
        );
        assert_ne!(
            native_projection(vec![a, b, a]).unwrap(),
            native_projection(vec![a, b]).unwrap()
        );
        assert!(native_projection(vec![]).is_err());
    }
}
