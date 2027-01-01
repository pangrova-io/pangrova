// SPDX-License-Identifier: Apache-2.0
//! Quality-specific original Paimon child input. Neither an ordinary read pin nor
//! a caller-supplied snapshot is evidence that a borrowed child executed its rule.
use super::*;
use crate::task::window::QualityReadStage;

pub const MAX_PER_PARENT: usize = 128;
const OWNER: u8 = 8;
const VERSION: u8 = 9;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    /// Existing parent ownership, accepted original statement and exact physical table.
    pub original: reader::ReaderIntent,
    pub child_execution: String,
    pub child_token: i64,
    pub rule_id: u64,
    pub rule_revision: u64,
    pub stage: QualityReadStage,
    pub expression_sha256: Hash,
    pub write_commit_fingerprint: Option<Hash>,
}

impl Intent {
    fn stage_tag(&self) -> u8 {
        match self.stage {
            QualityReadStage::Counts => 1,
            QualityReadStage::Samples => 2,
        }
    }

    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.original.append(p)?;
        if self.child_execution == self.original.owner.execution_id
            || self.child_token <= 0
            || crate::state::execution_owner_scope(&self.child_execution)?
                != crate::root::directory::EXECUTION_OWNER_SCOPE
            || self.rule_id == 0 || self.rule_id > self.rule_revision
        {
            return Err(CodecError::Inconsistent);
        }
        revision(self.rule_revision)?;
        opaque(self.child_execution.as_bytes())?;
        framed(p, self.child_execution.as_bytes())?;
        p.extend(self.child_token.to_be_bytes());
        p.extend(self.rule_id.to_be_bytes());
        p.extend(self.rule_revision.to_be_bytes());
        p.push(self.stage_tag());
        require_hash(&self.expression_sha256)?;
        p.extend(self.expression_sha256);
        if let Some(fp) = self.write_commit_fingerprint {
            require_hash(&fp)?;
            p.push(1);
            p.extend(fp);
        } else {
            p.push(0);
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let original = reader::ReaderIntent::read(r)?;
        let child_execution = String::from_utf8(read_frame(r, crate::command::MAX_ID_BYTES)?)
            .map_err(|_| CodecError::NonCanonical)?;
        let child_token = i64::try_from(r.u64()?).map_err(|_| CodecError::Bounds)?;
        let rule_id = r.u64()?;
        let rule_revision = r.u64()?;
        let stage = match r.u8()? {
            1 => QualityReadStage::Counts,
            2 => QualityReadStage::Samples,
            _ => return Err(CodecError::NonCanonical),
        };
        let expression_sha256 = hash(r)?;
        let write_commit_fingerprint = match r.u8()? {
            0 => None,
            1 => Some(hash(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let value = Self {
            original, child_execution, child_token, rule_id, rule_revision,
            stage, expression_sha256, write_commit_fingerprint,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }

    pub fn decode(body: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(body);
        let result = Self::read(&mut r)?;
        r.finish()?;
        Ok(result)
    }

    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-PAIMON-QUALITY-INPUT-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }

    /// A retry of the same parent/rule/stage cannot mint another claim by
    /// changing the child attempt, snapshot or authorization revision.
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-PAIMON-QUALITY-INPUT-OP-V1\0".to_vec();
        self.append(&mut Vec::new())?;
        framed(&mut p, self.original.owner.execution_id.as_bytes())?;
        p.extend(self.rule_id.to_be_bytes());
        p.push(self.stage_tag());
        Ok(Sha256::digest(p).to_vec())
    }

    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        self.original.transport_subject()
    }

    pub fn owner_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut key = owner_prefix(generation, &self.original.owner.execution_id)?;
        key.extend(self.rule_id.to_be_bytes());
        key.push(self.stage_tag());
        Ok(key)
    }

    pub fn version_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut key = version_prefix(generation, self.original.uuid, self.original.snapshot)?;
        framed(&mut key, self.original.owner.execution_id.as_bytes())?;
        key.extend(self.rule_id.to_be_bytes());
        key.push(self.stage_tag());
        Ok(key)
    }
}

pub fn owner_prefix(generation: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    if crate::state::execution_owner_scope(execution)? != crate::root::directory::EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let mut key = publication::key(generation, OWNER, &[])?;
    framed(&mut key, execution.as_bytes())?;
    Ok(key)
}

pub fn version_prefix(generation: u64, uuid: [u8; 16], snapshot: u64) -> Result<Vec<u8>, CodecError> {
    if uuid == [0; 16] { return Err(CodecError::Inconsistent); }
    revision(snapshot)?;
    let mut key = publication::key(generation, VERSION, &uuid)?;
    key.extend(snapshot.to_be_bytes());
    Ok(key)
}

/// Separate signed network task coordinates, never an ordinary PRD grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Task {
    pub intent: Intent,
    pub pin_revision: u64,
    pub pin_sha256: Hash,
}

/// Provider identity is selected at Apply, just as for ordinary Paimon reader
/// pins. It cannot be supplied by the caller or substituted across child roles.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub intent: Intent,
    pub source: reader::Pin,
}

impl Pin {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.source.intent != self.intent.original {
            return Err(CodecError::Inconsistent);
        }
        self.intent.append(p)?;
        self.source.append(p)
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self { intent: Intent::read(r)?, source: reader::Pin::read(r)? };
        v.append(&mut Vec::new())?;
        Ok(v)
    }

    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-PAIMON-QUALITY-INPUT-PIN-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}

/// Both sides of this original quality hold share one immutable proof and
/// are inserted and retired together. A count and sample are distinct rows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Owner(Pin),
    Version(Pin),
}

impl Cell {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Owner(pin) => pin.intent.owner_key(generation),
            Self::Version(pin) => pin.intent.version_key(generation),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Owner(pin) => { p.push(1); pin.append(p) }
            Self::Version(pin) => { p.push(2); pin.append(p) }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Owner(Pin::read(r)?)),
            2 => Ok(Self::Version(Pin::read(r)?)),
            _ => Err(CodecError::NonCanonical),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn original() -> Intent {
        Intent {
            original: reader::ReaderIntent {
                owner: DdlExecutionOwner {
                    execution_id: "quality-parent".into(), owner_id: "coordinator".into(),
                    owner_incarnation: "inc-one".into(), fence: 7,
                    coordinator_certificate_sha256: [1; 32], coordinator_enrollment_revision: 2,
                },
                acceptance: [2; 32],
                actor: SqlOwner { tenant: "tenant".into(), principal: "rule-owner".into() },
                authorization_revision: 3,
                table: TableIdentity {
                    tenant: "tenant".into(), catalog: "catalog".into(),
                    schema: "default".into(), table: "scores".into(),
                },
                incarnation: "deployment-one".into(), catalog_revision: 4,
                uuid: [3; 16], snapshot: 1,
            },
            child_execution: "quality-child-counts".into(), child_token: 8,
            rule_id: 12, rule_revision: 14, stage: QualityReadStage::Counts,
            expression_sha256: [4; 32], write_commit_fingerprint: Some([5; 32]),
        }
    }

    #[test]
    fn quality_pin_carries_both_exact_original_indexes_without_aliasing_ordinary_pin() {
        let intent = original();
        let source = reader::Pin {
            intent: intent.original.clone(), head_revision: 20,
            reference: PaimonReferenceRevision::from_sequence(9).unwrap(),
            request_sha256: [6; 32], membership_sha256: [7; 32],
            declaration_sha256: [8; 32], schema_sha256: [9; 32],
        };
        let pin = Pin { intent, source };
        let owner = Cell::Owner(pin.clone());
        let version = Cell::Version(pin.clone());
        assert_ne!(owner.key(1).unwrap(), version.key(1).unwrap());
        for cell in [owner, version] {
            let mut bytes = Vec::new();
            cell.append(&mut bytes).unwrap();
            let mut r = Cursor::new(&bytes);
            assert_eq!(Cell::read(&mut r).unwrap(), cell);
            r.finish().unwrap();
        }
        let mut wrong = pin.clone();
        wrong.source.intent.snapshot += 1;
        assert!(wrong.digest().is_err());
    }

    #[test]
    fn original_quality_identity_cannot_be_replayed_into_another_stage_or_snapshot() {
        let count = original();
        let mut bytes = Vec::new();
        count.append(&mut bytes).unwrap();
        assert_eq!(Intent::decode(&bytes).unwrap(), count);
        assert!(Intent::decode(&bytes[..bytes.len()-1]).is_err());
        assert_ne!(count.owner_key(1).unwrap(), count.original.key(1).unwrap());
        let mut changed = count.clone();
        changed.original.snapshot = 2;
        assert_eq!(count.operation_id().unwrap(), changed.operation_id().unwrap());
        assert_ne!(count.digest().unwrap(), changed.digest().unwrap());
        assert_ne!(count.version_key(1).unwrap(), changed.version_key(1).unwrap());
        changed = count.clone();
        changed.stage = QualityReadStage::Samples;
        changed.child_execution = "quality-child-samples".into();
        assert_ne!(count.operation_id().unwrap(), changed.operation_id().unwrap());
        assert_ne!(count.owner_key(1).unwrap(), changed.owner_key(1).unwrap());
        changed.child_execution = count.original.owner.execution_id.clone();
        assert!(changed.digest().is_err());
        changed = count;
        changed.rule_revision = 2;
        assert!(changed.digest().is_err());
    }
}
