//! The maintenance-control lease is a single execution-scope record. Its epoch
//! is the committed acquisition index, independent of query fencing tokens.
use super::owner::{self, ExecutionAction, EXECUTION_OWNER_FEATURE};
use crate::{
    command::InstantValue,
    coordinator::{self, CoordinatorFence},
    root::directory::EXECUTION_OWNER_SCOPE,
    storage::{decode, encode, CodecError, Cursor, Kind},
};
use serde::{Deserialize, Serialize};

const MAX_PAYLOAD: usize = 2 + 512 + 2 + 256 + 16 + 8 + 12 + 12 + 1;

pub fn maintenance_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    owner::key(generation, 64, EXECUTION_OWNER_SCOPE, &[])
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MaintenanceTerm {
    pub holder: CoordinatorFence,
    pub epoch: i64,
    pub acquired_at: InstantValue,
    pub expires_at: InstantValue,
    pub released: bool,
}

impl MaintenanceTerm {
    pub fn held_by(&self, holder: &CoordinatorFence, epoch: i64, now: InstantValue) -> bool {
        !self.released
            && self.acquired_at <= now
            && self.expires_at > now
            && self.holder == *holder
            && self.epoch == epoch
    }

    pub(super) fn validate(&self, revision: u64) -> Result<(), CodecError> {
        self.acquired_at.validate_micros()?;
        if self.acquired_at >= self.expires_at
            || self.epoch <= 0
            || self.epoch as u64 > revision
            || self.released && self.epoch as u64 == revision
        {
            return Err(CodecError::Inconsistent);
        }
        self.expires_at.validate_micros()
    }

    pub(super) fn matches(&self, action: &ExecutionAction, revision: u64) -> bool {
        if self.validate(revision).is_err() {
            return false;
        }
        match action {
            ExecutionAction::AcquireMaintenance { .. } => {
                self.epoch as u64 == revision && !self.released
            }
            ExecutionAction::RenewMaintenance { epoch, .. } => {
                self.epoch == *epoch && (self.epoch as u64) < revision && !self.released
            }
            ExecutionAction::ReleaseMaintenance { epoch } => self.epoch == *epoch && self.released,
            _ => false,
        }
    }

    pub(super) fn append_fields(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.validate(revision)?;
        p.extend(self.epoch.to_be_bytes());
        self.acquired_at.append(p);
        self.expires_at.append(p);
        p.push(u8::from(self.released));
        Ok(())
    }

    pub(super) fn read_fields(
        c: &mut Cursor<'_>,
        holder: CoordinatorFence,
    ) -> Result<Self, CodecError> {
        Ok(Self {
            holder,
            epoch: c.u64()? as i64,
            acquired_at: InstantValue::read(c)?,
            expires_at: InstantValue::read(c)?,
            released: match c.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
        })
    }

    pub fn maximum_bytes() -> Result<usize, CodecError> {
        crate::storage::max_encoded_envelope_bytes(MAX_PAYLOAD)
    }

    /// Provision exactly one slot. A missing slot is corruption, never permission to reacquire.
    pub fn empty_slot(revision: u64) -> Result<Vec<u8>, CodecError> {
        encode(
            Kind::MaintenanceTerm,
            revision,
            EXECUTION_OWNER_FEATURE,
            &[],
            MAX_PAYLOAD,
        )
    }

    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        coordinator::append_fence(&self.holder, &mut p)?;
        self.append_fields(&mut p, revision)?;
        encode(
            Kind::MaintenanceTerm,
            revision,
            EXECUTION_OWNER_FEATURE,
            &p,
            MAX_PAYLOAD,
        )
    }

    pub fn decode_slot(raw: &[u8]) -> Result<(u64, Option<Self>), CodecError> {
        let (revision, features, p) = decode(
            Kind::MaintenanceTerm,
            raw,
            EXECUTION_OWNER_FEATURE,
            MAX_PAYLOAD,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        if revision == 0 {
            return Err(CodecError::Inconsistent);
        }
        if p.is_empty() {
            return Ok((revision, None));
        }
        let mut c = Cursor::new(p);
        let holder = coordinator::read_fence(&mut c)?;
        let value = Self::read_fields(&mut c, holder)?;
        c.finish()?;
        if value.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, Some(value)))
    }
}

/// The same ordering as expiry_key: microsecond timestamp, then the raw UTF-8 execution id.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct ScheduledQualityCursor {
    pub eligible_after: InstantValue,
    pub execution_id: String,
}
impl ScheduledQualityCursor {
    pub(super) fn append(cursor: &Option<Self>, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.push(u8::from(cursor.is_some()));
        if let Some(cursor) = cursor {
            cursor.eligible_after.validate_micros()?;
            owner::id(&cursor.execution_id)?;
            cursor.eligible_after.append(out);
            crate::command::framed(out, cursor.execution_id.as_bytes())?;
        }
        Ok(())
    }
    pub(super) fn read(c: &mut Cursor<'_>) -> Result<Option<Self>, CodecError> {
        match c.u8()? {
            0 => Ok(None),
            1 => Ok(Some(Self {
                eligible_after: InstantValue::read(c)?,
                execution_id: owner::read_id(c)?,
            })),
            _ => Err(CodecError::NonCanonical),
        }
    }
}

/// Receipt for a retained, never accepted initial event. The primary journal
/// continues to own all custody cuts and the exact immutable version.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClosedScheduledQuality {
    pub execution_id: String,
    pub event_id: [u8; 16],
    pub draft_sha256: [u8; 32],
    pub verified_revision: u64,
}
impl ClosedScheduledQuality {
    pub(super) fn append(
        closed: &Option<Self>,
        out: &mut Vec<u8>,
        applied: u64,
    ) -> Result<(), CodecError> {
        out.push(u8::from(closed.is_some()));
        if let Some(v) = closed {
            owner::id(&v.execution_id)?;
            if v.event_id == [0; 16]
                || v.draft_sha256 == [0; 32]
                || v.verified_revision == 0
                || v.verified_revision >= applied
            {
                return Err(CodecError::Inconsistent);
            }
            crate::command::framed(out, v.execution_id.as_bytes())?;
            out.extend(v.event_id);
            out.extend(v.draft_sha256);
            out.extend(v.verified_revision.to_be_bytes());
        }
        Ok(())
    }
    pub(super) fn read(c: &mut Cursor<'_>) -> Result<Option<Self>, CodecError> {
        match c.u8()? {
            0 => Ok(None),
            1 => Ok(Some(Self {
                execution_id: owner::read_id(c)?,
                event_id: c.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                draft_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                verified_revision: c.u64()?,
            })),
            _ => Err(CodecError::NonCanonical),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        coordinator::CoordinatorIdentity,
        execution::owner::{ExecutionOwnerIntent, ExecutionOwnerOutcome, ExecutionOwnerReceipt},
    };

    fn holder() -> CoordinatorFence {
        CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "coordinator".into(),
                incarnation: "one".into(),
            },
            generation: 1,
            token: 1,
        }
    }

    fn instant(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }

    fn intent(action: ExecutionAction) -> ExecutionOwnerIntent {
        ExecutionOwnerIntent {
            operation_id: b"op".to_vec(),
            execution_id: String::new(),
            owner: holder(),
            absolute_deadline: instant(30),
            action,
        }
    }

    #[test]
    fn maintenance_intent_goldens_bind_the_original_fence_epoch_and_duration() {
        for (action, expected) in [
            (
                ExecutionAction::CloseExpiredScheduledQuality {
                    maintenance_epoch: 7,
                    after: None,
                },
                "3ae59b6fb6198bfa24fb72005a9b96a99d690f12f5cf0ada968a8e614db898b4",
            ),
            (
                ExecutionAction::CloseExpiredScheduledQuality {
                    maintenance_epoch: 7,
                    after: Some(ScheduledQualityCursor {
                        eligible_after: instant(12),
                        execution_id: "query".into(),
                    }),
                },
                "3ebe8577bbd9a2f2a9f75b0bf133688830c75065b8f62377546a92d6909702bd",
            ),
            (
                ExecutionAction::AcquireMaintenance { lease_millis: 5000 },
                "dce7211b79c9a2b30f36066ae467a3cb511579f8c681eb7ce1e2ca8bf819ee48",
            ),
            (
                ExecutionAction::RenewMaintenance {
                    epoch: 7,
                    lease_millis: 5000,
                },
                "e36d88080a8ac294fa6d80c4e2bac4877e260046db25ead7323c9751ef5b595b",
            ),
            (
                ExecutionAction::ReleaseMaintenance { epoch: 7 },
                "bf1002d56f6e01151b2badc5b5bb650d9052f2ba866a43d9843a07a706fd85ef",
            ),
        ] {
            let mut v = intent(action);
            let digest = v.digest().unwrap();
            assert_eq!(
                digest
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
                expected
            );
            assert_eq!(
                ExecutionOwnerIntent::decode_body(&v.encode_body().unwrap()).unwrap(),
                v
            );
            v.owner.identity.incarnation = "other".into();
            assert_ne!(v.digest().unwrap(), digest);
            v.execution_id = "maintenance-control".into();
            assert!(v.validate().is_err());
        }
        for action in [
            ExecutionAction::AcquireMaintenance { lease_millis: 0 },
            ExecutionAction::RenewMaintenance {
                epoch: 0,
                lease_millis: 1,
            },
            ExecutionAction::RenewMaintenance {
                epoch: 7,
                lease_millis: -1,
            },
            ExecutionAction::ReleaseMaintenance { epoch: -1 },
        ] {
            assert!(intent(action).validate().is_err());
        }
    }

    #[test]
    fn maintenance_slot_and_receipts_are_canonical_and_cannot_grant_from_release() {
        let empty = MaintenanceTerm::empty_slot(3).unwrap();
        assert_eq!(MaintenanceTerm::decode_slot(&empty).unwrap(), (3, None));
        let mut lease = MaintenanceTerm {
            holder: holder(),
            epoch: 7,
            acquired_at: instant(10),
            expires_at: instant(15),
            released: false,
        };
        assert!(lease.encode(6).is_err());
        let mut malformed = lease.clone();
        malformed.acquired_at = malformed.expires_at;
        assert!(malformed.encode(7).is_err());
        assert!(!lease.held_by(&holder(), 7, instant(9)));
        assert!(lease.held_by(&holder(), 7, instant(14)));
        assert!(!lease.held_by(&holder(), 7, instant(15)));
        let mut other = holder();
        other.token += 1;
        assert!(!lease.held_by(&other, 7, instant(12)));
        lease.released = true;
        assert!(!lease.held_by(&holder(), 7, instant(12)));
        assert!(lease.encode(7).is_err());
        let mut raw = lease.encode(9).unwrap();
        assert_eq!(
            MaintenanceTerm::decode_slot(&raw).unwrap(),
            (9, Some(lease.clone()))
        );
        raw.pop();
        assert!(MaintenanceTerm::decode_slot(&raw).is_err());
        let release = intent(ExecutionAction::ReleaseMaintenance { epoch: 7 });
        let mut receipt = ExecutionOwnerReceipt {
            operation_id: release.operation_id.clone(),
            intent_sha256: release.digest().unwrap(),
            absolute_deadline: release.absolute_deadline,
            applied_revision: 9,
            owner: holder(),
            outcome: ExecutionOwnerOutcome::Maintenance { term: lease },
        };
        receipt.require_replay(&release).unwrap();
        let encoded = receipt.encode(8192).unwrap();
        assert_eq!(
            ExecutionOwnerReceipt::decode(&encoded, 8192, 1).unwrap(),
            receipt
        );
        let wrong = intent(ExecutionAction::RenewMaintenance {
            epoch: 7,
            lease_millis: 5000,
        });
        receipt.intent_sha256 = wrong.digest().unwrap();
        assert!(receipt.require_replay(&wrong).is_err());
        receipt.owner = other;
        assert!(receipt.encode(8192).is_err());
    }
}
