//! Proposed exact outer37 action6/7 subset. Structural codec only; actual
//! selected current root, qualified source actor, original slot and signed
//! scope receipt reservations remain mandatory before durable Admit/ACK.
//! Parent module is the single original managed_format_slots owner.
use super::*;
use crate::managed::names::{NativeNameClaim, NativeNameClaimProof, NativeNameCustody};
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeSlotAddress {
    Original {
        reservation: NativeSlotId,
        original_global_name_claim_sha256: Hash,
        proof: NativeNameClaimProof,
    },
    WriteCheckpoint {
        reservation: NativeSlotId,
    },
    IcebergMembershipArchive {
        reservation: NativeSlotId,
        expected_checkpoint_sha256: Hash,
    },
    GlobalNamePage {
        reservation: NativeSlotId,
        expected_global_custody_sha256: Hash,
    },
}
impl NativeSlotAddress {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Original {
                reservation,
                original_global_name_claim_sha256,
                proof,
            } => {
                nonzero(original_global_name_claim_sha256)?;
                p.push(1);
                reservation.append(p)?;
                p.extend(original_global_name_claim_sha256);
                proof.append(p)?;
            }
            Self::WriteCheckpoint { reservation } => {
                p.push(2);
                reservation.append(p)?
            }
            Self::IcebergMembershipArchive { reservation, expected_checkpoint_sha256 } => {
                nonzero(expected_checkpoint_sha256)?;
                p.push(4);
                reservation.append(p)?;
                p.extend(expected_checkpoint_sha256);
            }
            Self::GlobalNamePage {
                reservation,
                expected_global_custody_sha256,
            } => {
                nonzero(expected_global_custody_sha256)?;
                p.push(3);
                reservation.append(p)?;
                p.extend(expected_global_custody_sha256);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = match r.u8()? {
            1 => Self::Original {
                reservation: NativeSlotId::read(r)?,
                original_global_name_claim_sha256: hash(r)?,
                proof: NativeNameClaimProof::read(r)?,
            },
            2 => Self::WriteCheckpoint {
                reservation: NativeSlotId::read(r)?,
            },
            4 => Self::IcebergMembershipArchive {
                reservation: NativeSlotId::read(r)?,
                expected_checkpoint_sha256:hash(r)?,
            },
            3 => Self::GlobalNamePage {
                reservation: NativeSlotId::read(r)?,
                expected_global_custody_sha256: hash(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_slot(
        &self,
        write: &ManagedFormatWrite,
        slot: &NativeSlot,
        selected_global: &SelectedSlotCustody,
    ) -> Result<(), CodecError> {
        match (self, selected_global) {
            (
                Self::Original {
                    reservation,
                    original_global_name_claim_sha256,
                    proof,
                },
                SelectedSlotCustody::OriginalName(custody),
            ) => {
                if reservation != &slot.plan.reservation || slot.plan.kind.is_private_proof() {
                    return Err(CodecError::Inconsistent);
                }
                let claim = NativeNameClaim::from_slot(write, slot)?;
                if claim.commitment()? != *original_global_name_claim_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                proof.require(custody, &claim)
            }
            (Self::IcebergMembershipArchive { reservation, expected_checkpoint_sha256 },
                    SelectedSlotCustody::IcebergMembershipArchive(checkpoint))
                if reservation==&slot.plan.reservation && slot.plan.kind==NativeSlotKind::IcebergMembershipArchive
                    && expected_checkpoint_sha256==checkpoint => {
                    slot.append(&mut Vec::new(),write)?;
                    Ok(())
                }
            (Self::WriteCheckpoint { reservation }, SelectedSlotCustody::WriteCheckpoint)
                if reservation == &slot.plan.reservation
                    && slot.plan.kind == NativeSlotKind::CheckpointPage =>
            {
                Ok(())
            }
            (
                Self::GlobalNamePage {
                    reservation,
                    expected_global_custody_sha256,
                },
                SelectedSlotCustody::GlobalNameFold(selected),
            ) if reservation == &slot.plan.reservation
                && slot.plan.kind == NativeSlotKind::GlobalNamePage
                && expected_global_custody_sha256 == selected =>
            {
                Ok(())
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
}
/// Result of the actual selected current owner and exact original external
/// two-key claim read. This typed value is not a caller-granted capability.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SelectedSlotCustody {
    OriginalName(NativeNameCustody),
    WriteCheckpoint,
    IcebergMembershipArchive(Hash),
    GlobalNameFold(Hash),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OriginalNativeSlotEffect {
    ProviderAdmit {
        original_start: PersistedLogId,
        provider: NativeSlotActor,
        claim_sha256: Hash,
    },
    Acknowledge {
        original_admitted: PersistedLogId,
        provider: NativeSlotActor,
        claim_sha256: Hash,
        original: ImmutableObjectRef,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotEffectIntent {
    pub address: NativeSlotAddress,
    pub expected_journal_sha256: Hash,
    pub expected_slot_sha256: Hash,
    pub effect: OriginalNativeSlotEffect,
}
impl NativeSlotEffectIntent {
    pub fn tag(&self) -> u8 {
        match self.effect {
            OriginalNativeSlotEffect::ProviderAdmit { .. } => 6,
            OriginalNativeSlotEffect::Acknowledge { .. } => 7,
        }
    }
    pub fn provider(&self) -> &NativeSlotActor {
        match &self.effect {
            OriginalNativeSlotEffect::ProviderAdmit { provider, .. }
            | OriginalNativeSlotEffect::Acknowledge { provider, .. } => provider,
        }
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.address.append(p)?;
        nonzero(&self.expected_journal_sha256)?;
        nonzero(&self.expected_slot_sha256)?;
        p.extend(self.expected_journal_sha256);
        p.extend(self.expected_slot_sha256);
        match &self.effect {
            OriginalNativeSlotEffect::ProviderAdmit {
                original_start,
                provider,
                claim_sha256,
            } => {
                if original_start.index == 0 {
                    return Err(CodecError::Bounds);
                }
                original_start.append_payload(p);
                provider.append(p)?;
                nonzero(claim_sha256)?;
                p.extend(claim_sha256);
            }
            OriginalNativeSlotEffect::Acknowledge {
                original_admitted,
                provider,
                claim_sha256,
                original,
            } => {
                if original_admitted.index == 0 {
                    return Err(CodecError::Bounds);
                }
                original_admitted.append_payload(p);
                provider.append(p)?;
                nonzero(claim_sha256)?;
                p.extend(claim_sha256);
                original.append_native_slot(p, MAX_OBJECT_BYTES)?;
            }
        }
        Ok(())
    }
    pub fn encode_payload(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = vec![self.tag()];
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn decode_payload(raw: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(raw);
        let tag = r.u8()?;
        let v = Self::read(&mut r, tag)?;
        r.finish()?;
        if v.encode_payload()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub(crate) fn read(r: &mut Cursor<'_>, tag: u8) -> Result<Self, CodecError> {
        let address = NativeSlotAddress::read(r)?;
        let expected_journal_sha256 = hash(r)?;
        let expected_slot_sha256 = hash(r)?;
        let effect = match tag {
            6 => OriginalNativeSlotEffect::ProviderAdmit {
                original_start: PersistedLogId::read_payload(r)?,
                provider: NativeSlotActor::read(r)?,
                claim_sha256: hash(r)?,
            },
            7 => OriginalNativeSlotEffect::Acknowledge {
                original_admitted: PersistedLogId::read_payload(r)?,
                provider: NativeSlotActor::read(r)?,
                claim_sha256: hash(r)?,
                original: ImmutableObjectRef::read_native_slot(r, MAX_OBJECT_BYTES)?,
            },
            _ => return Err(CodecError::Kind),
        };
        let out = Self {
            address,
            expected_journal_sha256,
            expected_slot_sha256,
            effect,
        };
        out.append(&mut Vec::new())?;
        Ok(out)
    }
    /// Deterministic original slot effect against an actual selected typed
    /// journal and actor. External caller must not obtain a write primitive
    /// merely from this model. Actual current provider credential/scope,
    /// deadline, single-use admission receipt and same atomic budget check are
    /// performed by the selected root/source owner before invoking it.
    /// Same exact original preimage for read-only provider Preview and a new
    /// committed action. No hypothetical future LogId: only Apply may mint the
    /// actual later durable ProviderAdmit/ACK identity. A successful check does
    /// not authorize an I/O; the one-shot admission must first be committed.
    pub fn require_selected_preimage(
        &self,
        write: &ManagedFormatWrite,
        selected_journal_sha256: Hash,
        slot: &NativeSlot,
        selected_global: &SelectedSlotCustody,
        selected_provider: &NativeSlotActor,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        now.validate()?;
        if now.nano % 1000 != 0 {
            return Err(CodecError::Bounds);
        }
        if self.expected_journal_sha256 != selected_journal_sha256
            || self.expected_slot_sha256 != slot.commitment(write)?
            || self.provider() != selected_provider
        {
            return Err(CodecError::Inconsistent);
        }
        self.address.require_slot(write, slot, selected_global)?;
        match &self.effect {
            OriginalNativeSlotEffect::ProviderAdmit {
                original_start,
                provider,
                claim_sha256,
            } => {
                let NativeSlotPhase::Started(start) = &slot.phase else {
                    return Err(CodecError::Inconsistent);
                };
                if start.at != *original_start
                    || now >= start.deadline
                    || start.claim(write, &slot.plan, provider)? != *claim_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            OriginalNativeSlotEffect::Acknowledge {
                original_admitted,
                provider,
                claim_sha256,
                original,
            } => {
                let NativeSlotPhase::Admitted(a) = &slot.phase else {
                    return Err(CodecError::Inconsistent);
                };
                if a.at != *original_admitted
                    || &a.provider != provider
                    || a.claim_sha256 != *claim_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                slot.plan.require_original_structural(original)?;
            }
        }
        Ok(())
    }
    pub fn plan_selected(
        &self,
        write: &ManagedFormatWrite,
        selected_journal_sha256: Hash,
        slot: &NativeSlot,
        selected_global: &SelectedSlotCustody,
        selected_provider: &NativeSlotActor,
        now: InstantValue,
        at: PersistedLogId,
    ) -> Result<NativeSlot, CodecError> {
        self.require_selected_preimage(
            write,
            selected_journal_sha256,
            slot,
            selected_global,
            selected_provider,
            now,
        )?;
        match &self.effect {
            OriginalNativeSlotEffect::ProviderAdmit {
                original_start,
                provider,
                claim_sha256,
            } => slot.admit(
                write,
                *original_start,
                provider.clone(),
                *claim_sha256,
                at,
                now,
            ),
            OriginalNativeSlotEffect::Acknowledge {
                provider, original, ..
            } => {
                let NativeSlotPhase::Admitted(a) = &slot.phase else {
                    return Err(CodecError::Inconsistent);
                };
                slot.acknowledge(write, a, provider, original.clone(), at)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::ObjectProvider;
    fn log(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn now(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    #[test]
    fn exact_action6_action7_same_original_admission_current_provider_and_late_known_custody() {
        let w = crate::managed::slots::tests::write();
        let content: Hash = Sha256::digest(b"x").into();
        let plan = NativeSlotPlan {
            reservation: NativeSlotId::from_sequence(1).unwrap(),
            ordinal: 1,
            write_sha256: w.commitment().unwrap(),
            kind: NativeSlotKind::PaimonOrdinary,
            target: ImmutableObjectTarget {
                provider: ObjectProvider::S3,
                scope_sha256: w.identity.storage_namespace_sha256,
                object_key: "db/t/data".into(),
                size_bytes: 1,
                content_sha256: content,
            },
        };
        let id = plan.reservation;
        let reserved = NativeSlot::reserve(&w, plan, log(1)).unwrap();
        let name = crate::managed::names::NativeNameClaim::from_slot(&w, &reserved).unwrap();
        let claim_sha = name.commitment().unwrap();
        let (selected_custody, proof) =
            crate::managed::names::tests::proved_original_name(&w, &reserved);
        let custody = SelectedSlotCustody::OriginalName(selected_custody.clone());
        let host = NativeSlotActor {
            certificate_sha256: w.owner.coordinator_certificate_sha256,
            permanent_process_sha256: [31; 32],
            enrollment_revision: w.owner.coordinator_enrollment_revision,
        };
        let started = reserved
            .start(&w, host.clone(), log(6), now(1), now(5))
            .unwrap();
        let NativeSlotPhase::Started(start) = &started.phase else {
            panic!()
        };
        let claim = start.claim(&w, &started.plan, &host).unwrap();
        let address = NativeSlotAddress::Original {
            reservation: id,
            original_global_name_claim_sha256: claim_sha,
            proof,
        };
        let effect = NativeSlotEffectIntent {
            address: address.clone(),
            expected_journal_sha256: [41; 32],
            expected_slot_sha256: started.commitment(&w).unwrap(),
            effect: OriginalNativeSlotEffect::ProviderAdmit {
                original_start: log(6),
                provider: host.clone(),
                claim_sha256: claim,
            },
        };
        let raw = effect.encode_payload().unwrap();
        assert_eq!(raw[0], 6);
        assert!(raw.len() < 32 * 1024);
        assert_eq!(
            NativeSlotEffectIntent::decode_payload(&raw).unwrap(),
            effect
        );
        let body = crate::source::publication::SourceIntent::ManagedFormat(
            crate::managed::format::ManagedFormatIntent {
                write: w.clone(),
                action: crate::managed::format::ManagedFormatAction::SlotEffect(effect.clone()),
            },
        );
        assert_eq!(
            body.require_ordinary_authority(),
            Err(crate::source::publication::SourceAuthorityRejection::Unsupported)
        );
        let wire = body.encode_body().unwrap();
        assert_eq!(
            crate::source::publication::SourceIntent::decode_body(37, &wire).unwrap(),
            body
        );
        let receipt = crate::source::publication::SourceAuthorityReceipt {
            operation_id: b"one".to_vec(),
            intent_sha256: [70; 32],
            absolute_deadline: now(5),
            applied_revision: 7,
            outcome: crate::source::publication::SourceOutcome::ManagedFormat {
                format: w.format,
                action: 6,
                journal_sha256: [71; 32],
                head_sha256: [72; 32],
                effect_state_sha256: Some([73; 32]),
            },
        };
        body.require_outcome(&receipt.outcome).unwrap();
        let wire = receipt.encode(64 * 1024).unwrap();
        assert_eq!(
            crate::source::publication::SourceAuthorityReceipt::decode(&wire, 64 * 1024).unwrap(),
            receipt
        );
        let mut wrong = receipt.clone();
        let crate::source::publication::SourceOutcome::ManagedFormat {
            effect_state_sha256,
            ..
        } = &mut wrong.outcome
        else {
            panic!()
        };
        *effect_state_sha256 = None;
        assert!(wrong.encode(64 * 1024).is_err());
        let mut trailing = raw;
        trailing.push(0);
        assert!(NativeSlotEffectIntent::decode_payload(&trailing).is_err());
        assert!(effect
            .plan_selected(
                &w,
                [41; 32],
                &started,
                &SelectedSlotCustody::WriteCheckpoint,
                &host,
                now(2),
                log(7)
            )
            .is_err());
        assert!(effect
            .plan_selected(&w, [41; 32], &started, &custody, &host, now(5), log(7))
            .is_err());
        assert!(effect
            .require_selected_preimage(&w, [41; 32], &started, &custody, &host, now(2))
            .is_ok());
        assert!(effect
            .require_selected_preimage(&w, [41; 32], &started, &custody, &host, now(5))
            .is_err());
        let admitted = effect
            .plan_selected(&w, [41; 32], &started, &custody, &host, now(2), log(7))
            .unwrap();
        assert!(effect
            .plan_selected(&w, [41; 32], &admitted, &custody, &host, now(3), log(8))
            .is_err());
        let original = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: w.identity.storage_namespace_sha256,
            object_key: "db/t/data".into(),
            version_id: "exact-sdk-version".into(),
            size_bytes: 1,
            content_sha256: content,
        };
        let ack = NativeSlotEffectIntent {
            address,
            expected_journal_sha256: [42; 32],
            expected_slot_sha256: admitted.commitment(&w).unwrap(),
            effect: OriginalNativeSlotEffect::Acknowledge {
                original_admitted: log(7),
                provider: host.clone(),
                claim_sha256: claim,
                original: original.clone(),
            },
        };
        assert_eq!(ack.encode_payload().unwrap()[0], 7);
        assert!(ack
            .require_selected_preimage(&w, [42; 32], &admitted, &custody, &host, now(6))
            .is_ok());
        let acknowledged = ack
            .plan_selected(&w, [42; 32], &admitted, &custody, &host, now(6), log(8))
            .unwrap();
        let NativeSlotPhase::Acknowledged(v) = acknowledged.phase else {
            panic!()
        };
        assert_eq!(v.original, original);
        assert_eq!(v.admission.claim_sha256, claim);
        let mut foreign = host.clone();
        foreign.permanent_process_sha256 = [50; 32];
        assert!(ack
            .plan_selected(&w, [42; 32], &admitted, &custody, &foreign, now(6), log(8))
            .is_err());
    }
}
