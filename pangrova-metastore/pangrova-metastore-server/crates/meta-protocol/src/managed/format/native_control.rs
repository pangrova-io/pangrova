// SPDX-License-Identifier: Apache-2.0
//! Deterministic transitions for an existing, owner-admitted original native journal.
//! There is no provider I/O in Apply. The state owner separately authenticates every
//! invocation, the selected signed process role, table grant, and original report/REDO.
use super::*;
use crate::{
    command::InstantValue,
    index::pages::OriginalPath,
    managed::{
        names::{NativeNameCustody, NativeNameFold, NativeNameKeyKind},
        slots::{
            effects::{NativeSlotAddress, NativeSlotEffectIntent, SelectedSlotCustody},
            NativeSlot, NativeSlotActor, NativeSlotId, NativeSlotKind, NativeSlotPhase,
            NativeSlotPlan,
        },
    },
    object::ImmutableObjectTarget,
    storage::PersistedLogId,
};
const MAX_PATH: usize = 32 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeSlotControl {
    pub expected_journal: Hash,
    pub expected_custody: Hash,
    pub actor: NativeSlotActor,
    pub step: NativeControlStep,
}
/// An empty encoded path means only the verified structural empty index root;
/// it is never the absence of an external object or proof for a non-empty tree.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeControlStep {
    ReserveOriginal(NativeOriginalReservation),
    ProposeIcebergSdk {
        archive_slot: Hash,
        candidate: IcebergSdkCandidate,
    },
    AttestIcebergSdk {
        writer_vote: Hash,
        reopened: IcebergSdkCandidate,
    },
    ReserveArchive {
        checkpoint: Hash,
        target: ImmutableObjectTarget,
    },
    BeginCheckpoint {
        reservation: NativeSlotId,
    },
    ReserveCheckpointPage {
        path: Vec<u8>,
    },
    ConfirmCheckpointPage {
        path: Vec<u8>,
    },
    CompleteCheckpoint {
        reservation: NativeSlotId,
    },
    ReserveNamePage {
        path: Vec<u8>,
    },
    Start {
        address: NativeSlotAddress,
        expected_slot: Hash,
        deadline: InstantValue,
    },
    Verify {
        address: NativeSlotAddress,
        expected_slot: Hash,
        original: ImmutableObjectRef,
        read_sha256: Hash,
    },
    ConfirmNamePage {
        path: Vec<u8>,
    },
}
impl NativeSlotControl {
    pub fn is_observer(&self) -> bool {
        matches!(
            self.step,
            NativeControlStep::Verify { .. } | NativeControlStep::AttestIcebergSdk { .. }
        )
    }
    pub fn newly_issued(&self) -> bool {
        matches!(
            self.step,
            NativeControlStep::ReserveNamePage { .. }
                | NativeControlStep::ReserveArchive { .. }
                | NativeControlStep::ReserveOriginal(_)
                | NativeControlStep::ReserveCheckpointPage { .. }
        )
    }
    pub(crate) fn append(&self, b: &mut Vec<u8>) -> Result<(), CodecError> {
        nonzero(&self.expected_journal)?;
        nonzero(&self.expected_custody)?;
        b.extend(self.expected_journal);
        b.extend(self.expected_custody);
        self.actor.append(b)?;
        match &self.step {
            NativeControlStep::ProposeIcebergSdk {
                archive_slot,
                candidate,
            } => {
                nonzero(archive_slot)?;
                b.push(11);
                b.extend(archive_slot);
                candidate.append(b)?;
            }
            NativeControlStep::AttestIcebergSdk {
                writer_vote,
                reopened,
            } => {
                nonzero(writer_vote)?;
                b.push(12);
                b.extend(writer_vote);
                reopened.append(b)?;
            }
            NativeControlStep::ReserveArchive { checkpoint, target } => {
                nonzero(checkpoint)?;
                b.push(10);
                b.extend(checkpoint);
                target.append_native_slot(b, MAX_NATIVE_MEMBERSHIP_BYTES)?;
            }
            NativeControlStep::BeginCheckpoint { reservation }
            | NativeControlStep::CompleteCheckpoint { reservation } => {
                b.push(
                    if matches!(self.step, NativeControlStep::BeginCheckpoint { .. }) {
                        6
                    } else {
                        9
                    },
                );
                reservation.sequence()?.ok_or(CodecError::Inconsistent)?;
                b.extend(reservation.0);
            }
            NativeControlStep::ReserveCheckpointPage { path }
            | NativeControlStep::ConfirmCheckpointPage { path } => {
                b.push(if self.newly_issued() { 7 } else { 8 });
                if path.len() > MAX_PATH {
                    return Err(CodecError::Bounds);
                }
                b.extend((path.len() as u16).to_be_bytes());
                b.extend(path);
            }
            NativeControlStep::ReserveOriginal(v) => {
                b.push(5);
                v.append(b)?;
            }
            NativeControlStep::ReserveNamePage { path }
            | NativeControlStep::ConfirmNamePage { path } => {
                b.push(if self.newly_issued() { 1 } else { 4 });
                if path.len() > MAX_PATH {
                    return Err(CodecError::Bounds);
                }
                b.extend((path.len() as u16).to_be_bytes());
                b.extend(path);
            }
            NativeControlStep::Start {
                address,
                expected_slot,
                deadline,
            } => {
                b.push(2);
                address.append(b)?;
                nonzero(expected_slot)?;
                b.extend(expected_slot);
                deadline.validate()?;
                if deadline.nano % 1000 != 0 {
                    return Err(CodecError::Bounds);
                }
                deadline.append(b);
            }
            NativeControlStep::Verify {
                address,
                expected_slot,
                original,
                read_sha256,
            } => {
                b.push(3);
                address.append(b)?;
                nonzero(expected_slot)?;
                b.extend(expected_slot);
                original.append_native_slot(b, crate::managed::slots::MAX_OBJECT_BYTES)?;
                if read_sha256 != &original.content_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                b.extend(read_sha256);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let expected_journal = hash(r)?;
        let expected_custody = hash(r)?;
        let actor = NativeSlotActor::read(r)?;
        let step = match r.u8()? {
            11 => NativeControlStep::ProposeIcebergSdk {
                archive_slot: hash(r)?,
                candidate: IcebergSdkCandidate::read(r)?,
            },
            12 => NativeControlStep::AttestIcebergSdk {
                writer_vote: hash(r)?,
                reopened: IcebergSdkCandidate::read(r)?,
            },
            10 => NativeControlStep::ReserveArchive {
                checkpoint: hash(r)?,
                target: ImmutableObjectTarget::read_native_slot(r, MAX_NATIVE_MEMBERSHIP_BYTES)?,
            },
            tag @ (6 | 9) => {
                let reservation =
                    NativeSlotId(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?);
                if tag == 6 {
                    NativeControlStep::BeginCheckpoint { reservation }
                } else {
                    NativeControlStep::CompleteCheckpoint { reservation }
                }
            }
            tag @ (7 | 8) => {
                let n = usize::from(r.u16()?);
                if n > MAX_PATH {
                    return Err(CodecError::Bounds);
                }
                let path = r.take(n)?.to_vec();
                if tag == 7 {
                    NativeControlStep::ReserveCheckpointPage { path }
                } else {
                    NativeControlStep::ConfirmCheckpointPage { path }
                }
            }

            5 => NativeControlStep::ReserveOriginal(NativeOriginalReservation::read(r)?),
            tag @ (1 | 4) => {
                let n = usize::from(r.u16()?);
                if n > MAX_PATH {
                    return Err(CodecError::Bounds);
                }
                let path = r.take(n)?.to_vec();
                if tag == 1 {
                    NativeControlStep::ReserveNamePage { path }
                } else {
                    NativeControlStep::ConfirmNamePage { path }
                }
            }
            2 => NativeControlStep::Start {
                address: NativeSlotAddress::read(r)?,
                expected_slot: hash(r)?,
                deadline: InstantValue::read(r)?,
            },
            3 => NativeControlStep::Verify {
                address: NativeSlotAddress::read(r)?,
                expected_slot: hash(r)?,
                original: ImmutableObjectRef::read_native_slot(
                    r,
                    crate::managed::slots::MAX_OBJECT_BYTES,
                )?,
                read_sha256: hash(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            expected_journal,
            expected_custody,
            actor,
            step,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn operation(&self, w: &ManagedFormatWrite) -> Result<Hash, CodecError> {
        let mut b = w.commitment()?.to_vec();
        self.append(&mut b)?;
        Ok(digest(b"PANGROVA-META-NATIVE-SLOT-CONTROL-V17\0", &b))
    }
}
pub fn native_effect_operation(
    admission: Hash,
    e: &NativeSlotEffectIntent,
    w: &ManagedFormatWrite,
) -> Result<Hash, CodecError> {
    let mut b = w.commitment()?.to_vec();
    nonzero(&admission)?;
    b.extend(admission);
    b.extend(e.encode_payload()?);
    Ok(digest(b"PANGROVA-META-NATIVE-SLOT-EFFECT-V17\0", &b))
}
pub struct SelectedNativePages<'a> {
    j: &'a ManagedFormatJournal,
    c: &'a NativeNameCustody,
}
impl<'a> SelectedNativePages<'a> {
    pub fn new(j: &'a ManagedFormatJournal, c: &'a NativeNameCustody) -> Result<Self, CodecError> {
        j.commitment()?;
        c.commitment()?;
        let ns = &j.write.proof_namespace;
        if c.domain.exclusive_namespace_sha256 != ns.exclusive_namespace_sha256
            || c.domain.proof_provider_scope_sha256 != ns.provider_scope_sha256
            || c.domain.proof_root_uri != ns.root_uri
        {
            return Err(CodecError::Inconsistent);
        }
        if !matches!(
            j.phase,
            ManagedFormatJournalPhase::Staging { .. }
                | ManagedFormatJournalPhase::PendingNeverDispatched
        ) {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self { j, c })
    }
    fn name(&self) -> Result<(&NativeNameFold, &NativeSlot), CodecError> {
        let ManagedFormatJournalPhase::Staging { window, .. } = &self.j.phase else {
            return Err(CodecError::Inconsistent);
        };
        let f = self.c.active.as_ref().ok_or(CodecError::Inconsistent)?;
        let original = window
            .active
            .iter()
            .find(|s| s.plan.reservation == f.claim.original_reservation)
            .ok_or(CodecError::Inconsistent)?;
        f.require_selected(&self.c.domain, &self.c.published, &self.j.write, original)?;
        Ok((f, original))
    }
    fn name_path(&self, raw: &[u8]) -> Result<OriginalPath, CodecError> {
        let (f, _) = self.name()?;
        let d = &self.c.domain;
        let path = if raw.is_empty() {
            if f.first_page.is_some() || self.c.published.node(d)?.is_some() {
                return Err(CodecError::Inconsistent);
            }
            OriginalPath::empty_tree(d, d.identity(&f.claim, NativeNameKeyKind::ScopeKey)?)?
        } else {
            if raw.len() > MAX_PATH {
                return Err(CodecError::Bounds);
            }
            OriginalPath::decode(raw, d)?
        };
        // prepare_* authenticates the path bytes, both identities and every old physical pointer.
        Ok(path)
    }
    pub fn name_bytes(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let (f, _) = self.name()?;
        let d = &self.c.domain;
        let p = &self.c.published;
        let path = self.name_path(raw)?;
        let page = if f.first_page.is_some() {
            f.prepare_second(d, p, &path)?
        } else {
            f.prepare_first(d, p, &path)?
        };
        Ok(page.bytes().ok_or(CodecError::Inconsistent)?.to_vec())
    }
    pub fn locate(
        &self,
        address: &NativeSlotAddress,
    ) -> Result<(&NativeSlot, SelectedSlotCustody), CodecError> {
        let ManagedFormatJournalPhase::Staging { window, .. } = &self.j.phase else {
            return Err(CodecError::Inconsistent);
        };
        let (slot, selected) = match address {
            NativeSlotAddress::WriteCheckpoint { reservation } => {
                let ManagedFormatJournalPhase::Staging { fold: Some(f), .. } = &self.j.phase else {
                    return Err(CodecError::Inconsistent);
                };
                let slot = f
                    .pending_page
                    .as_ref()
                    .filter(|s| s.plan.reservation == *reservation)
                    .ok_or(CodecError::Inconsistent)?;
                (slot, SelectedSlotCustody::WriteCheckpoint)
            }
            NativeSlotAddress::GlobalNamePage { .. } => {
                let (f, _) = self.name()?;
                (
                    f.pending_page.as_ref().ok_or(CodecError::Inconsistent)?,
                    SelectedSlotCustody::GlobalNameFold(self.c.commitment()?),
                )
            }
            NativeSlotAddress::Original { reservation, .. } => {
                let slot = window
                    .active
                    .iter()
                    .find(|s| {
                        s.plan.reservation == *reservation
                            && s.plan.kind == NativeSlotKind::IcebergOriginal
                    })
                    .ok_or(CodecError::Inconsistent)?;
                (slot, SelectedSlotCustody::OriginalName(self.c.clone()))
            }
            _ => return Err(CodecError::Kind),
        };
        address.require_slot(&self.j.write, slot, &selected)?;
        Ok((slot, selected))
    }
    fn changed(
        &self,
        c: NativeNameCustody,
        updated: Option<(&NativeSlot, NativeSlot)>,
        at: PersistedLogId,
    ) -> Result<(ManagedFormatJournal, NativeNameCustody), CodecError> {
        let ManagedFormatJournalPhase::Staging { window, fold, .. } = &self.j.phase else {
            return Err(CodecError::Inconsistent);
        };
        let window = if let Some((prev, next)) = updated {
            window.replace(&self.j.write, prev, next)?
        } else {
            window.clone()
        };
        let j = ManagedFormatJournal {
            phase: ManagedFormatJournalPhase::Staging {
                window,
                fold: fold.clone(),
                changed_at: at,
            },
            ..self.j.clone()
        };
        if self.j.current_applied().index >= at.index
            || !self.j.current_applied().at_or_before(at)
            || self.c.changed_at.index >= at.index
            || !self.c.changed_at.at_or_before(at)
        {
            return Err(CodecError::Inconsistent);
        }
        j.commitment()?;
        c.commitment()?;
        Ok((j, c))
    }
    fn replace(
        &self,
        slot: &NativeSlot,
        next: NativeSlot,
        at: PersistedLogId,
    ) -> Result<(ManagedFormatJournal, NativeNameCustody), CodecError> {
        if slot.plan.kind == NativeSlotKind::CheckpointPage {
            let ManagedFormatJournalPhase::Staging {
                window,
                fold: Some(f),
                ..
            } = &self.j.phase
            else {
                return Err(CodecError::Inconsistent);
            };
            let next = f.replace_page(&self.j.write, window, slot, next)?;
            let after = ManagedFormatJournal {
                phase: ManagedFormatJournalPhase::Staging {
                    window: window.clone(),
                    fold: Some(next),
                    changed_at: at,
                },
                ..self.j.clone()
            };
            after.commitment()?;
            return Ok((after, self.c.clone()));
        }
        if slot.plan.kind != NativeSlotKind::GlobalNamePage {
            return self.changed(self.c.clone(), Some((slot, next)), at);
        }
        let (f, original) = self.name()?;
        let nf = f.replace_page(
            &self.c.domain,
            &self.c.published,
            &self.j.write,
            original,
            slot,
            next,
        )?;
        self.changed(
            NativeNameCustody {
                active: Some(nf),
                changed_at: at,
                ..self.c.clone()
            },
            None,
            at,
        )
    }
    /// An authenticated provider may only deposit the actual reply to a durable admission.
    /// Other SDK targets may already have advanced the journal/global root. Their progress
    /// cannot erase the admitted slot, confer a new grant or change the physical identity.
    pub fn deposited_slot(
        &self,
        e: &NativeSlotEffectIntent,
        actor: &NativeSlotActor,
    ) -> Result<&NativeSlot, CodecError> {
        use crate::managed::{names::NativeNameClaim, slots::effects::OriginalNativeSlotEffect};
        let OriginalNativeSlotEffect::Acknowledge {
            original_admitted,
            provider,
            claim_sha256,
            original,
        } = &e.effect
        else {
            return Err(CodecError::Kind);
        };
        let slot = match &e.address {
            NativeSlotAddress::Original {
                reservation,
                original_global_name_claim_sha256,
                ..
            } => {
                let ManagedFormatJournalPhase::Staging { window, .. } = &self.j.phase else {
                    return Err(CodecError::Kind);
                };
                let slot = window
                    .active
                    .iter()
                    .find(|v| {
                        v.plan.reservation == *reservation
                            && v.plan.kind == NativeSlotKind::IcebergOriginal
                    })
                    .ok_or(CodecError::Inconsistent)?;
                if NativeNameClaim::from_slot(&self.j.write, slot)?.commitment()?
                    != *original_global_name_claim_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                slot
            }
            NativeSlotAddress::WriteCheckpoint { reservation } => {
                let ManagedFormatJournalPhase::Staging { fold: Some(f), .. } = &self.j.phase else {
                    return Err(CodecError::Kind);
                };
                f.pending_page
                    .as_ref()
                    .filter(|v| v.plan.reservation == *reservation)
                    .ok_or(CodecError::Inconsistent)?
            }
            NativeSlotAddress::GlobalNamePage { reservation, .. } => {
                let (f, _) = self.name()?;
                f.pending_page
                    .as_ref()
                    .filter(|v| v.plan.reservation == *reservation)
                    .ok_or(CodecError::Inconsistent)?
            }
            _ => return Err(CodecError::Kind),
        };
        let NativeSlotPhase::Admitted(a) = &slot.phase else {
            return Err(CodecError::Inconsistent);
        };
        if a.at != *original_admitted
            || &a.provider != provider
            || provider != actor
            || a.claim_sha256 != *claim_sha256
            || slot.commitment(&self.j.write)? != e.expected_slot_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        slot.plan.require_original_structural(original)?;
        Ok(slot)
    }
    pub fn effect(
        &self,
        e: &NativeSlotEffectIntent,
        provider: &NativeSlotActor,
        now: InstantValue,
        at: PersistedLogId,
    ) -> Result<(ManagedFormatJournal, NativeNameCustody), CodecError> {
        if let crate::managed::slots::effects::OriginalNativeSlotEffect::Acknowledge {
            original,
            ..
        } = &e.effect
        {
            let slot = self.deposited_slot(e, provider)?;
            let NativeSlotPhase::Admitted(a) = &slot.phase else {
                return Err(CodecError::Inconsistent);
            };
            return self.replace(
                slot,
                slot.acknowledge(&self.j.write, a, provider, original.clone(), at)?,
                at,
            );
        }
        let (slot, source) = self.locate(&e.address)?;
        let next = e.plan_selected(
            &self.j.write,
            self.j.commitment()?,
            slot,
            &source,
            provider,
            now,
            at,
        )?;
        self.replace(slot, next, at)
    }
    pub fn control(
        &self,
        i: &NativeSlotControl,
        selected_actor: &NativeSlotActor,
        issued: Option<NativeSlotId>,
        now: InstantValue,
        at: PersistedLogId,
    ) -> Result<(ManagedFormatJournal, NativeNameCustody), CodecError> {
        i.append(&mut Vec::new())?;
        if &i.actor != selected_actor
            || i.expected_custody != self.c.commitment()?
            || i.expected_journal != self.j.commitment()?
            || i.newly_issued() != issued.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        let w = &self.j.write;
        let d = &self.c.domain;
        let root = &self.c.published;
        match &i.step {
            NativeControlStep::ReserveArchive { .. }
            | NativeControlStep::ProposeIcebergSdk { .. }
            | NativeControlStep::AttestIcebergSdk { .. } => Err(CodecError::Kind), // separate physical source custody

            NativeControlStep::BeginCheckpoint { .. }
            | NativeControlStep::CompleteCheckpoint { .. }
            | NativeControlStep::ReserveCheckpointPage { .. }
            | NativeControlStep::ConfirmCheckpointPage { .. } => Ok((
                native_checkpoint::transition(self.j, &i.step, issued, at)?,
                self.c.clone(),
            )),
            NativeControlStep::ReserveOriginal(v) => native_reserve::reserve(
                self.j,
                self.c,
                v,
                issued.ok_or(CodecError::Inconsistent)?,
                at,
            ),
            NativeControlStep::Start {
                address,
                expected_slot,
                deadline,
            } => {
                let (slot, _) = self.locate(address)?;
                if slot.commitment(w)? != *expected_slot {
                    return Err(CodecError::Inconsistent);
                }
                self.replace(
                    slot,
                    slot.start(w, selected_actor.clone(), at, now, *deadline)?,
                    at,
                )
            }
            NativeControlStep::Verify {
                address,
                expected_slot,
                original,
                read_sha256,
            } => {
                let (slot, _) = self.locate(address)?;
                let NativeSlotPhase::Acknowledged(ack) = &slot.phase else {
                    return Err(CodecError::Inconsistent);
                };
                if slot.commitment(w)? != *expected_slot {
                    return Err(CodecError::Inconsistent);
                }
                self.replace(
                    slot,
                    slot.verify(w, ack, original, selected_actor.clone(), *read_sha256, at)?,
                    at,
                )
            }
            NativeControlStep::ReserveNamePage { path }
            | NativeControlStep::ConfirmNamePage { path } => {
                let (f, original) = self.name()?;
                let raw = self.name_bytes(path)?;
                let path = self.name_path(path)?;
                let (active, published) = if let Some(id) = issued {
                    let sequence = id.sequence()?.ok_or(CodecError::Inconsistent)?;
                    let sha: Hash = Sha256::digest(&raw).into();
                    let (provider, _, _) = canonical_root(&w.proof_namespace.root_uri)?;
                    let plan = NativeSlotPlan {
                        reservation: id,
                        ordinal: sequence,
                        write_sha256: w.commitment()?,
                        kind: NativeSlotKind::GlobalNamePage,
                        target: ImmutableObjectTarget {
                            provider,
                            scope_sha256: d.proof_provider_scope_sha256,
                            object_key: w.proof_namespace.key(&format!(
                                "native-name-custody/{}/{sequence}/{}.bin",
                                source::hex(&d.commitment()?),
                                source::hex(&sha)
                            ))?,
                            size_bytes: raw.len() as i64,
                            content_sha256: sha,
                        },
                    };
                    (
                        Some(f.reserve_page(d, root, w, original, plan, &path, at)?),
                        root.clone(),
                    )
                } else if f.first_page.is_none() {
                    (
                        Some(f.confirm_first(d, root, w, original, &path, &raw, at)?),
                        root.clone(),
                    )
                } else {
                    (None, f.complete(d, root, w, original, &path, &raw, at)?)
                };
                let (last_promotion, confirmed_scope) = if active.is_none() {
                    let v = crate::managed::names::NativeNamePromotion {
                        prior: root.clone(),
                        fold: f.clone(),
                        original: original.clone(),
                        scope_path: self
                            .c
                            .active_reservation
                            .as_ref()
                            .map(|r| r.initial.paths[0].clone())
                            .unwrap_or_else(|| self.c.confirmed_scope.clone()),
                        uri_path: path.encode(d)?,
                    };
                    v.require(d, &published, w)?;
                    (Some(Box::new(v)), Vec::new())
                } else if issued.is_none()
                    && f.first_page.is_none()
                    && root.node(d)?.is_some()
                    && self.c.active_reservation.is_none()
                {
                    (self.c.last_promotion.clone(), path.encode(d)?)
                } else {
                    (
                        self.c.last_promotion.clone(),
                        self.c.confirmed_scope.clone(),
                    )
                };
                let promoted = active.is_none();
                let (mut next, global) = self.changed(
                    NativeNameCustody {
                        active_reservation: if active.is_some() {
                            let mut holder = self.c.active_reservation.clone();
                            if issued.is_some() && f.first_page.is_some() {
                                if let Some(r) = holder.as_mut() {
                                    r.after_scope_uri = path.encode(d)?
                                }
                            }
                            holder
                        } else {
                            None
                        },
                        active,
                        last_promotion,
                        confirmed_scope,
                        published,
                        changed_at: at,
                        ..self.c.clone()
                    },
                    None,
                    at,
                )?;
                if promoted {
                    let mut witness = next
                        .window_witness
                        .as_ref()
                        .map(|v| (**v).clone())
                        .unwrap_or_default();
                    if witness.name.is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                    witness.name = Some(Box::new(native_checkpoint::ActiveName {
                        root: global.published.clone(),
                        evidence: *global
                            .last_promotion
                            .clone()
                            .ok_or(CodecError::Inconsistent)?,
                    }));
                    next.window_witness = Some(Box::new(witness));
                    next.commitment()?;
                }
                Ok((next, global))
            }
        }
    }
}

#[cfg(test)]
pub(super) fn check_first_original(
    mut journal: ManagedFormatJournal,
    mut custody: NativeNameCustody,
    base:&IcebergHead,
) {
    use crate::{
        index::pages::{read_path, OriginalIndexReader, PathReadLimits},
        managed::slots::effects::OriginalNativeSlotEffect as Effect,
    };
    use std::collections::BTreeMap;
    struct Pages(BTreeMap<String, (ImmutableObjectRef, Vec<u8>)>);
    impl OriginalIndexReader for Pages {
        fn read_original(&mut self, r: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            let (actual, raw) = self.0.get(&r.object_key).ok_or(CodecError::Inconsistent)?;
            if r != actual {
                return Err(CodecError::Inconsistent);
            }
            Ok(raw.clone())
        }
    }
    let wr = NativeSlotActor {
        certificate_sha256: journal.write.owner.coordinator_certificate_sha256,
        enrollment_revision: journal.write.owner.coordinator_enrollment_revision,
        permanent_process_sha256: [13; 32],
    };
    let obs = NativeSlotActor {
        certificate_sha256: [42; 32],
        enrollment_revision: 3,
        permanent_process_sha256: [22; 32],
    };
    let now = InstantValue {
        epoch_second: 10,
        nano: 0,
    };
    let end = InstantValue {
        epoch_second: 40,
        nano: 0,
    };
    let limits = || PathReadLimits {
        max_page_reads: 257,
        max_total_bytes: 4 * 1024 * 1024,
    };
    let at = |index| PersistedLogId {
        term: 2,
        node_id: 3,
        index,
    };
    let mk = |j: &ManagedFormatJournal,
              c: &NativeNameCustody,
              a: &NativeSlotActor,
              step: NativeControlStep| NativeSlotControl {
        expected_journal: j.commitment().unwrap(),
        expected_custody: c.commitment().unwrap(),
        actor: a.clone(),
        step,
    };
    let mut provider = Pages(BTreeMap::new());
    let mut tick = 6u64;
    let store_slot = |mut journal: ManagedFormatJournal,
                      mut custody: NativeNameCustody,
                      addr: &dyn Fn(&NativeNameCustody) -> NativeSlotAddress,
                      raw: Vec<u8>,
                      provider: &mut Pages,
                      tick: &mut u64| {
        let a = addr(&custody);
        let selected = SelectedNativePages::new(&journal, &custody).unwrap();
        let (slot, _) = selected.locate(&a).unwrap();
        let start = mk(
            &journal,
            &custody,
            &wr,
            NativeControlStep::Start {
                address: a,
                expected_slot: slot.commitment(&journal.write).unwrap(),
                deadline: end,
            },
        );
        (journal, custody) = selected.control(&start, &wr, None, now, at(*tick)).unwrap();
        *tick += 1;
        let call = |c: &NativeNameCustody, j: &ManagedFormatJournal, fx: Effect| {
            let a = addr(c);
            let selected = SelectedNativePages::new(j, c).unwrap();
            let (slot, _) = selected.locate(&a).unwrap();
            NativeSlotEffectIntent {
                address: a,
                expected_slot_sha256: slot.commitment(&j.write).unwrap(),
                expected_journal_sha256: j.commitment().unwrap(),
                effect: fx,
            }
        };
        let select = SelectedNativePages::new(&journal, &custody).unwrap();
        let (slot, _) = select.locate(&addr(&custody)).unwrap();
        let NativeSlotPhase::Started(start) = &slot.phase else {
            panic!("not started")
        };
        let once = start.claim(&journal.write, &slot.plan, &wr).unwrap();
        let enter = call(
            &custody,
            &journal,
            Effect::ProviderAdmit {
                original_start: start.at,
                provider: wr.clone(),
                claim_sha256: once,
            },
        );
        (journal, custody) = select.effect(&enter, &wr, now, at(*tick)).unwrap();
        *tick += 1;
        let select = SelectedNativePages::new(&journal, &custody).unwrap();
        assert!(select.effect(&enter, &wr, now, at(*tick)).is_err());
        let (slot, _) = select.locate(&addr(&custody)).unwrap();
        let target = &slot.plan.target;
        let actual = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: format!("test-immutable-object-{}", tick),
            size_bytes: raw.len() as i64,
            content_sha256: Sha256::digest(&raw).into(),
        };
        let ack = call(
            &custody,
            &journal,
            Effect::Acknowledge {
                original_admitted: at(*tick - 1),
                provider: wr.clone(),
                claim_sha256: once,
                original: actual.clone(),
            },
        );
        (journal, custody) = select.effect(&ack, &wr, now, at(*tick)).unwrap();
        *tick += 1;
        provider
            .0
            .insert(actual.object_key.clone(), (actual.clone(), raw));
        let observed = provider.read_original(&actual).unwrap();
        let select = SelectedNativePages::new(&journal, &custody).unwrap();
        let (slot, _) = select.locate(&addr(&custody)).unwrap();
        let verify = NativeControlStep::Verify {
            address: addr(&custody),
            expected_slot: slot.commitment(&journal.write).unwrap(),
            original: actual.clone(),
            read_sha256: Sha256::digest(observed).into(),
        };
        assert!(select
            .control(
                &mk(&journal, &custody, &wr, verify.clone()),
                &wr,
                None,
                now,
                at(*tick)
            )
            .is_err());
        (journal, custody) = select
            .control(
                &mk(&journal, &custody, &obs, verify),
                &obs,
                None,
                now,
                at(*tick),
            )
            .unwrap();
        *tick += 1;
        (journal, custody)
    };
    let claim = custody.active.as_ref().unwrap().claim.clone();
    for i in 0..2 {
        let ns = &custody.domain;
        let current = custody.active.as_ref().unwrap();
        let old = current.first_page.as_ref();
        let kind = if i == 0 {
            NativeNameKeyKind::ScopeKey
        } else {
            NativeNameKeyKind::ProviderUri
        };
        let path = if i == 0 {
            vec![]
        } else {
            read_path(
                ns,
                old,
                &ns.identity(&claim, kind).unwrap(),
                &mut provider,
                limits(),
            )
            .unwrap()
            .encode(ns)
            .unwrap()
        };
        let select = SelectedNativePages::new(&journal, &custody).unwrap();
        let raw = select.name_bytes(&path).unwrap();
        if i == 1 {
            assert!(select.name_bytes(&[]).is_err())
        }
        let reserve = mk(
            &journal,
            &custody,
            &wr,
            NativeControlStep::ReserveNamePage { path: path.clone() },
        );
        let mut wire = vec![];
        reserve.append(&mut wire).unwrap();
        assert_eq!(
            NativeSlotControl::read(&mut Cursor::new(&wire)).unwrap(),
            reserve
        );
        (journal, custody) = select
            .control(
                &reserve,
                &wr,
                Some(NativeSlotId::from_sequence(i + 2).unwrap()),
                now,
                at(tick),
            )
            .unwrap();
        tick += 1;
        let addr = |c: &NativeNameCustody| NativeSlotAddress::GlobalNamePage {
            reservation: NativeSlotId::from_sequence(i + 2).unwrap(),
            expected_global_custody_sha256: c.commitment().unwrap(),
        };
        (journal, custody) = store_slot(journal, custody, &addr, raw, &mut provider, &mut tick);
        let promote = mk(
            &journal,
            &custody,
            &wr,
            NativeControlStep::ConfirmNamePage { path },
        );
        let select = SelectedNativePages::new(&journal, &custody).unwrap();
        (journal, custody) = select.control(&promote, &wr, None, now, at(tick)).unwrap();
        tick += 1;
    }
    assert!(custody.active.is_none());
    assert_eq!(custody.published.member_count, 1);
    let seal = custody.last_promotion.as_ref().expect("sealed original");
    seal.require(&custody.domain, &custody.published, &journal.write)
        .unwrap();
    let mut raw = Vec::new();
    custody.append(&mut raw).unwrap();
    let mut cur = Cursor::new(&raw);
    let recovered = NativeNameCustody::read(&mut cur).unwrap();
    cur.finish().unwrap();
    assert_eq!(recovered, custody);
    let mut corrupted = seal.as_ref().clone();
    corrupted.uri_path.clear();
    assert!(corrupted
        .require(&custody.domain, &custody.published, &journal.write)
        .is_err());
    let mut swapped = seal.as_ref().clone();
    swapped.fold.first_verified_slot = swapped.fold.pending_page.clone();
    assert!(swapped
        .require(&custody.domain, &custody.published, &journal.write)
        .is_err());
    let ns = &custody.domain;
    let published = custody.published.node(ns).unwrap();
    let mut evidence = |kind| {
        read_path(
            ns,
            published.as_ref(),
            &ns.identity(&claim, kind).unwrap(),
            &mut provider,
            limits(),
        )
        .unwrap()
    };
    let scope = evidence(NativeNameKeyKind::ScopeKey);
    let uri = evidence(NativeNameKeyKind::ProviderUri);
    let proof = crate::managed::names::NativeNameClaimProof::from_original_paths(
        &custody, &claim, &scope, &uri,
    )
    .unwrap();
    let selected = SelectedNativePages::new(&journal, &custody).unwrap();
    let a = NativeSlotAddress::Original {
        reservation: claim.original_reservation,
        original_global_name_claim_sha256: claim.commitment().unwrap(),
        proof,
    };
    let (slot, _) = selected.locate(&a).unwrap();
    assert_eq!(slot.phase, NativeSlotPhase::Reserved);
    // Even the two physical, independently verified name pages do not constitute an SDK provider START.
    assert_eq!(slot.current_applied(), at(5));
    assert!(journal.window_witness.as_ref().unwrap().name.is_some());
    let sdk_target = slot.plan.target.clone();
    let sdk_id = slot.plan.reservation;
    (journal, custody) = store_slot(
        journal,
        custody,
        &|_| a.clone(),
        vec![34; 25],
        &mut provider,
        &mut tick,
    );
    let ctrl = |j: &ManagedFormatJournal,
                c: &NativeNameCustody,
                s: NativeControlStep,
                id: Option<NativeSlotId>,
                cut: u64| {
        let cmd = mk(j, c, &wr, s);
        let mut v = vec![];
        cmd.append(&mut v).unwrap();
        let mut r = Cursor::new(&v);
        assert_eq!(NativeSlotControl::read(&mut r).unwrap(), cmd);
        r.finish().unwrap();
        SelectedNativePages::new(j, c)
            .unwrap()
            .control(&cmd, &wr, id, now, at(cut))
    };
    (journal, custody) = ctrl(
        &journal,
        &custody,
        NativeControlStep::BeginCheckpoint {
            reservation: sdk_id,
        },
        None,
        tick,
    )
    .unwrap();
    tick += 1;
    for i in 0..2 {
        let ManagedFormatJournalPhase::Staging {
            window,
            fold: Some(f),
            ..
        } = &journal.phase
        else {
            panic!("missing real SDK fold")
        };
        let d = crate::managed::slots::NativeSlotDomain {
            write: &journal.write,
        };
        let (root, key) = native_checkpoint::coordinates(&journal.write, window, f).unwrap();
        let raw_path = match root {
            None => Vec::new(),
            Some(n) => read_path(&d, Some(n), &key, &mut provider, limits())
                .unwrap()
                .encode(&d)
                .unwrap(),
        };
        let path = native_checkpoint::path(&journal.write, window, f, &raw_path).unwrap();
        let raw = native_checkpoint::bytes(&journal.write, window, f, &path).unwrap();
        if i == 1 {
            assert!(native_checkpoint::path(&journal.write, window, f, &[]).is_err())
        }
        let id = NativeSlotId::from_sequence(4 + i).unwrap();
        (journal, custody) = ctrl(
            &journal,
            &custody,
            NativeControlStep::ReserveCheckpointPage {
                path: raw_path.clone(),
            },
            Some(id),
            tick,
        )
        .unwrap();
        tick += 1;
        assert!(ctrl(
            &journal,
            &custody,
            NativeControlStep::ConfirmCheckpointPage {
                path: raw_path.clone()
            },
            None,
            tick
        )
        .is_err());
        (journal, custody) = store_slot(
            journal,
            custody,
            &|_| NativeSlotAddress::WriteCheckpoint { reservation: id },
            raw,
            &mut provider,
            &mut tick,
        );
        (journal, custody) = ctrl(
            &journal,
            &custody,
            NativeControlStep::ConfirmCheckpointPage { path: raw_path },
            None,
            tick,
        )
        .unwrap();
        tick += 1;
    }
    (journal, custody) = ctrl(
        &journal,
        &custody,
        NativeControlStep::CompleteCheckpoint {
            reservation: sdk_id,
        },
        None,
        tick,
    )
    .unwrap();
    tick += 1;
    let ManagedFormatJournalPhase::Staging {
        window, fold: None, ..
    } = &journal.phase
    else {
        panic!("missing sealed SDK checkpoint")
    };
    assert_eq!(window.checkpoint.original_verified_count, 1);
    assert!(window.active.is_empty());
    let witness = journal.window_witness.as_ref().unwrap();
    assert!(witness.name.is_none());
    let seal = witness.latest.as_ref().unwrap();
    seal.require(&journal.write, &window.checkpoint).unwrap();
    let mut swapped = (**seal).clone();
    swapped.second = swapped.first.clone();
    assert!(swapped.require(&journal.write, &window.checkpoint).is_err());
    let recovered =
        native_checkpoint::recovered(&journal.write, window, &sdk_target, &mut provider)
            .unwrap()
            .unwrap();
    assert_eq!(recovered.plan.reservation, sdk_id);
    recovered.require_verified(&journal.write).unwrap();
    let confirmed = super::iceberg_prepare::check_two_votes(&journal,base,&wr,&obs,tick);
    super::native_probe::verify_inventory(&confirmed, &custody, &wr, &obs, &mut provider, &recovered);
    super::native_probe::verify_inventory(&journal, &custody, &wr, &obs, &mut provider, &recovered);
    let mut bytes = vec![];
    journal.append(&mut bytes).unwrap();
    let mut r = Cursor::new(&bytes);
    assert_eq!(ManagedFormatJournal::read(&mut r).unwrap(), journal);
    r.finish().unwrap();
    // A new SDK target must prove exact ABSENCE under FOUR positive external indexes, not just a new local URI.
    let id = NativeSlotId::from_sequence(6).unwrap();
    assert!(NativeOriginalReservation::read_paths(
        &journal,
        &custody,
        &sdk_target,
        id,
        &mut provider
    )
    .is_err());
    let next = ImmutableObjectTarget {
        object_key: "db/t/metadata/actual-next.avro".into(),
        ..sdk_target
    };
    let input = NativeOriginalReservation::read_paths(&journal, &custody, &next, id, &mut provider)
        .unwrap();
    assert!(input.paths.iter().all(|s| !s.is_empty()));
    for i in 0..4 {
        let mut bad = input.clone();
        bad.paths[i].clear();
        assert!(ctrl(
            &journal,
            &custody,
            NativeControlStep::ReserveOriginal(bad),
            Some(id),
            tick
        )
        .is_err())
    }
    assert!(ctrl(
        &journal,
        &custody,
        NativeControlStep::ReserveOriginal(input.clone()),
        Some(NativeSlotId::from_sequence(7).unwrap()),
        tick
    )
    .is_err());
    let (new, c) = ctrl(
        &journal,
        &custody,
        NativeControlStep::ReserveOriginal(input),
        Some(id),
        tick,
    )
    .unwrap();
    let ManagedFormatJournalPhase::Staging {
        window, fold: None, ..
    } = &new.phase
    else {
        panic!("missing second SDK reservation")
    };
    assert_eq!(window.active[0].plan.target, next);
    assert_eq!(window.active[0].plan.ordinal, 2);
    assert_eq!(window.checkpoint.original_verified_count, 1);
    assert!(c.active_reservation.is_some());
}
