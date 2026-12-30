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
            NativeSlot, NativeSlotActor, NativeSlotId, NativeSlotKind, NativeSlotPhase,
            NativeSlotPlan,
            effects::{NativeSlotAddress, NativeSlotEffectIntent, SelectedSlotCustody},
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
        matches!(self.step, NativeControlStep::Verify { .. })
    }
    pub fn newly_issued(&self) -> bool {
        matches!(self.step, NativeControlStep::ReserveNamePage { .. })
    }
    pub(crate) fn append(&self, b: &mut Vec<u8>) -> Result<(), CodecError> {
        nonzero(&self.expected_journal)?;
        nonzero(&self.expected_custody)?;
        b.extend(self.expected_journal);
        b.extend(self.expected_custody);
        self.actor.append(b)?;
        match &self.step {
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
        if !matches!(j.phase, ManagedFormatJournalPhase::Staging { .. }) {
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
                        scope_path: self.c.confirmed_scope.clone(),
                        uri_path: path.encode(d)?,
                    };
                    v.require(d, &published, w)?;
                    (Some(Box::new(v)), Vec::new())
                } else if issued.is_none() && f.first_page.is_none() && root.node(d)?.is_some() {
                    (self.c.last_promotion.clone(), path.encode(d)?)
                } else {
                    (
                        self.c.last_promotion.clone(),
                        self.c.confirmed_scope.clone(),
                    )
                };
                self.changed(
                    NativeNameCustody {
                        active,
                        last_promotion,
                        confirmed_scope,
                        published,
                        changed_at: at,
                        ..self.c.clone()
                    },
                    None,
                    at,
                )
            }
        }
    }
}

#[cfg(test)]
pub(super) fn check_first_original(
    mut journal: ManagedFormatJournal,
    mut custody: NativeNameCustody,
) {
    use crate::{
        index::pages::{OriginalIndexReader, PathReadLimits, read_path},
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
        (journal, custody) = selected.control(&start, &wr, None, now, at(tick)).unwrap();
        tick += 1;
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
        (journal, custody) = select.effect(&enter, &wr, now, at(tick)).unwrap();
        tick += 1;
        let select = SelectedNativePages::new(&journal, &custody).unwrap();
        assert!(select.effect(&enter, &wr, now, at(tick)).is_err());
        let (slot, _) = select.locate(&addr(&custody)).unwrap();
        let target = &slot.plan.target;
        let actual = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: format!("test-immutable-page-{i}"),
            size_bytes: raw.len() as i64,
            content_sha256: Sha256::digest(&raw).into(),
        };
        let ack = call(
            &custody,
            &journal,
            Effect::Acknowledge {
                original_admitted: at(tick - 1),
                provider: wr.clone(),
                claim_sha256: once,
                original: actual.clone(),
            },
        );
        (journal, custody) = select.effect(&ack, &wr, now, at(tick)).unwrap();
        tick += 1;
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
        assert!(
            select
                .control(
                    &mk(&journal, &custody, &wr, verify.clone()),
                    &wr,
                    None,
                    now,
                    at(tick)
                )
                .is_err()
        );
        (journal, custody) = select
            .control(
                &mk(&journal, &custody, &obs, verify),
                &obs,
                None,
                now,
                at(tick),
            )
            .unwrap();
        tick += 1;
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
    assert!(
        corrupted
            .require(&custody.domain, &custody.published, &journal.write)
            .is_err()
    );
    let mut swapped = seal.as_ref().clone();
    swapped.fold.first_verified_slot = swapped.fold.pending_page.clone();
    assert!(
        swapped
            .require(&custody.domain, &custody.published, &journal.write)
            .is_err()
    );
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
}
