// SPDX-License-Identifier: Apache-2.0
//! One authenticated, bounded traversal of the proved source slot. The client can supply
//! previously requested immutable pages; the server only returns the next reachable original,
//! never a caller-selected object URI and never a physical write permit.
use super::*;
use crate::{
    index::pages::{read_path, OriginalIndexReader, PathReadLimits},
    managed::{
        names::{NativeNameClaim, NativeNameClaimProof, NativeNameCustody, NativeNameKeyKind},
        slots::{
            effects::NativeSlotAddress, NativeSlot, NativeSlotActor, NativeSlotKind,
            NativeSlotPhase,
        },
    },
    object::ImmutableObjectTarget,
};
const MAX_PACKET: usize = 256 * 1024;
const MAX_PAGES: usize = 32;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedNativeSlotQuery {
    pub write: ManagedFormatWrite,
    pub admission: Hash,
    pub observer: bool,
    pub checkpoint: bool,
    selection: Selection,
    pub cut: Option<(Hash, Hash)>,
    pub pages: Vec<(ImmutableObjectRef, Vec<u8>)>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
enum Selection {
    Slot(ImmutableObjectTarget), // v1 modes 0..3
    Roster {
        after: Option<crate::managed::slots::NativeSlotId>,
        maximum: u16,
    },
    // Pure selected original row, no START/claim/token or membership for another write.
    Exact(ImmutableObjectTarget),
    Archive(Option<ImmutableObjectTarget>),
    SdkPrepare,
}
impl ManagedNativeSlotQuery {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.pages.len() > MAX_PAGES || !self.pages.is_empty() && self.cut.is_none() {
            return Err(CodecError::Bounds);
        }
        let mut b = vec![1];
        self.write.append(&mut b)?;
        nonzero(&self.admission)?;
        b.extend(self.admission);
        match &self.selection {
            Selection::Slot(t) => {
                b.push(self.observer as u8 | ((self.checkpoint as u8) << 1));
                t.append_native_slot(&mut b, crate::managed::slots::MAX_OBJECT_BYTES)?;
            }
            Selection::Roster { after, maximum } if !self.observer && !self.checkpoint => {
                if *maximum == 0 || *maximum > 256 {
                    return Err(CodecError::Bounds);
                }
                b.push(4);
                b.extend(maximum.to_be_bytes());
                if let Some(id) = after {
                    id.sequence()?.ok_or(CodecError::Inconsistent)?;
                    b.push(1);
                    b.extend(id.0);
                } else {
                    b.push(0)
                }
            }
            Selection::SdkPrepare
                if !self.checkpoint && self.pages.is_empty() && self.cut.is_none() =>
            {
                b.push(if self.observer { 10 } else { 9 })
            }
            Selection::Archive(None) if !self.observer && !self.checkpoint => b.push(6),
            Selection::Archive(Some(t)) if !self.checkpoint => {
                b.push(if self.observer { 8 } else { 7 });
                t.append_native_slot(&mut b, MAX_NATIVE_MEMBERSHIP_BYTES)?;
            }
            Selection::Exact(t) if !self.observer && !self.checkpoint => {
                b.push(5);
                t.append_native_slot(&mut b, crate::managed::slots::MAX_OBJECT_BYTES)?;
            }
            _ => return Err(CodecError::Kind),
        }
        match self.cut {
            None => b.push(0),
            Some((j, c)) => {
                nonzero(&j)?;
                nonzero(&c)?;
                b.push(1);
                b.extend(j);
                b.extend(c)
            }
        }
        b.push(self.pages.len() as u8);
        for (i, (r, raw)) in self.pages.iter().enumerate() {
            if raw.is_empty()
                || r.size_bytes != raw.len() as i64
                || raw.len() > MAX_PACKET
                || b.len().saturating_add(raw.len()) > MAX_PACKET
                || r.content_sha256 != Hash::from(Sha256::digest(raw))
                || self.pages[..i].iter().any(|(p, _)| p == r)
            {
                return Err(CodecError::Inconsistent);
            }
            r.append(&mut b, MAX_PACKET as u64)?;
            b.extend(raw)
        }
        if b.len() > MAX_PACKET {
            return Err(CodecError::Bounds);
        }
        Ok(b)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_PACKET {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let write = ManagedFormatWrite::read(&mut r)?;
        let admission = hash(&mut r)?;
        let mode = r.u8()?;
        let observer = mode == 10 || mode == 8 || mode <= 3 && mode & 1 != 0;
        let checkpoint = mode <= 3 && mode & 2 != 0;
        let selection = match mode {
            0..=3 => Selection::Slot(ImmutableObjectTarget::read_native_slot(
                &mut r,
                crate::managed::slots::MAX_OBJECT_BYTES,
            )?),
            4 => Selection::Roster {
                maximum: r.u16()?,
                after: match r.u8()? {
                    0 => None,
                    1 => Some(crate::managed::slots::NativeSlotId(
                        r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                    )),
                    _ => return Err(CodecError::Kind),
                },
            },
            6 => Selection::Archive(None),
            9 | 10 => Selection::SdkPrepare,
            7 | 8 => Selection::Archive(Some(ImmutableObjectTarget::read_native_slot(
                &mut r,
                MAX_NATIVE_MEMBERSHIP_BYTES,
            )?)),
            5 => Selection::Exact(ImmutableObjectTarget::read_native_slot(
                &mut r,
                crate::managed::slots::MAX_OBJECT_BYTES,
            )?),
            _ => return Err(CodecError::Kind),
        };
        let cut = match r.u8()? {
            0 => None,
            1 => Some((hash(&mut r)?, hash(&mut r)?)),
            _ => return Err(CodecError::Kind),
        };
        let count = usize::from(r.u8()?);
        if count > MAX_PAGES {
            return Err(CodecError::Bounds);
        }
        let mut pages = Vec::with_capacity(count);
        for _ in 0..count {
            let o = ImmutableObjectRef::read(&mut r, MAX_PACKET as u64)?;
            let b = r
                .take(usize::try_from(o.size_bytes).map_err(|_| CodecError::Bounds)?)?
                .to_vec();
            pages.push((o, b));
        }
        let v = Self {
            write,
            admission,
            observer,
            checkpoint,
            selection,
            cut,
            pages,
        };
        if v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn observe(
        &self,
        j: &ManagedFormatJournal,
        c: &NativeNameCustody,
        actor: &NativeSlotActor,
        peer: &NativeSlotActor,
        next_id: Option<crate::managed::slots::NativeSlotId>,
    ) -> Result<Vec<u8>, CodecError> {
        self.observe_archive(j, c, actor, peer, next_id, None, None, false)
    }
    pub fn observe_archive(
        &self,
        j: &ManagedFormatJournal,
        c: &NativeNameCustody,
        actor: &NativeSlotActor,
        peer: &NativeSlotActor,
        next_id: Option<crate::managed::slots::NativeSlotId>,
        archive: Option<&IcebergMembershipArchive>,
        base: Option<&IcebergHead>,
        private:bool,
    ) -> Result<Vec<u8>, CodecError> {
        let packet = self.encode()?;
        if self.write != j.write {
            return Err(CodecError::Inconsistent);
        }
        let w = &j.write;
        let h = j.commitment()?;
        let g = c.commitment()?;
        if self.cut.is_some_and(|v| v != (h, g)) {
            return Err(CodecError::Inconsistent);
        }
        if actor.certificate_sha256 == peer.certificate_sha256
            || actor.permanent_process_sha256 == peer.permanent_process_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let mut b = vec![2];
        b.extend(Sha256::digest(&packet));
        b.extend(h);
        b.extend(g);
        actor.append(&mut b)?;
        peer.append(&mut b)?;
        let prefix = b.len();
        let mut provider = Pages {
            selected: self,
            used: vec![false; self.pages.len()],
            missing: None,
        };
        let limits = || PathReadLimits {
            max_page_reads: MAX_PAGES + 1,
            max_total_bytes: MAX_PACKET as u64,
        };
        let result = (|| -> Result<(), CodecError> {
            let target = match &self.selection {
                Selection::SdkPrepare => {
                    let a = archive.ok_or(CodecError::Inconsistent)?;
                    let base = base.ok_or(CodecError::Inconsistent)?;
                    let (writer, observer) = if self.observer {
                        (peer, actor)
                    } else {
                        (actor, peer)
                    };
                    return a.observe_sdk_selection(
                        j,
                        base,
                        writer,
                        observer,
                        self.observer,private,
                        &mut b,
                    );
                }
                Selection::Archive(t) => {
                    return archive_probe(self.observer, t.as_ref(), j, archive, actor, &mut b)
                }
                Selection::Slot(t) => t,
                other => return inventory(other, j, actor, &mut provider, &mut b),
            };
            let original = match &j.phase {
                ManagedFormatJournalPhase::Staging { window, .. } => {
                    window.active.iter().find(|s| {
                        s.plan.target == *target && s.plan.kind == NativeSlotKind::IcebergOriginal
                    })
                }
                ManagedFormatJournalPhase::PendingNeverDispatched => None,
                _ => return Err(CodecError::Inconsistent),
            };
            let recovered = if original.is_none() && !self.observer {
                if let ManagedFormatJournalPhase::Staging { window, .. } = &j.phase {
                    native_checkpoint::recovered(w, window, target, &mut provider)?
                } else {
                    None
                }
            } else {
                None
            };
            if self.checkpoint {
                use crate::managed::slots::{NativeSlotDomain, NativeSlotPhase};
                let ManagedFormatJournalPhase::Staging { window, fold, .. } = &j.phase else {
                    return Err(CodecError::Inconsistent);
                };
                b.push(6);
                if let Some(sdk) = &recovered {
                    b.extend(sdk.plan.reservation.0);
                    b.push(4);
                    return Ok(());
                }
                if window.active.is_empty() {
                    if self.observer || fold.is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                    let last = j
                        .window_witness
                        .as_ref()
                        .and_then(|v| v.latest.as_ref())
                        .ok_or(CodecError::Inconsistent)?;
                    let [sdk] = last.source.active.as_slice() else {
                        return Err(CodecError::Inconsistent);
                    };
                    last.require(w, &window.checkpoint)?;
                    if sdk.plan.target != *target {
                        return Err(CodecError::Inconsistent);
                    }
                    b.extend(sdk.plan.reservation.0);
                    b.push(4);
                    return Ok(());
                }
                let [sdk] = window.active.as_slice() else {
                    return Err(CodecError::Inconsistent);
                };
                if sdk.plan.target != *target {
                    return Err(CodecError::Inconsistent);
                }
                sdk.require_verified(w)?;
                b.extend(sdk.plan.reservation.0);
                let Some(f) = fold else {
                    if self.observer {
                        return Err(CodecError::Inconsistent);
                    }
                    b.push(1);
                    return Ok(());
                };
                if self.observer {
                    let p = f.pending_page.as_ref().ok_or(CodecError::Inconsistent)?;
                    if !matches!(p.phase, NativeSlotPhase::Acknowledged(_)) {
                        return Err(CodecError::Inconsistent);
                    }
                    b.push(5);
                    return slot_view(
                        &mut b,
                        w,
                        p,
                        &NativeSlotAddress::WriteCheckpoint {
                            reservation: p.plan.reservation,
                        },
                        actor,
                    );
                }
                if f.folded == 1 && f.pending_page.is_none() && f.primary_pending.is_none() {
                    b.push(3);
                    return Ok(());
                }
                let d = NativeSlotDomain { write: w };
                let (root, id) = native_checkpoint::coordinates(w, window, f)?;
                let p = read_path(&d, root, &id, &mut provider, limits())?;
                let raw = if root.is_none() {
                    vec![]
                } else {
                    p.encode(&d)?
                };
                let data = native_checkpoint::bytes(w, window, f, &p)?;
                if raw.len() > 32768 || data.len() > MAX_PACKET / 2 {
                    return Err(CodecError::Bounds);
                }
                b.push(2);
                b.extend((raw.len() as u16).to_be_bytes());
                b.extend(raw);
                b.extend((data.len() as u32).to_be_bytes());
                b.extend(data);
                if let Some(s) = &f.pending_page {
                    b.push(1);
                    slot_view(
                        &mut b,
                        w,
                        s,
                        &NativeSlotAddress::WriteCheckpoint {
                            reservation: s.plan.reservation,
                        },
                        actor,
                    )?;
                } else {
                    b.push(0)
                }
                return Ok(());
            }
            let Some(original) = original.or(recovered.as_ref()) else {
                if self.observer {
                    return Err(CodecError::Inconsistent);
                }
                let plan = NativeOriginalReservation::read_paths(
                    j,
                    c,
                    target,
                    next_id.ok_or(CodecError::Bounds)?,
                    &mut provider,
                )?;
                b.push(5);
                plan.append(&mut b)?;
                return Ok(());
            };
            let claim = NativeNameClaim::from_slot(w, original)?;
            let d = &c.domain;
            let root = c.published.node(d)?;
            let mut path = |root: Option<&crate::index::pages::NodeRef>, kind| {
                read_path(d, root, &d.identity(&claim, kind)?, &mut provider, limits())
            };
            if let Some(f) = c.active.as_ref().filter(|f| f.claim == claim) {
                f.require_selected(d, &c.published, w, original)?;
                if self.observer {
                    // The observer may see only an already acknowledged immutable target
                    // under this original job, not planner bytes or another SQL process.
                    let slot = f.pending_page.as_ref().ok_or(CodecError::Inconsistent)?;
                    let NativeSlotPhase::Acknowledged(_) = &slot.phase else {
                        return Err(CodecError::Inconsistent);
                    };
                    b.push(4);
                    return slot_view(
                        &mut b,
                        w,
                        slot,
                        &NativeSlotAddress::GlobalNamePage {
                            reservation: slot.plan.reservation,
                            expected_global_custody_sha256: g,
                        },
                        actor,
                    );
                }
                let old = if f.first_page.is_some() {
                    f.first_page.as_ref()
                } else {
                    root.as_ref()
                };
                let p = path(
                    old,
                    if f.first_page.is_some() {
                        NativeNameKeyKind::ProviderUri
                    } else {
                        NativeNameKeyKind::ScopeKey
                    },
                )?;
                let raw = if old.is_none() { vec![] } else { p.encode(d)? };
                if raw.len() > 32 * 1024 {
                    return Err(CodecError::Bounds);
                }
                let data = SelectedNativePages::new(j, c)?.name_bytes(&raw)?;
                if data.len() > MAX_PACKET / 2 {
                    return Err(CodecError::Bounds);
                }
                b.push(2);
                b.extend((raw.len() as u16).to_be_bytes());
                b.extend(&raw);
                b.extend((data.len() as u32).to_be_bytes());
                b.extend(data);
                if let Some(slot) = &f.pending_page {
                    b.push(1);
                    slot_view(
                        &mut b,
                        w,
                        slot,
                        &NativeSlotAddress::GlobalNamePage {
                            reservation: slot.plan.reservation,
                            expected_global_custody_sha256: g,
                        },
                        actor,
                    )?
                } else {
                    b.push(0)
                }
            } else {
                if self.observer && !matches!(original.phase, NativeSlotPhase::Acknowledged(_)) {
                    return Err(CodecError::Inconsistent);
                }
                let a = path(root.as_ref(), NativeNameKeyKind::ScopeKey)?;
                let u = path(root.as_ref(), NativeNameKeyKind::ProviderUri)?;
                let proof = NativeNameClaimProof::from_original_paths(c, &claim, &a, &u)?;
                let addr = NativeSlotAddress::Original {
                    reservation: original.plan.reservation,
                    original_global_name_claim_sha256: claim.commitment()?,
                    proof,
                };
                b.push(3);
                slot_view(&mut b, w, original, &addr, actor)?;
            }
            Ok(())
        })();
        if let Some(next) = provider.missing {
            // Previously supplied physical pages must be on the selected paths, including on a partial walk.
            if provider.used.iter().any(|v| !*v)
                || self.pages.len() == MAX_PAGES
                || next.size_bytes > MAX_PACKET as i64
            {
                return Err(CodecError::Bounds);
            }
            b.truncate(prefix);
            b.push(1);
            next.append(&mut b, MAX_PACKET as u64)?;
        } else {
            result?;
            if provider.used.iter().any(|v| !*v) {
                return Err(CodecError::NonCanonical);
            }
        }
        if b.len() > MAX_PACKET {
            return Err(CodecError::Bounds);
        }
        Ok(b)
    }
}
fn archive_probe(
    observer: bool,
    target: Option<&ImmutableObjectTarget>,
    j: &ManagedFormatJournal,
    selected: Option<&IcebergMembershipArchive>,
    actor: &NativeSlotActor,
    b: &mut Vec<u8>,
) -> Result<(), CodecError> {
    let w = &j.write;
    let checkpoint = match &j.phase {
        ManagedFormatJournalPhase::Staging { window, fold: None, .. } if window.active.is_empty() => &window.checkpoint,
        ManagedFormatJournalPhase::Prepared(p) if !observer => {
            // Never offer a new reserve/start after Prepared, even when an archive row is absent.
            selected.ok_or(CodecError::Inconsistent)?.require_preparation(p)?;
            &p.verified_slots
        }
        _ => return Err(CodecError::Inconsistent),
    };
    let seal = j
        .window_witness
        .as_ref()
        .and_then(|v| v.latest.as_ref())
        .ok_or(CodecError::Inconsistent)?;
    if checkpoint.original_verified_count == 0 {
        return Err(CodecError::Inconsistent);
    }
    seal.require(w, checkpoint)?;
    let h = checkpoint.commitment(w)?;
    let stable = w.identity.stable_identity(w.format)?;
    let object_key = w
        .proof_namespace
        .membership_key(&w.identity, w.format, w.fingerprint)?;
    b.push(8);
    b.extend(h);
    b.extend(stable);
    framed(b, object_key.as_bytes())?;
    let Some(t) = target else {
        if observer {
            return Err(CodecError::Kind);
        }
        b.push(0);
        return Ok(());
    };
    NativeSlotKind::IcebergMembershipArchive.require_target(w, t)?;
    let Some(a) = selected else {
        if observer {
            return Err(CodecError::Inconsistent);
        }
        b.push(1);
        return Ok(());
    };
    a.require_journal(j)?;
    if a.slot.plan.target != *t
        || observer && !matches!(a.slot.phase, NativeSlotPhase::Acknowledged(_))
    {
        return Err(CodecError::Inconsistent);
    }
    b.push(2);
    slot_view(
        b,
        w,
        &a.slot,
        &NativeSlotAddress::IcebergMembershipArchive {
            reservation: a.slot.plan.reservation,
            expected_checkpoint_sha256: h,
        },
        actor,
    )
}
#[cfg(test)]
pub(super) fn verify_prepared_archive(
    journal: &ManagedFormatJournal, archive: &IcebergMembershipArchive,
    writer: &NativeSlotActor, observer: &NativeSlotActor, target: &ImmutableObjectTarget,
) {
    // Prepared may be re-opened only for the exact already verified proof. No reserve is offered.
    assert!(archive_probe(false,None,journal,None,writer,&mut vec![]).is_err());
    assert!(archive_probe(false,None,journal,Some(archive),writer,&mut vec![]).is_ok());
    assert!(archive_probe(false,Some(target),journal,Some(archive),writer,&mut vec![]).is_ok());
    assert!(archive_probe(true,Some(target),journal,Some(archive),observer,&mut vec![]).is_err());
    let mut changed=target.clone(); changed.content_sha256[0]^=1;
    assert!(archive_probe(false,Some(&changed),journal,Some(archive),writer,&mut vec![]).is_err());
}
/// No SDK effect address, proof-store target or external object listing is exposed here.
/// The cursor order is the ORIGINAL per-write primary index order, not lexical UUID order.
fn inventory(
    which: &Selection,
    j: &ManagedFormatJournal,
    actor: &NativeSlotActor,
    io: &mut Pages<'_>,
    out: &mut Vec<u8>,
) -> Result<(), CodecError> {
    use crate::index::{self, IndexDomain};
    use crate::managed::slots::{NativeRecoverLimits, NativeSlotDomain, NativeSlotId};
    if actor.certificate_sha256 != j.write.owner.coordinator_certificate_sha256
        || actor.enrollment_revision != j.write.owner.coordinator_enrollment_revision
    {
        return Err(CodecError::Inconsistent);
    }
    let w = &j.write;
    let domain = NativeSlotDomain { write: w };
    let order = |id: NativeSlotId| -> Result<Hash, CodecError> {
        id.sequence()?.ok_or(CodecError::Inconsistent)?;
        Ok(index::key(
            IndexDomain::NativeFormatSlots,
            &domain.primary_identity(id)?,
        )
        .map_err(|_| CodecError::Inconsistent)?
        .path())
    };
    let restored;
    let win = match &j.phase {
        ManagedFormatJournalPhase::PendingNeverDispatched => None,
        ManagedFormatJournalPhase::Staging { window, .. } => Some(window),
        ManagedFormatJournalPhase::Prepared(p) => {
            let last = j.window_witness.as_ref().and_then(|v| v.latest.as_ref()).ok_or(CodecError::Inconsistent)?;
            restored = last.reopened(w, &p.verified_slots)?;
            Some(&restored)
        }
        _ => return Err(CodecError::Inconsistent),
    };
    let mut prior = None;
    let rows = match which {
        Selection::Roster { after, maximum } => {
            if let Some(id) = after {
                prior = Some(order(*id)?);
            }
            match win {
                None if after.is_none() => vec![],
                None => return Err(CodecError::Inconsistent),
                Some(window) => window.recover_page(
                    w,
                    *after,
                    io,
                    NativeRecoverLimits {
                        maximum_records: usize::from(*maximum).min(8),
                        maximum_page_reads: MAX_PAGES + 1,
                        maximum_bytes: MAX_PACKET as u64,
                    },
                )?,
            }
        }
        Selection::Exact(t) => {
            let window = win.ok_or(CodecError::Inconsistent)?;
            let s = if let Some(s) = window.active.iter().find(|s| s.plan.target == *t) {
                s.clone()
            } else {
                native_checkpoint::recovered(w, window, t, io)?.ok_or(CodecError::Inconsistent)?
            };
            vec![s]
        }
        _ => return Err(CodecError::Kind),
    };
    out.push(7);
    match prior {
        None => out.push(0),
        Some(p) => {
            out.push(1);
            out.extend(p)
        }
    }
    out.push(rows.len() as u8);
    for s in rows {
        s.commitment(w)?;
        if s.plan.kind != NativeSlotKind::IcebergOriginal {
            return Err(CodecError::Kind);
        }
        let key = order(s.plan.reservation)?;
        if prior.is_some_and(|p| p >= key) {
            return Err(CodecError::Inconsistent);
        }
        prior = Some(key);
        out.extend(s.plan.reservation.0);
        out.extend(key);
        s.plan
            .target
            .append_native_slot(out, crate::managed::slots::MAX_OBJECT_BYTES)?;
        let original = match &s.phase {
            NativeSlotPhase::Reserved => {
                out.push(1);
                None
            }
            NativeSlotPhase::Started(_) => {
                out.push(2);
                None
            }
            NativeSlotPhase::Admitted(_) => {
                out.push(3);
                None
            }
            NativeSlotPhase::Acknowledged(v) => {
                out.push(4);
                Some(&v.original)
            }
            NativeSlotPhase::Verified(v) => {
                out.push(5);
                Some(&v.ack.original)
            }
        };
        if let Some(o) = original {
            o.append_native_slot(out, crate::managed::slots::MAX_OBJECT_BYTES)?
        }
    }
    Ok(())
}
#[cfg(test)]
pub(super) fn verify_inventory(
    j: &ManagedFormatJournal,
    c: &NativeNameCustody,
    writer: &NativeSlotActor,
    peer: &NativeSlotActor,
    provider: &mut impl OriginalIndexReader,
    expected: &NativeSlot,
) {
    // Exercise the real challenge/retry wire, not direct access to the hot slot or a local list.
    let run = |sel: Selection, provider: &mut dyn OriginalIndexReader| {
        let mut q = ManagedNativeSlotQuery {
            write: j.write.clone(),
            admission: [88; 32],
            observer: false,
            checkpoint: false,
            selection: sel,
            cut: None,
            pages: vec![],
        };
        for _ in 0..=MAX_PAGES {
            let raw = q.encode()?;
            let q2 = ManagedNativeSlotQuery::decode(&raw)?;
            let reply = q2.observe(j, c, writer, peer, None)?;
            let mut r = Cursor::new(&reply);
            if r.u8()? != 2 || hash(&mut r)? != Hash::from(Sha256::digest(raw)) {
                return Err(CodecError::Inconsistent);
            }
            q.cut = Some((hash(&mut r)?, hash(&mut r)?));
            if NativeSlotActor::read(&mut r)? != *writer || NativeSlotActor::read(&mut r)? != *peer
            {
                return Err(CodecError::Inconsistent);
            }
            match r.u8()? {
                1 => {
                    let o = ImmutableObjectRef::read(&mut r, MAX_PACKET as u64)?;
                    r.finish()?;
                    let raw = provider.read_original(&o)?;
                    q.pages.push((o, raw));
                }
                7 => {
                    let present = r.u8()?;
                    if present == 1 {
                        hash(&mut r)?;
                    } else if present != 0 {
                        return Err(CodecError::Kind);
                    }
                    let count = r.u8()?;
                    if count == 1 {
                        let id = r.take(16)?;
                        if id != expected.plan.reservation.0 {
                            return Err(CodecError::Inconsistent);
                        }
                        let position = hash(&mut r)?;
                        if position[0] & 128 != 0 {
                            return Err(CodecError::Kind);
                        }
                        if ImmutableObjectTarget::read_native_slot(
                            &mut r,
                            crate::managed::slots::MAX_OBJECT_BYTES,
                        )? != expected.plan.target
                            || r.u8()? != 5
                            || ImmutableObjectRef::read_native_slot(
                                &mut r,
                                crate::managed::slots::MAX_OBJECT_BYTES,
                            )? != expected.require_verified(&j.write)?.ack.original
                        {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                    r.finish()?;
                    return Ok(count);
                }
                _ => return Err(CodecError::Kind),
            }
        }
        Err(CodecError::Bounds)
    };
    assert_eq!(
        run(
            Selection::Roster {
                after: None,
                maximum: 8
            },
            provider
        )
        .unwrap(),
        1
    );
    assert_eq!(
        run(Selection::Exact(expected.plan.target.clone()), provider).unwrap(),
        1
    );
    assert_eq!(
        run(
            Selection::Roster {
                after: Some(expected.plan.reservation),
                maximum: 8
            },
            provider
        )
        .unwrap(),
        0
    );
    assert!(run(
        Selection::Roster {
            after: Some(crate::managed::slots::NativeSlotId::from_sequence(9123).unwrap()),
            maximum: 1
        },
        provider
    )
    .is_err());
}
struct Pages<'a> {
    selected: &'a ManagedNativeSlotQuery,
    used: Vec<bool>,
    missing: Option<ImmutableObjectRef>,
}
impl OriginalIndexReader for Pages<'_> {
    fn read_original(&mut self, r: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        if let Some((i, (_, v))) = self
            .selected
            .pages
            .iter()
            .enumerate()
            .find(|(_, (p, _))| p == r)
        {
            self.used[i] = true;
            return Ok(v.clone());
        }
        self.missing = Some(r.clone());
        Err(CodecError::Inconsistent)
    }
}
fn slot_view(
    b: &mut Vec<u8>,
    w: &ManagedFormatWrite,
    s: &NativeSlot,
    address: &NativeSlotAddress,
    actor: &NativeSlotActor,
) -> Result<(), CodecError> {
    let mut a = vec![];
    address.append(&mut a)?;
    framed(b, &a)?;
    b.extend(s.commitment(w)?);
    s.plan
        .target
        .append_native_slot(b, crate::managed::slots::MAX_OBJECT_BYTES)?;
    match &s.phase {
        NativeSlotPhase::Reserved => b.push(1),
        NativeSlotPhase::Started(start) => {
            b.push(2);
            start.at.append_payload(b);
            b.extend(start.claim(w, &s.plan, actor)?);
            start.deadline.append(b);
        }
        NativeSlotPhase::Admitted(v) => {
            b.push(3);
            v.at.append_payload(b);
            b.extend(v.claim_sha256);
        }
        NativeSlotPhase::Acknowledged(v) => {
            b.push(4);
            v.original
                .append_native_slot(b, crate::managed::slots::MAX_OBJECT_BYTES)?;
        }
        NativeSlotPhase::Verified(v) => {
            b.push(5);
            v.ack
                .original
                .append_native_slot(b, crate::managed::slots::MAX_OBJECT_BYTES)?;
        }
    }
    Ok(())
}
