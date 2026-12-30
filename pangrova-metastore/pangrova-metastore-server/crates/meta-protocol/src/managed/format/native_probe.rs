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
    pub target: ImmutableObjectTarget,
    pub cut: Option<(Hash, Hash)>,
    pub pages: Vec<(ImmutableObjectRef, Vec<u8>)>,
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
        b.push(self.observer as u8 | ((self.checkpoint as u8) << 1));
        self.target
            .append_native_slot(&mut b, crate::managed::slots::MAX_OBJECT_BYTES)?;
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
        if mode > 3 {
            return Err(CodecError::Kind);
        }
        let observer = mode & 1 != 0;
        let checkpoint = mode & 2 != 0;
        let target = ImmutableObjectTarget::read_native_slot(
            &mut r,
            crate::managed::slots::MAX_OBJECT_BYTES,
        )?;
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
            target,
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
        let original = match &j.phase {
            ManagedFormatJournalPhase::Staging { window, .. } => window.active.iter().find(|s| {
                s.plan.target == self.target && s.plan.kind == NativeSlotKind::IcebergOriginal
            }),
            ManagedFormatJournalPhase::PendingNeverDispatched => None,
            _ => return Err(CodecError::Inconsistent),
        };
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
            let recovered = if original.is_none() && !self.observer {
                if let ManagedFormatJournalPhase::Staging { window, .. } = &j.phase {
                    native_checkpoint::recovered(w, window, &self.target, &mut provider)?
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
                    if sdk.plan.target != self.target {
                        return Err(CodecError::Inconsistent);
                    }
                    b.extend(sdk.plan.reservation.0);
                    b.push(4);
                    return Ok(());
                }
                let [sdk] = window.active.as_slice() else {
                    return Err(CodecError::Inconsistent);
                };
                if sdk.plan.target != self.target {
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
                    &self.target,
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
