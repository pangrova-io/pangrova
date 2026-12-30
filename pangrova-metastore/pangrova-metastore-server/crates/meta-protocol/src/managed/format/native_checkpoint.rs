// SPDX-License-Identifier: Apache-2.0
//! Single rolling checkpoint of original SDK objects. Page contents stay in the
//! original proof store. Never infer an immutable provider version from a plan.
use super::*;
use crate::{
    index::pages::{NodeRef, OriginalPath},
    managed::slots::{
        NativeSlot, NativeSlotCheckpoint, NativeSlotDomain, NativeSlotFold, NativeSlotWindow,
    },
    storage::PersistedLogId,
};
pub const WITNESS_BOUND: usize = 32 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageWitness {
    pub slot: NativeSlot,
    pub path: Vec<u8>,
    pub confirmed: PersistedLogId,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FoldWitness {
    pub pending: Option<Vec<u8>>,
    pub first: Option<PageWitness>,
    pub second: Option<PageWitness>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointSeal {
    pub source: NativeSlotWindow,
    pub begun: PersistedLogId,
    pub first: PageWitness,
    pub second: PageWitness,
    pub completed: PersistedLogId,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct NativeWindowWitness {
    pub name: Option<Box<ActiveName>>,
    pub latest: Option<Box<CheckpointSeal>>,
    pub active: Option<Box<FoldWitness>>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveName {
    pub root: crate::managed::names::NativeNameRoot,
    pub evidence: crate::managed::names::NativeNamePromotion,
}
fn domain(w: &ManagedFormatWrite) -> crate::managed::names::NativeNameDomain {
    let ns = &w.proof_namespace;
    crate::managed::names::NativeNameDomain {
        exclusive_namespace_sha256: ns.exclusive_namespace_sha256,
        proof_root_uri: ns.root_uri.clone(),
        proof_provider_scope_sha256: ns.provider_scope_sha256,
    }
}
impl PageWitness {
    fn append(&self, b: &mut Vec<u8>, w: &ManagedFormatWrite) -> Result<(), CodecError> {
        self.slot.require_verified(w)?;
        self.slot.append(b, w)?;
        framed(b, &self.path)?;
        self.confirmed.append_payload(b);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, w: &ManagedFormatWrite) -> Result<Self, CodecError> {
        Ok(Self {
            slot: NativeSlot::read(r, w)?,
            path: read_frame(r, WITNESS_BOUND)?,
            confirmed: PersistedLogId::read_payload(r)?,
        })
    }
}
pub(super) fn coordinates<'a>(
    w: &ManagedFormatWrite,
    win: &NativeSlotWindow,
    f: &'a NativeSlotFold,
) -> Result<(Option<&'a NodeRef>, Vec<u8>), CodecError> {
    let [sdk] = win.active.as_slice() else {
        return Err(CodecError::Inconsistent);
    };
    sdk.require_verified(w)?;
    if f.folded != 0 {
        return Err(CodecError::Inconsistent);
    }
    let d = NativeSlotDomain { write: w };
    if let Some(n) = &f.primary_pending {
        Ok((Some(n), d.target_identity(&sdk.plan.target.object_key)?))
    } else {
        Ok((
            f.working.as_ref(),
            d.primary_identity(sdk.plan.reservation)?,
        ))
    }
}
pub(super) fn path(
    w: &ManagedFormatWrite,
    win: &NativeSlotWindow,
    f: &NativeSlotFold,
    raw: &[u8],
) -> Result<OriginalPath, CodecError> {
    let (root, id) = coordinates(w, win, f)?;
    let d = NativeSlotDomain { write: w };
    let p = if raw.is_empty() {
        if root.is_some() {
            return Err(CodecError::Inconsistent);
        }
        OriginalPath::empty_tree(&d, id.clone())?
    } else {
        if root.is_none() || raw.len() > WITNESS_BOUND {
            return Err(CodecError::Bounds);
        }
        OriginalPath::decode(raw, &d)?
    };
    if p.root() != root || p.identity() != id.as_slice() || p.body().is_some() {
        return Err(CodecError::Inconsistent);
    }
    Ok(p)
}
pub(super) fn bytes(
    w: &ManagedFormatWrite,
    win: &NativeSlotWindow,
    f: &NativeSlotFold,
    p: &OriginalPath,
) -> Result<Vec<u8>, CodecError> {
    let v = f.desired_change(w, win, p)?;
    Ok(v.bytes().ok_or(CodecError::Inconsistent)?.to_vec())
}
fn replay_one(
    w: &ManagedFormatWrite,
    win: &NativeSlotWindow,
    f: NativeSlotFold,
    p: &PageWitness,
) -> Result<NativeSlotFold, CodecError> {
    p.slot.require_verified(w)?;
    let old = path(w, win, &f, &p.path)?;
    let b = bytes(w, win, &f, &old)?;
    let mut next = f.reserve_page(w, win, &old, p.slot.plan.clone(), p.slot.reserved_at)?;
    next.pending_page = Some(p.slot.clone());
    next.confirm_page(w, win, &old, &b, p.confirmed)
}
impl CheckpointSeal {
    pub fn require(
        &self,
        w: &ManagedFormatWrite,
        expected: &NativeSlotCheckpoint,
    ) -> Result<(), CodecError> {
        self.reopened(w, expected).map(|_| ())
    }

    /// Reconstruct ONLY the immutable original roster; this does not allocate a write slot.
    pub(super) fn reopened(
        &self,
        w: &ManagedFormatWrite,
        expected: &NativeSlotCheckpoint,
    ) -> Result<NativeSlotWindow, CodecError> {
        let [source] = self.source.active.as_slice() else {
            return Err(CodecError::Inconsistent);
        };
        source.require_verified(w)?;
        let f = NativeSlotFold::begin(w, &self.source, self.begun)?;
        let f = replay_one(w, &self.source, f, &self.first)?;
        let f = replay_one(w, &self.source, f, &self.second)?;
        let original = f.complete(w, &self.source, self.completed)?;
        if original.checkpoint != *expected || !original.active.is_empty() {
            return Err(CodecError::Inconsistent);
        }
        Ok(original)
    }
}
impl FoldWitness {
    fn require(
        &self,
        w: &ManagedFormatWrite,
        win: &NativeSlotWindow,
        actual: &NativeSlotFold,
    ) -> Result<(), CodecError> {
        let mut f = NativeSlotFold::begin(w, win, actual.begun_at)?;
        if let Some(p) = &self.first {
            f = replay_one(w, win, f, p)?;
        }
        if let Some(p) = &self.second {
            if self.first.is_none() {
                return Err(CodecError::Inconsistent);
            }
            f = replay_one(w, win, f, p)?;
        }
        match (&self.pending, &actual.pending_page) {
            (None, None) => (),
            (Some(raw), Some(p)) => {
                let old = path(w, win, &f, raw)?;
                f = f.reserve_page(w, win, &old, p.plan.clone(), p.reserved_at)?;
                f.pending_page = Some(p.clone());
            }
            _ => return Err(CodecError::Inconsistent),
        }
        if &f != actual {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
impl NativeWindowWitness {
    pub fn require(
        &self,
        w: &ManagedFormatWrite,
        phase: &ManagedFormatJournalPhase,
    ) -> Result<(), CodecError> {
        match phase {
            ManagedFormatJournalPhase::Staging { window, fold, .. } => {
                if let Some(name) = &self.name {
                    let [sdk] = window.active.as_slice() else {
                        return Err(CodecError::Inconsistent);
                    };
                    if name.evidence.original.plan != sdk.plan
                        || name.evidence.original.reserved_at != sdk.reserved_at
                    {
                        return Err(CodecError::Inconsistent);
                    }
                    name.evidence.require(&domain(w), &name.root, w)?;
                }
                if fold.is_some() && self.name.is_none() {
                    return Err(CodecError::Inconsistent);
                }
                match &self.latest {
                    Some(s) => s.require(w, &window.checkpoint)?,
                    None if window.checkpoint == NativeSlotCheckpoint::empty() => (),
                    _ => return Err(CodecError::Inconsistent),
                }
                match (&self.active, fold) {
                    (Some(t), Some(f)) => t.require(w, window, f)?,
                    (None, None) => (),
                    _ => return Err(CodecError::Inconsistent),
                }
            }
            ManagedFormatJournalPhase::Prepared(p)
            | ManagedFormatJournalPhase::Accepted { preparation: p, .. } => {
                if self.active.is_some() || self.name.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                self.latest
                    .as_ref()
                    .ok_or(CodecError::Inconsistent)?
                    .require(w, &p.verified_slots)?;
            }
            _ => return Err(CodecError::Kind),
        }
        Ok(())
    }
    pub(super) fn append(&self, b: &mut Vec<u8>, w: &ManagedFormatWrite) -> Result<(), CodecError> {
        let start = b.len();
        b.push(0xc7);
        if let Some(n) = &self.name {
            b.push(1);
            let d = domain(w);
            n.root.append(b, &d)?;
            n.evidence.append(b, &d)?;
        } else {
            b.push(0)
        }

        if let Some(s) = &self.latest {
            b.push(1);
            s.source.append(b, w)?;
            s.begun.append_payload(b);
            s.first.append(b, w)?;
            s.second.append(b, w)?;
            s.completed.append_payload(b)
        } else {
            b.push(0)
        }
        if let Some(a) = &self.active {
            b.push(1);
            for p in [&a.first, &a.second] {
                if let Some(p) = p {
                    b.push(1);
                    p.append(b, w)?
                } else {
                    b.push(0)
                }
            }
            if let Some(raw) = &a.pending {
                b.push(1);
                framed(b, raw)?;
            } else {
                b.push(0)
            }
        } else {
            b.push(0)
        }
        if self.name.is_none() && self.latest.is_none() && self.active.is_none()
            || b.len() - start > WITNESS_BOUND
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>, w: &ManagedFormatWrite) -> Result<Self, CodecError> {
        if r.u8()? != 0xc7 {
            return Err(CodecError::Kind);
        }
        let d = domain(w);
        let name = match r.u8()? {
            0 => None,
            1 => Some(Box::new(ActiveName {
                root: crate::managed::names::NativeNameRoot::read(r, &d)?,
                evidence: crate::managed::names::NativeNamePromotion::read(r, &d)?,
            })),
            _ => return Err(CodecError::Kind),
        };
        let latest = match r.u8()? {
            0 => None,
            1 => Some(Box::new(CheckpointSeal {
                source: NativeSlotWindow::read(r, w)?,
                begun: PersistedLogId::read_payload(r)?,
                first: PageWitness::read(r, w)?,
                second: PageWitness::read(r, w)?,
                completed: PersistedLogId::read_payload(r)?,
            })),
            _ => return Err(CodecError::Kind),
        };
        let active = match r.u8()? {
            0 => None,
            1 => {
                let mut optional = || match r.u8()? {
                    0 => Ok(None),
                    1 => Ok(Some(PageWitness::read(r, w)?)),
                    _ => Err(CodecError::Kind),
                };
                let first = optional()?;
                let second = optional()?;
                let pending = match r.u8()? {
                    0 => None,
                    1 => Some(read_frame(r, WITNESS_BOUND)?),
                    _ => return Err(CodecError::Kind),
                };
                Some(Box::new(FoldWitness {
                    first,
                    second,
                    pending,
                }))
            }
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            name,
            latest,
            active,
        };
        v.append(&mut Vec::new(), w)?;
        Ok(v)
    }
}

/// The caller has already reselected the single real ordinary/private admission and current
/// writer or independent reader. No physical effect is issued by any of these steps.
pub(super) fn transition(
    j: &ManagedFormatJournal,
    step: &super::NativeControlStep,
    issued: Option<crate::managed::slots::NativeSlotId>,
    at: PersistedLogId,
) -> Result<ManagedFormatJournal, CodecError> {
    use crate::managed::slots::{NativeSlotKind, NativeSlotPlan};
    use crate::object::ImmutableObjectTarget;
    let ManagedFormatJournalPhase::Staging {
        window,
        fold,
        changed_at,
    } = &j.phase
    else {
        return Err(CodecError::Kind);
    };
    let w = &j.write;
    let [source] = window.active.as_slice() else {
        return Err(CodecError::Inconsistent);
    };
    if w.format != ManagedFormat::Iceberg
        || changed_at.index >= at.index
        || !changed_at.at_or_before(at)
    {
        return Err(CodecError::Inconsistent);
    }
    source.require_verified(w)?;
    let mut receipts = j
        .window_witness
        .as_ref()
        .map(|p| (**p).clone())
        .unwrap_or_default();
    let mut next_win = window.clone();
    let next_fold = match step {
        super::NativeControlStep::BeginCheckpoint { reservation } => {
            if issued.is_some()
                || fold.is_some()
                || receipts.active.is_some()
                || source.plan.reservation != *reservation
            {
                return Err(CodecError::Inconsistent);
            }
            receipts.active = Some(Box::default());
            Some(NativeSlotFold::begin(w, window, at)?)
        }
        super::NativeControlStep::ReserveCheckpointPage { path: raw }
        | super::NativeControlStep::ConfirmCheckpointPage { path: raw } => {
            let f = fold.as_ref().ok_or(CodecError::Inconsistent)?;
            let a = receipts.active.as_mut().ok_or(CodecError::Inconsistent)?;
            let p = path(w, window, f, raw)?;
            let b = bytes(w, window, f, &p)?;
            if let Some(id) = issued {
                if a.pending.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                let n = id.sequence()?.ok_or(CodecError::Inconsistent)?;
                let (provider, _, _) = canonical_root(&w.proof_namespace.root_uri)?;
                let sha = Hash::from(Sha256::digest(&b));
                let plan = NativeSlotPlan {
                    ordinal: n,
                    reservation: id,
                    kind: NativeSlotKind::CheckpointPage,
                    write_sha256: w.commitment()?,
                    target: ImmutableObjectTarget {
                        provider,
                        scope_sha256: w.proof_namespace.provider_scope_sha256,
                        object_key: w.proof_namespace.key(&format!(
                            "slots/{}/{}/{n}/{}.bin",
                            source::hex(&w.identity.stable_identity(w.format)?),
                            source::hex(&w.fingerprint),
                            source::hex(&sha)
                        ))?,
                        size_bytes: b.len() as i64,
                        content_sha256: sha,
                    },
                };
                // Preserve space through both subsequent ACK and independent VERIFY. A
                // successful non-idempotent provider PUT must not outgrow its deposit.
                let nf = f.reserve_page(w, window, &p, plan, at)?;
                a.pending = Some(raw.clone());
                let mut used = vec![];
                receipts.append(&mut used, w)?;
                if used.len()
                    + 2304
                    + 2 * nf
                        .pending_page
                        .as_ref()
                        .ok_or(CodecError::Inconsistent)?
                        .plan
                        .target
                        .object_key
                        .len()
                    > WITNESS_BOUND
                {
                    return Err(CodecError::Bounds);
                }
                Some(nf)
            } else {
                if a.pending.as_ref() != Some(raw) {
                    return Err(CodecError::Inconsistent);
                }
                let page = f.pending_page.as_ref().ok_or(CodecError::Inconsistent)?;
                page.require_verified(w)?;
                let witness = PageWitness {
                    slot: page.clone(),
                    path: raw.clone(),
                    confirmed: at,
                };
                let nf = f.confirm_page(w, window, &p, &b, at)?;
                if f.primary_pending.is_none() {
                    if a.first.replace(witness).is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                } else if a.second.replace(witness).is_some() {
                    return Err(CodecError::Inconsistent);
                }
                a.pending = None;
                Some(nf)
            }
        }
        super::NativeControlStep::CompleteCheckpoint { reservation } => {
            if source.plan.reservation != *reservation || issued.is_some() {
                return Err(CodecError::Inconsistent);
            }
            let f = fold.as_ref().ok_or(CodecError::Inconsistent)?;
            let a = receipts.active.take().ok_or(CodecError::Inconsistent)?;
            if a.pending.is_some() {
                return Err(CodecError::Inconsistent);
            }
            next_win = f.complete(w, window, at)?;
            let seal = CheckpointSeal {
                source: window.clone(),
                begun: f.begun_at,
                first: a.first.ok_or(CodecError::Inconsistent)?,
                second: a.second.ok_or(CodecError::Inconsistent)?,
                completed: at,
            };
            seal.require(w, &next_win.checkpoint)?;
            receipts.name = None;
            receipts.latest = Some(Box::new(seal));
            None
        }
        _ => return Err(CodecError::Kind),
    };
    let next = ManagedFormatJournal {
        window_witness: Some(Box::new(receipts)),
        phase: ManagedFormatJournalPhase::Staging {
            window: next_win,
            fold: next_fold,
            changed_at: at,
        },
        ..j.clone()
    };
    next.commitment()?;
    Ok(next)
}

pub(super) fn recovered(
    w: &ManagedFormatWrite,
    win: &NativeSlotWindow,
    t: &crate::object::ImmutableObjectTarget,
    io: &mut impl crate::index::pages::OriginalIndexReader,
) -> Result<Option<NativeSlot>, CodecError> {
    use crate::index::pages::{read_path, PathReadLimits};
    let d = NativeSlotDomain { write: w };
    let root = win.checkpoint.node(w)?;
    let Some(root) = root.as_ref() else {
        return Ok(None);
    };
    let limits = || PathReadLimits {
        max_page_reads: 32,
        max_total_bytes: 256 * 1024,
    };
    let target = read_path(
        &d,
        Some(root),
        &d.target_identity(&t.object_key)?,
        io,
        limits(),
    )?;
    let Some(body) = target.body() else {
        return Ok(None);
    };
    let serial = crate::managed::slots::NativeSlotId(
        body.get(..16)
            .ok_or(CodecError::Truncated)?
            .try_into()
            .map_err(|_| CodecError::Truncated)?,
    );
    let primary = read_path(&d, Some(root), &d.primary_identity(serial)?, io, limits())?;
    let slot = d.decode_primary(
        primary.identity(),
        primary.body().ok_or(CodecError::Inconsistent)?,
    )?;
    d.require_target_pair(target.identity(), body, &slot)?;
    if slot.plan.target != *t {
        return Err(CodecError::Inconsistent);
    }
    Ok(Some(slot))
}
