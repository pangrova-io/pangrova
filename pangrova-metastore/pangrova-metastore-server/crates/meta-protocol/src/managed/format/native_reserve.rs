// SPDX-License-Identifier: Apache-2.0
//! Reservation planning shared by the original writer of an ordinary or private Iceberg
//! table. This is a state transition, never permission to submit to the provider.
use super::*;
use crate::{
    index::pages::OriginalPath,
    managed::{
        names::{NativeNameClaim, NativeNameCustody, NativeNameFold, NativeNameKeyKind},
        slots::{
            NativeSlotDomain, NativeSlotId, NativeSlotKind, NativeSlotPlan, NativeSlotWindow,
            MAX_ACTIVE_WINDOW_BYTES, MAX_ACTIVE_WINDOW_SLOTS,
        },
    },
    object::ImmutableObjectTarget,
    storage::PersistedLogId,
};

const MAX_ABSENCE_BYTES: usize = 24576;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeOriginalReservation {
    pub id: NativeSlotId,
    pub target: ImmutableObjectTarget,
    // scope/key, physical URI, original serial id, SDK object key, in separate domains.
    pub paths: [Vec<u8>; 4],
}
impl NativeOriginalReservation {
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.id.sequence()?.ok_or(CodecError::Inconsistent)?;
        out.extend(self.id.0);
        self.target
            .append_native_slot(out, crate::managed::slots::MAX_OBJECT_BYTES)?;
        let mut n = 0usize;
        for path in &self.paths {
            n = n.checked_add(path.len()).ok_or(CodecError::Bounds)?;
            if n > MAX_ABSENCE_BYTES {
                return Err(CodecError::Bounds);
            }
            out.extend((path.len() as u16).to_be_bytes());
            out.extend(path);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = NativeSlotId(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?);
        let target =
            ImmutableObjectTarget::read_native_slot(r, crate::managed::slots::MAX_OBJECT_BYTES)?;
        let mut paths: [Vec<u8>; 4] = Default::default();
        let mut n = 0usize;
        for path in &mut paths {
            let len = usize::from(r.u16()?);
            n += len;
            if n > MAX_ABSENCE_BYTES {
                return Err(CodecError::Bounds);
            }
            *path = r.take(len)?.to_vec();
        }
        let v = Self { id, target, paths };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
fn absence<D: crate::index::pages::DomainLeaf>(
    domain: &D,
    root: Option<&crate::index::pages::NodeRef>,
    id: Vec<u8>,
    bytes: &[u8],
) -> Result<OriginalPath, CodecError> {
    let path = if bytes.is_empty() {
        if root.is_some() {
            return Err(CodecError::Inconsistent);
        }
        OriginalPath::empty_tree(domain, id.clone())?
    } else {
        if root.is_none() || bytes.len() > MAX_ABSENCE_BYTES {
            return Err(CodecError::Bounds);
        }
        OriginalPath::decode(bytes, domain)?
    };
    if path.root() != root || path.identity() != id.as_slice() || path.body().is_some() {
        return Err(CodecError::Inconsistent);
    }
    Ok(path)
}
impl NativeOriginalReservation {
    pub fn read_paths(
        j: &ManagedFormatJournal,
        c: &NativeNameCustody,
        target: &ImmutableObjectTarget,
        id: NativeSlotId,
        reader: &mut impl crate::index::pages::OriginalIndexReader,
    ) -> Result<Self, CodecError> {
        use crate::index::pages::{read_path, DomainLeaf, PathReadLimits};
        fn path<D: DomainLeaf>(
            d: &D,
            r: Option<&crate::index::pages::NodeRef>,
            k: Vec<u8>,
            provider: &mut impl crate::index::pages::OriginalIndexReader,
        ) -> Result<Vec<u8>, CodecError> {
            match r {
                None => Ok(vec![]),
                Some(root) => {
                    let proof = read_path(
                        d,
                        Some(root),
                        &k,
                        provider,
                        PathReadLimits {
                            max_page_reads: 32,
                            max_total_bytes: 256 * 1024,
                        },
                    )?;
                    if proof.body().is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                    proof.encode(d)
                }
            }
        }
        if c.active.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let w = &j.write;
        let active = active_window(j)?;
        let d = &c.domain;
        let root = c.published.node(d)?;
        let wd = NativeSlotDomain { write: w };
        let checkpoint = active.checkpoint.node(w)?;
        let paths = [
            path(
                d,
                root.as_ref(),
                d.prospective_identity(w, target, NativeNameKeyKind::ScopeKey)?,
                reader,
            )?,
            path(
                d,
                root.as_ref(),
                d.prospective_identity(w, target, NativeNameKeyKind::ProviderUri)?,
                reader,
            )?,
            path(&wd, checkpoint.as_ref(), wd.primary_identity(id)?, reader)?,
            path(
                &wd,
                checkpoint.as_ref(),
                wd.target_identity(&target.object_key)?,
                reader,
            )?,
        ];
        let v = Self {
            id,
            target: target.clone(),
            paths,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
/// The active SDK window is bounded. A nonempty cold checkpoint requires an actual
/// per-write primary/target proof and is not interpreted here as empty.
pub(super) fn active_window(j: &ManagedFormatJournal) -> Result<NativeSlotWindow, CodecError> {
    match &j.phase {
        ManagedFormatJournalPhase::PendingNeverDispatched => NativeSlotWindow::new(
            MAX_ACTIVE_WINDOW_SLOTS as u16,
            MAX_ACTIVE_WINDOW_BYTES as u64,
        ),
        ManagedFormatJournalPhase::Staging {
            window, fold: None, ..
        } if window.active.is_empty() => Ok(window.clone()),
        _ => Err(CodecError::Inconsistent),
    }
}
pub(super) fn reserve(
    j: &ManagedFormatJournal,
    c: &NativeNameCustody,
    original: &NativeOriginalReservation,
    issued: NativeSlotId,
    at: PersistedLogId,
) -> Result<(ManagedFormatJournal, NativeNameCustody), CodecError> {
    let w = &j.write;
    let d = &c.domain;
    w.commitment()?;
    c.commitment()?;
    if w.format != ManagedFormat::Iceberg
        || j.current_applied().index >= at.index
        || !j.current_applied().at_or_before(at)
        || c.changed_at.index >= at.index
        || !c.changed_at.at_or_before(at)
        || c.active.is_some()
        || !c.confirmed_scope.is_empty()
        || d.exclusive_namespace_sha256 != w.proof_namespace.exclusive_namespace_sha256
        || d.proof_provider_scope_sha256 != w.proof_namespace.provider_scope_sha256
        || d.proof_root_uri != w.proof_namespace.root_uri
        || c.published.root.is_some() != c.last_promotion.is_some()
    {
        return Err(CodecError::Inconsistent);
    }
    original.append(&mut Vec::new())?;
    let id = original.id;
    let target = &original.target;
    if id != issued {
        return Err(CodecError::Inconsistent);
    }
    let root = c.published.node(d)?;
    let scope = absence(
        d,
        root.as_ref(),
        d.prospective_identity(w, target, NativeNameKeyKind::ScopeKey)?,
        &original.paths[0],
    )?;
    let uri = absence(
        d,
        root.as_ref(),
        d.prospective_identity(w, target, NativeNameKeyKind::ProviderUri)?,
        &original.paths[1],
    )?;
    let active = active_window(j)?;
    let wd = NativeSlotDomain { write: w };
    let checkpoint = active.checkpoint.node(w)?;
    let primary = absence(
        &wd,
        checkpoint.as_ref(),
        wd.primary_identity(id)?,
        &original.paths[2],
    )?;
    let object = absence(
        &wd,
        checkpoint.as_ref(),
        wd.target_identity(&target.object_key)?,
        &original.paths[3],
    )?;
    let plan = NativeSlotPlan {
        reservation: id,
        ordinal: active
            .checkpoint
            .original_verified_count
            .checked_add(1)
            .ok_or(CodecError::Bounds)?,
        write_sha256: w.commitment()?,
        kind: NativeSlotKind::IcebergOriginal,
        target: target.clone(),
    };
    let window = active.reserve(w, plan, &primary, &object, at)?;
    let actual = window.active.last().ok_or(CodecError::Inconsistent)?;
    let claim = NativeNameClaim::from_slot(w, actual)?;
    if d.identity(&claim, NativeNameKeyKind::ScopeKey)? != scope.identity()
        || d.identity(&claim, NativeNameKeyKind::ProviderUri)? != uri.identity()
    {
        return Err(CodecError::Inconsistent);
    }
    let fold = NativeNameFold::begin(d, &c.published, w, actual, &scope, &uri, at)?;
    // Refuse an insoluble receipt BEFORE issuing the first non-idempotent provider effect.
    // One leaf insertion alters the root and at most one sibling on the other key's
    // path. Reserve for the longest legal immutable provider version of both; never
    // assume that a later stat/readback will return a short version string.
    let node_max = |k| -> Result<usize, CodecError> {
        Ok(crate::object::native_object_ref_max_bytes(k)? + 2 + 32)
    };
    let gk = d.maximum_page_key_bytes()?;
    let ck = NativeSlotWindow::maximum_checkpoint_key_bytes(w)?;
    let added_uri = uri.encode(d)?.len() + 2 * node_max(gk)?;
    let added_target = object.encode(&wd)?.len() + 2 * node_max(ck)?;
    let mut prev = Vec::new();
    if let Some(old) = &j.window_witness {
        old.append(&mut prev, w)?;
    }
    let mut oldroot = Vec::new();
    c.published.append(&mut oldroot, d)?;
    let mut original_slot = Vec::new();
    actual.append(&mut original_slot, w)?;
    let mut claims = Vec::new();
    fold.append(&mut claims, d, &c.published)?;
    // The fold starts with no pages, then retains a physical root pointer, applied
    // cut, two fully verified slots. Fold.initial contains the actual SDK claim.
    let slot_max = |k: usize| 622 + 2 * k + 1024;
    let promoted = oldroot.len()
        + claims.len()
        + node_max(gk)?
        + 24
        + 2 * slot_max(gk)
        + original_slot.len()
        + 4
        + original.paths[0].len()
        + added_uri;
    let held = 36 + crate::object::native_global_name_root_max_bytes(gk)? + promoted;
    let pages = 128 + 2 * slot_max(ck) + original.paths[2].len() + added_target;
    let mut previous_checkpoint = Vec::new();
    active.checkpoint.append(&mut previous_checkpoint, w)?;
    if prev.len() + held + pages + 16 > native_checkpoint::WITNESS_BOUND
        || previous_checkpoint.len() + slot_max(target.object_key.len()) + pages + 128
            > native_checkpoint::WITNESS_BOUND
    {
        return Err(CodecError::Bounds);
    }
    if original.paths.iter().any(|p| !p.is_empty()) {
        let mut c2 = Vec::new();
        original.append(&mut c2)?;
        if let Some(old) = &c.last_promotion {
            old.append(&mut c2, d)?;
        }
        if c2.len() + added_uri + 16 > native_checkpoint::WITNESS_BOUND {
            return Err(CodecError::Bounds);
        }
    }
    let next = ManagedFormatJournal {
        phase: ManagedFormatJournalPhase::Staging {
            window,
            fold: None,
            changed_at: at,
        },
        ..j.clone()
    };
    let global = NativeNameCustody {
        active_reservation: original.paths.iter().any(|p| !p.is_empty()).then(|| {
            Box::new(crate::managed::names::NativeActiveReservation {
                initial: original.clone(),
                after_scope_uri: Vec::new(),
            })
        }),
        active: Some(fold),
        changed_at: at,
        ..c.clone()
    };
    next.commitment()?;
    global.commitment()?;
    Ok((next, global))
}
