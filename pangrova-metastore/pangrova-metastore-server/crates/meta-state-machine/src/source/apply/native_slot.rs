// SPDX-License-Identifier: Apache-2.0
//! The domain-specific owner is reselected at the original cut. Never select
//! a writer by schema spelling or let the normal SQL owner submit a verification.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::{
        format::{ManagedFormatJournal, ManagedFormatWrite},
        names::NativeNameCustody,
        slots::NativeSlotActor,
    },
    source::transport::SourceTransportActor,
};

pub(super) struct Selection {
    pub(super) original_admission: [u8; 32],
    // None is reserved for a late immutable ACK deposit, which never authorizes reads.
    base: Option<meta_protocol::managed::format::IcebergHead>,
    archive: Option<Box<meta_protocol::managed::format::IcebergMembershipArchive>>,
    ordinary_owner: Option<meta_protocol::managed::iceberg::OrdinaryAppendOwner>,
    pub(super) journal: Box<ManagedFormatJournal>,
    pub(super) custody: Box<NativeNameCustody>,
    pub(super) authority: SourceAuthorization,
    pub(super) actor: NativeSlotActor,
    peer: NativeSlotActor,
}

pub(super) fn select(
    s: &mut Selected<'_, '_>,
    write: &ManagedFormatWrite,
    observer: bool,
    actor: &NativeSlotActor,
    route: &MetaScopeRoute,
    now: InstantValue,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Selection>> {
    select_for(s, write, observer, actor, route, now, p, None)
}
#[allow(clippy::too_many_arguments)]
fn select_for(
    s: &mut Selected<'_, '_>,
    write: &ManagedFormatWrite,
    observer: bool,
    actor: &NativeSlotActor,
    route: &MetaScopeRoute,
    now: InstantValue,
    p: &rustls::crypto::CryptoProvider,
    deposit: Option<&meta_protocol::managed::slots::effects::NativeSlotEffectIntent>,
) -> io::Result<Option<Selection>> {
    let g = s.generation;
    let id = &write.owner.execution_id;
    let Some((jr, SourceCell::ManagedFormatJournal(journal))) =
        s.table_cell::<SourceCell>(published::original_journal_key(g, id).map_err(err)?)?
    else {
        return Ok(None);
    };
    if jr != journal.current_applied().index
        || &journal.write != write
        || !journal.current_applied().at_or_before(s.applied)
    {
        return Ok(None);
    }
    let ordinary =
        s.table_cell::<SourceCell>(published::ordinary_native_admission_key(g, id).map_err(err)?)?;
    let private = s.table_cell::<SourceCell>(
        published::materialization_native_admission_key(g, id).map_err(err)?,
    )?;
    // An ACK is a deposit of the exact version from one earlier, enduring provider admission.
    // It grants no read, verification, new I/O or publication, even after foreground expiry.
    let (authorized, original_admission, ordinary_owner) = match (ordinary, private) {
        (Some((r, SourceCell::OrdinaryNativeAdmission(a))), None)
            if r == journal.created.index && a.require_journal(&journal).is_ok() =>
        {
            let auth = if deposit.is_some() {
                Some((SourceAuthorization { expires_at: None }, None))
            } else {
                super::ordinary_native::authorize_existing(s, &a, &journal, route, now, p)?
                    .map(|(auth, base)| (auth, Some(base)))
            };
            (
                auth,
                a.request.operation(&journal.write).map_err(err)?,
                Some(a.request.owner.clone()),
            )
        }
        (None, Some((r, SourceCell::PrivateNativeAdmission(a))))
            if r == journal.created.index && a.require_journal(&journal).is_ok() =>
        {
            let auth = if deposit.is_some() {
                Some((SourceAuthorization { expires_at: None }, None))
            } else {
                super::refresh::native_admit::authorize_existing(s, &a, &journal, route, now, p)?
                    .map(|(auth, base)| (auth, Some(base)))
            };
            (
                auth,
                a.request.operation(&journal.write).map_err(err)?,
                None,
            )
        }
        _ => return Ok(None),
    };
    let Some((authority, base)) = authorized else {
        return Ok(None);
    };
    let Some(policy) =
        super::native_origin::current_for_identity(s, route, now, p, &write.identity)?
    else {
        return Ok(None);
    };
    let role = if observer {
        &policy.body.observer
    } else {
        &policy.body.writer
    };
    if role != actor
        || policy
            .body
            .namespace(policy.original.clone())
            .map_err(err)?
            != write.proof_namespace
    {
        return Ok(None);
    }
    let Some((cr, SourceCell::NativeNameCustody(custody))) =
        s.table_cell::<SourceCell>(published::native_global_name_custody_key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    if cr != custody.changed_at.index || !custody.changed_at.at_or_before(s.applied) || s.exhausted
    {
        return Ok(None);
    }
    // This is the existing hash-bound single archive of this exact execution. Once reserved,
    // no new SDK reservation or per-write fold may move its selected checkpoint.
    let archive = match s.table_cell::<SourceCell>(
        published::iceberg_membership_archive_key(g, write).map_err(err)?,
    )? {
        Some((rev, SourceCell::IcebergMembershipArchive(a)))
            if rev == a.current_applied().index
                && a.current_applied().at_or_before(s.applied)
                && a.require_journal(&journal).is_ok() =>
        {
            Some(a)
        }
        None => None,
        _ => return Ok(None),
    };
    if s.exhausted {
        return Ok(None);
    }
    if let Some(e) = deposit {
        if matches!(
            &e.address,
            meta_protocol::managed::slots::effects::NativeSlotAddress::IcebergMembershipArchive { .. }
        ) {
            if archive
                .as_ref()
                .is_none_or(|a| a.select_effect(&journal, e, role, now).is_err())
            {
                return Ok(None);
            }
        } else {
            let Ok(planner) = SelectedNativePages::new(&journal, &custody) else {
                return Ok(None);
            };
            if planner.deposited_slot(e, role).is_err() {
                return Ok(None);
            }
        }
    }
    Ok(Some(Selection {
        base,
        archive,
        ordinary_owner,
        original_admission,
        journal,
        custody,
        authority,
        actor: role.clone(),
        peer: if observer {
            policy.body.writer.clone()
        } else {
            policy.body.observer.clone()
        },
    }))
}
pub(super) fn transport_matches(a: &SourceTransportActor, b: &NativeSlotActor) -> bool {
    a.certificate_sha256 == b.certificate_sha256
        && a.enrollment_revision == b.enrollment_revision
        && a.permanent_process_sha256 == b.permanent_process_sha256
}

use meta_protocol::managed::format::{
    ManagedFormatAction as Action, ManagedFormatIntent, NativeControlStep, SelectedNativePages,
};
use meta_protocol::managed::slots::effects::OriginalNativeSlotEffect;

fn selected_for(
    s: &mut Selected<'_, '_>,
    i: &ManagedFormatIntent,
    transport: &SourceTransportActor,
    route: &MetaScopeRoute,
    now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Selection>> {
    let (actor, observer, expected) = match &i.action {
        Action::Control(c) => (&c.actor, c.is_observer(), None),
        Action::BoundEffect {
            original_admission,
            effect,
        } => (effect.provider(), false, Some(*original_admission)),
        _ => return Ok(None),
    };
    if !transport_matches(transport, actor) {
        return Ok(None);
    }
    let deposit = match &i.action {
        Action::BoundEffect { effect, .. }
            if matches!(&effect.effect, OriginalNativeSlotEffect::Acknowledge { .. }) =>
        {
            Some(effect.as_ref())
        }
        _ => None,
    };
    let Some(sel) = select_for(s, &i.write, observer, actor, route, now, crypto, deposit)? else {
        return Ok(None);
    };
    if expected.is_some_and(|v| v != sel.original_admission) {
        return Ok(None);
    }
    if sel.archive.is_some() && !is_archive(i) {
        return Ok(None);
    }
    Ok(Some(sel))
}
fn is_archive(i: &ManagedFormatIntent) -> bool {
    use meta_protocol::managed::slots::effects::NativeSlotAddress::IcebergMembershipArchive as Archive;
    match &i.action {
        Action::Control(c) => matches!(
            c.step,
            NativeControlStep::ReserveArchive { .. }
                | NativeControlStep::ProposeIcebergSdk { .. }
                | NativeControlStep::AttestIcebergSdk { .. }
                | NativeControlStep::Start {
                    address: Archive { .. },
                    ..
                }
                | NativeControlStep::Verify {
                    address: Archive { .. },
                    ..
                }
        ),
        Action::BoundEffect { effect, .. } => matches!(effect.address, Archive { .. }),
        _ => false,
    }
}
pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    i: &ManagedFormatIntent,
    transport: &SourceTransportActor,
    route: &MetaScopeRoute,
    now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    Ok(selected_for(s, i, transport, route, now, crypto)?.map(|v| v.authority))
}
impl Transition<'_> {
    // The journal remains at its physically confirmed, sealed checkpoint while the archive
    // advances. Every phase has its own exact SourceCell123 revision and original actor.
    fn native_archive(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &ManagedFormatIntent,
        sel: &Selection,
    ) -> Result<Mutation, PlanError> {
        use meta_protocol::managed::format::{IcebergMembershipArchive, ManagedFormatJournalPhase};
        let cmd = self.cmd;
        let at = self.applied;
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let j = &sel.journal;
        if !matches!(&j.phase,ManagedFormatJournalPhase::Staging{window,fold:None,..} if window.active.is_empty()&&window.checkpoint.original_verified_count>0)
            || j.window_witness
                .as_ref()
                .and_then(|v| v.latest.as_ref())
                .is_none()
        {
            return Err(conflict());
        }
        let old = sel.archive.as_deref();
        let state = match &i.action {
            Action::Control(c) => {
                if c.expected_journal != j.commitment().map_err(err)?
                    || c.expected_custody != sel.custody.commitment().map_err(err)?
                    || c.actor != sel.actor
                {
                    return Err(conflict());
                }
                if let NativeControlStep::ProposeIcebergSdk {
                    archive_slot,
                    candidate,
                } = &c.step
                {
                    let old = old.ok_or_else(conflict)?;
                    if old.slot.commitment(&j.write).map_err(err)? != *archive_slot {
                        return Err(conflict());
                    }
                    old.propose(
                        j,
                        sel.base.as_ref().ok_or(PlanError::Denied)?,
                        candidate.clone(),
                        &sel.actor,
                        &sel.peer,
                        at,
                    )
                    .map_err(|_| conflict())?
                } else if let NativeControlStep::AttestIcebergSdk {
                    writer_vote,
                    reopened,
                } = &c.step
                {
                    let old = old.ok_or_else(conflict)?;
                    let after = old
                        .attest(
                            j,
                            sel.base.as_ref().ok_or(PlanError::Denied)?,
                            *writer_vote,
                            reopened,
                            &sel.peer,
                            &sel.actor,
                            at,
                        )
                        .map_err(|_| conflict())?;
                    if s.exhausted {
                        return Err(conflict());
                    }
                    self.native_reserve = Some((
                        j.future_domain_reserve().map_err(err)?,
                        after.future_domain_reserve().map_err(err)?,
                    ));
                    let journal_sha256 = after.commitment().map_err(err)?;
                    let cell = SourceCell::ManagedFormatJournal(Box::new(after));
                    return Ok(Mutation {
                        changes: vec![Change::Put(
                            cell.key(s.generation).map_err(err)?,
                            cell.encode(at.index).map_err(err)?,
                        )],
                        entered_now: false,
                        receipt: SourceAuthorityReceipt {
                            operation_id: cmd.operation_id.clone(),
                            intent_sha256: cmd.intent_sha256,
                            absolute_deadline: cmd.absolute_deadline,
                            applied_revision: at.index,
                            outcome: SourceOutcome::ManagedFormat {
                                format: i.write.format,
                                action: i.action_tag(),
                                journal_sha256,
                                head_sha256: i.write.base_head_sha256,
                                effect_state_sha256: None,
                            },
                        },
                    });
                } else if let NativeControlStep::ReserveArchive { checkpoint, target } = &c.step {
                    if old.is_some() {
                        return Err(conflict());
                    }
                    let (d, id) = self
                        .format_domain
                        .issue_native_slot()
                        .map_err(|_| conflict())?;
                    self.format_domain = d;
                    IcebergMembershipArchive::reserve(
                        j,
                        *checkpoint,
                        id.sequence().map_err(err)?.ok_or_else(conflict)?,
                        target.clone(),
                        at,
                    )
                    .map_err(|_| conflict())?
                } else {
                    if let NativeControlStep::Start { deadline, .. } = &c.step {
                        if *deadline > cmd.absolute_deadline
                            || sel.authority.expires_at.is_none_or(|v| *deadline > v)
                        {
                            return Err(PlanError::Denied);
                        }
                    }
                    old.ok_or_else(conflict)?
                        .apply_control(j, c, cmd.observed_at, at)
                        .map_err(|_| conflict())?
                }
            }
            Action::BoundEffect { effect, .. } => old
                .ok_or_else(conflict)?
                .apply_effect(j, effect, &sel.actor, cmd.observed_at, at)
                .map_err(|_| conflict())?,
            _ => return Err(PlanError::Denied),
        };
        if s.exhausted {
            return Err(conflict());
        }
        self.native_reserve = Some((
            old.map(|a| a.remaining_bytes())
                .transpose()
                .map_err(err)?
                .unwrap_or(0),
            state.remaining_bytes().map_err(err)?,
        ));
        let fx = matches!(i.action, Action::BoundEffect { .. })
            .then(|| state.slot.commitment(&j.write))
            .transpose()
            .map_err(err)?;
        let cell = SourceCell::IcebergMembershipArchive(Box::new(state));
        Ok(Mutation {
            changes: vec![Change::Put(
                cell.key(s.generation).map_err(err)?,
                cell.encode(at.index).map_err(err)?,
            )],
            entered_now: matches!(&i.action,Action::BoundEffect{effect,..} if matches!(effect.effect,OriginalNativeSlotEffect::ProviderAdmit{..})),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: at.index,
                outcome: SourceOutcome::ManagedFormat {
                    format: i.write.format,
                    action: i.action_tag(),
                    journal_sha256: j.commitment().map_err(err)?,
                    head_sha256: i.write.base_head_sha256,
                    effect_state_sha256: fx,
                },
            },
        })
    }
    pub(super) fn native_slot_control(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &ManagedFormatIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let at = self.applied;
        let Some(sel) = selected_for(
            s,
            i,
            &cmd.transport_actor,
            &cmd.route,
            cmd.observed_at,
            self.provider,
        )?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        if is_archive(i) {
            return self.native_archive(s, i, &sel);
        }
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let planner =
            SelectedNativePages::new(&sel.journal, &sel.custody).map_err(|_| conflict())?;
        let (after, global) = match &i.action {
            Action::Control(c) => {
                if let NativeControlStep::Start { deadline, .. } = &c.step {
                    if *deadline > cmd.absolute_deadline
                        || sel.authority.expires_at.is_none_or(|v| *deadline > v)
                    {
                        return Err(PlanError::Denied);
                    }
                }
                let issued = if c.newly_issued() {
                    let (d, id) = self
                        .format_domain
                        .issue_native_slot()
                        .map_err(|_| conflict())?;
                    self.format_domain = d;
                    Some(id)
                } else {
                    None
                };
                planner
                    .control(c, &sel.actor, issued, cmd.observed_at, at)
                    .map_err(|_| conflict())?
            }
            Action::BoundEffect { effect, .. } => planner
                .effect(effect, &sel.actor, cmd.observed_at, at)
                .map_err(|_| conflict())?,
            _ => return Err(PlanError::Denied),
        };
        // Both global and per-write future growth are charged in the same durable mutation.
        let old = sel
            .journal
            .future_domain_reserve()
            .map_err(err)?
            .checked_add(sel.custody.future_domain_reserve().map_err(err)?)
            .ok_or_else(conflict)?;
        let new = after
            .future_domain_reserve()
            .map_err(err)?
            .checked_add(global.future_domain_reserve().map_err(err)?)
            .ok_or_else(conflict)?;
        let effect_state_sha256 = match &i.action {
            Action::BoundEffect { effect, .. } => {
                // Global address commitments change on each action. The complete new original
                // slot remains in the selected custody; do not look it up using the stale old root.
                let next = match &effect.address {
                    meta_protocol::managed::slots::effects::NativeSlotAddress::GlobalNamePage {
                        reservation,
                        ..
                    } => global
                        .active
                        .as_ref()
                        .and_then(|v| v.pending_page.as_ref())
                        .filter(|s| s.plan.reservation == *reservation),
                    meta_protocol::managed::slots::effects::NativeSlotAddress::Original {
                        reservation,
                        ..
                    } => match &after.phase {
                        meta_protocol::managed::format::ManagedFormatJournalPhase::Staging {
                            window,
                            ..
                        } => window
                            .active
                            .iter()
                            .find(|s| s.plan.reservation == *reservation),
                        _=>None,
                    },
                    meta_protocol::managed::slots::effects::NativeSlotAddress::WriteCheckpoint{reservation}=>match &after.phase{
                        meta_protocol::managed::format::ManagedFormatJournalPhase::Staging{fold:Some(f),..}=>f.pending_page.as_ref().filter(|v|v.plan.reservation==*reservation),
                        _=>None
                    },
                    _=>None,
                }
                .ok_or_else(conflict)?;
                Some(next.commitment(&i.write).map_err(err)?)
            }
            _ => None,
        };
        let js = after.commitment().map_err(err)?;
        self.native_reserve = Some((old, new));
        let mut changes = Vec::with_capacity(4);
        let original = match &i.action {
            Action::Control(c) => match &c.step {
                NativeControlStep::ReserveOriginal(r) => Some(r),
                _ => None,
            },
            _ => None,
        };
        if let (Some(owner), Some(r)) = (&sel.ordinary_owner, original) {
            use meta_protocol::{
                managed::{
                    iceberg::{OrdinaryAppendObject, OrdinaryAppendSlot},
                    names::NativeNameClaim,
                },
                object::transfer::OriginalTransferCuts,
                source::input::FrameTransferPhase,
            };
            use sha2::{Digest, Sha256};
            let meta_protocol::managed::format::ManagedFormatJournalPhase::Staging {
                window, ..
            } = &after.phase
            else {
                return Err(conflict());
            };
            let slot = window.active.last().ok_or_else(conflict)?;
            if slot.plan.reservation != r.id
                || slot.plan.target != r.target
                || slot.reserved_at != at
            {
                return Err(conflict());
            }
            let name = NativeNameClaim::from_slot(&i.write, slot).map_err(err)?;
            let obj = OrdinaryAppendObject {
                owner: owner.clone(),
                id: Sha256::digest(name.canonical_uri.as_bytes())[..16]
                    .try_into()
                    .map_err(err)?,
                uri: name.canonical_uri,
                target: r.target.clone(),
            };
            let claim = SourceCell::OrdinaryIcebergAppendClaim(Box::new(obj.clone()));
            let sdk = SourceCell::OrdinaryIcebergAppendSlot(Box::new(OrdinaryAppendSlot {
                slot: obj,
                reserved: at,
                phase: FrameTransferPhase::Reserved,
                cuts: OriginalTransferCuts::reserved(),
            }));
            for cell in [claim, sdk] {
                let key = cell.key(s.generation).map_err(err)?;
                if s.table_cell::<SourceCell>(key.clone())?.is_some() {
                    return Err(conflict());
                }
                changes.push(Change::Put(key, cell.encode(at.index).map_err(err)?));
            }
        }
        if let Some(change) = original_sdk_sidecar(s, &sel, i, &after, cmd.intent_sha256, at)? {
            changes.push(change)
        }
        let j = SourceCell::ManagedFormatJournal(Box::new(after));
        changes.push(Change::Put(
            j.key(s.generation).map_err(err)?,
            j.encode(at.index).map_err(err)?,
        ));
        if global != *sel.custody {
            let c = SourceCell::NativeNameCustody(Box::new(global));
            changes.push(Change::Put(
                c.key(s.generation).map_err(err)?,
                c.encode(at.index).map_err(err)?,
            ));
        }
        Ok(Mutation {
            changes,
            entered_now: matches!(&i.action,Action::BoundEffect{effect,..} if matches!(effect.effect,OriginalNativeSlotEffect::ProviderAdmit{..})),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: at.index,
                outcome: SourceOutcome::ManagedFormat {
                    format: i.write.format,
                    action: i.action_tag(),
                    journal_sha256: js,
                    head_sha256: i.write.base_head_sha256,
                    effect_state_sha256,
                },
            },
        })
    }
}

// The ordinary SDK and Native provider states reflect the SAME physical submit. The
// SDK row never mints a second START and private materializations never get an ordinary row.
fn original_sdk_sidecar(
    s: &mut Selected<'_, '_>,
    sel: &Selection,
    i: &ManagedFormatIntent,
    after: &ManagedFormatJournal,
    intent_sha: [u8; 32],
    at: PersistedLogId,
) -> Result<Option<Change>, PlanError> {
    use meta_protocol::managed::{
        format::ManagedFormatJournalPhase,
        iceberg::OrdinaryAppendObject,
        names::NativeNameClaim,
        slots::{effects::NativeSlotAddress, NativeSlotPhase},
    };
    use meta_protocol::{
        object::transfer::{OriginalAction, OriginalProof},
        source::input::FrameTransferPhase,
    };
    use sha2::{Digest, Sha256};
    let Some(owner) = &sel.ordinary_owner else {
        return Ok(None);
    };
    let address = match &i.action {
        Action::BoundEffect { effect, .. } => &effect.address,
        Action::Control(c) => match &c.step {
            NativeControlStep::Verify { address, .. } => address,
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    let NativeSlotAddress::Original { reservation, .. } = address else {
        return Ok(None);
    };
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let ManagedFormatJournalPhase::Staging { window, .. } = &after.phase else {
        return Err(conflict());
    };
    let slot = window
        .active
        .iter()
        .find(|n| &n.plan.reservation == reservation)
        .ok_or_else(conflict)?;
    let name = NativeNameClaim::from_slot(&i.write, slot).map_err(err)?;
    let obj = OrdinaryAppendObject {
        owner: owner.clone(),
        id: Sha256::digest(name.canonical_uri.as_bytes())[..16]
            .try_into()
            .map_err(err)?,
        uri: name.canonical_uri,
        target: slot.plan.target.clone(),
    };
    let key = obj.key(s.generation).map_err(err)?;
    let Some((rev, SourceCell::OrdinaryIcebergAppendSlot(mut original))) =
        s.table_cell::<SourceCell>(key.clone())?
    else {
        return Err(conflict());
    };
    if rev != original.last().index
        || original.slot != obj
        || original.reserved != slot.reserved_at
        || s.table_cell::<SourceCell>(obj.claim_key(s.generation).map_err(err)?)?
            != Some((
                slot.reserved_at.index,
                SourceCell::OrdinaryIcebergAppendClaim(Box::new(obj)),
            ))
    {
        return Err(conflict());
    }
    let next = match (&i.action, &slot.phase, &original.phase) {
        (
            Action::BoundEffect { effect, .. },
            NativeSlotPhase::Admitted(a),
            FrameTransferPhase::Reserved,
        ) if a.at == at
            && matches!(
                effect.effect,
                OriginalNativeSlotEffect::ProviderAdmit { .. }
            ) =>
        {
            OriginalAction::Start
        }
        (
            Action::BoundEffect { effect, .. },
            NativeSlotPhase::Acknowledged(a),
            FrameTransferPhase::Started { start_sha256 },
        ) if a.at == at
            && original.cuts.start_cut() == Some(a.admission.at)
            && matches!(effect.effect, OriginalNativeSlotEffect::Acknowledge { .. }) =>
        {
            OriginalAction::Ack(OriginalProof {
                start_sha256: *start_sha256,
                revision: a.original.clone(),
            })
        }
        (
            Action::Control(_),
            NativeSlotPhase::Verified(v),
            FrameTransferPhase::Acknowledged {
                start_sha256,
                revision,
            },
        ) if v.at == at
            && original.cuts.ack_cut() == Some(v.ack.at)
            && original.cuts.start_cut() == Some(v.ack.admission.at)
            && revision == &v.ack.original =>
        {
            OriginalAction::Verify(OriginalProof {
                start_sha256: *start_sha256,
                revision: revision.clone(),
            })
        }
        _ => return Err(conflict()),
    };
    original
        .advance(&next, intent_sha, at)
        .map_err(|_| conflict())?;
    Ok(Some(Change::Put(
        key,
        SourceCell::OrdinaryIcebergAppendSlot(original)
            .encode(at.index)
            .map_err(err)?,
    )))
}
#[allow(clippy::too_many_arguments)]
pub fn read_managed_native_slot(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    route: &MetaScopeRoute,
    q: &meta_protocol::managed::format::ManagedNativeSlotQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<meta_protocol::managed::iceberg::OrdinaryAppendObservation>> {
    let mut s = Selected::at_prior(view, g, applied, membership, limits);
    let Some(deadline) =
        crate::source::read::selected_reader_deadline(&mut s, route, transport, now)?
    else {
        return Ok(None);
    };
    let actor = NativeSlotActor {
        certificate_sha256: transport.certificate_sha256,
        enrollment_revision: transport.enrollment_revision,
        permanent_process_sha256: transport.permanent_process_sha256,
    };
    let Some(sel) = select(&mut s, &q.write, q.observer, &actor, route, now, p)? else {
        return Ok(None);
    };
    if q.admission != sel.original_admission || s.exhausted {
        return Ok(None);
    }
    let Some(through) = sel.authority.expires_at else {
        return Ok(None);
    };
    use meta_protocol::source::budget::{source_domain_budget_key, SourceDomainBudget};
    let Some(raw) = s.get(source_domain_budget_key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let (rev, domain) = SourceDomainBudget::decode(&raw).map_err(err)?;
    if rev > applied.index || s.exhausted {
        return Ok(None);
    }
    // Preview only: apply issues precisely this serial from its own current domain CAS.
    let next_id = domain.issue_native_slot().ok().map(|(_, id)| id);
    let Ok(exact) = q.observe_archive(
        &sel.journal,
        &sel.custody,
        &actor,
        &sel.peer,
        next_id,
        sel.archive.as_deref(),
        sel.base.as_ref(),sel.ordinary_owner.is_none(),
    ) else {
        return Ok(None);
    };
    Ok(Some(
        meta_protocol::managed::iceberg::OrdinaryAppendObservation {
            exact,
            valid_through: deadline.min(through),
        },
    ))
}
