//! Planner-owned receipt reservation decisions.
//! One derived physical reservation for the existing durable receipt transfer.
use meta_protocol::{
    command::TypedCommand,
    receipt::archive::{
        control::ArchiveAction,
        retention::ArchiveRetentionPolicy,
        transfer::{
            ActiveArchiveTransfer, ArchiveTransferState, ProviderDispatch, SlotKind, SlotPhase,
        },
        ArchiveRoot,
    },
    state::{self, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use sha2::{Digest, Sha256};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn need(v: &ReadView<'_>, f: Family, k: &[u8]) -> io::Result<Vec<u8>> {
    v.read(f, k)
        .map_err(err)?
        .ok_or_else(|| err("receipt reservation selected record missing"))
}
#[derive(Debug)]
pub struct ReceiptOrigin {
    pub created: PersistedLogId,
    pub route: meta_protocol::command::MetaScopeRoute,
    pub operation: Vec<u8>,
    pub target: meta_protocol::object::ImmutableObjectTarget,
    pub limits: meta_protocol::receipt::archive::ArchiveLimits,
}
impl ReceiptOrigin {
    /// Match the typed identity of an unpurged Begin, independent of the
    /// storage engine used to retain the containing entry.
    pub fn matches_begin(&self, command: &TypedCommand) -> bool {
        matches!(command, TypedCommand::ArchiveControl(c)
            if c.route == self.route && c.decode_for_policy(self.limits).is_ok_and(|(_, a)|
                matches!(a, ArchiveAction::Begin { operation_id, target }
                    if operation_id == self.operation && target == self.target)))
    }
}

#[derive(Debug)]
pub struct ReceiptReserve {
    pub remaining: u64,
    pub consumes: bool,
    pub origin: Option<ReceiptOrigin>,
    pub consensus_overhead: (u64, u64),
}
fn exact(
    a: &ActiveArchiveTransfer,
    action: &ArchiveAction,
    actor: &meta_protocol::receipt::archive::transfer::ArchiveAuthority,
) -> bool {
    let slot = |k| match k {
        SlotKind::Receipt => Some(&a.receipt),
        SlotKind::Index => a.index.as_ref(),
    };
    match action {
        ArchiveAction::Start { sequence, kind, .. } => {
            *sequence == a.sequence
                && actor == &a.actor
                && slot(*kind).is_some_and(|s| matches!(s.phase, SlotPhase::Reserved))
        }
        ArchiveAction::ProviderAdmit {
            sequence,
            kind,
            start_log,
            ..
        } => {
            *sequence == a.sequence
                && actor == &a.actor
                && slot(*kind).is_some_and(|s| {
                    matches!((&s.phase, &s.dispatch),
                    (SlotPhase::Started(starter), ProviderDispatch::Started { start_log: old })
                        if starter == actor && old == start_log)
                })
        }
        ArchiveAction::Acknowledge {
            sequence,
            kind,
            claim,
            ..
        } => {
            *sequence == a.sequence
                && slot(*kind).is_some_and(|s| {
                    matches!((&s.phase, &s.dispatch),
                    (SlotPhase::Started(starter), ProviderDispatch::ProviderAdmitted(v))
                        if starter == actor && v == claim)
                })
        }
        ArchiveAction::Confirm {
            sequence,
            kind,
            original,
            ..
        } => {
            *sequence == a.sequence
                && actor == &a.actor
                && slot(*kind).is_some_and(
                    |s| matches!(&s.phase, SlotPhase::Acknowledged(_, o) if o == original),
                )
        }
        ArchiveAction::ReserveIndex { sequence, .. } => {
            *sequence == a.sequence
                && actor == &a.actor
                && a.index.is_none()
                && matches!(a.receipt.phase, SlotPhase::Verified(..))
        }
        ArchiveAction::Retire {
            sequence, index, ..
        } => {
            *sequence == a.sequence
                && actor == &a.actor
                && a.index
                    .as_ref()
                    .is_some_and(|s| matches!(&s.phase, SlotPhase::Verified(_, o, _) if o == index))
        }
        _ => false,
    }
}
pub(super) fn plan(
    view: &ReadView<'_>,
    cut: &super::ReservationCut,
    command: &TypedCommand,
) -> io::Result<Option<ReceiptReserve>> {
    let Some((floor, _)) = &cut.floor else {
        return Ok(None);
    };
    let g = cut.state.generation;
    let applied = cut.applied()?;
    let mut result = ReceiptReserve {
        remaining: 0,
        consumes: false,
        origin: None,
        consensus_overhead: (0, 0),
    };
    let mut new_work = false;
    let mut active = false;
    for scope in &floor.captured_archive.scopes {
        let route = &scope.route;
        let raw = need(
            view,
            Family::State,
            &state::archive_transfer_key(g, &route.scope_id).map_err(err)?,
        )?;
        let target = matches!(command,TypedCommand::ArchiveControl(c) if c.route==*route);
        let policy_raw = need(
            view,
            Family::State,
            &state::archive_retention_key(g, &route.scope_id).map_err(err)?,
        )?;
        let (_, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
        let (_, budget) = ReceiptBudget::decode(&need(
            view,
            Family::State,
            &state::receipt_budget_key(g, &route.scope_id).map_err(err)?,
        )?)
        .map_err(err)?;
        let limits = policy.limits(&budget).map_err(err)?;
        let (rev, t) = ArchiveTransferState::decode(&raw, limits.max_object_bytes).map_err(err)?;
        t.require_applied(rev, applied).map_err(err)?;
        t.require_current_route(route).map_err(err)?;
        if let Some(a) = t.active.receipt() {
            active = true;
            result.remaining = result
                .remaining
                .checked_add(a.remaining_log_controls().map_err(err)?)
                .ok_or_else(|| err("receipt phase reserve overflow"))?;
            if result
                .origin
                .as_ref()
                .is_some_and(|v| v.created.index == a.created.index)
            {
                return Err(err(
                    "distinct receipt workflows share original creation index",
                ));
            }
            if result
                .origin
                .as_ref()
                .is_none_or(|v| a.created.index < v.created.index)
            {
                result.origin = Some(ReceiptOrigin {
                    created: a.created,
                    route: a.route.clone(),
                    operation: a.operation_id.clone(),
                    target: a.receipt.target.clone(),
                    limits,
                });
            }
        }
        if !target {
            continue;
        }
        let TypedCommand::ArchiveControl(c) = command else {
            return Err(err(
                "receipt reservation selected scope lacks archive control command",
            ));
        };
        let (actor, action) = c.decode_for_policy(limits).map_err(err)?;
        if !action.is_receipt_transfer()
            && !matches!(
                action,
                ArchiveAction::IssueSafetyBarrier { .. } | ArchiveAction::AdvanceWatermark
            )
        {
            continue;
        }
        let (_, root) = ArchiveRoot::decode(
            &need(
                view,
                Family::State,
                &state::archive_root_key(g, &route.scope_id).map_err(err)?,
            )?,
            limits,
        )
        .map_err(err)?;
        if c.expected_root != root.commitment(limits).map_err(err)?
            || (!matches!(&action, ArchiveAction::Acknowledge { .. })
                && c.expected_policy_sha256 != <[u8; 32]>::from(Sha256::digest(&policy_raw)))
        {
            return Err(err("receipt reserve selected root/policy differs"));
        }
        if let Some(a) = t.active.receipt() {
            if !exact(a, &action, &actor) {
                return Err(err("receipt reserve original phase differs"));
            }
            result.consumes = true;
        } else {
            if !t.active.is_idle() {
                return Err(err("receipt reservation owner not idle"));
            }
            let count = match action {
                ArchiveAction::Begin { .. } => 11,
                ArchiveAction::AdvanceWatermark => 12,
                ArchiveAction::IssueSafetyBarrier { .. } => 13,
                _ => return Err(err("receipt reservation lacks original Begin")),
            };
            new_work = true;
            result.remaining = result
                .remaining
                .checked_add(count)
                .ok_or_else(|| err("receipt prospective reserve overflow"))?;
            result.consumes = true;
        }
    }
    if new_work && active {
        return Err(err(
            "existing original receipt workflow retains its complete reserve",
        ));
    }
    if result.remaining == 0 {
        Ok(None)
    } else {
        Ok(Some(result))
    }
}
