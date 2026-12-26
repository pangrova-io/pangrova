//! One derived physical reservation for the existing durable receipt transfer.
use meta_protocol::{
    command::TypedCommand,
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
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
pub(in crate::log_store) struct ReceiptOrigin {
    pub created: PersistedLogId,
    pub route: meta_protocol::command::MetaScopeRoute,
    pub operation: Vec<u8>,
    pub target: meta_protocol::object::ImmutableObjectTarget,
    pub limits: meta_protocol::receipt::archive::ArchiveLimits,
}
#[derive(Debug)]
pub(in crate::log_store) struct ReceiptReserve {
    pub remaining: u64,
    pub consumes: bool,
    pub origin: Option<ReceiptOrigin>,
    pub consensus_overhead: (u64, u64),
}
fn core(a: &ArchiveAction) -> bool {
    matches!(
        a,
        ArchiveAction::Begin { .. }
            | ArchiveAction::Start { .. }
            | ArchiveAction::ProviderAdmit { .. }
            | ArchiveAction::Acknowledge { .. }
            | ArchiveAction::Confirm { .. }
            | ArchiveAction::ReserveIndex { .. }
            | ArchiveAction::Retire { .. }
    )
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
    match action{
  ArchiveAction::Start{sequence,kind,..}=>*sequence==a.sequence&&actor==&a.actor&&slot(*kind).is_some_and(|s|matches!(s.phase,SlotPhase::Reserved)),
  ArchiveAction::ProviderAdmit{sequence,kind,start_log,..}=>*sequence==a.sequence&&actor==&a.actor&&slot(*kind).is_some_and(|s|matches!((&s.phase,&s.dispatch),(SlotPhase::Started(starter),ProviderDispatch::Started{start_log:old}) if starter==actor&&old==start_log)),
  ArchiveAction::Acknowledge{sequence,kind,claim,..}=>*sequence==a.sequence&&slot(*kind).is_some_and(|s|matches!((&s.phase,&s.dispatch),(SlotPhase::Started(starter),ProviderDispatch::ProviderAdmitted(v)) if starter==actor&&v==claim)),
  ArchiveAction::Confirm{sequence,kind,original,..}=>*sequence==a.sequence&&actor==&a.actor&&slot(*kind).is_some_and(|s|matches!(&s.phase,SlotPhase::Acknowledged(_,o) if o==original)),
  ArchiveAction::ReserveIndex{sequence,..}=>*sequence==a.sequence&&actor==&a.actor&&a.index.is_none()&&matches!(a.receipt.phase,SlotPhase::Verified(..)),
  ArchiveAction::Retire{sequence,index,..}=>*sequence==a.sequence&&actor==&a.actor&&a.index.as_ref().is_some_and(|s|matches!(&s.phase,SlotPhase::Verified(_,o,_) if o==index)),
  _=>false,
 }
}
pub(in crate::log_store) fn selected(
    view: &ReadView<'_>,
    command: &TypedCommand,
) -> io::Result<Option<ReceiptReserve>> {
    let g = state::decode_active_generation(&need(
        view,
        Family::HardState,
        state::ACTIVE_GENERATION_KEY,
    )?)
    .map_err(err)?;
    let Some(raw) = view
        .read(Family::State, &group_recovery_floor_key(g).map_err(err)?)
        .map_err(err)?
    else {
        return Ok(None);
    };
    let floor = GroupRecoveryFloor::decode(&raw).map_err(err)?;
    let applied = PersistedLogId::decode(&need(view, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(err)?;
    floor.require_applied(applied).map_err(err)?;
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
        let (_, policy) = ArchiveRetentionPolicy::decode(&need(
            view,
            Family::State,
            &state::archive_retention_key(g, &route.scope_id).map_err(err)?,
        )?)
        .map_err(err)?;
        let policy_raw = need(
            view,
            Family::State,
            &state::archive_retention_key(g, &route.scope_id).map_err(err)?,
        )?;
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
        if !core(&action)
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

/// Current physical selected read is not inferred from the preview's name.
/// Any change in selector, membership, vote, applied or actual tail means
/// the command receives no reserved credit (it may only use spare slack).
pub(in crate::log_store) fn current_credit(
    view: &ReadView<'_>,
    command: &TypedCommand,
    maximum: usize,
    credit: &crate::replica::archive::provider::ReceiptCapacityCredit,
) -> io::Result<bool> {
    use meta_protocol::storage::{PersistedVote, LAST_KEY, VOTE_KEY};
    let applied = PersistedLogId::decode(&need(view, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(err)?;
    let Some(tail) = view.read(Family::HardState, LAST_KEY).map_err(err)? else {
        return Ok(false);
    };
    let Some(vote) = view.read(Family::HardState, VOTE_KEY).map_err(err)? else {
        return Ok(false);
    };
    Ok(credit.command_sha256
        == <[u8; 32]>::from(Sha256::digest(
            command.encode_payload(maximum).map_err(err)?,
        ))
        && credit.selector_raw == need(view, Family::HardState, state::ACTIVE_GENERATION_KEY)?
        && credit.membership_raw == need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?
        && credit.applied == applied
        && credit.applied == PersistedLogId::decode(&tail).map_err(err)?
        && credit.vote.committed
        && credit.vote == PersistedVote::decode(&vote).map_err(err)?)
}
