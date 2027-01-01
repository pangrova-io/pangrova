//! The one selected durable group recovery floor governs admission of new
//! ordinary effects. Current actor verification and exact receipt replay take
//! place before this gate; expiry is a typed refusal, not a state corruption.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
    state::APPLIED_MEMBERSHIP_KEY,
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub(crate) fn require_current(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    route: &MetaScopeRoute,
    now: InstantValue,
    membership_limits: MembershipLimits,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    let key = group_recovery_floor_key(g).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(false);
    };
    let membership_raw = view
        .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
        .map_err(err)?
        .ok_or_else(|| err("recovery horizon requires selected membership"))?;
    let membership =
        PersistedStoredMembership::decode(&membership_raw, membership_limits).map_err(err)?;
    // ApplyCore already compares the one exact physical membership preimage.
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(err)?;
    require_current_read(&raw, prior, route, now, membership.log_id)
}
/// Same canonical durable floor check for a pinned read that authorizes new physical work.
pub(crate) fn require_current_read(
    raw: &[u8],
    prior: PersistedLogId,
    route: &MetaScopeRoute,
    now: InstantValue,
    membership: Option<PersistedLogId>,
) -> io::Result<bool> {
    let floor = GroupRecoveryFloor::decode(raw).map_err(err)?;
    floor
        .permits_new_effect(route, prior, membership, now)
        .map_err(err)
}
/// Only positive custody acknowledgements for previously durably started
/// external work survive this gate. Their respective original selected
/// transition must still validate original START/starter and exact response.
pub fn source_custody_completion(
    intent: &meta_protocol::source::publication::SourceIntent,
) -> bool {
    use meta_protocol::{
        source::catalog::CatalogMutation,
        source::publication::SourceIntent,
        source::stage::state::SourceStageAction,
        source::task::{SourceTaskAction, TaskFrameAction},
    };
    match intent {
        SourceIntent::Stage(i) => matches!(
            &i.action,
            SourceStageAction::Ack { .. } | SourceStageAction::FrameAck { .. }
        ),
        SourceIntent::TaskFrame(i) => matches!(&i.action, TaskFrameAction::Ack { .. }),
        SourceIntent::Task(i) => matches!(&i.action, SourceTaskAction::Finish { .. } | SourceTaskAction::FinishOriginal { .. }),
        SourceIntent::QualityResult(i) => i.custody_only(),
        SourceIntent::Materialization(i) => i.custody_only(),
        SourceIntent::MaterializationModeChange(i)=>i.custody_only(),
        SourceIntent::OrdinaryIcebergAppend(i) => matches!(i.action, meta_protocol::object::transfer::OriginalAction::Ack(_)),
        SourceIntent::IcebergCreateSeed(i) => matches!(i.action, meta_protocol::object::transfer::OriginalAction::Ack(_)),
        SourceIntent::MaterializationSeed(i) => i.custody_only(),
        SourceIntent::EventSlot(i) => i.custody_only(),
        SourceIntent::LanceOrdinarySlot(i) => i.custody_only(),
        SourceIntent::PaimonPublication(i) => i.custody_only(),
        SourceIntent::Stream(i) => i.custody_only(),
        SourceIntent::Semantic(i) => i.custody_only(),
        SourceIntent::Catalog(i) => matches!(&i.action, CatalogMutation::Ack { .. }),
        _ => false,
    }
}

/// Invalidate *current* floor authority without changing the original
/// immutable provider proof, retention horizon or historical custody.
/// A later exact all-current-voter proof is the only reopening operation.
pub(crate) fn invalidate_selected(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    applied: PersistedLogId,
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    invalidate_if(view, g, prior, applied, batch, |_| true)
}
pub(crate) fn invalidate_if(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    applied: PersistedLogId,
    batch: &mut AtomicBatch,
    changed: impl FnOnce(&GroupRecoveryFloor) -> bool,
) -> io::Result<()> {
    let key = group_recovery_floor_key(g).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(());
    };
    let mut floor = GroupRecoveryFloor::decode(&raw).map_err(err)?;
    floor.require_applied(prior).map_err(err)?;
    if floor.invalidated_at.is_some() || !changed(&floor) {
        return Ok(());
    }
    if !prior.at_or_before(applied) || prior.index.checked_add(1) != Some(applied.index) {
        return Err(err("floor invalidation must follow exact applied boundary"));
    }
    floor.invalidated_at = Some(applied);
    let next = floor.encode().map_err(err)?;
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(err)?;
    batch.put(Family::State, &key, &next).map_err(err)
}
/// Only revocation of the exact currently selected recovery administrator
/// invalidates the old floor. Worker/Coordinator or other unrelated actor
/// revocation cannot alter this proof.
pub(crate) fn invalidate_root_actor(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    applied: PersistedLogId,
    credential: [u8; 32],
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    use meta_protocol::{
        root::directory::ROOT_DIRECTORY_SCOPE, scope::recovery::slots::RecoveryRoleSlots,
        snapshot::role::role_key,
    };
    let key = role_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(());
    };
    let roles = RecoveryRoleSlots::decode(&raw).map_err(err)?;
    if !roles.revision.at_or_before(prior) {
        return Err(err("root recovery role beyond selected cut"));
    }
    let Some(recovery) = roles.current.as_ref() else {
        return Ok(());
    };
    if recovery.record.credential_sha256 != credential {
        return Ok(());
    }
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(err)?;
    invalidate_selected(view, g, prior, applied, batch)
}

/// Ordinary rotation must not destroy a still-qualified recovery credential.
/// Explicit revocation remains legal and closes the same floor atomically;
/// after expiry/explicit invalidation only recovery control may repair it.
pub(crate) fn permits_root_current_rotation(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    now: InstantValue,
) -> io::Result<bool> {
    let key = group_recovery_floor_key(g).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(true);
    };
    let floor = GroupRecoveryFloor::decode(&raw).map_err(err)?;
    floor.require_applied(prior).map_err(err)?;
    Ok(floor.invalidated_at.is_some() || now >= floor.effective_deadline())
}

/// The real service proposal preflight and selected deterministic planner
/// share the exact typed classification. Exact receipt resolve is handled
/// before new ordinary proposal; this classification never grants authority.
pub fn requires_live_ordinary_floor(
    command: &meta_protocol::command::TypedCommand,
    max_command_bytes: usize,
) -> Result<bool, meta_protocol::storage::CodecError> {
    use meta_protocol::{
        command::TypedCommand,
        group::provision::{RootGroupAction, RootGroupCommand},
        root::actor::RootActorChange,
        root::directory::RootActorRole,
        source::publication::SourceIntent,
    };
    Ok(match command {
        TypedCommand::Worker(_)
        | TypedCommand::CoordinatorMembership(_)
        | TypedCommand::ExecutionOwner(_)
        | TypedCommand::TaskWindow(_)
        | TypedCommand::Shuffle(_)
        | TypedCommand::RootScope(_) => true,
        TypedCommand::RootActor(c) => {
            matches!(&c.intent.change,RootActorChange::Enroll(a) if a.role!=RootActorRole::BackupProvider)
        }
        TypedCommand::RootGroup(RootGroupCommand::Root(c)) => {
            matches!(c.intent()?.action, RootGroupAction::Provision(_))
        }
        TypedCommand::QueryJournal(c) => {
            !matches!(
                &c.intent,
                meta_protocol::journal::command::QueryJournalIntent::QualifyProvider { .. }
            ) && !c.intent.custody_only()
        }
        TypedCommand::SourceAuthority(c) => {
            !matches!(&c.intent, SourceIntent::QualifyCatalogConfig(_))
                && !source_custody_completion(&c.intent)
        }
        TypedCommand::ArchiveControl(c) => c.requires_live_ordinary_floor(max_command_bytes)?,
        TypedCommand::FloorAdvance(_)
        | TypedCommand::RootGenesis(_)
        | TypedCommand::RootGenesisReady(_)
        | TypedCommand::RootGenesisRetention(_)
        | TypedCommand::SnapshotInstallGrant(_)
        | TypedCommand::SnapshotArchiveAdminRole(_)
        | TypedCommand::RootRecoveryAnchor(_)
        | TypedCommand::ScopeRecoveryRelease(_)
        | TypedCommand::RootEmergency(_)
        | TypedCommand::SourceBootstrap(_)
        | TypedCommand::RootGroup(RootGroupCommand::TargetBootstrap { .. }) => false,
    })
}
