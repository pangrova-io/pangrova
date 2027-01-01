//! Unified deterministic plan entry for committed apply inputs and snapshot
//! selection/retention decisions.
//!
//! The planner receives one pinned [`ReadView`] and returns one deterministic
//! [`Planned`] result: the typed response or snapshot decision plus the exact
//! [`AtomicBatch`] to commit. Raft, gate ownership, artifact/sandbox I/O and
//! the physical commit adapter remain with the caller.
use crate::ApplyError;
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    group::provision::{
        GroupBootstrapMarker, RootGroupCommand, VerifiedPendingGroupBootstrap, GROUP_BOOTSTRAP_KEY,
    },
    root::bootstrap::VerifiedRootBootstrap,
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    state::{
        self, GroupPlacementIdentity, ACTIVE_GENERATION_KEY, APPLIED_MEMBERSHIP_KEY,
        LAST_APPLIED_KEY,
    },
    storage::{
        entry::{EntryBody, PersistedEntry},
        CodecError, MembershipLimits, PersistedLogId, PersistedMembership,
        PersistedStoredMembership,
    },
};
use meta_storage::{AtomicBatch, BatchLimits, Family, ReadView};
use rustls::crypto::CryptoProvider;
use std::io;

mod snapshot;

pub use snapshot::{
    SnapshotGrantInput, SnapshotPlanContext, SnapshotPlanOutcome, SnapshotSelectAuthorization,
    SnapshotSelectInput, SnapshotStageBatch,
};

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Initial durable commitment derived from a verified signed bootstrap.
/// The host checks its current physical identity and time before provisioning.
pub struct NewGroupMarker(InitialCommitment);

enum InitialCommitment {
    Root(RootGenesisCommitment),
    Target(GroupBootstrapMarker),
    #[cfg(any(test, feature = "snapshot-test-fixtures"))]
    Diagnostic,
}

impl NewGroupMarker {
    pub fn root(
        verified: &VerifiedRootBootstrap,
        limits: MembershipLimits,
    ) -> Result<Self, CodecError> {
        let manifest = verified.manifest();
        let expected = manifest.expected_membership(limits)?;
        let membership = expected.encode(limits)?;
        Ok(Self(InitialCommitment::Root(RootGenesisCommitment {
            operator_signer_sha256: verified.signer_sha256(),
            signed_manifest_sha256: verified.body_sha256(),
            root_genesis_sha256: manifest.root_genesis_sha256,
            initial_membership_sha256: meta_common::digest::sha256(&membership),
            unreleased_max_log_entries: manifest.unreleased_max_log_entries,
            unreleased_max_log_bytes: manifest.unreleased_max_log_bytes,
            committed_at: None,
            ready: None,
            retention_released: None,
        })))
    }

    pub fn target(verified: &VerifiedPendingGroupBootstrap) -> Self {
        Self(InitialCommitment::Target(verified.marker().clone()))
    }

    #[cfg(any(test, feature = "snapshot-test-fixtures"))]
    pub fn diagnostic() -> Self {
        Self(InitialCommitment::Diagnostic)
    }
}

/// One deterministic apply input handled by the planner.
pub enum ApplyInput<'a> {
    /// The committed log is the sole source of the entry ID and payload.
    Entry(&'a PersistedEntry),
    /// Exclusive initial hard-state provisioning of a newly created group DB.
    Provision(&'a NewGroupMarker),
    SnapshotSelect(SnapshotSelectInput<'a>),
}

/// Limits and host capabilities required to plan an input.
pub struct PlanContext<'a> {
    pub batch: BatchLimits,
    pub provider: Option<&'a CryptoProvider>,
    pub placement: Option<&'a GroupPlacementIdentity>,
    pub snapshot: Option<&'a SnapshotPlanContext>,
}

/// Deterministic result of planning one input.
pub struct Planned {
    pub output: PlanOutput,
    pub batch: Option<AtomicBatch>,
}

pub enum PlanOutput {
    Response(TypedResponse),
    Snapshot(SnapshotPlanOutcome),
}

impl Planned {
    /// Extract the exact typed apply response and mutation batch.
    pub fn into_apply(self) -> Result<(TypedResponse, AtomicBatch), ApplyError> {
        match (self.output, self.batch) {
            (PlanOutput::Response(response), Some(batch)) => Ok((response, batch)),
            (PlanOutput::Response(_), None) => Err(ApplyError::internal(
                "apply plan produced no mutation batch",
            )),
            (PlanOutput::Snapshot(_), _) => Err(ApplyError::internal(
                "snapshot plan is not a typed apply response",
            )),
        }
    }

    pub fn into_parts(self) -> (PlanOutput, Option<AtomicBatch>) {
        (self.output, self.batch)
    }

    pub fn batch_mut(&mut self) -> Option<&mut AtomicBatch> {
        self.batch.as_mut()
    }

    pub fn take_batch(&mut self) -> Option<AtomicBatch> {
        self.batch.take()
    }
}

/// Plan one apply input or snapshot selection/retention decision against a
/// single pinned view.
pub fn plan(
    input: ApplyInput<'_>,
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
) -> Result<Planned, ApplyError> {
    match input {
        ApplyInput::Provision(marker) => plan_provision(marker, ctx),
        ApplyInput::SnapshotSelect(input) => snapshot::plan_snapshot(input, view, ctx),
        ApplyInput::Entry(entry) => plan_apply(entry, view, ctx),
    }
}

/// Hard state decoded and cross-checked from one pinned generation. The
/// original bytes are retained for comparisons in the same atomic write.
pub struct SelectedHardState {
    pub applied: Option<PersistedLogId>,
    pub generation: u64,
    pub selector_raw: Vec<u8>,
    pub applied_raw: Option<Vec<u8>>,
    pub membership_raw: Vec<u8>,
    pub membership: PersistedStoredMembership,
}

pub fn selected_hard_state(view: &ReadView<'_>) -> Result<SelectedHardState, ApplyError> {
    let selector_raw = view
        .read(Family::HardState, ACTIVE_GENERATION_KEY)
        .map_err(ioerr)?
        .ok_or_else(|| ApplyError::corrupt("missing explicit active state generation"))?;
    let selected_generation = state::decode_active_generation(&selector_raw)
        .map_err(|_| ApplyError::corrupt("invalid durable active state generation"))?;
    let applied_raw = view
        .read(Family::HardState, LAST_APPLIED_KEY)
        .map_err(ioerr)?;
    let membership_raw = view
        .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
        .map_err(ioerr)?
        .ok_or_else(|| ApplyError::corrupt("missing explicitly provisioned applied membership"))?;
    let applied = applied_raw
        .as_deref()
        .map(PersistedLogId::decode)
        .transpose()
        .map_err(|_| ApplyError::corrupt("invalid durable applied LogId"))?;
    let membership =
        PersistedStoredMembership::decode(&membership_raw, crate::PROTOCOL_MEMBERSHIP_LIMITS)
            .map_err(|_| ApplyError::corrupt("invalid durable applied membership"))?;
    if let Some(member_id) = membership.log_id {
        if applied.is_none_or(|applied| !member_id.at_or_before(applied)) {
            return Err(ApplyError::corrupt(
                "durable applied membership disagrees with applied boundary",
            ));
        }
    }
    Ok(SelectedHardState {
        applied,
        generation: selected_generation,
        selector_raw,
        applied_raw,
        membership_raw,
        membership,
    })
}

fn plan_provision(marker: &NewGroupMarker, ctx: &PlanContext<'_>) -> Result<Planned, ApplyError> {
    // The signed initial membership is verified against the first committed
    // entry. A new physical DB starts with no applied entry or voters.
    let generation_raw = state::encode_active_generation(1).map_err(ioerr)?;
    let membership_raw = PersistedStoredMembership {
        log_id: None,
        membership: PersistedMembership {
            configs: Vec::new(),
            nodes: Vec::new(),
        },
    }
    .encode(crate::PROTOCOL_MEMBERSHIP_LIMITS)
    .map_err(ioerr)?;
    let mut batch = AtomicBatch::new(ctx.batch);
    for key in [
        ACTIVE_GENERATION_KEY,
        meta_protocol::state::GENERATION_HIGH_WATER_KEY,
        LAST_APPLIED_KEY,
        APPLIED_MEMBERSHIP_KEY,
        meta_protocol::state::SNAPSHOT_SELECTION_KEY,
        ROOT_GENESIS_KEY,
        GROUP_BOOTSTRAP_KEY,
    ] {
        batch.compare(Family::HardState, key, None).map_err(ioerr)?;
    }
    batch
        .put(Family::HardState, ACTIVE_GENERATION_KEY, &generation_raw)
        .map_err(ioerr)?;
    batch
        .put(
            Family::HardState,
            meta_protocol::state::GENERATION_HIGH_WATER_KEY,
            &generation_raw,
        )
        .map_err(ioerr)?;
    batch
        .put(Family::HardState, APPLIED_MEMBERSHIP_KEY, &membership_raw)
        .map_err(ioerr)?;
    match &marker.0 {
        InitialCommitment::Root(root) if root.committed_at.is_none() => {
            batch
                .put(
                    Family::HardState,
                    ROOT_GENESIS_KEY,
                    &root.encode().map_err(ioerr)?,
                )
                .map_err(ioerr)?;
        }
        InitialCommitment::Target(target) if target.committed_at.is_none() => {
            batch
                .put(
                    Family::HardState,
                    GROUP_BOOTSTRAP_KEY,
                    &target.encode().map_err(ioerr)?,
                )
                .map_err(ioerr)?;
        }
        InitialCommitment::Root(_) | InitialCommitment::Target(_) => {
            return Err(ApplyError::internal(
                "new group cannot start with a committed marker",
            ));
        }
        #[cfg(any(test, feature = "snapshot-test-fixtures"))]
        InitialCommitment::Diagnostic => {}
    }
    Ok(Planned {
        output: PlanOutput::Response(TypedResponse::ControlApplied {
            applied_revision: 0,
        }),
        batch: Some(batch),
    })
}

/// Only committed entries advance the applied boundary. The caller cannot
/// supply the previous ID, generation or a second ID for a membership change.
fn plan_apply(
    entry: &PersistedEntry,
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
) -> Result<Planned, ApplyError> {
    let selected = selected_hard_state(view)?;
    let applied = entry.log_id;
    let contiguous = match selected.applied {
        None => applied.index == 0,
        Some(old) => old.index.checked_add(1) == Some(applied.index) && old.at_or_before(applied),
    };
    if !contiguous {
        return Err(ApplyError::corrupt(
            "applied LogId gap, regression or duplicate index",
        ));
    }
    let incoming = match &entry.body {
        EntryBody::Membership(membership) => Some(PersistedStoredMembership {
            log_id: Some(applied),
            membership: membership.clone(),
        }),
        EntryBody::Blank | EntryBody::Normal(_) => None,
    };
    check_bootstrap(view, selected.generation, entry, incoming.as_ref(), ctx)?;
    let mut batch = AtomicBatch::new(ctx.batch);
    batch
        .compare(
            Family::HardState,
            ACTIVE_GENERATION_KEY,
            Some(&selected.selector_raw),
        )
        .map_err(ioerr)?;
    batch
        .compare(
            Family::HardState,
            LAST_APPLIED_KEY,
            selected.applied_raw.as_deref(),
        )
        .map_err(ioerr)?;
    batch
        .compare(
            Family::HardState,
            APPLIED_MEMBERSHIP_KEY,
            Some(&selected.membership_raw),
        )
        .map_err(ioerr)?;

    let response = match &entry.body {
        EntryBody::Blank | EntryBody::Membership(_) => TypedResponse::ControlApplied {
            applied_revision: applied.index,
        },
        EntryBody::Normal(command) => {
            crate::validate_command(command).map_err(ApplyError::corrupt)?;
            crate::apply::dispatch_command(view, &selected, command, applied, ctx, &mut batch)?
        }
    };
    batch
        .put(
            Family::HardState,
            LAST_APPLIED_KEY,
            &applied.encode().map_err(ioerr)?,
        )
        .map_err(ioerr)?;
    if let Some(membership) = incoming {
        let raw = membership
            .encode(crate::PROTOCOL_MEMBERSHIP_LIMITS)
            .map_err(ioerr)?;
        batch
            .put(Family::HardState, APPLIED_MEMBERSHIP_KEY, &raw)
            .map_err(ioerr)?;
    }
    Ok(Planned {
        output: PlanOutput::Response(response),
        batch: Some(batch),
    })
}

fn check_bootstrap(
    view: &ReadView<'_>,
    generation: u64,
    entry: &PersistedEntry,
    incoming: Option<&PersistedStoredMembership>,
    ctx: &PlanContext<'_>,
) -> Result<(), ApplyError> {
    let blank = matches!(entry.body, EntryBody::Blank);
    let genesis = matches!(entry.body, EntryBody::Normal(TypedCommand::RootGenesis(_)));
    let target = matches!(
        entry.body,
        EntryBody::Normal(TypedCommand::RootGroup(
            RootGroupCommand::TargetBootstrap { .. }
        ))
    );
    let root_genesis_marker = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(ioerr)?;
    let target_bootstrap_marker = view
        .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
        .map_err(ioerr)?;
    if root_genesis_marker.is_some() && target_bootstrap_marker.is_some() {
        return Err(ApplyError::corrupt(
            "root and target bootstrap markers coexist",
        ));
    }
    if let Some(raw) = &target_bootstrap_marker {
        let marker = GroupBootstrapMarker::decode(raw).map_err(ioerr)?;
        let body = marker.body().map_err(ioerr)?;
        let placement = ctx.placement.ok_or_else(|| {
            ApplyError::internal("target bootstrap plan requires physical placement")
        })?;
        if body.root_route.cluster_incarnation != placement.cluster_incarnation
            || body.target_group_id != placement.group_id
        {
            return Err(ApplyError::corrupt(
                "target bootstrap marker differs from actual placement",
            ));
        }
        if marker.committed_at.is_none() {
            if entry.log_id.index == 0 {
                let Some(membership) = incoming else {
                    return Err(ApplyError::corrupt(
                        "signed target first entry must be membership",
                    ));
                };
                if marker
                    .require_initial_membership(membership, crate::PROTOCOL_MEMBERSHIP_LIMITS)
                    .is_err()
                {
                    return Err(ApplyError::corrupt(
                        "signed target initial membership differs",
                    ));
                }
            } else if !blank && !target {
                return Err(ApplyError::corrupt(
                    "uninitialized signed target can apply only its original bootstrap",
                ));
            }
        } else {
            // Initial local target commitment does not authorize a user scope
            // or compaction. The real target scope-transfer/floor owner must
            // supply its own qualified state before enabling ordinary commands
            // or membership changes, never a fallback.
            let floor_key =
                meta_protocol::group::floor::group_recovery_floor_key(generation).map_err(ioerr)?;
            if view
                .read(Family::State, &floor_key)
                .map_err(ioerr)?
                .is_none()
                && !blank
            {
                return Err(ApplyError::corrupt(
                    "actual target has no qualified scoped recovery floor",
                ));
            }
            if target {
                return Err(ApplyError::corrupt(
                    "original target bootstrap already committed",
                ));
            }
        }
    } else if target {
        return Err(ApplyError::corrupt(
            "target bootstrap requires explicit physical target marker",
        ));
    }
    if let Some(raw) = &root_genesis_marker {
        let marker = RootGenesisCommitment::decode(raw).map_err(ioerr)?;
        if marker.committed_at.is_none() {
            if entry.log_id.index == 0 {
                let Some(membership) = incoming else {
                    return Err(ApplyError::corrupt(
                        "signed root genesis initial entry is not membership",
                    ));
                };
                if marker
                    .require_initial_membership(membership, crate::PROTOCOL_MEMBERSHIP_LIMITS)
                    .is_err()
                {
                    return Err(ApplyError::corrupt(
                        "signed root initial membership mismatch",
                    ));
                }
            } else if !blank && !genesis {
                return Err(ApplyError::corrupt(
                    "uninitialized signed root cannot apply other business or membership command",
                ));
            }
        } else if marker.ready.is_none()
            && !blank
            && !genesis
            && !matches!(
                entry.body,
                EntryBody::Normal(TypedCommand::RootGenesisReady(_))
            )
        {
            return Err(ApplyError::corrupt(
                "initial root cannot change membership or serve business before all signed voters applied genesis",
            ));
        } else if marker.retention_released.is_none() && incoming.is_some() {
            return Err(ApplyError::corrupt(
                "initial root cannot change membership before exact recovery retention release",
            ));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests;
