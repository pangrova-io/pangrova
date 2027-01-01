//! Exhaustive dispatch of committed typed commands on one pinned view.
//! Every transition stages its comparisons and changes in the caller's batch.
use meta_protocol::group::provision::RootGroupCommand;
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    state::{self, ReceiptBudget},
    storage::{max_encoded_envelope_bytes, PersistedLogId},
};
use meta_storage::{AtomicBatch, BatchLimits, ReadView};
use std::io;
fn err(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

#[derive(Clone, Copy)]
pub struct ApplyLimits {
    pub max_anchors: usize,
    pub max_receipt_bytes: usize,
    pub scan_records: usize,
    pub scan_bytes: usize,
}
impl ApplyLimits {
    pub fn validate(self) -> io::Result<()> {
        if self.max_anchors == 0
            || self.max_anchors.checked_add(1).is_none()
            || self.max_receipt_bytes == 0
            || self.scan_records == 0
            || self.scan_bytes == 0
        {
            return Err(err("invalid local typed apply limits"));
        }
        Ok(())
    }
    pub fn require_committed_budget(self, budget: &ReceiptBudget) -> io::Result<()> {
        if usize::try_from(budget.max_roster_anchors).map_err(ioerr)? > self.max_anchors
            || usize::try_from(budget.max_receipt_payload).map_err(ioerr)? > self.max_receipt_bytes
        {
            return Err(err(
                "local physical capacity cannot serve committed scope receipt policy",
            ));
        }
        Ok(())
    }

    pub fn require_physical(self, batch: BatchLimits, membership_payload: usize) -> io::Result<()> {
        self.validate()?;
        // Execution owner: progress (4), authorization (16), archive and
        // recovery floor (3), token, domain budget and clock (2 each),
        // receipt and its budget (4). Count compares AND mutations.
        const FIXED: usize = 4 + 16 + 3 + 6 + 4;
        // ClaimExpired changes both owner and expiry keys. Compare anchor,
        // protection, two owner and two expiry keys, delete both old indexes
        // and put anchor and both new indexes. An eligible claim has no read
        // windows. This also covers renewal (9N) and overflow (2(N+1)).
        // A single fresh acquire has 5 catalog compares and 4 compare/put pairs.
        let entries = self
            .max_anchors
            .checked_mul(6 + 5)
            .and_then(|n| n.max(5 + 8).checked_add(FIXED))
            .ok_or_else(|| err("apply operation bound overflow"))?;
        let key = state::max_state_key_bytes();
        let state = state::max_state_value_bytes().map_err(ioerr)?;
        let receipt = max_encoded_envelope_bytes(self.max_receipt_bytes).map_err(ioerr)?;
        let membership = max_encoded_envelope_bytes(membership_payload).map_err(ioerr)?;
        let value = state.max(receipt).max(membership);
        let record = key
            .checked_add(value)
            .ok_or_else(|| err("apply record byte bound overflow"))?;
        // The snapshot adapter verifies the two large individual preimages
        // fit the physical value limit. Charge them once here, alongside
        // one membership and one receipt, for the complete atomic batch.
        let group = meta_protocol::root::directory::max_group_encoded_bytes().map_err(ioerr)?;
        let floor =
            meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().map_err(ioerr)?;
        // Expiry (framed ID, time, revisions, token/version, two digests)
        // bounds both protection and owner index. Only five of the nine
        // non-anchor operations carry values: two old/new index pairs and
        // one protection. Absent compares and deletes pay for the key only.
        let index = max_encoded_envelope_bytes(2 + 128 * 4 + 12 + 16 + 16 + 64).map_err(ioerr)?;
        let moved = state
            .checked_mul(2)
            .and_then(|n| n.checked_add(index.checked_mul(5)?))
            .and_then(|n| n.checked_mul(self.max_anchors))
            .ok_or_else(|| err("owner roster byte bound overflow"))?;
        let bytes = entries
            .checked_mul(key)
            .and_then(|n| n.checked_add(state.checked_mul(FIXED - 4)?))
            .and_then(|n| n.checked_add(receipt))
            .and_then(|n| n.checked_add(membership))
            .and_then(|n| n.checked_add(group))
            .and_then(|n| n.checked_add(floor))
            .and_then(|n| n.checked_add(moved.max(state.checked_mul(5 + 4)?)))
            .ok_or_else(|| err("apply byte bound overflow"))?;
        if !batch.covers(entries, key, value, bytes)
            || self.scan_bytes < record
            || !batch.covers(self.scan_records, key, value, self.scan_bytes)
        {
            return Err(err(
                "configured physical limits do not cover complete typed apply/capacity rejection",
            ));
        }
        Ok(())
    }
}

/// Pure command-content validation shared by proposal admission and apply.
/// Returns a deterministic error for malformed or inconsistent command bytes
/// without consulting local limits or selected state.
pub fn validate_command(command: &TypedCommand) -> Result<(), &'static str> {
    fn invalid<E>(_: E) -> &'static str {
        "malformed committed typed command"
    }
    match command {
        TypedCommand::QueryJournal(c) => c.validate().map_err(invalid),
        TypedCommand::FloorAdvance(c) => c.details().map(|_| ()).map_err(invalid),
        TypedCommand::Worker(c) => c.validate().map_err(invalid),
        TypedCommand::ArchiveControl(c) => {
            c.route.validate().map_err(invalid)?;
            c.observed_at.validate().map_err(invalid)?;
            Ok(())
        }
        TypedCommand::RootActor(c) => c.validate().map_err(invalid),
        TypedCommand::RootGenesis(c) => c.body().map(|_| ()).map_err(invalid),
        TypedCommand::RootGenesisReady(c) => c.proof().map(|_| ()).map_err(invalid),
        TypedCommand::RootGenesisRetention(c) => c.proof().map(|_| ()).map_err(invalid),
        TypedCommand::SnapshotInstallGrant(c) => c.details().map(|_| ()).map_err(invalid),
        TypedCommand::SnapshotArchiveAdminRole(c) => c.details().map(|_| ()).map_err(invalid),
        TypedCommand::RootScope(c) => c.intent().map(|_| ()).map_err(invalid),
        TypedCommand::CoordinatorMembership(c) => c.intent().map(|_| ()).map_err(invalid),
        TypedCommand::RootRecoveryAnchor(c) => c.intent().map(|_| ()).map_err(invalid),
        TypedCommand::ExecutionOwner(c) => c
            .intent()
            .and_then(|intent| intent.validate())
            .map_err(invalid),
        TypedCommand::ScopeRecoveryRelease(c) => c
            .proof()
            .and_then(|proof| proof.digest().map(|_| ()))
            .map_err(invalid),
        TypedCommand::RootEmergency(c) => c
            .intent()
            .and_then(|intent| intent.digest().map(|_| ()))
            .map_err(invalid),
        TypedCommand::SourceAuthority(c) => c.validate().map_err(invalid),
        TypedCommand::SourceBootstrap(c) => c.intent().map(|_| ()).map_err(invalid),
        TypedCommand::RootGroup(c) => match c {
            RootGroupCommand::Root(c) => c.intent().map(|_| ()).map_err(invalid),
            RootGroupCommand::TargetBootstrap { canonical_body } => {
                meta_protocol::group::provision::GroupBootstrapBody::decode(canonical_body)
                    .map(|_| ())
                    .map_err(invalid)
            }
        },
        TypedCommand::Shuffle(c) => c.intent().map(|_| ()).map_err(invalid),
        TypedCommand::TaskWindow(c) => c
            .intent()
            .and_then(|intent| intent.validate())
            .map_err(invalid),
    }
}

pub(crate) fn dispatch_command(
    view: &ReadView<'_>,
    selected: &crate::SelectedHardState,
    command: &TypedCommand,
    applied: PersistedLogId,
    ctx: &crate::PlanContext<'_>,
    batch: &mut AtomicBatch,
) -> Result<TypedResponse, crate::ApplyError> {
    use crate::ApplyError;
    fn corrupt(result: io::Result<TypedResponse>) -> Result<TypedResponse, ApplyError> {
        result.map_err(ApplyError::Corrupt)
    }
    let generation = selected.generation;
    let previous_id = selected.applied;
    let membership = &selected.membership;
    let capacity =
        crate::CommittedCapacity::from_view(view, generation).map_err(ApplyError::Corrupt)?;
    let provider = || {
        ctx.provider
            .ok_or_else(|| ApplyError::internal("command planner requires crypto provider"))
    };
    match command {
        TypedCommand::RootGenesis(c) => corrupt(crate::root::genesis::stage(
            view, generation, c, applied, membership, batch,
        )),
        TypedCommand::RootGenesisReady(c) => corrupt(crate::root::genesis::stage_ready(
            view,
            generation,
            c,
            applied,
            previous_id,
            membership,
            batch,
        )),
        TypedCommand::RootGenesisRetention(c) => corrupt(crate::root::genesis::stage_retention(
            view,
            generation,
            c,
            applied,
            previous_id,
            membership,
            batch,
        )),
        TypedCommand::RootGroup(RootGroupCommand::TargetBootstrap { canonical_body }) => {
            corrupt(crate::root::group::stage_target_with_placement(
                view,
                generation,
                canonical_body,
                applied,
                membership,
                ctx.placement,
                batch,
            ))
        }
        TypedCommand::FloorAdvance(c) => corrupt(crate::recovery::floor::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::QueryJournal(c) => {
            if matches!(
                &c.intent,
                meta_protocol::journal::command::QueryJournalIntent::QualifyProvider { .. }
            ) {
                return corrupt(crate::source::journal::stage_pending_qualification(
                    view,
                    generation,
                    previous_id,
                    applied,
                    c,
                    batch,
                    capacity,
                    provider()?,
                ));
            }
            corrupt(crate::source::journal::stage_query_journal(
                view,
                generation,
                previous_id,
                applied,
                c,
                batch,
                capacity,
                provider()?,
            ))
        }
        TypedCommand::ExecutionOwner(c) => corrupt(crate::execution::stage(
            view,
            selected,
            applied,
            c,
            batch,
            capacity,
            provider()?,
        )),
        TypedCommand::Shuffle(c) => corrupt(crate::shuffle::stage(
            view, generation, previous_id, applied, c, batch, capacity,
        )),
        TypedCommand::TaskWindow(c) => corrupt(crate::task::window::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::RootRecoveryAnchor(c) => corrupt(crate::root::recovery_anchor::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::CoordinatorMembership(c) => corrupt(crate::coordinator::membership::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::RootScope(c) => corrupt(crate::root::scope::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::RootActor(c) => corrupt(crate::root::actor::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::SnapshotInstallGrant(c) => corrupt(crate::snapshot::admin::stage_grant(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::SnapshotArchiveAdminRole(c) => corrupt(crate::snapshot::admin::stage_role(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::ArchiveControl(c) => corrupt(crate::archive::control::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        TypedCommand::SourceAuthority(c) => {
            if matches!(
                &c.intent,
                meta_protocol::source::publication::SourceIntent::QualifyCatalogConfig(_)
            ) {
                return corrupt(crate::source::bootstrap::root::stage_catalog_qualification(
                    view,
                    generation,
                    previous_id,
                    applied,
                    c,
                    batch,
                    capacity,
                    provider()?,
                ));
            }
            corrupt(crate::source::stage_source_authority(
                view,
                generation,
                previous_id,
                applied,
                c,
                batch,
                capacity,
                provider()?,
            ))
        }
        TypedCommand::SourceBootstrap(c) => corrupt(crate::source::bootstrap::root::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
            provider()?,
        )),
        TypedCommand::RootEmergency(c) => corrupt(crate::root::emergency::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
            provider()?,
        )),
        TypedCommand::RootGroup(RootGroupCommand::Root(c)) => corrupt(crate::root::group::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
            provider()?,
        )),
        TypedCommand::ScopeRecoveryRelease(c) => corrupt(crate::scope::recovery::stage(
            view,
            generation,
            c,
            applied,
            previous_id,
            membership,
            batch,
            capacity,
            provider()?,
        )),
        TypedCommand::Worker(c) => corrupt(crate::worker::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
    }
}

#[cfg(test)]
mod command_validation_tests {
    use super::validate_command;
    use meta_protocol::command::{InstantValue, TypedCommand};
    use meta_protocol::root::genesis::{RootGenesisReadyCommand, RootGenesisRetentionCommand};

    #[test]
    fn malformed_committed_command_content_is_rejected_pure() {
        assert_eq!(
            validate_command(&TypedCommand::RootGenesisReady(RootGenesisReadyCommand {
                canonical_proof: Vec::new(),
            })),
            Err("malformed committed typed command")
        );
        assert_eq!(
            validate_command(&TypedCommand::RootGenesisRetention(
                RootGenesisRetentionCommand {
                    canonical_proof: Vec::new(),
                    observed_at: InstantValue {
                        epoch_second: 1,
                        nano: 0,
                    },
                }
            )),
            Err("malformed committed typed command")
        );
        assert_eq!(
            validate_command(&TypedCommand::RootGroup(
                meta_protocol::group::provision::RootGroupCommand::TargetBootstrap {
                    canonical_body: Vec::new(),
                }
            )),
            Err("malformed committed typed command")
        );
    }
}
