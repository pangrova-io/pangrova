//! Exhaustive dispatch of committed typed commands on one pinned view.
//! Every transition stages its comparisons and changes in the caller's batch.
use meta_protocol::group::provision::RootGroupCommand;
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    state::{self, ReceiptBudget},
    storage::{max_encoded_envelope_bytes, PersistedLogId},
};
use meta_storage::{AtomicBatch, BatchLimits, Family, ReadView};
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
        // Conservative upper bound across all original owner preimages and
        // possible changed primary/index writes, plus exact route/clock/
        // receipt and generation/progress/membership compares and writes.
        // Admission checks actual configured physical limit; nothing is
        // allocated here. Oversized local config fails before state claim.
        let n = self
            .max_anchors
            .checked_add(1)
            .ok_or_else(|| err("owner roster bound overflow"))?;
        let entries = n
            .checked_mul(4)
            .and_then(|v| v.checked_add(14))
            .ok_or_else(|| err("apply operation bound overflow"))?;
        let key = state::max_state_key_bytes();
        let value = state::max_state_value_bytes()
            .map_err(ioerr)?
            .max(max_encoded_envelope_bytes(self.max_receipt_bytes).map_err(ioerr)?)
            .max(max_encoded_envelope_bytes(membership_payload).map_err(ioerr)?);
        let record = key
            .checked_add(value)
            .ok_or_else(|| err("apply record byte bound overflow"))?;
        let bytes = entries
            .checked_mul(record)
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
        TypedCommand::TaskWindow(c) => c
            .intent()
            .and_then(|intent| intent.validate())
            .map_err(invalid),
    }
}

pub fn stage(
    view: &ReadView<'_>,
    generation: u64,
    command: &TypedCommand,
    applied: PersistedLogId,
    previous_id: Option<PersistedLogId>,
    batch: &mut AtomicBatch,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<TypedResponse, crate::ApplyError> {
    use crate::ApplyError;
    fn corrupt(result: io::Result<TypedResponse>) -> Result<TypedResponse, ApplyError> {
        result.map_err(ApplyError::Corrupt)
    }
    let capacity =
        crate::CommittedCapacity::from_view(view, generation).map_err(ApplyError::Corrupt)?;
    match command {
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
                    provider,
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
                provider,
            ))
        }
        TypedCommand::ExecutionOwner(c) => corrupt(crate::execution::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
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
                    provider,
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
                provider,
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
            provider,
        )),
        TypedCommand::RootEmergency(c) => corrupt(crate::root::emergency::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
            provider,
        )),
        TypedCommand::RootGroup(RootGroupCommand::Root(c)) => corrupt(crate::root::group::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
            provider,
        )),
        TypedCommand::ScopeRecoveryRelease(c) => {
            let raw = view
                .read(Family::HardState, state::APPLIED_MEMBERSHIP_KEY)
                .map_err(ioerr)
                .map_err(ApplyError::Corrupt)?
                .ok_or_else(|| {
                    ApplyError::corrupt("scope release requires exact applied membership")
                })?;
            let membership = meta_protocol::storage::PersistedStoredMembership::decode(
                &raw,
                capacity.membership,
            )
            .map_err(ioerr)
            .map_err(ApplyError::Corrupt)?;
            corrupt(crate::scope::recovery::stage(
                view,
                generation,
                c,
                applied,
                previous_id,
                &membership,
                batch,
                capacity,
                provider,
            ))
        }
        TypedCommand::Worker(c) => corrupt(crate::worker::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            capacity,
        )),
        // The Raft adapter handles genesis and target bootstrap against the
        // dedicated membership position, outside normal command dispatch.
        TypedCommand::RootGenesis(_)
        | TypedCommand::RootGenesisReady(_)
        | TypedCommand::RootGenesisRetention(_)
        | TypedCommand::RootGroup(RootGroupCommand::TargetBootstrap { .. }) => Err(
            ApplyError::internal("control unexpectedly entered normal planner"),
        ),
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
