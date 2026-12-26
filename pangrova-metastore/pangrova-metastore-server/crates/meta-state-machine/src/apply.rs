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
pub fn stage(
    view: &ReadView<'_>,
    generation: u64,
    command: &TypedCommand,
    applied: PersistedLogId,
    previous_id: Option<PersistedLogId>,
    batch: &mut AtomicBatch,
    limits: ApplyLimits,
    snapshot_limits: meta_protocol::snapshot::SnapshotLimits,
    entry_limits: meta_protocol::storage::entry::EntryLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    limits.validate()?;
    match command {
        TypedCommand::FloorAdvance(c) => crate::recovery::floor::advance::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits,
        ),
        TypedCommand::QueryJournal(c) => {
            if matches!(
                &c.intent,
                meta_protocol::journal::command::QueryJournalIntent::QualifyProvider { .. }
            ) {
                return crate::source::journal::stage_pending_qualification(
                    view,
                    generation,
                    previous_id,
                    applied,
                    c,
                    batch,
                    snapshot_limits,
                    provider,
                );
            }
            crate::source::journal::stage_query_journal(
                view,
                generation,
                previous_id,
                applied,
                c,
                batch,
                limits,
                snapshot_limits,
                provider,
            )
        }
        TypedCommand::ExecutionOwner(c) => crate::execution::owner::apply::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            limits,
            snapshot_limits,
        ),
        TypedCommand::TaskWindow(c) => crate::task::window::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            limits,
            snapshot_limits,
        ),
        TypedCommand::RootRecoveryAnchor(c) => crate::root::recovery::anchor::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits.membership,
        ),
        TypedCommand::CoordinatorMembership(c) => crate::coordinator::membership::apply::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits.membership,
            limits.scan_bytes,
        ),
        TypedCommand::RootScope(c) => crate::root::scope::apply::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            limits,
            snapshot_limits,
            entry_limits,
        ),
        TypedCommand::RootActor(c) => crate::root::actor::apply::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits.membership,
        ),
        TypedCommand::SnapshotInstallGrant(c) => crate::snapshot::admin::apply::stage_grant(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits.membership,
        ),
        TypedCommand::SnapshotArchiveAdminRole(c) => crate::snapshot::admin::apply::stage_role(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits.membership,
        ),
        TypedCommand::ArchiveControl(c) => crate::archive::control::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            limits,
            snapshot_limits,
        ),
        TypedCommand::SourceAuthority(c) => {
            if matches!(
                &c.intent,
                meta_protocol::source::publication::SourceIntent::QualifyCatalogConfig(_)
            ) {
                return crate::source::bootstrap::root::stage_catalog_qualification(
                    view,
                    generation,
                    previous_id,
                    applied,
                    c,
                    batch,
                    snapshot_limits,
                    provider,
                );
            }
            crate::source::stage_source_authority(
                view,
                generation,
                previous_id,
                applied,
                c,
                batch,
                limits,
                snapshot_limits,
                provider,
            )
        }
        TypedCommand::SourceBootstrap(c) => crate::source::bootstrap::root::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits,
            provider,
        ),
        TypedCommand::RootEmergency(c) => crate::root::emergency::apply::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits.membership,
            provider,
        ),
        TypedCommand::RootGroup(RootGroupCommand::Root(c)) => crate::root::group::apply::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            snapshot_limits,
            provider,
        ),
        TypedCommand::ScopeRecoveryRelease(c) => {
            let raw = view
                .read(Family::HardState, state::APPLIED_MEMBERSHIP_KEY)
                .map_err(ioerr)?
                .ok_or_else(|| err("scope release requires exact applied membership"))?;
            let membership = meta_protocol::storage::PersistedStoredMembership::decode(
                &raw,
                snapshot_limits.membership,
            )
            .map_err(ioerr)?;
            crate::scope::recovery::apply::stage(
                view,
                generation,
                c,
                applied,
                previous_id,
                &membership,
                batch,
                snapshot_limits,
                provider,
            )
        }

        TypedCommand::Worker(c) => crate::worker::stage(
            view,
            generation,
            previous_id,
            applied,
            c,
            batch,
            limits,
            snapshot_limits.membership,
        ),
        // The Raft adapter handles genesis and target bootstrap against the
        // dedicated membership position, outside normal command dispatch.
        TypedCommand::RootGenesis(_)
        | TypedCommand::RootGenesisReady(_)
        | TypedCommand::RootGenesisRetention(_)
        | TypedCommand::RootGroup(RootGroupCommand::TargetBootstrap { .. }) => {
            Err(err("control unexpectedly entered normal planner"))
        }
    }
}
