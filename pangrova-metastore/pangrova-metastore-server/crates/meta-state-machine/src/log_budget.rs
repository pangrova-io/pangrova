//! Deterministic log-budget planning for protocol commands.
//!
//! This module owns the semantic decisions for reserved log capacity:
//! source bootstrap progress and repair phases, archive coverage phases and
//! receipt transfer phases. Raft keeps only the physical capacity arithmetic
//! (`require_hard`, `require_repair_reserve`, byte limits) and persistence.

mod coverage;
mod receipt;
mod retained;
mod source;
#[cfg(test)]
mod tests;

use crate::{selected_hard_state, SelectedHardState};
use meta_protocol::{
    command::TypedCommand,
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    storage::{entry::EntryLimits, PersistedLogId},
};
use meta_storage::{Family, ReadView};
use std::io;

pub use coverage::CoverageReserve;
pub use receipt::{ReceiptOrigin, ReceiptReserve};
pub use retained::RetainedVisitor;
pub use source::{RepairRoster, SourceImportReserve, SourceRepairKind, SourceReservation};

/// Reuse the exact selector, applied position, membership and floor across
/// every reservation. The raw floor is also the input to lineage checks.
struct ReservationCut {
    state: SelectedHardState,
    floor: Option<(GroupRecoveryFloor, Vec<u8>)>,
}

impl ReservationCut {
    fn load(view: &ReadView<'_>) -> io::Result<Self> {
        let state = selected_hard_state(view).map_err(|e| e.into_io())?;
        let key = group_recovery_floor_key(state.generation).map_err(crate::preimage::err)?;
        let mut cut = Self { state, floor: None };
        if let Some(raw) = view
            .read(Family::State, &key)
            .map_err(crate::preimage::err)?
        {
            let floor = GroupRecoveryFloor::decode(&raw).map_err(crate::preimage::err)?;
            floor
                .require_applied(cut.applied()?)
                .map_err(crate::preimage::err)?;
            cut.floor = Some((floor, raw));
        }
        Ok(cut)
    }

    fn applied(&self) -> io::Result<PersistedLogId> {
        self.state
            .applied
            .ok_or_else(|| io::Error::other("log reservation requires applied state"))
    }

    fn require_floor(&self) -> io::Result<(&GroupRecoveryFloor, &[u8])> {
        self.floor
            .as_ref()
            .map(|(floor, raw)| (floor, raw.as_slice()))
            .ok_or_else(|| io::Error::other("floor recovery reservation lacks selected floor"))
    }
}

/// Scheduling reads only need coverage and the index of the same selected
/// recovery floor. No proposed command consumes a slot on this path.
pub struct CoverageStatus {
    pub reserve: Option<CoverageReserve>,
    pub floor_index: Option<u64>,
}

pub fn coverage_status(view: &ReadView<'_>) -> io::Result<CoverageStatus> {
    let cut = ReservationCut::load(view)?;
    Ok(CoverageStatus {
        reserve: coverage::plan(view, &cut, None, false)?,
        floor_index: cut.floor.as_ref().map(|(floor, _)| floor.floor().index),
    })
}

/// Semantic reservation plan for one proposed command before physical
/// capacity arithmetic and persistence-specific retained-log checks.
#[derive(Debug)]
pub struct LogReservation {
    pub source: SourceReservation,
    pub coverage: Option<CoverageReserve>,
    pub receipt: Option<ReceiptReserve>,
    pub repair: Option<RepairRoster>,
}

/// Stage a proposal against one pinned view. Only the physical owner reads
/// retained entries and checks the scan deadline. All pending and historical
/// decisions are made here before the reservation can be consumed.
pub fn plan_log_reservation(
    view: &ReadView<'_>,
    command: &TypedCommand,
    limits: EntryLimits,
    crypto: Option<&rustls::crypto::CryptoProvider>,
    scan: impl FnOnce(u64, &mut RetainedVisitor<'_>) -> io::Result<()>,
) -> io::Result<(SelectedHardState, LogReservation)> {
    let cut = ReservationCut::load(view)?;
    let marker = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(crate::preimage::err)?
        .as_deref()
        .map(RootGenesisCommitment::decode)
        .transpose()
        .map_err(crate::preimage::err)?;
    let repair = source::repair_roster(view, &cut, marker.as_ref())?;
    let source = source::plan(view, command, &cut, repair, crypto)?;
    let expected = matches!(command, TypedCommand::ArchiveControl(c)
        if c.is_coverage_control(limits.max_command_bytes).map_err(crate::preimage::err)?);
    let coverage = coverage::plan(view, &cut, Some(command), expected)?;
    let receipt = receipt::plan(view, &cut, command)?;
    let mut plan = LogReservation {
        source,
        coverage,
        receipt,
        repair,
    };
    let retained = retained::RetainedLog {
        view,
        cut: &cut,
        marker: marker.as_ref(),
        crypto,
        max_command_bytes: limits.max_command_bytes,
    };
    retained.verify(&mut plan, scan)?;
    Ok((cut.state, plan))
}
