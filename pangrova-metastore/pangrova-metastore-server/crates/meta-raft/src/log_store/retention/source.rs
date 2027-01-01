//! Source bootstrap physical capacity arithmetic and persistence.
//! Semantic reservation decisions live in `meta_state_machine::log_budget`.
use meta_protocol::storage::PersistedLogId;
pub(in crate::log_store) use meta_state_machine::log_budget::{RepairRoster, SourceReservation};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub(crate) struct RootProposalCapacity {
    pub(in crate::log_store) used: (u64, u64, u64, u64),
    pub(in crate::log_store) source: SourceReservation,
    pub(in crate::log_store) repair: Option<RepairRoster>,
    pub(in crate::log_store) coverage:
        Option<crate::log_store::retention::coverage::CoverageReserve>,
    pub(in crate::log_store) receipt: Option<crate::log_store::retention::receipt::ReceiptReserve>,
    pub(in crate::log_store) receipt_fence:
        Option<(meta_protocol::storage::PersistedVote, PersistedLogId)>,
}
impl RootProposalCapacity {
    pub(crate) fn receipt_fence(
        &self,
    ) -> Option<(meta_protocol::storage::PersistedVote, PersistedLogId)> {
        self.receipt_fence
    }

    #[cfg(test)]
    pub(crate) fn fixture_source_import(&self) -> Option<(u64, bool, Option<&'static str>)> {
        use meta_state_machine::log_budget::SourceRepairKind;
        match &self.source {
            SourceReservation::SourceImport(p) => Some((
                p.remaining,
                p.consumes_next,
                p.special.map(|k| match k {
                    SourceRepairKind::Renew => "renew",
                    SourceRepairKind::Emergency => "emergency",
                }),
            )),
            _ => None,
        }
    }
    pub(crate) fn require(self, max_encoded: usize, reserved: bool) -> io::Result<()> {
        use super::{
            require_floor_advance_begin, require_proposal, require_repair_reserve,
            require_source_pending, require_source_provision,
        };
        let reserve = |r: RepairRoster| {
            require_repair_reserve(
                self.used,
                max_encoded,
                r.scopes,
                r.voters,
                r.pending_targets,
            )
        };
        let receipt_left = self
            .receipt
            .as_ref()
            .map(|r| {
                r.remaining
                    .checked_sub(u64::from(r.consumes))
                    .ok_or_else(|| err("receipt reserve underflow"))
            })
            .transpose()?
            .unwrap_or(0);
        let source_left = match &self.source {
            SourceReservation::Provision { pages, .. } => u64::from(*pages)
                .checked_add(4)
                .ok_or_else(|| err("receipt/source reserve overflow"))?,
            SourceReservation::SourceImport(s) => s
                .remaining
                .checked_sub(u64::from(s.consumes_next))
                .ok_or_else(|| err("receipt source import reserve underflow"))?,
            SourceReservation::Pending {
                remaining,
                consumes_next,
                ..
            } => remaining
                .checked_sub(u64::from(*consumes_next))
                .ok_or_else(|| err("receipt source remaining underflow"))?,
            _ => 0,
        };
        let ordinary_used = if self.receipt_fence.is_some() {
            super::receipt_ordinary_cut(
                self.used,
                self.receipt
                    .as_ref()
                    .map_or((0, 0), |r| r.consensus_overhead),
            )?
        } else {
            self.used
        };
        if let Some(r) = &self.receipt {
            let exact_repair = reserved
                || matches!(
                    &self.source,
                    SourceReservation::FloorBegin { .. }
                        | SourceReservation::Pending {
                            reserved_recovery: true,
                            ..
                        }
                );
            let left = receipt_left
                .checked_add(source_left)
                .ok_or_else(|| err("receipt/source total reserve overflow"))?;
            let repair_controls = match &self.source {
                SourceReservation::FloorBegin { roster } => super::repair_control_entries(
                    roster.scopes,
                    roster.voters,
                    roster.pending_targets,
                )?,
                _ => 0,
            };
            // Actual physical total remains checked independently of the
            // designated consensus overhead attributed to the upper half.
            super::require_receipt_window(self.used, max_encoded, left, true, repair_controls)?;
            super::require_receipt_window(
                if exact_repair && !r.consumes {
                    self.used
                } else {
                    ordinary_used
                },
                max_encoded,
                left,
                exact_repair && !r.consumes,
                repair_controls,
            )?;
        }
        if let Some(c) = &self.coverage {
            let other = match &self.source {
                SourceReservation::Provision { pages, .. } => u64::from(*pages)
                    .checked_add(4)
                    .ok_or_else(|| err("coverage/source provision reserve overflow"))?,
                SourceReservation::SourceImport(s) => s
                    .remaining
                    .checked_sub(u64::from(s.consumes_next))
                    .ok_or_else(|| err("coverage source import reserve underflow"))?,
                SourceReservation::Pending {
                    remaining,
                    consumes_next,
                    ..
                } => remaining
                    .checked_sub(u64::from(*consumes_next))
                    .ok_or_else(|| err("coverage source remaining underflow"))?,
                _ => 0,
            };
            let other = other
                .checked_add(receipt_left)
                .ok_or_else(|| err("coverage/receipt reserve overflow"))?;
            let exact_repair = reserved
                || matches!(
                    &self.source,
                    SourceReservation::FloorBegin { .. }
                        | SourceReservation::Pending {
                            reserved_recovery: true,
                            ..
                        }
                );
            let paused = !c.consumes
                && exact_repair
                && c.needs_intermediate
                && !super::coverage_full_fits(self.used, max_encoded, c.full_remaining, other)?;
            // A completed leaf waiting for its actual intermediate floor
            // does not reserve the *next* window during that exact repair.
            // Only the original floor/repair gate below can spend upper
            // capacity. No new coverage control can enter while paused.
            if !paused {
                super::require_coverage_window(
                    self.used,
                    max_encoded,
                    c.full_remaining,
                    c.window_remaining,
                    c.consumes,
                    other,
                    c.needs_intermediate,
                    c.starting_next,
                    exact_repair,
                )?;
            }
        }

        match self.source {
            SourceReservation::None => {
                if !reserved {
                    if let Some(r) = self.repair {
                        reserve(r)?;
                    }
                }
                require_proposal(ordinary_used, max_encoded, reserved)
            }
            SourceReservation::Control => require_proposal(self.used, max_encoded, true),
            SourceReservation::Provision { pages, roster: r } => require_source_provision(
                self.used,
                max_encoded,
                pages,
                r.scopes,
                r.voters,
                r.pending_targets,
            ),
            SourceReservation::ScopeProvision { roster }
            | SourceReservation::TargetProvision { roster } => {
                reserve(roster)?;
                require_proposal(self.used, max_encoded, false)
            }
            SourceReservation::FloorBegin { roster: r } => require_floor_advance_begin(
                self.used,
                max_encoded,
                r.scopes,
                r.voters,
                r.pending_targets,
            ),
            SourceReservation::SourceImport(p) => require_source_pending(
                ordinary_used,
                max_encoded,
                p.remaining,
                p.consumes_next,
                false,
            ),
            SourceReservation::Pending {
                remaining,
                consumes_next,
                reserved_recovery,
                root_recovery_control,
            } => require_source_pending(
                ordinary_used,
                max_encoded,
                remaining,
                consumes_next,
                reserved_recovery || (root_recovery_control && reserved),
            ),
        }
    }
}
