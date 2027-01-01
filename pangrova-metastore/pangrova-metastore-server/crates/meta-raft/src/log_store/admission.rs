//! Check pending control operations and retained capacity before admitting proposals.
use super::{
    err, ioerr, retention::source::RootProposalCapacity, CanonicalLogCodec, Inner, LogCodec,
    LogStoreReader, Meta,
};
use crate::{codec::MetaConfig, replica::archive::provider::ReceiptCapacityCredit};
use meta_protocol::{
    command::TypedCommand,
    state,
    storage::{PersistedLogId, PersistedVote},
};
use meta_state_machine::{
    log_budget::{self, ReceiptReserve},
    SelectedHardState,
};
use meta_storage::{Family, ReadView, ScanStart};
use openraft::entry::{EntryPayload, RaftEntry};
use std::{io, time::Instant};

impl LogStoreReader<MetaConfig, CanonicalLogCodec> {
    /// Recover an uncertain original bootstrap control proposal only from
    /// the real retained typed log and applied marker. A current leader
    /// may not submit a second Genesis/Ready while the original remains
    /// unresolved, even if a later collector has a different Ack roster.
    pub(crate) async fn require_no_unresolved_root_control(
        &self,
        command: &TypedCommand,
    ) -> io::Result<()> {
        use meta_protocol::command::RootBootstrapPhase;
        // All-voter recovery control is one exact original phase. A new
        // leader may re-observe the selected pending/completed proof; it must
        // not append a replacement while an earlier submitted phase remains
        // in the unapplied retained suffix.
        if let Some(kind) = command.recovery_phase().map_err(ioerr)? {
            return self.0.run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let raw = view.read(Family::HardState, state::LAST_APPLIED_KEY)
                    .map_err(ioerr)?.ok_or_else(||err("actual recovery command lacks applied boundary"))?;
                let applied = PersistedLogId::decode(&raw).map_err(ioerr)?;
                let start = applied.index.checked_add(1)
                    .ok_or_else(||err("recovery applied boundary exhausted"))?;
                let key = s.key(start);
                s.scan_controls(&view, ScanStart::Inclusive(&key),
                    "unresolved group recovery lookup deadline", |_, prior| {
                        if prior.recovery_phase().map_err(ioerr)?.as_ref() == Some(&kind) {
                            return Err(err("original group recovery phase retained with unresolved outcome; observe actual selected state"));
                        }
                        Ok(())
                    })
            }).await;
        }
        let Some(phase) = command.root_bootstrap_phase() else {
            return Ok(());
        };
        self.0.run(move |s, _| {
            let view = s.db.read_view().map_err(ioerr)?;
            if phase == RootBootstrapPhase::TargetBootstrap {
                use meta_protocol::group::provision::{GROUP_BOOTSTRAP_KEY, GroupBootstrapMarker};
                let raw = view.read(Family::HardState, GROUP_BOOTSTRAP_KEY)
                    .map_err(ioerr)?.ok_or_else(||err("original target bootstrap marker unavailable"))?;
                let marker = GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
                if marker.committed_at.is_some() {
                    return Err(err("original target bootstrap already applied; inspect durable marker"));
                }
            } else {
                let marker = s.unreleased_root(&view)?
                    .ok_or_else(||err("root bootstrap original retention marker unavailable"))?;
                let resolved = match phase {
                    RootBootstrapPhase::Genesis => marker.committed_at.is_some(),
                    RootBootstrapPhase::Ready => marker.ready.is_some(),
                    RootBootstrapPhase::Retention => marker.retention_released.is_some(),
                    RootBootstrapPhase::TargetBootstrap => true,
                };
                if resolved {
                    return Err(err("original root bootstrap control already applied; inspect durable marker"));
                }
            }
            let meta = s.meta(&view)?;
            s.root_count(&meta)?;
            let applied = view.read(Family::HardState, state::LAST_APPLIED_KEY)
                .map_err(ioerr)?.as_deref().map(PersistedLogId::decode).transpose().map_err(ioerr)?;
            s.scan_controls(&view, ScanStart::Beginning, "original root control lookup deadline", |id, prior| {
                if prior.root_bootstrap_phase() != Some(phase) {
                    return Ok(());
                }
                // A stale release proof may have been deterministically rejected.
                // Only a fully applied original can yield to a fresh proof.
                if phase == RootBootstrapPhase::Retention && applied.is_some_and(|v| id.at_or_before(v)) {
                    return Ok(());
                }
                Err(err("original root bootstrap control retained with unresolved outcome; observe marker, do not reissue"))
            })
        }).await
    }

    pub(crate) async fn coverage_progress_active(&self) -> io::Result<bool> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                Ok(log_budget::coverage_status(&view)?.reserve.is_some())
            })
            .await
    }
    pub(crate) async fn coverage_intermediate_required(&self) -> io::Result<bool> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let meta = s.meta(&view)?;
                let Some(used) = s.root_capacity_cut(&view, &meta, false)? else {
                    return Ok(false);
                };
                let Some(reserve) = log_budget::coverage_status(&view)?.reserve else {
                    return Ok(false);
                };
                crate::log_store::retention::coverage::needs_intermediate(
                    &reserve,
                    used,
                    s.codec.max_encoded_entry_bytes()?,
                )
            })
            .await
    }
    /// Trigger maintenance before ordinary admission reaches the retained
    /// lower half. This is a scheduling hint only; the actual signed repair
    /// reserve and selected proof are rechecked under the proposal owner.
    pub(crate) async fn floor_log_pressure(&self) -> io::Result<bool> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let meta = s.meta(&view)?;
                let Some((count, bytes, max_entries, max_bytes)) =
                    s.root_capacity_cut(&view, &meta, false)?
                else {
                    return Ok(false);
                };
                let status = log_budget::coverage_status(&view)?;
                if let Some(reserve) = status.reserve {
                    if crate::log_store::retention::coverage::needs_intermediate(
                        &reserve,
                        (count, bytes, max_entries, max_bytes),
                        s.codec.max_encoded_entry_bytes()?,
                    )? {
                        return Ok(true);
                    }
                }
                if count < max_entries / 4 && bytes < max_bytes / 4 {
                    return Ok(false);
                }
                let Some(last) = meta.last.as_ref() else {
                    return Ok(false);
                };
                let Some(floor_index) = status.floor_index else {
                    return Ok(false);
                };
                if last.index() <= floor_index {
                    return Ok(false);
                }
                let first = meta
                    .first
                    .as_ref()
                    .ok_or_else(|| err("actual retained floor pressure prefix absent"))?
                    .index()
                    .max(
                        floor_index
                            .checked_add(1)
                            .ok_or_else(|| err("floor log pressure index overflow"))?,
                    );
                if first > last.index() {
                    return Ok(false);
                }
                let unqualified = last
                    .index()
                    .checked_sub(first)
                    .and_then(|n| n.checked_add(1))
                    .ok_or_else(|| err("floor log pressure count overflow"))?;
                let unqualified_bytes = s.retained_range_bytes(&view, first, last.index())?;
                Ok(unqualified >= max_entries / 4 || unqualified_bytes >= max_bytes / 4)
            })
            .await
    }
    pub(crate) async fn root_control_capacity(
        &self,
        command: &TypedCommand,
        receipt_credit: Option<ReceiptCapacityCredit>,
    ) -> io::Result<Option<RootProposalCapacity>> {
        let command = command.clone();
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let meta = s.meta(&view)?;
                let provision = matches!(command, TypedCommand::RootScope(_));
                let Some(used) = s.root_capacity_cut(&view, &meta, provision)? else {
                    if matches!(command, TypedCommand::SourceBootstrap(_)) {
                        return Err(err(
                            "explicit source bootstrap requires current durable source pending",
                        ));
                    }
                    if let TypedCommand::ArchiveControl(c) = &command {
                        if c.is_coverage_control(s.codec.entry_limits().max_command_bytes)
                            .map_err(ioerr)?
                        {
                            return Err(err(
                                "coverage control requires actual released signed physical owner",
                            ));
                        }
                    }
                    return Ok(None);
                };
                let (selected, mut plan) = log_budget::plan_log_reservation(
                    &view,
                    &command,
                    s.codec.entry_limits(),
                    s.live_recovery.get().map(|v| v.crypto.as_ref()),
                    |start, visit| s.visit_retained(&view, &meta, start, visit),
                )?;
                if plan.repair.is_some() {
                    // Preserve the physical adapter's ability to encode the exact
                    // selected membership used by the signed repair roster.
                    selected
                        .membership
                        .encode(s.codec.membership_limits())
                        .map_err(ioerr)?;
                }
                let mut receipt_fence = None;
                if let Some(reserve) = plan.receipt.as_mut().filter(|r| r.consumes) {
                    reserve.consumes = false;
                    if let Some(credit) = receipt_credit.as_ref() {
                        if s.receipt_current_credit(&view, &selected, &command, credit)? {
                            reserve.consumes = true;
                            receipt_fence = Some((credit.vote, credit.applied));
                            s.account_receipt_overhead(&view, &meta, reserve)?;
                        }
                    }
                }
                Ok(Some(RootProposalCapacity {
                    used,
                    source: plan.source,
                    repair: plan.repair,
                    coverage: plan.coverage,
                    receipt: plan.receipt,
                    receipt_fence,
                }))
            })
            .await
    }

    #[cfg(test)]
    pub(crate) async fn observed_retention_capacity(
        &self,
    ) -> io::Result<Option<(u64, u64, u64, u64)>> {
        self.root_capacity_for_proposal(false).await
    }
    #[cfg(test)]
    async fn root_capacity_for_proposal(
        &self,
        provision: bool,
    ) -> io::Result<Option<(u64, u64, u64, u64)>> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let meta = s.meta(&view)?;
                s.root_capacity_cut(&view, &meta, provision)
            })
            .await
    }
}

impl Inner<MetaConfig, CanonicalLogCodec> {
    fn scan_controls(
        &self,
        view: &ReadView<'_>,
        start: ScanStart<'_>,
        timeout: &'static str,
        check: impl Fn(PersistedLogId, &TypedCommand) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut cursor = view.log_cursor(start, None).map_err(ioerr)?;
        let began = Instant::now();
        loop {
            if began.elapsed() >= self.limits.recovery_timeout {
                return Err(err(timeout));
            }
            let page = cursor
                .next_page(self.limits.page_entries, self.limits.page_bytes)
                .map_err(ioerr)?;
            for row in page.records {
                let index = u64::from_be_bytes(
                    row.key
                        .as_slice()
                        .try_into()
                        .map_err(|_| err("control retained key malformed"))?,
                );
                let entry = self.decode_entry(&row.value, index)?;
                if let EntryPayload::Normal(prior) = &entry.payload {
                    check(crate::codec::log_from_library(&entry.log_id()), prior)?;
                }
            }
            if !page.has_more {
                return Ok(());
            }
        }
    }

    fn visit_retained(
        &self,
        view: &ReadView<'_>,
        meta: &Meta<MetaConfig>,
        start: u64,
        visit: &mut log_budget::RetainedVisitor<'_>,
    ) -> io::Result<()> {
        let Some(tail) = &meta.last else {
            return Ok(());
        };
        let began = Instant::now();
        for index in start..=tail.index() {
            if began.elapsed() >= self.limits.recovery_timeout {
                return Err(err("retained reservation scan deadline"));
            }
            let entry = self.read_entry(view, index)?;
            let command = match &entry.payload {
                EntryPayload::Normal(command) => Some(command),
                EntryPayload::Blank | EntryPayload::Membership(_) => None,
            };
            visit(crate::codec::log_from_library(&entry.log_id), command)?;
        }
        Ok(())
    }

    /// Any change in the command, selector, membership, vote, applied or
    /// actual tail forfeits preview credit. Only ordinary slack remains.
    fn receipt_current_credit(
        &self,
        view: &ReadView<'_>,
        selected: &SelectedHardState,
        command: &TypedCommand,
        credit: &ReceiptCapacityCredit,
    ) -> io::Result<bool> {
        use meta_protocol::storage::{LAST_KEY, VOTE_KEY};
        use sha2::{Digest, Sha256};
        let applied = selected
            .applied
            .ok_or_else(|| err("receipt original applied boundary absent"))?;
        let Some(tail) = view.read(Family::HardState, LAST_KEY).map_err(ioerr)? else {
            return Ok(false);
        };
        let Some(vote) = view.read(Family::HardState, VOTE_KEY).map_err(ioerr)? else {
            return Ok(false);
        };
        let bytes = command
            .encode_payload(self.codec.entry_limits().max_command_bytes)
            .map_err(ioerr)?;
        Ok(
            credit.command_sha256 == <[u8; 32]>::from(Sha256::digest(bytes))
                && credit.selector_raw == selected.selector_raw
                && credit.membership_raw == selected.membership_raw
                && credit.applied == applied
                && credit.applied == PersistedLogId::decode(&tail).map_err(ioerr)?
                && credit.vote.committed
                && credit.vote == PersistedVote::decode(&vote).map_err(ioerr)?,
        )
    }

    /// Charge the two election blanks and two membership transitions in the
    /// signed repair roster from the retained bytes since the original Begin.
    /// Additional churn uses ordinary slack.
    fn account_receipt_overhead(
        &self,
        view: &ReadView<'_>,
        meta: &Meta<MetaConfig>,
        reserve: &mut ReceiptReserve,
    ) -> io::Result<()> {
        let Some(origin) = reserve.origin.as_ref() else {
            return Ok(());
        };
        let first = meta.first.as_ref().map(|id| id.index());
        let after = origin
            .created
            .index
            .checked_add(1)
            .ok_or_else(|| err("receipt original creation index overflow"))?;
        if first.is_some_and(|i| i <= origin.created.index) {
            let entry = self.read_entry(view, origin.created.index)?;
            if crate::codec::log_from_library(&entry.log_id) != origin.created
                || !matches!(&entry.payload, EntryPayload::Normal(command) if origin.matches_begin(command))
            {
                return Err(err("receipt original retained Begin identity differs"));
            }
        } else if !meta.purged.as_ref().is_some_and(|id| {
            origin
                .created
                .at_or_before(crate::codec::log_from_library(id))
        }) {
            return Err(err(
                "receipt original Begin missing without genuine purged boundary",
            ));
        }
        let (Some(first), Some(tail)) = (first, meta.last.as_ref()) else {
            return Ok(());
        };
        let began = Instant::now();
        let mut blanks = 0;
        let mut memberships = 0;
        for index in after.max(first)..=tail.index() {
            if began.elapsed() >= self.limits.recovery_timeout {
                return Err(err("receipt original consensus overhead scan deadline"));
            }
            let entry = self.read_entry(view, index)?;
            match entry.payload {
                EntryPayload::Blank if blanks < 2 => blanks += 1,
                EntryPayload::Membership(_) if memberships < 2 => memberships += 1,
                _ => continue,
            }
            let raw = view
                .read(Family::RaftLog, &self.key(index))
                .map_err(ioerr)?
                .ok_or_else(|| err("receipt retained consensus entry absent"))?;
            let charge = u64::try_from(
                raw.len()
                    .checked_add(8)
                    .ok_or_else(|| err("receipt consensus log byte overflow"))?,
            )
            .map_err(ioerr)?;
            let (count, bytes) = &mut reserve.consensus_overhead;
            *count = count
                .checked_add(1)
                .ok_or_else(|| err("receipt consensus count overflow"))?;
            *bytes = bytes
                .checked_add(charge)
                .ok_or_else(|| err("receipt consensus charge overflow"))?;
        }
        Ok(())
    }
}
