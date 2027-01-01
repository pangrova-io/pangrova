// SPDX-License-Identifier: Apache-2.0
//! A borrowed child can open a single purpose-specific read window only.
//! Worker authorization separately verifies the accepted parent and input.
use crate::preimage::err;
use meta_protocol::{
    state::AnchorState,
    task::window::{
        execution_roots_range, QualityReadStage, TaskWindowAction as Action, TaskWindowIntent,
        TaskWindowSinkContract,
    },
};
use meta_storage::{ReadView, ScanStart, StateFamily};
use std::io;

pub(super) fn settling(action: &Action) -> bool {
    matches!(
        action,
        Action::Complete { .. } | Action::Cancel { .. } | Action::CloseEmpty { .. }
    )
}

pub(super) fn permitted(
    view: &ReadView<'_>,
    g: u64,
    owner: &AnchorState,
    intent: &TaskWindowIntent,
    capacity: crate::CommittedCapacity,
) -> io::Result<bool> {
    let id = &intent.identity;
    let stage = QualityReadStage::for_window(&id.window_id);
    if owner.quality_parent.is_none() {
        return Ok(stage.is_none());
    }
    if stage.is_none() || id.attempt_number != 1 || owner.coordinator_work.is_some() {
        return Ok(false);
    }
    match &intent.action {
        Action::Open {
            reserved_credits: 1,
            slot_count: 1,
            expected_slots: 1,
            plan_roster_sha256,
            roster_manifest,
            ..
        } if roster_manifest.content_sha256 == *plan_roster_sha256
            && roster_manifest.size_bytes <= 64 * 1024 =>
        {
            // Released roots remain durable. No second purpose or fresh identity
            // can use this child even after settlement returned its credit.
            let (lo, hi) = execution_roots_range(g, &id.execution_id).map_err(err)?;
            let page = view
                .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
                .map_err(err)?
                .next_page(1, capacity.page_bytes())
                .map_err(err)?;
            Ok(page.records.is_empty() && !page.has_more)
        }
        Action::Reserve {
            slot_index: 0,
            sink: TaskWindowSinkContract::PureIdempotent,
            credit_cost: 1,
            attempt_id,
            roster_entry_sha256,
            ..
        } => Ok(attempt_id == &roster_entry_sha256[..16]),
        Action::Dispatch {
            slot_index: 0,
            attempt_number: 1,
            ..
        } => Ok(true),
        _ => Ok(false),
    }
}
