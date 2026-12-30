// SPDX-License-Identifier: Apache-2.0
//! One admitted root; every original member must already exist. Other members may have physically drained.
use super::*;
use meta_protocol::source::paimon::PaimonWriterCohort;
use sha2::{Digest, Sha256};

pub(super) fn select(
    selected: &mut Selected<'_, '_>,
    anchor: &AnchorState,
    route: &MetaScopeRoute,
    intent: &WorkerExecutionProofIntent,
    participant: ([u8; 32], &meta_protocol::worker::WorkerEndpoint),
    accepted: u64,
    proof: PaimonWriterCohort,
    output: &[u8; 32],
    now: InstantValue,
) -> io::Result<Option<Dispatch>> {
    let (worker, endpoint) = participant;
    if !(2..=16).contains(&proof.count) || proof.ordinal >= proof.count {
        return Ok(None);
    }
    let Ok(attempt) =
        decode_canonical_attempt(&intent.canonical_attempt_body, &intent.attempt_sha256)
    else {
        return Ok(None);
    };
    if attempt.stage_id != 0 || attempt.partition_id != i32::from(proof.ordinal) {
        return Ok(None);
    }
    let g = selected.generation;
    let id = TaskWindowIdentity {
        execution_id: intent.execution.clone(),
        window_id: b"paimon-insert-cohort/v2".to_vec(),
        attempt_number: 1,
    };
    let Some(raw) = unique(
        selected,
        execution_roots_range(g, &id.execution_id).map_err(err)?,
        task_window_root_key(g, &id).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (revision, root) = TaskWindowRoot::decode(raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let count = u32::from(proof.count);
    let prefix = b"PANGROVA-PAIMON-ISSUANCE-V2\0";
    if root.identity != id
        || root.owner_fence.require_anchor(anchor).is_err()
        || root.quota.scope_fence.require_route(route).is_err()
        || root.opened_revision <= accepted
        || root.opened_revision >= revision
        || root.expiry <= now
        || root.state != TaskWindowState::Open
        || root.quota.slot_count != count
        || root.roster.expected_slots != count
        || root.quota.reserved_credits != u64::from(count)
        || root.slots_reserved != count
        || root.roster.participant_set_sha256 != proof.participants
        || root.roster.plan_roster_sha256 != proof.roster
        || root.roster.manifest.content_sha256 != proof.roster
        || root.roster.manifest.size_bytes
            != (prefix.len() + 1 + usize::from(proof.count) * 32) as i64
    {
        return Ok(None);
    }
    if selected.bytes >= selected.max_bytes
        || selected.raw.len().saturating_add(usize::from(proof.count)) > selected.max_records
    {
        return Ok(None);
    }
    let (lo, hi) = task_window_slots_range(g, &id).map_err(err)?;
    let page = selected
        .view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?
        .next_page(
            usize::from(proof.count) + 1,
            selected.max_bytes - selected.bytes,
        )
        .map_err(err)?;
    if page.has_more || page.records.len() != usize::from(proof.count) {
        return Ok(None);
    }
    let mut slots = Vec::with_capacity(page.records.len());
    let mut manifest = Sha256::new();
    manifest.update(prefix);
    manifest.update([proof.count]);
    for (i, record) in page.records.into_iter().enumerate() {
        if record.key != task_window_slot_key(g, &id, i as u32).map_err(err)? {
            return Ok(None);
        }
        let Some(raw) = selected.cache_preimage((Family::State, record.key), Some(record.value))?
        else {
            return Ok(None);
        };
        let (changed, slot) = TaskWindowSlot::decode(raw).map_err(err)?;
        if changed <= root.opened_revision
            || changed > revision
            || slot.identity != id
            || slot.slot_index != i as u32
            || slot.sink != TaskWindowSinkContract::ExternalWrites
            || slot.attempts.len() != 1
        {
            return Ok(None);
        }
        manifest.update(slot.roster_entry_sha256);
        slots.push(slot);
    }
    let recomputed: [u8; 32] = manifest.finalize().into();
    if recomputed != proof.roster {
        return Ok(None);
    }
    root.validate_with_slots(&slots).map_err(err)?;
    let slot = &slots[usize::from(proof.ordinal)];
    let attempt = &slot.attempts[0];
    let Some(dispatch) = &attempt.dispatch else {
        return Ok(None);
    };
    let mut entry = Sha256::new();
    entry.update(b"PANGROVA-PAIMON-ISSUED-MEMBER-V2\0");
    entry.update([proof.ordinal]);
    for digest in [
        &intent.seal_sha256,
        &intent.attempt_sha256,
        &intent.request_sha256,
        &worker,
        &proof.allocation,
        output,
    ] {
        entry.update(digest);
    }
    let entry: [u8; 32] = entry.finalize().into();
    if slot.task_id != intent.task_id
        || slot.roster_entry_sha256 != entry
        || attempt.state != TaskWindowAttemptState::Dispatched
        || attempt.attempt_id != intent.attempt_sha256[..16]
        || dispatch.worker.as_ref() != Some(endpoint)
        || dispatch.worker_incarnation_sha256 != worker
        || dispatch.request_checksum != intent.request_sha256
        || dispatch.plan_roster_sha256 != proof.roster
    {
        return Ok(None);
    }
    Ok(Some(Dispatch {
        revision,
        expiry: root.expiry,
        roster: root.roster.manifest,
    }))
}
