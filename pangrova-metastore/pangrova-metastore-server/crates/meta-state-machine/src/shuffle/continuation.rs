//! A recovered execution can reserve an exchange continuation. The reservation
//! alone is not a send grant: the Worker still needs an issued successor seal,
//! the exchange-only signature and the live original admission and table ACL.
use super::*;
use meta_protocol::{
    journal::acceptance::QueryJournalRecord,
    shuffle::ledger::ACTIVE,
    source::query::{admission_key, OriginalQueryAdmission},
    task::window::{
        TaskWindowAction as Action, TaskWindowIntent, TaskWindowSinkContract, SHUFFLE_WINDOW_PREFIX,
    },
};

pub(crate) fn continuation(
    view: &ReadView<'_>,
    g: u64,
    before: PersistedLogId,
    anchor: &AnchorState,
    record: &QueryJournalRecord,
    mut get: impl FnMut(Vec<u8>) -> io::Result<Option<Vec<u8>>>,
) -> io::Result<bool> {
    if anchor.shuffle_sealed
        || anchor.recovery_drain_state != 1
        || record.active_accepted().is_none()
        || record.shuffle_successor().is_some()
    {
        return Ok(false);
    }
    let key = Key::Book(&anchor.anchor.execution_id)
        .encode(g)
        .map_err(err)?;
    let Some(raw) = get(key.clone())? else {
        return Ok(false);
    };
    let book = validate_relative_record(false, &key[9..], &raw).map_err(err)?;
    prior(book.revision, before.index)?;
    if !matches!(book.row, Row::Book(v) if v.phase == ACTIVE) {
        return Ok(false);
    }
    super::terminal::require_shuffle_journal(view, g, before, anchor, record, None, get)
}

fn single_exchange(intent: &TaskWindowIntent) -> bool {
    let id = &intent.identity;
    let Some(coordinates) = id.window_id.strip_prefix(SHUFFLE_WINDOW_PREFIX) else {
        return false;
    };
    if id.attempt_number != 1
        || coordinates.len() != 8
        || coordinates[0] >= 128
        || coordinates[4] >= 128
    {
        return false;
    }
    match &intent.action {
        Action::Open {
            reserved_credits: 1,
            slot_count: 1,
            expected_slots: 1,
            plan_roster_sha256,
            roster_manifest,
            ..
        } => roster_manifest.content_sha256 == *plan_roster_sha256,
        Action::Reserve {
            slot_index: 0,
            sink: TaskWindowSinkContract::ExternalWrites,
            credit_cost: 1,
            attempt_id,
            roster_entry_sha256,
            ..
        } => attempt_id == &roster_entry_sha256[..16],
        Action::Dispatch {
            slot_index: 0,
            attempt_number: 1,
            worker: Some(_),
            ..
        } => true,
        _ => false,
    }
}

impl Selection<'_, '_, '_> {
    pub(crate) fn permits_continuation_window(
        &mut self,
        anchor: &AnchorState,
        intent: &TaskWindowIntent,
    ) -> io::Result<bool> {
        if !single_exchange(intent)
            || anchor.recovery_drain_state != 1
            || anchor.anchor.expires_at <= self.at
            || anchor.shuffle_sealed
        {
            return Ok(false);
        }
        let id = &intent.identity.execution_id;
        let Some(record) = self.accepted_read(id, anchor)? else {
            return Ok(false);
        };
        let Some(raw) = self.get(admission_key(self.g, id.as_bytes()))? else {
            return Ok(false);
        };
        let (cut, admission) = OriginalQueryAdmission::decode(&raw).map_err(err)?;
        prior(cut, self.before.index)?;
        if admission.admitted_at > self.at || admission.expires_at <= self.at {
            return Ok(false);
        }
        // The selected window transition compares its root in this same batch.
        // Do not stage another comparison for that key during the roster scan.
        let range = meta_protocol::task::window::execution_roots_range(self.g, id).map_err(err)?;
        let mut roots = 0;
        let valid = continuation(self.view, self.g, self.before, anchor, &record, |key| {
            if key >= range.0 && key < range.1 {
                roots += 1;
            }
            self.view.read(Family::State, &key).map_err(err)
        })?;
        // The typed issuance roster holds at most 128 slots. An excess Open
        // would itself make a later terminal proof impossible to encode.
        Ok(valid && (!matches!(intent.action, Action::Open { .. }) || roots < 128))
    }
}
