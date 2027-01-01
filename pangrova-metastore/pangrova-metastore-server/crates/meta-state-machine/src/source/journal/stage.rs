// SPDX-License-Identifier: Apache-2.0
//! A failure before a write intent needs the terminal query and retirement.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{file::import::ChildOwner, query::QueryOrigin},
};

/// Only a durable pre-dispatch placement may use this absence check. Unavailable
/// storage, scan exhaustion, or any original query/admission/anchor makes it fail closed.
pub(in crate::source) fn never_admitted(
    selected: &mut Selected<'_, '_>,
    edge: &ChildOwner,
    principal: &str,
) -> io::Result<bool> {
    let anchor = state::authoritative_anchor_key(selected.generation, &edge.child).map_err(err)?;
    Ok(selected.admission_record(edge.child.as_bytes())?.is_none()
        && selected_record(
            selected,
            &edge.child,
            meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES,
        )?
        .is_none()
        && selected_index(selected, principal, edge.idempotency_key())?.is_none()
        && selected.get(anchor)?.is_none()
        && !selected.exhausted)
}

pub(in crate::source) fn retired_prewrite_failure(
    selected: &mut Selected<'_, '_>,
    edge: &ChildOwner,
    tenant: &str,
    principal: &str,
    now: InstantValue,
) -> io::Result<bool> {
    let max = meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES;
    let Some((revision, record)) = selected_record(selected, &edge.child, max)? else {
        return Ok(false);
    };
    let QueryJournalRecord::Accepted {
        value,
        terminal_proof: Some(_),
        terminal_transfer: None,
        write_commit: None,
        custody,
        ..
    } = &record
    else {
        return Ok(false);
    };
    let key = edge.idempotency_key();
    if !custody.frames().is_empty()
        || !value.explicit_key
        || value.assignment_statement_sha256.is_some()
        || value.subject.tenant != tenant
        || value.subject.principal != principal
        || value.idempotency_key_sha256 != key
    {
        return Ok(false);
    }
    let Some((admitted, original)) = selected.admission_record(edge.child.as_bytes())? else {
        return Ok(false);
    };
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    if admitted >= revision
        || original.origin != QueryOrigin::Ordinary
        || original.raw_request_fingerprint != edge.request
        || original.owner != value.subject
        || original.query_operation_id != edge.child.as_bytes()
        || record.require_original_admission(&original).is_err()
        || selected_index(selected, principal, key)? != Some((revision, expected))
        || selected.exhausted
    {
        return Ok(false);
    }
    terminal_drained(selected, value, revision, now)
}

fn terminal_drained(
    selected: &mut Selected<'_, '_>,
    value: &journal::QueryJournalAcceptance,
    revision: u64,
    now: InstantValue,
) -> io::Result<bool> {
    use journal::TerminalQueryState::{Cancelled, Failed};
    Ok(matches!(
        value.terminal.as_ref().map(|event| event.state),
        Some(Failed | Cancelled)
    ) && selected_retirement(selected, value, revision, now)? == Some(true))
}

#[cfg(test)]
#[test]
fn exact_retired_prewrite_conflict_needs_a_terminal_and_a_later_retirement() {
    use crate::source::tests::{execution_anchor, source_test_db};
    use journal::{
        AcceptedQueryEvent, QueryJournalAcceptance, TerminalQueryEvent, TerminalQueryState,
    };
    use meta_protocol::{
        object::{ImmutableObjectRef, ObjectProvider},
        storage::PersistedMembership,
    };
    use meta_storage::CommitOutcome;
    let (root, db, limits) = source_test_db("stage-prewrite");
    let now = InstantValue {
        epoch_second: 30,
        nano: 0,
    };
    let mut accepted = QueryJournalAcceptance {
        original_owner: published::DdlExecutionOwner {
            execution_id: "query".into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fence: 3,
            coordinator_certificate_sha256: [2; 32],
            coordinator_enrollment_revision: 9,
        },
        subject: sql::SqlOwner {
            tenant: "tenant".into(),
            principal: "reader".into(),
        },
        idempotency_key_sha256: [3; 32],
        request_fingerprint: [4; 32],
        sql_admission_sha256: [5; 32],
        assignment_statement_sha256: None,
        explicit_key: true,
        retention_ms: 600_000,
        accepted: AcceptedQueryEvent {
            event_id: [6; 16],
            timestamp_ms: 10_000,
            frame: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [7; 32],
                object_key: "journal/query/queued".into(),
                version_id: "version".into(),
                size_bytes: 42,
                content_sha256: [8; 32],
            },
            acceptance_sha256: [1; 32],
        },
        terminal: None,
    };
    let select = |record: &QueryJournalAcceptance| {
        let view = db.read_view().unwrap();
        let mut selected = Selected::at_prior(
            &view,
            2,
            PersistedLogId {
                term: 1,
                node_id: 1,
                index: 20,
            },
            PersistedStoredMembership {
                log_id: None,
                membership: PersistedMembership {
                    configs: vec![vec![1]],
                    nodes: vec![(1, "node:1".into())],
                },
            },
            crate::ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 65536,
                scan_records: 64,
                scan_bytes: 1024 * 1024,
            },
        );
        terminal_drained(&mut selected, record, 11, now).unwrap()
    };
    let install = |anchor: &AnchorState, revision| {
        let mut batch = AtomicBatch::new(limits);
        let index = state::OwnerIndex {
            token: anchor.anchor.fencing_token,
            version: anchor.version,
        };
        batch
            .put(
                Family::State,
                &state::authoritative_anchor_key(2, "query").unwrap(),
                &anchor.encode(revision).unwrap(),
            )
            .unwrap();
        batch
            .put(
                Family::Auxiliary,
                &state::authoritative_owner_index_key(2, "owner", "inc", "query").unwrap(),
                &index.encode(revision).unwrap(),
            )
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    };
    accepted.terminal = Some(TerminalQueryEvent {
        successor: None,
        state: TerminalQueryState::Failed,
        event_id: [10; 16],
        timestamp_ms: 12_000,
        frame: accepted.accepted.frame.clone(),
    });
    assert!(!select(&accepted));
    let mut anchor = execution_anchor(now);
    anchor.query_tenant = Some("tenant".into());
    install(&anchor, 10);
    assert!(!select(&accepted));
    anchor.retired = true;
    anchor.version += 1;
    install(&anchor, 12);
    assert!(select(&accepted));
    accepted.terminal.as_mut().unwrap().state = TerminalQueryState::Cancelled;
    assert!(select(&accepted));
    accepted.terminal.as_mut().unwrap().state = TerminalQueryState::Finished;
    assert!(!select(&accepted));
    accepted.terminal = None;
    assert!(!select(&accepted));
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
