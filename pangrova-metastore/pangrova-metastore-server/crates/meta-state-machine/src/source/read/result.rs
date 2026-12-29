// SPDX-License-Identifier: Apache-2.0
//! One selected view for the caller, active rule, exact event and original
//! receipt. No object I/O, new reservation or publication is performed here.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{input::FrameTransferPhase, quality::*, transport::SourceTransportActor},
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub fn read_quality_result(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &QualityResultQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<QualityResultRead>> {
    if query.validate().is_err() {
        return Ok(None);
    };
    let scope = &query.scope;
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some((valid_through, table)) =
        quality::authorized(&mut selected, target, scope, transport, now)?
    else {
        return Ok(None);
    };
    let rule_revision = selected.quality_revision(&scope.target)?;
    let active = |selected: &mut Selected<'_, '_>, id| -> io::Result<bool> {
        let Some(rule) = selected.quality_rule(id)? else {
            return Ok(false);
        };
        Ok(rule.principal == scope.principal
            && rule.owner.matches(&scope.target)
            && rule.owner.catalog_revision <= table.catalog_revision
            && rule.owner.root_sha256 == table.root_sha256
            && rule.created_at <= now
            && rule_revision >= id
            && !selected.exhausted)
    };
    let unavailable = || {
        Some(QualityResultRead {
            valid_through,
            state: QualityResultState::Unavailable,
        })
    };
    if !active(&mut selected, query.rule_id)? {
        return Ok(if selected.exhausted {
            unavailable()
        } else {
            None
        });
    }
    let key = quality_execution_key(generation, &query.execution_id).map_err(err)?;
    let state = match selected.table_cell::<QualityCell>(key)? {
        None if query.write_measurement => return Ok(None),
        None => QualityResultState::Absent,
        Some((
            _,
            QualityCell::Execution {
                execution_id,
                event_sha256: event_key,
            },
        )) => {
            if execution_id != query.execution_id {
                return Err(err("quality execution index identity mismatch"));
            }
            let Some(event) = selected.quality_event_at(&event_key)? else {
                if selected.exhausted {
                    return Ok(unavailable());
                }
                return Err(err("quality execution lost its result"));
            };
            let request = &event.request;
            if request.write_gate.is_some() != query.write_measurement
                || request
                    .write_gate
                    .as_ref()
                    .is_some_and(|gate| gate.catalog_revision != scope.catalog_revision)
                || request.principal != scope.principal
                || request.authorization_revision != scope.authorization_revision
                || request.target != scope.target
                || request.owner.execution_id != query.execution_id
                || request.rule_revision > rule_revision
                || request.rule_ids.binary_search(&query.rule_id).is_err()
                || event.event_sha256 != event_key
            {
                return Ok(None);
            }
            // The returned original contains the whole batch. Do not disclose
            // a retired or reassigned sibling through a surviving rule.
            if !query.write_measurement {
                for &id in &request.rule_ids {
                    if id != query.rule_id && !active(&mut selected, id)? {
                        return Ok(if selected.exhausted {
                            unavailable()
                        } else {
                            None
                        });
                    }
                }
            }
            if request.scheduled_issuer.is_some() {
                let Some(admission) = selected.admission(query.execution_id.as_bytes())? else {
                    return Ok(if selected.exhausted {
                        unavailable()
                    } else {
                        None
                    });
                };
                if crate::source::quality::scheduled_origin(request, &admission).is_none() {
                    return Ok(None);
                }
            } else {
                let Some(subject) = selected.subject(query.execution_id.as_bytes())? else {
                    return Ok(if selected.exhausted {
                        unavailable()
                    } else {
                        None
                    });
                };
                let statement = match &request.write_gate {
                    Some(gate) => gate.selection(request).statement_sha256(),
                    None => event
                        .intent(QualityResultAction::Reserve)
                        .statement_sha256(),
                }
                .map_err(err)?;
                if subject.principal != request.principal
                    || subject.tenant != request.target.tenant
                    || subject.query_operation_id != query.execution_id.as_bytes()
                    || statement != subject.statement_sha256
                {
                    return Ok(None);
                }
            }
            let Some(policy) = selected.source_policy()? else {
                return Ok(if selected.exhausted {
                    unavailable()
                } else {
                    None
                });
            };
            if event
                .draft
                .require_policy(request, &policy.frame_provider)
                .is_err()
            {
                return Ok(None);
            }
            event.require_at(applied).map_err(err)?;
            audit(&mut selected, target, &event, query.rule_id, now)?
        }
        Some(_) => return Err(err("expected quality execution index")),
    };
    Ok(Some(QualityResultRead {
        valid_through,
        state: if selected.exhausted {
            QualityResultState::Unavailable
        } else {
            state
        },
    }))
}

fn audit(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    event: &QualityEvent,
    rule_id: u64,
    now: InstantValue,
) -> io::Result<QualityResultState> {
    let Some((cut, committed)) = event.committed else {
        return Ok(QualityResultState::Pending(event.current().index));
    };
    let FrameTransferPhase::Verified {
        start_sha256,
        revision,
    } = &event.phase
    else {
        return Err(err("quality result committed without verified custody"));
    };
    let intent = event.intent(QualityResultAction::Commit(QualityResultProof {
        start_sha256: *start_sha256,
        revision: revision.clone(),
    }));
    let operation = intent.operation_id().map_err(err)?;
    let SqlReceiptLookup::Found(receipt) =
        original_sql_receipt(selected, target, &operation, None)?
    else {
        // Retention or missing recovery evidence is never an absent event.
        return Ok(QualityResultState::Unavailable);
    };
    let SourceOutcome::QualityResult(outcome) = &receipt.outcome else {
        return Err(err("foreign quality result receipt"));
    };
    let intent_sha256 = SourceAuthorityCommand::intent_digest(
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        &operation,
        receipt.absolute_deadline,
        &SourceIntent::QualityResult(Box::new(intent.clone())),
    )
    .map_err(err)?;
    if receipt.applied_revision != cut.index
        || receipt.intent_sha256 != intent_sha256
        || committed > now
        || committed > receipt.absolute_deadline
        || outcome.committed_at != Some(committed)
        || !intent.matches_outcome(outcome)
    {
        return Err(err("quality result differs from original commit"));
    }
    if let Some(gate) = &event.request.write_gate {
        // A permit covers the whole roster. Return only the caller-owned row
        // selected above, after its original immutable commit has been proved.
        let measurement = event
            .request
            .rule_ids
            .binary_search(&rule_id)
            .ok()
            .and_then(|position| gate.measurements.get(position))
            .ok_or_else(|| err("quality write selection has no matching measurement"))?;
        return Ok(QualityResultState::WriteMeasurement {
            rule_revision: event.request.rule_revision,
            committed_revision: cut.index,
            committed_at: committed,
            total_rows: measurement.total_rows,
            failed_rows: measurement.failed_rows,
        });
    }
    Ok(QualityResultState::Committed {
        receipt: Box::new(receipt),
        canonical_object_ref: event.committed_reference().map_err(err)?,
        acceptance_sha256: event.request.acceptance_sha256,
        source_sha256: event.draft.source_sha256,
        rule_revision: event.request.rule_revision,
        rule_ids: event.request.rule_ids.clone(),
    })
}
