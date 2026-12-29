// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{command::InstantValue, source::lineage::*};

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

impl Transition<'_> {
    pub(super) fn lineage_delivery(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &LineageIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        // The mutation gate already compares the source clock and recovery
        // floor. Loading the read-only selector here would compare both twice.
        if selected
            .coordinator_lease(
                intent.certificate_sha256,
                None,
                &cmd.route,
                cmd.observed_at,
                CoordinatorPurpose::NewQuery,
            )?
            .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let row = selected.lineage_stream(&intent.stream)?;
        let before = row.as_ref().map(|(_, r)| r);
        let pending = selected.lineage_count(&intent.stream.namespace)?;
        if selected.exhausted {
            return Err(PlanError::Unavailable);
        }
        let (after, outcome) = advance(row.as_ref(), intent, revision, cmd.observed_at)?;
        let mut changes = Vec::new();
        if before != Some(&after) {
            changes = selected
                .plan_row(before, Some(&after), revision)?
                .ok_or_else(conflict)?;
            let count = pending
                .checked_sub(before.map_or(0, DeliveryRow::pending))
                .and_then(|n| n.checked_add(after.pending()))
                .ok_or(PlanError::Unavailable)?;
            if pending != count {
                let cell = LineageCell::Count(intent.stream.namespace.clone(), count);
                changes.push(Change::Put(
                    cell.key(selected.generation).map_err(err)?,
                    cell.encode(revision).map_err(err)?,
                ));
            }
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::LineageDelivery(outcome),
            },
        })
    }
}

fn advance(
    old: Option<&(u64, DeliveryRow)>,
    i: &LineageIntent,
    rev: u64,
    now: InstantValue,
) -> Result<(DeliveryRow, DeliveryOutcome), PlanError> {
    let mut outcome = DeliveryOutcome {
        action: i.action.kind(),
        event_sha256: i.stream.event(i.terminal).map_err(err)?,
        payload_sha256: i.payload_sha256,
        claim_revision: 0,
        expires_at: None,
    };
    if let DeliveryAction::Append(bytes) = &i.action {
        let fact = Fact {
            original: rev,
            digest: i.payload_sha256,
            pending: Some(bytes.clone()),
        };
        let row = match old {
            None if !i.terminal => DeliveryRow {
                stream: i.stream.clone(),
                start: fact,
                terminal: None,
                claim: None,
            },
            Some((_, r)) => {
                let mut row = r.clone();
                let existing = if i.terminal {
                    row.terminal.as_ref()
                } else {
                    Some(&row.start)
                };
                if let Some(known) = existing {
                    if known.digest != fact.digest {
                        return Err(conflict());
                    }
                } else {
                    row.terminal = Some(fact)
                }
                row
            }
            _ => return Err(conflict()),
        };
        return Ok((row, outcome));
    }
    let (version, r) = old.ok_or_else(conflict)?;
    let mut row = r.clone();
    let (terminal, fact) = r.first().ok_or_else(conflict)?;
    if terminal != i.terminal || fact.digest != i.payload_sha256 {
        return Err(conflict());
    }
    match i.action {
        DeliveryAction::Claim { expected, .. } => {
            if *version != expected || r.claim.as_ref().is_some_and(|v| v.expires > now) {
                return Err(conflict());
            }
            let expires = i.action.expiry(now).map_err(err)?;
            row.claim = Some(Claim {
                actor: i.certificate_sha256,
                enrollment: i.enrollment_revision,
                token: rev,
                expires,
            });
            outcome.claim_revision = rev;
            outcome.expires_at = Some(expires);
        }
        DeliveryAction::Acknowledge(token) | DeliveryAction::Release(token) => {
            let held = row.claim.take().ok_or_else(conflict)?;
            if held.token != token
                || held.actor != i.certificate_sha256
                || held.enrollment != i.enrollment_revision
                || held.expires <= now
            {
                return Err(conflict());
            }
            outcome.claim_revision = token;
            if matches!(i.action, DeliveryAction::Acknowledge(_)) {
                let fact = if terminal {
                    row.terminal.as_mut().ok_or_else(conflict)?
                } else {
                    &mut row.start
                };
                fact.pending = None;
            }
        }
        DeliveryAction::Append(_) => return Err(conflict()),
    }
    Ok((row, outcome))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    fn intent(terminal: bool, action: DeliveryAction) -> LineageIntent {
        LineageIntent {
            certificate_sha256: [3; 32],
            enrollment_revision: 1,
            stream: Stream {
                namespace: "prod".into(),
                query_id: "q".into(),
            },
            terminal,
            payload_sha256: Sha256::digest([u8::from(terminal)]).into(),
            action,
        }
    }
    fn append(terminal: bool) -> LineageIntent {
        intent(terminal, DeliveryAction::Append(vec![u8::from(terminal)]))
    }
    fn time(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn apply(
        old: Option<&(u64, DeliveryRow)>,
        i: LineageIntent,
        v: u64,
        t: i64,
    ) -> (u64, DeliveryRow) {
        let (row, outcome) = advance(old, &i, v, time(t)).ok().unwrap();
        assert!(i.matches_outcome(&outcome));
        let cell = LineageCell::Primary(Box::new(row));
        let (v, LineageCell::Primary(recovered)) =
            LineageCell::decode(&cell.encode(v).unwrap()).unwrap()
        else {
            panic!()
        };
        if let Some(index) = recovered.ready() {
            assert_eq!(
                LineageCell::decode(&index.encode(v).unwrap()).unwrap(),
                (v, index)
            );
        }
        (v, *recovered)
    }
    #[test]
    fn lineage_replay_expiry_ordered_handoff_and_identity_conflicts() {
        assert!(advance(None, &append(true), 2, time(0)).is_err());
        let a = apply(None, append(false), 2, 0);
        let b = apply(
            Some(&a),
            intent(
                false,
                DeliveryAction::Claim {
                    expected: 2,
                    millis: 1000,
                },
            ),
            3,
            0,
        );
        let c = apply(Some(&b), append(true), 4, 0);
        assert_eq!(c.1.pending(), 2);
        assert_eq!(c.1.claim, b.1.claim);
        let claim = intent(
            false,
            DeliveryAction::Claim {
                expected: 4,
                millis: 2000,
            },
        );
        assert!(advance(Some(&c), &claim, 5, time(0)).is_err());
        let ack = intent(false, DeliveryAction::Acknowledge(3));
        assert!(advance(Some(&c), &ack, 5, time(1)).is_err());
        let d = apply(Some(&c), claim, 5, 1);
        assert!(advance(Some(&d), &ack, 6, time(1)).is_err());
        let mut takeover = intent(false, DeliveryAction::Acknowledge(5));
        takeover.enrollment_revision = 2;
        assert!(advance(Some(&d), &takeover, 6, time(1)).is_err());
        let e = apply(
            Some(&d),
            intent(false, DeliveryAction::Acknowledge(5)),
            6,
            1,
        );
        assert!(e.1.first().unwrap().0);
        let f = apply(
            Some(&e),
            intent(
                true,
                DeliveryAction::Claim {
                    expected: 6,
                    millis: 1000,
                },
            ),
            7,
            1,
        );
        let g = apply(Some(&f), intent(true, DeliveryAction::Release(7)), 8, 1);
        assert_eq!(g.1.pending(), 1);
        assert!(g.1.claim.is_none());
        let h = apply(
            Some(&g),
            intent(
                true,
                DeliveryAction::Claim {
                    expected: 8,
                    millis: 1000,
                },
            ),
            9,
            1,
        );
        let j = apply(
            Some(&h),
            intent(true, DeliveryAction::Acknowledge(9)),
            10,
            1,
        );
        assert_eq!(j.1.pending(), 0);
        assert!(j.1.ready().is_none());
        let replay = apply(Some(&j), append(true), 11, 1);
        assert_eq!(replay.1, j.1);
        let mut conflict = append(true);
        conflict.payload_sha256 = [2; 32];
        assert!(advance(Some(&j), &conflict, 11, time(1)).is_err());
    }
}
