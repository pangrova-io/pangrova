// SPDX-License-Identifier: Apache-2.0
//! The same current consumer and Ready Coordinator must own every heartbeat.
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::CoordinatorPurpose,
    source::cdc::{self, Intent, Lease, Outcome},
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some(expiry) = selected.coordinator_owner_purpose(
        intent.certificate,
        intent.enrollment,
        &intent.coordinator,
        &intent.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let active = active_tenant_member(selected, &intent.owner.tenant, &intent.owner.principal)?;
    Ok((active && !selected.exhausted).then_some(expiry))
}

/// The caller authenticates the current Coordinator and selects the original
/// operation receipt on this same view. A takeover may change the transport
/// identity, but cannot change the consumer or the time of the original action.
pub fn matches_cdc_receipt(
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    intent: &Intent,
    receipt: &SourceAuthorityReceipt,
) -> io::Result<bool> {
    let SourceOutcome::Cdc(outcome) = &receipt.outcome else {
        return Ok(false);
    };
    if outcome.stream_id != intent.owner.stream_id
        || outcome.registered != intent.registration.is_some()
        || outcome.observed.validate_micros().is_err()
        || receipt.absolute_deadline.validate().is_err()
        || outcome.observed >= receipt.absolute_deadline
        || receipt.applied_revision == 0
        || receipt.applied_revision > applied
    {
        return Ok(false);
    }
    let key = cdc::key(generation, &intent.owner.stream_id).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(false);
    };
    let (revision, SourceCell::Cdc(row)) = SourceCell::decode(&raw).map_err(err)? else {
        return Err(err("unexpected CDC consumer row"));
    };
    if row.owner != intent.owner
        || revision < receipt.applied_revision
        || revision > applied
        || row.created > outcome.observed
        || row.renewed < outcome.observed
        || revision == receipt.applied_revision && row.renewed != outcome.observed
    {
        return Ok(false);
    }
    // A subsequent heartbeat may advance the row. Report the time in the
    // selected receipt, never the later renewal or a newly computed expiry.
    Ok(match &intent.registration {
        Some(parameters) => row.created == outcome.observed && row.registration == *parameters,
        None => true,
    })
}

fn transition(current: Option<Lease>, i: &Intent, now: InstantValue) -> Result<Lease, PlanError> {
    match (&i.registration, current) {
        (Some(registration), None) => Ok(Lease {
            owner: i.owner.clone(),
            registration: registration.clone(),
            created: now,
            renewed: now,
        }),
        (None, Some(mut row))
            if row.owner == i.owner
                && now >= row.renewed
                && now < row.expires().map_err(err)? =>
        {
            row.renewed = now;
            Ok(row)
        }
        (Some(_), Some(row)) if row.owner == i.owner => {
            Err(PlanError::Rejected(SourceAuthorityRejection::Conflict))
        }
        _ => Err(PlanError::Denied),
    }
}

impl Transition<'_> {
    pub(super) fn cdc(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let now = cmd.observed_at;
        if authorize(selected, i, &cmd.route, now)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(receipt) = self.admit(selected)? {
            if receipt.operation_id != cmd.operation_id
                || receipt.intent_sha256 != cmd.intent_sha256
                || receipt.absolute_deadline != cmd.absolute_deadline
                || cmd.intent.require_outcome(&receipt.outcome).is_err()
            {
                return Err(PlanError::Denied);
            }
            return Ok(Mutation {
                changes: vec![],
                receipt,
                entered_now: false,
            });
        }
        let stream_id = i.owner.stream_id;
        let key = cdc::key(selected.generation, &stream_id).map_err(err)?;
        let current = match selected.source(key.clone())? {
            Some(SourceCell::Cdc(lease)) => Some(*lease),
            None => None,
            _ => return Err(err("unexpected CDC consumer row").into()),
        };
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let row = transition(current, i, now)?;
        let applied_revision = self.applied.index;
        let value = SourceCell::Cdc(Box::new(row))
            .encode(applied_revision)
            .map_err(err)?;
        let receipt = SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            absolute_deadline: cmd.absolute_deadline,
            applied_revision,
            outcome: SourceOutcome::Cdc(Outcome {
                stream_id,
                registered: i.registration.is_some(),
                observed: now,
            }),
        };
        Ok(Mutation {
            changes: vec![Change::Put(key, value)],
            receipt,
            entered_now: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::source::cdc::{Consumer, Registration};
    fn intent() -> Intent {
        Intent {
            certificate: [3; 32],
            enrollment: 1,
            coordinator: "c".into(),
            incarnation: "i".into(),
            owner: Consumer {
                tenant: "tenant".into(),
                principal: "alice".into(),
                stream_id: [7; 16],
            },
            registration: Some(Registration {
                consumer: "reader".into(),
                concurrent: 4,
                pending_bytes: 65536,
            }),
        }
    }
    fn at(second: i64) -> InstantValue {
        InstantValue {
            epoch_second: second,
            nano: 0,
        }
    }
    #[test]
    fn cdc_status_checks_the_original_action_and_owner_after_takeover_and_renewal() {
        use crate::source::tests::source_test_db;
        use meta_storage::CommitOutcome;
        let (path, db, limits) = source_test_db("cdc-receipt");
        let mut register = intent();
        let mut heartbeat = register.clone();
        heartbeat.registration = None;
        let receipt = |request: &Intent, revision: u64, observed: i64| {
            let operation_id = vec![revision as u8; 32];
            let absolute_deadline = at(observed + 1);
            let intent_sha256 = SourceAuthorityCommand::intent_digest(
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &operation_id,
                absolute_deadline,
                &SourceIntent::Cdc(Box::new(request.clone())),
            ).unwrap();
            SourceAuthorityReceipt {
                operation_id,
                intent_sha256,
                absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::Cdc(Outcome {
                    stream_id: request.owner.stream_id,
                    registered: request.registration.is_some(),
                    observed: at(observed),
                }),
            }
        };
        let first = receipt(&register, 2, 10);
        let original = receipt(&heartbeat, 4, 20);
        let check = |current: &Intent, receipt: &SourceAuthorityReceipt, applied| {
            matches_cdc_receipt(&db.read_view().unwrap(), 1, applied, current, receipt).unwrap()
        };
        assert!(!check(&register, &first, 2));
        let row = transition(None, &register, at(10)).ok().unwrap();
        let row = transition(Some(row), &heartbeat, at(20)).ok().unwrap();
        let row = transition(Some(row), &heartbeat, at(30)).ok().unwrap();
        let cell = SourceCell::Cdc(Box::new(row));
        let mut batch = AtomicBatch::new(limits);
        batch.put(Family::State, &cell.key(1).unwrap(), &cell.encode(6).unwrap()).unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);

        register.coordinator = "successor".into();
        register.incarnation = "another-process".into();
        register.certificate = [4; 32];
        assert!(check(&register, &first, 6));
        assert!(check(&heartbeat, &original, 6));
        assert!(check(&heartbeat, &receipt(&heartbeat, 6, 30), 6));
        assert!(!check(&heartbeat, &first, 6));
        assert!(!check(&heartbeat, &original, 5));
        assert!(!check(&heartbeat, &receipt(&heartbeat, 7, 30), 7));
        assert!(!check(&heartbeat, &receipt(&heartbeat, 6, 20), 6));
        assert!(!check(&heartbeat, &receipt(&heartbeat, 4, 9), 6));
        assert!(!check(&heartbeat, &receipt(&heartbeat, 4, 31), 6));
        assert!(!check(&register, &receipt(&register, 2, 11), 6));
        let mut late = original.clone();
        late.absolute_deadline = at(20);
        assert!(!check(&heartbeat, &late, 6));
        register.registration.as_mut().unwrap().pending_bytes += 1;
        assert!(!check(&register, &first, 6));
        let mut wrong = heartbeat.clone();
        wrong.owner.tenant = "another".into();
        assert!(!check(&wrong, &original, 6));
        wrong = heartbeat.clone();
        wrong.owner.principal = "bob".into();
        assert!(!check(&wrong, &original, 6));
        heartbeat.owner.stream_id = [8; 16];
        assert!(!check(&heartbeat, &original, 6));
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn cdc_registration_and_heartbeat_keep_one_exact_owner_until_exclusive_expiry() {
        let mut i = intent();
        let row = transition(None, &i, at(1)).ok().unwrap();
        assert!(transition(Some(row.clone()), &i, at(5)).is_err());
        i.registration = None;
        assert!(transition(None, &i, at(5)).is_err());
        assert!(transition(Some(row.clone()), &i, at(0)).is_err());
        assert!(transition(Some(row.clone()), &i, at(91)).is_err());
        for wrong in [
            Consumer {
                tenant: "other".into(),
                ..i.owner.clone()
            },
            Consumer {
                principal: "eve".into(),
                ..i.owner.clone()
            },
            Consumer {
                stream_id: [8; 16],
                ..i.owner.clone()
            },
        ] {
            assert!(transition(
                Some(row.clone()),
                &Intent {
                    owner: wrong,
                    ..i.clone()
                },
                at(2)
            )
            .is_err());
        }
        let refreshed = transition(Some(row.clone()), &i, at(90)).ok().unwrap();
        assert_eq!(refreshed.registration, row.registration);
        assert_eq!(refreshed.created, at(1));
        assert_eq!(refreshed.expires().unwrap(), at(180));
        let cell = SourceCell::Cdc(Box::new(refreshed));
        let raw = cell.encode(9).unwrap();
        assert_eq!(SourceCell::decode(&raw).unwrap(), (9, cell.clone()));
        let k = cell.key(1).unwrap();
        assert!(
            meta_protocol::state::validate_relative_record(false, &k[9..], &raw, 32768, 9).is_ok()
        );
        assert!(
            meta_protocol::state::validate_relative_record(true, &k[9..], &raw, 32768, 9).is_err()
        );
    }

    #[test]
    fn consumer_leases_cannot_overwrite_a_peer_or_reuse_an_expired_identity() {
        let first = intent();
        let mut second = first.clone();
        second.owner.stream_id = [8; 16];
        let mut rows = std::collections::BTreeMap::new();
        for request in [&first, &second] {
            let key = cdc::key(1, &request.owner.stream_id).unwrap();
            assert!(!rows.contains_key(&key));
            let row = transition(None, request, at(1)).ok().unwrap();
            assert_eq!(row.registration, *request.registration.as_ref().unwrap());
            assert_eq!(row.owner, request.owner);
            let raw = SourceCell::Cdc(Box::new(row)).encode(9).unwrap();
            assert!(rows.insert(key, raw).is_none());
        }
        assert_eq!(rows.len(), 2);
        let key = cdc::key(1, &first.owner.stream_id).unwrap();
        let (_, SourceCell::Cdc(row)) = SourceCell::decode(&rows[&key]).unwrap() else {
            panic!("unexpected consumer cell");
        };
        let mut replacement = first.clone();
        replacement.registration.as_mut().unwrap().concurrent += 1;
        assert!(transition(Some(*row.clone()), &replacement, at(3)).is_err());
        assert!(transition(Some(*row.clone()), &replacement, at(91)).is_err());
        let mut missing_tenant = *row;
        missing_tenant.owner.tenant.clear();
        assert!(SourceCell::Cdc(Box::new(missing_tenant))
            .encode(10)
            .is_err());
    }
}
