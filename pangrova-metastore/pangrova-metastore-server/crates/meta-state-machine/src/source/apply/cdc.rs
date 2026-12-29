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
