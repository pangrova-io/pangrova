// SPDX-License-Identifier: Apache-2.0
//! One real scheduling term and the rule's committed source rows in the same group.
use super::*;

pub(super) struct Discovery<'a> {
    pub db: &'a GroupDb,
    pub route: &'a MetaScopeRoute,
    pub member: MembershipLimits,
    pub limits: ApplyLimits,
}

impl Discovery<'_> {
    fn read(
        &self,
        f: &QualifiedExecutionFixture,
        query: &QualityScheduleQuery,
        at: i64,
        limits: ApplyLimits,
    ) -> Option<QualityScheduleRead> {
        let db = self.db;
        let transport =
            transport_for_fixture(db, f, RootActorRole::Coordinator, self.route, f.certificate);
        let applied =
            PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let membership = PersistedStoredMembership::decode(
            &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            self.member,
        )
        .unwrap();
        meta_state_machine::source::read_scheduled_quality_rules(
            &db.read_view().unwrap(),
            generation(db),
            applied,
            self.route,
            query,
            &transport,
            time(&f.root, at),
            membership,
            limits,
        )
        .unwrap()
    }

    async fn term(
        &self,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        op: &[u8],
        action: ExecutionAction,
    ) -> owner::LeadershipTerm {
        let result = f.operation(self.db, sm, op, "", action, 5, 40).await;
        let TypedResponse::ExecutionOwner(receipt) = result else {
            panic!("maintenance command failed: {result:?}")
        };
        let ExecutionOwnerOutcome::Leadership { term } = receipt.outcome else {
            panic!("missing maintenance receipt")
        };
        term
    }

    pub(super) async fn acquire(
        &self,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        scope: &QualityScope,
        rule: &QualityRule,
    ) -> QualityScheduleQuery {
        let mut query = QualityScheduleQuery {
            holder: f.coordinator.clone(),
            epoch: 1,
            after: 0,
            through: None,
            limit: 0,
        };
        assert!(self.read(f, &query, 5, self.limits).is_none());
        let grant = self
            .term(
                sm,
                f,
                b"discover",
                ExecutionAction::AcquireLeadership {
                    purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
                    lease_millis: 12_000,
                },
            )
            .await;
        query.epoch = grant.epoch;
        let high = self.read(f, &query, 5, self.limits).unwrap();
        assert!(high.rows.is_empty() && high.observed_ids.is_empty());
        assert_eq!(high.last_visited, 0);
        assert_eq!(high.horizon, grant.epoch as u64);
        assert!(high.valid_through <= grant.expires_at);
        assert_eq!(high.authorization_revision, scope.authorization_revision);
        query.through = Some(high.horizon);
        query.limit = 2;
        let visible = self.read(f, &query, 5, self.limits).unwrap();
        assert_eq!(visible.last_visited, high.horizon);
        assert_eq!(visible.observed_ids, [rule.owner.rule_id]);
        assert_eq!(
            visible.rows,
            [QualityScheduledRule {
                target: scope.target.clone(),
                catalog_revision: scope.catalog_revision,
                rule: rule.clone(),
            }]
        );
        for bad in 0..6 {
            let mut other = query.clone();
            match bad {
                0 => other.holder.token += 1,
                1 => other.holder.generation += 1,
                2 => other.holder.identity.incarnation.push('x'),
                3 => other.holder.identity.coordinator_id.push('x'),
                4 => other.epoch += 1,
                _ => other.through = Some(high.horizon + 1),
            }
            assert!(self.read(f, &other, 5, self.limits).is_none());
        }
        assert!(self.read(f, &query, 4, self.limits).is_none());
        assert!(self.read(f, &query, 17, self.limits).is_none());
        assert!(self
            .read(
                f,
                &query,
                5,
                ApplyLimits {
                    scan_records: 1,
                    ..self.limits
                }
            )
            .is_none());
        assert!(self
            .read(
                f,
                &query,
                5,
                ApplyLimits {
                    scan_bytes: 1,
                    ..self.limits
                }
            )
            .is_none());
        let end = QualityScheduleQuery {
            after: rule.owner.rule_id,
            ..query.clone()
        };
        let empty = self.read(f, &end, 5, self.limits).unwrap();
        assert_eq!(empty.last_visited, high.horizon);
        assert!(empty.rows.is_empty() && empty.observed_ids.is_empty());
        query
    }

    pub(super) async fn takeover(
        &self,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        mut query: QualityScheduleQuery,
    ) -> QualityScheduleQuery {
        assert_eq!(self.read(f, &query, 5, self.limits).unwrap().rows.len(), 1);
        self.term(
            sm,
            f,
            b"release-discovery",
            ExecutionAction::ReleaseLeadership {
                purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
                epoch: query.epoch,
            },
        )
        .await;
        assert!(self.read(f, &query, 5, self.limits).is_none());
        let next = self
            .term(
                sm,
                f,
                b"new-discovery",
                ExecutionAction::AcquireLeadership {
                    purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
                    lease_millis: 12_000,
                },
            )
            .await;
        assert!(self.read(f, &query, 5, self.limits).is_none());
        query.epoch = next.epoch;
        query.through = Some(next.epoch as u64);
        assert_eq!(self.read(f, &query, 5, self.limits).unwrap().rows.len(), 1);
        query
    }

    pub(super) fn removed(&self, f: &QualifiedExecutionFixture, query: &QualityScheduleQuery) {
        let page = self.read(f, query, 5, self.limits).unwrap();
        assert!(page.rows.is_empty() && page.observed_ids.is_empty());
        assert_eq!(page.last_visited, query.through.unwrap());
    }
}
