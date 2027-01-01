// SPDX-License-Identifier: Apache-2.0
//! Freeze one complete physical source under the current maintenance process.
//! Neither a lease nor a provider discovery may acknowledge durable progress.
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::CoordinatorPurpose,
    execution::owner::LeadershipPurpose,
    source::stream::checkpoint::{Enrollment, Freeze},
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Freeze,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let holder = &intent.holder;
    let Some(ready) = selected.coordinator_owner_purpose(
        intent.certificate,
        intent.enrollment,
        &holder.identity.coordinator_id,
        &holder.identity.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let Some(term) = selected.leadership(
        target,
        LeadershipPurpose::MaintenanceControl,
        intent.term,
        now,
    )?
    else {
        return Ok(None);
    };
    if term.holder != *holder
        || !matches!(selected.acl(AclIdentity::AuthorizationRevision)?,Some(AclCell::AuthorizationRevision(rev)) if rev==intent.revision)
    {
        return Ok(None);
    }
    let identity = &intent.row.identity;
    let actor = &identity.subject;
    let Some(head) = crate::source::stream::head(selected, &actor.tenant, &identity.name)? else {
        return Ok(None);
    };
    if head.suspended
        || head.epoch != intent.epoch
        || head.identity != *identity
        || !read::semantic::visible_catalog(selected, &actor.tenant, &identity.table.catalog)?
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, &actor.tenant, &actor.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    Ok((!selected.exhausted
        && acl.require_active(&actor.principal, &actor.tenant).is_ok()
        && acl
            .require_insert(&actor.principal, &identity.table)
            .is_ok())
    .then_some(ready.min(term.valid_through)))
}

// Older observations, Kafka retention and changes to the installed watermark
// policy cannot replace the initial selection. A membership expansion retains
// every old position, including the source bounds and origin used to select it.
fn extends(previous: &Enrollment, next: &Enrollment) -> bool {
    previous.identity == next.identity
        && previous.provider == next.provider
        && previous.incarnation == next.incarnation
        && (previous.watermark.is_none() || previous.watermark == next.watermark)
        && (next.watermark.is_none() || previous.partitions.len() == next.partitions.len())
        && previous.partitions.iter().all(|p| {
            next.partitions
                .binary_search_by(|q| (&q.topic, q.partition).cmp(&(&p.topic, p.partition)))
                .is_ok_and(|i| next.partitions[i] == *p)
        })
}

impl Transition<'_> {
    pub(super) fn freeze_checkpoint(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Freeze,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let row = &intent.row;
        let key = row.key(selected.generation).map_err(err)?;
        let old = selected.source(key.clone())?;
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let changed = match old {
            None => true,
            Some(SourceCell::StreamCheckpoint(old)) if extends(&old, row) => {
                if old.watermark.is_none() && row.watermark.is_some() {
                    let key = meta_protocol::source::stream::progress_key(
                        selected.generation,
                        &row.identity.checkpoint,
                    )
                    .map_err(err)?;
                    let started = selected.source(key)?.is_some();
                    if selected.exhausted {
                        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
                    }
                    if started {
                        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
                    }
                }
                *old != *row
            }
            Some(SourceCell::StreamCheckpoint(_)) => {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict))
            }
            _ => return Err(err("unexpected stream checkpoint cell").into()),
        };
        let applied_revision = self.applied.index;
        let changes = if changed {
            let value = SourceCell::StreamCheckpoint(Box::new(row.clone()))
                .encode(applied_revision)
                .map_err(err)?;
            vec![Change::Put(key, value)]
        } else {
            vec![]
        };
        let digest = cmd
            .operation_id
            .as_slice()
            .try_into()
            .map_err(|_| err("invalid stream enrollment operation"))?;
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::StreamCheckpoint(digest),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::source::{
        acl::TableIdentity,
        session::SqlOwner,
        stream::{
            checkpoint::{Partition, WatermarkPolicy},
            Identity,
        },
    };
    fn fixture() -> Enrollment {
        Enrollment {
            identity: Identity {
                subject: SqlOwner {
                    tenant: "tenant".into(),
                    principal: "alice".into(),
                },
                table: TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "lake".into(),
                    schema: "sales".into(),
                    table: "orders".into(),
                },
                name: "order_changes".into(),
                checkpoint: [3; 16],
            },
            provider: "kafka".into(),
            incarnation: "cluster/topic-uuid".into(),
            partitions: vec![Partition {
                topic: "orders".into(),
                partition: 0,
                begin: 0,
                end: 200,
                origin: 3,
                next: 0,
            }],
            watermark: Some(WatermarkPolicy {
                policy_id: [5; 16],
                seconds: 90,
                nanos: 123,
            }),
        }
    }
    #[test]
    fn enrollment_retains_every_position_and_never_implies_a_commit() {
        let initial = fixture();
        let mut expanded = initial.clone();
        expanded.partitions.push(Partition {
            partition: 1,
            origin: 2,
            next: 200,
            ..initial.partitions[0].clone()
        });
        assert!(!extends(&initial, &expanded));
        let mut without_policy = initial.clone();
        without_policy.watermark = None;
        expanded.watermark = None;
        assert!(extends(&without_policy, &expanded));
        assert!(!extends(&expanded, &initial));
        let mut changed = initial.clone();
        changed.incarnation.push('2');
        assert!(!extends(&initial, &changed));
        changed = initial.clone();
        changed.identity.checkpoint = [4; 16];
        assert!(!extends(&initial, &changed));
        assert_ne!(initial.key(1).unwrap(), changed.key(1).unwrap());
        changed = initial.clone();
        changed.partitions[0].next += 1;
        assert!(!extends(&initial, &changed));
        changed = initial.clone();
        changed.watermark = None;
        assert!(!extends(&initial, &changed));
        assert!(extends(&changed, &initial));
        changed = initial.clone();
        changed.watermark.as_mut().unwrap().seconds += 1;
        assert!(!extends(&initial, &changed));
        let cell = SourceCell::StreamCheckpoint(Box::new(expanded));
        let raw = cell.encode(8).unwrap();
        assert_eq!(SourceCell::decode(&raw).unwrap(), (8, cell.clone()));
        let key = cell.key(1).unwrap();
        assert!(
            meta_protocol::state::validate_relative_record(false, &key[9..], &raw, 65536, 8)
                .is_ok()
        );
        let other = fixture();
        let mut wrong = other.key(1).unwrap();
        *wrong.last_mut().unwrap() ^= 1;
        assert!(
            meta_protocol::state::validate_relative_record(false, &wrong[9..], &raw, 65536, 8)
                .is_err()
        );
    }
    #[test]
    fn invalid_positions_and_incomplete_observations_cannot_be_enrolled() {
        let mut row = fixture();
        row.partitions.clear();
        assert!(row.validate().is_err());
        let mut row = fixture();
        row.partitions.push(row.partitions[0].clone());
        assert!(row.validate().is_err());
        let mut row = fixture();
        row.partitions[0].next = 5;
        assert!(row.validate().is_err());
        row.watermark = None;
        row.partitions[0].origin = 1;
        assert!(row.validate().is_err());
        row.partitions[0].origin = 2;
        assert!(row.validate().is_err());
        row.partitions[0].origin = 3;
        row.partitions[0].next = 201;
        assert!(row.validate().is_err());
        row.partitions[0].begin = 1;
        row.partitions[0].next = 0;
        assert!(row.validate().is_err());
        let mut row = fixture();
        row.watermark.as_mut().unwrap().nanos = 1_000_000_000;
        assert!(row.validate().is_err());
    }
}
