// SPDX-License-Identifier: Apache-2.0
//! Only a successfully planned original journal commit can supply this change.
//! The caller adds it to the catalog CAS and stages the journal pair in that batch.
use super::*;
use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    managed::iceberg::{IcebergWritePermit, ManagedIcebergCatalogIntent},
    source::stream::{
        self,
        checkpoint::{self, Enrollment, WatermarkPolicy},
        commit::{Commit, Selection},
        progress::{Point, Progress},
        Cell,
    },
};
fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    cmd: &SourceAuthorityCommand,
    intent: &ManagedIcebergCatalogIntent,
    permit: &IcebergWritePermit,
    commit: &Commit,
    revision: u64,
) -> Result<Change, PlanError> {
    let Some(term) = selected.leadership(
        &cmd.route,
        LeadershipPurpose::MaintenanceControl,
        commit.maintenance_term,
        cmd.observed_at,
    )?
    else {
        return Err(PlanError::Denied);
    };
    if term.holder.identity.coordinator_id != permit.owner.owner_id
        || term.holder.identity.incarnation != permit.owner.owner_incarnation
    {
        return Err(PlanError::Denied);
    }
    let proof = commit
        .selection(permit.commit_fingerprint)
        .map_err(|_| PlanError::Denied)?;
    let target = permit
        .selection(intent)
        .map_err(|_| PlanError::Denied)?
        .scope
        .target;
    let Some(head) = crate::source::stream::head(selected, &target.tenant, &proof.stream)? else {
        return Err(conflict());
    };
    let identity = &head.identity;
    if head.suspended
        || head.epoch != commit.stream_epoch
        || identity.subject.principal != intent.principal
        || identity.checkpoint != proof.checkpoint
        || identity.table.catalog != target.catalog
        || identity.table.schema != target.schema
        || identity.table.table != target.table
    {
        return Err(PlanError::Denied);
    }
    let g = selected.generation;
    let Some(SourceCell::StreamCheckpoint(enrollment)) =
        selected.source(checkpoint::key(g, &proof.checkpoint).map_err(err)?)?
    else {
        return Err(conflict());
    };
    if enrollment.identity != *identity {
        return Err(conflict());
    }
    let key = stream::progress_key(g, &proof.checkpoint).map_err(err)?;
    let previous = match selected.source(key.clone())? {
        None => None,
        Some(SourceCell::Stream(cell)) => match *cell {
            Cell::Progress(p) if p.matches_enrollment(&enrollment) => Some(*p),
            _ => return Err(conflict()),
        },
        _ => return Err(conflict()),
    };
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let next = advance(
        &enrollment,
        previous,
        &proof,
        target.table_uuid,
        permit.commit_fingerprint,
        revision,
    )
    .ok_or_else(conflict)?;
    let raw = SourceCell::Stream(Box::new(Cell::Progress(Box::new(next))))
        .encode(revision)
        .map_err(err)?;
    Ok(Change::Put(key, raw))
}

fn subtract(time: InstantValue, bound: &WatermarkPolicy) -> Option<InstantValue> {
    let borrow = time.nano < bound.nanos;
    let epoch_second = time
        .epoch_second
        .checked_sub(i64::try_from(bound.seconds).ok()?)?
        .checked_sub(i64::from(borrow))?;
    let nano = time.nano + if borrow { 1_000_000_000 } else { 0 } - bound.nanos;
    let value = InstantValue { epoch_second, nano };
    value.validate().ok()?;
    Some(value)
}

fn policy_matches(initial: &Enrollment, proof: &Selection) -> bool {
    initial.watermark.is_some()
        && initial.watermark == proof.policy
        && initial.partitions.len() == proof.inventory.len()
        && initial
            .partitions
            .iter()
            .zip(&proof.inventory)
            .all(|(p, (name, n, _, _))| *name == p.topic && *n == p.partition)
        && proof.ranges.iter().all(|range| {
            proof.inventory.iter().any(|(name, n, begin, end)| {
                *name == range.topic
                    && *n == range.partition
                    && *begin <= range.start
                    && range.end <= *end
            })
        })
}

fn advance(
    initial: &Enrollment,
    existing: Option<Progress>,
    proof: &Selection,
    table_uuid: [u8; 16],
    fingerprint: [u8; 32],
    applied: u64,
) -> Option<Progress> {
    if initial.provider != proof.provider
        || initial.incarnation != proof.incarnation
        || initial.identity.checkpoint != proof.checkpoint
        || initial.identity.name != proof.stream
        || proof.ranges.is_empty()
    {
        return None;
    }
    let mut progress = existing.unwrap_or_else(|| Progress {
        identity: initial.identity.clone(),
        table_uuid,
        fingerprint: [0; 32],
        applied: 0,
        points: Vec::new(),
        blocked: false,
        frontier: None,
    });
    if progress.identity != initial.identity
        || progress.applied >= applied
        || progress.fingerprint == fingerprint
        || progress.table_uuid != table_uuid
    {
        return None;
    }
    let mut points = Vec::new();
    let mut previous = std::mem::take(&mut progress.points).into_iter().peekable();
    for initial in &initial.partitions {
        if previous
            .peek()
            .is_some_and(|p| p.topic == initial.topic && p.partition == initial.partition)
        {
            let point = previous.next()?;
            if point.next < initial.next {
                return None;
            }
            points.push(point);
        } else {
            points.push(Point {
                topic: initial.topic.clone(),
                partition: initial.partition,
                next: initial.next,
                maximum: None,
            });
        }
    }
    if previous.next().is_some() {
        return None;
    }
    progress.blocked |= !policy_matches(initial, proof);
    for interval in &proof.ranges {
        let index = points
            .binary_search_by(|p| {
                (&p.topic, p.partition).cmp(&(&interval.topic, interval.partition))
            })
            .ok()?;
        let point = &mut points[index];
        if point.next != interval.start || interval.end <= interval.start {
            return None;
        }
        point.next = interval.end;
        progress.blocked |= interval.missing;
        if let Some((first, last)) = interval.times {
            progress.blocked |= progress.frontier.is_some_and(|floor| first < floor);
            point.maximum = point.maximum.max(Some(last));
        }
    }
    if !progress.blocked {
        if let Some(minimum) = points.iter().map(|p| p.maximum).min().flatten() {
            if let Some(next) = subtract(minimum, initial.watermark.as_ref()?) {
                progress.frontier = Some(next);
            } else {
                progress.blocked = true;
            }
        }
    }
    progress.points = points;
    progress.applied = applied;
    progress.fingerprint = fingerprint;
    Some(progress)
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::source::{
        acl::TableIdentity,
        session::SqlOwner,
        stream::{checkpoint::Partition, commit::Interval, Identity},
    };
    fn at(second: i64) -> InstantValue {
        InstantValue {
            epoch_second: second,
            nano: 0,
        }
    }
    fn sample() -> (Enrollment, Selection) {
        let initial = Enrollment {
            identity: Identity {
                subject: SqlOwner {
                    tenant: "t".into(),
                    principal: "alice".into(),
                },
                table: TableIdentity {
                    tenant: "t".into(),
                    catalog: "lake".into(),
                    schema: "sales".into(),
                    table: "orders".into(),
                },
                name: "orders".into(),
                checkpoint: [1; 16],
            },
            provider: "kafka".into(),
            incarnation: "cluster/topic".into(),
            partitions: (0..2)
                .map(|partition| Partition {
                    topic: "orders".into(),
                    partition,
                    begin: 0,
                    end: 20,
                    origin: 1,
                    next: 0,
                })
                .collect(),
            watermark: Some(WatermarkPolicy {
                policy_id: [9; 16],
                seconds: 3,
                nanos: 20,
            }),
        };
        let proof = Selection {
            stream: "orders".into(),
            checkpoint: [1; 16],
            provider: "kafka".into(),
            incarnation: "cluster/topic".into(),
            ranges: vec![Interval {
                topic: "orders".into(),
                partition: 0,
                start: 0,
                end: 5,
                missing: false,
                times: Some((at(20), at(30))),
            }],
            policy: initial.watermark.clone(),
            inventory: vec![("orders".into(), 0, 0, 20), ("orders".into(), 1, 0, 20)],
        };
        (initial, proof)
    }
    #[test]
    fn cdc_commit_only_contiguous_originals_advance_the_complete_vector() {
        let (initial, mut proof) = sample();
        let first = advance(&initial, None, &proof, [6; 16], [4; 32], 12).unwrap();
        assert!(first.frontier.is_none());
        assert_eq!(first.points[1].next, 0);
        assert!(advance(&initial, Some(first.clone()), &proof, [6; 16], [5; 32], 13).is_none());
        proof.ranges[0].partition = 1;
        assert!(advance(&initial, Some(first.clone()), &proof, [7; 16], [5; 32], 13).is_none());
        proof.ranges[0].start = 1;
        assert!(advance(&initial, Some(first.clone()), &proof, [6; 16], [5; 32], 13).is_none());
        proof.ranges[0].start = 0;
        proof.ranges[0].times = Some((at(17), at(25)));
        let second = advance(&initial, Some(first), &proof, [6; 16], [5; 32], 13).unwrap();
        assert_eq!(
            second.frontier,
            Some(InstantValue {
                epoch_second: 21,
                nano: 999_999_980
            })
        );
        assert!(!second.blocked);
        assert!(second.matches_enrollment(&initial));
        let mut broken = second.clone();
        broken.points[1].maximum = None;
        assert!(!broken.matches_enrollment(&initial));
        broken.points.pop();
        assert!(!broken.matches_enrollment(&initial));
        broken.points[0].partition = 2;
        assert!(!broken.matches_enrollment(&initial));
        let cell = SourceCell::Stream(Box::new(Cell::Progress(Box::new(second.clone()))));
        let raw = cell.encode(13).unwrap();
        assert_eq!(SourceCell::decode(&raw).unwrap(), (13, cell.clone()));
        let key = cell.key(1).unwrap();
        assert!(
            meta_protocol::state::validate_relative_record(false, &key[9..], &raw, 65536, 13)
                .is_ok()
        );
        proof.ranges[0].start = 5;
        proof.ranges[0].end = 8;
        let late = advance(&initial, Some(second.clone()), &proof, [6; 16], [7; 32], 14).unwrap();
        assert!(late.blocked);
        assert_eq!(late.frontier, second.frontier);
        assert_eq!(late.points[1].next, 8);
    }
    #[test]
    fn cdc_commit_changed_source_is_denied_and_unproved_time_never_qualifies() {
        let (initial, mut proof) = sample();
        proof.incarnation.push('2');
        assert!(advance(&initial, None, &proof, [6; 16], [4; 32], 12).is_none());
        proof.incarnation.pop();
        proof.ranges[0].missing = true;
        assert!(
            advance(&initial, None, &proof, [6; 16], [4; 32], 12)
                .unwrap()
                .blocked
        );
        proof.ranges[0].missing = false;
        proof.inventory.remove(0);
        assert!(
            advance(&initial, None, &proof, [6; 16], [4; 32], 12)
                .unwrap()
                .blocked
        );
    }
}
