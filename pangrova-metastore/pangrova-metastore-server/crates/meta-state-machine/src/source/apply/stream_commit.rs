// SPDX-License-Identifier: Apache-2.0
//! Only a successfully planned original journal commit can supply this change.
//! The caller adds it to the catalog CAS and stages the journal pair in that batch.
use super::*;
use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    managed::iceberg::{
        ColumnTags, IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose,
        IcebergWritePermit, ManagedIcebergCatalogIntent,
    },
    source::acl::ReadColumn,
    source::stream::{
        self,
        checkpoint::{self, Enrollment, WatermarkPolicy},
        commit::{Commit, Selection},
        history::{self, Publication, Receipt},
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
) -> Result<Vec<Change>, PlanError> {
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
    let writer = permit.selection(intent).map_err(|_| PlanError::Denied)?;
    let Some(window) = crate::source::journal::cdc::active(
        selected,
        &permit.owner.execution_id,
        &intent.tenant,
        &intent.principal,
        cmd.observed_at,
        Some(&writer),
    )?
    else {
        return Err(PlanError::Denied);
    };
    let proof = commit
        .selection(permit.commit_fingerprint)
        .map_err(|_| PlanError::Denied)?;
    let [interval] = proof.ranges.as_slice() else {
        return Err(PlanError::Denied);
    };
    let run = window.run;
    if run.term != commit.maintenance_term
        || run.stream_epoch != commit.stream_epoch
        || run.checkpoint != proof.checkpoint
        || run.topic != meta_common::digest::sha256(interval.topic.as_bytes())
        || run.partition != interval.partition
        || run.start != interval.start
        || run.end != interval.end
        || run.authorization_revision != permit.authorization_revision
    {
        return Err(PlanError::Denied);
    }
    // Column tags can change without advancing the metadata head or the ACL
    // revision. Reopen the exact signed parent in the same cut as the catalog
    // CAS and offset update, even when the rule roster is empty.
    let target = writer.scope.target;
    let request = IcebergInputRequest {
        tenant: target.tenant.clone(),
        principal: writer.scope.principal,
        authorization_revision: writer.scope.authorization_revision,
        catalog: target.catalog.clone(),
        catalog_incarnation: target.catalog_incarnation,
        catalog_revision: writer.scope.catalog_revision,
        schema: target.schema.clone(),
        table: target.table.clone(),
        table_uuid: Some(target.table_uuid),
        snapshot: None,
        purpose: IcebergReadPurpose::Write,
    };
    request.validate().map_err(|_| PlanError::Denied)?;
    let Some(input) = crate::source::read::select_iceberg_input(
        selected,
        &request,
        cmd.observed_at,
        window.until.min(cmd.absolute_deadline),
        true,
    )? else {
        return Err(PlanError::Denied);
    };
    if selected.exhausted
        || input.valid_through <= cmd.observed_at
        || input.snapshot.head_revision != writer.expected_head_revision
        || input.snapshot.snapshot_id == 0
        || input.provenance != IcebergInputProvenance::SignedMetadata
        || input.policy.members.is_empty()
        || !unrestricted(
            &input.table.column_tags,
            input.policy.row_filter.as_deref(),
            &input.policy.columns,
        )
    {
        return Err(PlanError::Denied);
    }
    let table = meta_protocol::source::acl::TableIdentity {
        tenant: target.tenant,
        catalog: target.catalog,
        schema: target.schema,
        table: target.table,
    };
    append(
        selected,
        Original {
            target: &table,
            principal: &intent.principal,
            query_id: &permit.owner.execution_id,
            table_uuid: target.table_uuid,
            fingerprint: permit.commit_fingerprint,
            commit,
        },
        Publication::Iceberg,
        revision,
    )
}

fn unrestricted(tags: &ColumnTags, filter: Option<&str>, columns: &[ReadColumn]) -> bool {
    !tags.requires_mask()
        && filter.is_none()
        && !columns.is_empty()
        && columns.iter().all(|column| column.readable && column.mask.is_none())
}

/// The format owner supplies an already verified publication and held leadership.
pub(super) struct Original<'a> {
    pub target: &'a meta_protocol::source::acl::TableIdentity,
    pub principal: &'a str,
    pub query_id: &'a str,
    pub table_uuid: [u8; 16],
    pub fingerprint: [u8; 32],
    pub commit: &'a Commit,
}
pub(super) fn append(
    selected: &mut Selected<'_, '_>,
    original: Original<'_>,
    publication: Publication,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let Original {
        target,
        principal,
        query_id,
        table_uuid,
        fingerprint,
        commit,
    } = original;
    let proof = commit
        .selection(fingerprint)
        .map_err(|_| PlanError::Denied)?;
    let Some(head) = crate::source::stream::head(selected, &target.tenant, &proof.stream)? else {
        return Err(conflict());
    };
    let identity = &head.identity;
    if head.suspended
        || head.epoch != commit.stream_epoch
        || identity.subject.principal != principal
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
    if let Some(p) = &previous {
        let prior = stream::receipt_key(g, &proof.checkpoint, p.ordinal).map_err(err)?;
        if !matches!(selected.source(prior)?,Some(SourceCell::Stream(row)) if matches!(row.as_ref(), Cell::Receipt(r) if r.belongs(&enrollment,p) && std::mem::discriminant(&r.publication)==std::mem::discriminant(&publication)))
        {
            return Err(conflict());
        }
    }
    let mut next = advance(
        &enrollment,
        previous,
        &proof,
        table_uuid,
        fingerprint,
        revision,
    )
    .ok_or_else(conflict)?;
    let position = history::Position {
        checkpoint: proof.checkpoint,
        ordinal: next.ordinal,
        query_id: query_id.to_owned(),
    };
    let receipt = Receipt {
        position: position.clone(),
        applied: revision,
        table_uuid,
        fingerprint,
        commit: commit.clone(),
        previous_event: next.last_event,
        publication,
    };
    next.last_event = receipt.latest_event();
    let mut changes = Vec::with_capacity(3);
    for cell in [Cell::Position(position), Cell::Receipt(Box::new(receipt))] {
        let immutable = cell.key(g).map_err(err)?;
        if selected.source(immutable.clone())?.is_some() {
            return Err(conflict());
        }
        let raw = SourceCell::Stream(Box::new(cell))
            .encode(revision)
            .map_err(|_| PlanError::Denied)?;
        changes.push(Change::Put(immutable, raw));
    }
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let raw = SourceCell::Stream(Box::new(Cell::Progress(Box::new(next))))
        .encode(revision)
        .map_err(err)?;
    changes.push(Change::Put(key, raw));
    Ok(changes)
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
        ordinal: 0,
        last_event: None,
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
    progress.ordinal = progress.ordinal.checked_add(1)?;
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
    #[test]
    fn iceberg_cdc_rechecks_current_column_policy_even_when_the_head_is_unchanged() {
        use meta_protocol::managed::iceberg::ColumnTagChange;
        let mut columns = [ReadColumn {
            field_id: 1,
            name: "email".into(),
            readable: true,
            mask: None,
        }];
        let tags = ColumnTags::default();
        let change = ColumnTagChange {
            authorization_revision: 3,
            expected_tag_revision: tags.revision,
            field_id: 1,
            column: "email".into(),
            key: "pii_type".into(),
            value: Some("PII_EMAIL".into()),
        };
        assert!(unrestricted(&tags, None, &columns));
        let protected = tags.changed(&change).unwrap();
        assert!(!unrestricted(&protected, None, &columns));
        assert!(!unrestricted(&tags, Some("id > 7"), &columns));
        assert!(!unrestricted(&tags, None, &[]));
        columns[0].mask = Some("NULL".into());
        assert!(!unrestricted(&tags, None, &columns));
        columns[0].mask = None;
        columns[0].readable = false;
        assert!(!unrestricted(&tags, None, &columns));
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
                decoded: 2,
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
        assert_eq!(first.ordinal, 1);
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
        assert_eq!(second.ordinal, 2);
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
    fn a_gap_in_the_second_partition_cannot_publish_the_first_or_its_watermark() {
        let (initial, mut proof) = sample();
        let first = advance(&initial, None, &proof, [6; 16], [4; 32], 12).unwrap();
        let persisted = SourceCell::Stream(Box::new(Cell::Progress(Box::new(first))));
        let bytes = persisted.encode(12).unwrap();
        let reopen = || {
            let (revision, SourceCell::Stream(cell)) = SourceCell::decode(&bytes).unwrap() else {
                panic!("missing stream progress");
            };
            assert_eq!(revision, 12);
            let Cell::Progress(row) = *cell else {
                panic!("wrong stream cell");
            };
            *row
        };
        proof.ranges[0].start = 5;
        proof.ranges[0].end = 10;
        proof.ranges.push(Interval {
            topic: "orders".into(),
            partition: 1,
            start: 1,
            end: 6,
            decoded: 2,
            missing: false,
            times: Some((at(15), at(25))),
        });
        assert!(advance(&initial, Some(reopen()), &proof, [6; 16], [5; 32], 13).is_none());
        let original = reopen();
        assert_eq!(original.points[0].next, 5);
        assert_eq!(original.points[1].next, 0);
        assert_eq!(original.ordinal, 1);
        assert!(original.frontier.is_none());
        proof.ranges[1].start = 0;
        let next = advance(&initial, Some(original), &proof, [6; 16], [5; 32], 13).unwrap();
        assert_eq!(next.points[0].next, 10);
        assert_eq!(next.points[1].next, 6);
        assert_eq!(next.ordinal, 2);
        assert!(next.frontier.is_some());
        assert!(advance(&initial, Some(next.clone()), &proof, [6; 16], [5; 32], 14).is_none());
        assert!(advance(&initial, Some(next), &proof, [6; 16], [7; 32], 14).is_none());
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
