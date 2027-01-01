// SPDX-License-Identifier: Apache-2.0
//! A private SDK upload owns the execution, root and UUID before the first PUT.
//! Only a verified immutable version can replace those claims with catalog rows.
use super::{
    refresh::{active, authorize_seed, conflict, prepare, put},
    *,
};
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::ManagedIcebergTable,
    object::transfer::{OriginalAction, OriginalTransferCuts},
    source::{
        input::FrameTransferPhase as Phase,
        materialization::{
            refresh_key, seed_key, seed_root_key, seed_uuid_key, MaterializationCell as Cell,
            Outcome, Refresh, Seed, SeedIntent, SeedSlot,
        },
    },
};

pub(in crate::source) fn unclaimed(
    selected: &mut Selected<'_, '_>,
    table: &ManagedIcebergTable,
) -> io::Result<bool> {
    let g = selected.generation;
    for key in [
        seed_root_key(g, &table.location),
        seed_uuid_key(g, &table.table_uuid),
    ] {
        if selected.table_cell::<Cell>(key.map_err(err)?)?.is_some() {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

fn original(selected: &mut Selected<'_, '_>, seed: &Seed) -> io::Result<Option<Box<SeedSlot>>> {
    let g = selected.generation;
    let key = seed_key(g, &seed.request.owner.execution_id).map_err(err)?;
    let Some((revision, Cell::Seed(slot))) = selected.table_cell(key)? else {
        return Ok(None);
    };
    if slot.seed != *seed {
        return Ok(None);
    }
    let last = slot
        .cuts
        .verified_cut()
        .or(slot.cuts.ack_cut())
        .or(slot.cuts.start_cut())
        .unwrap_or(slot.reserved);
    if last.index != revision
        || slot
            .cuts
            .require_reservation(slot.reserved, selected.applied)
            .is_err()
    {
        return Err(err("materialization seed cut differs from stored revision"));
    }
    for claim in seed.claims() {
        let key = claim.key(g).map_err(err)?;
        if selected.table_cell(key)? != Some((slot.reserved.index, Cell::SeedClaim(claim))) {
            return Ok(None);
        }
    }
    Ok(Some(slot))
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &SeedIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    // The common transport gate already authenticated the exact Coordinator
    // certificate, enrollment revision and process. Late custody cannot issue
    // a new START, verify new bytes or freeze a generation after lease expiry.
    if let OriginalAction::Ack(proof) = &intent.action {
        let Some(slot) = original(selected, &intent.seed)? else {
            return Ok(None);
        };
        let matches = match &slot.phase {
            Phase::Started { start_sha256 } => *start_sha256 == proof.start_sha256,
            Phase::Acknowledged {
                start_sha256,
                revision,
            }
            | Phase::Verified {
                start_sha256,
                revision,
            } => *start_sha256 == proof.start_sha256 && *revision == proof.revision,
            Phase::Reserved => false,
        };
        return Ok(
            (matches && !selected.exhausted).then_some(SourceAuthorization { expires_at: None })
        );
    }
    if matches!(intent.action, OriginalAction::Commit(_)) {
        return Ok(None);
    }
    authorize_seed(selected, &intent.seed, route, now, provider)
}

pub(super) fn consume(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
) -> Result<Vec<Change>, PlanError> {
    let seed = refresh.seed();
    let slot = original(selected, &seed)?.ok_or_else(conflict)?;
    if !matches!(&slot.phase, Phase::Verified { revision, .. } if *revision == refresh.metadata) {
        return Err(conflict());
    }
    let g = selected.generation;
    let mut changes = vec![Change::Delete(
        seed_key(g, &seed.request.owner.execution_id).map_err(err)?,
    )];
    for claim in seed.claims() {
        changes.push(Change::Delete(claim.key(g).map_err(err)?));
    }
    Ok(changes)
}

impl Transition<'_> {
    pub(super) fn materialization_seed(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &SeedIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replayed) = self.admit_ddl(selected)? {
            return Ok(replayed);
        }
        let g = selected.generation;
        let revision = self.applied.index;
        let seed = &intent.seed;
        let request = &seed.request;
        let execution = &request.owner.execution_id;
        if selected
            .table_cell::<Cell>(refresh_key(g, execution).map_err(err)?)?
            .is_some()
        {
            return Err(conflict());
        }
        if !intent.custody_only() {
            active(selected, seed, cmd.observed_at)?;
            // Select the same primary and all physical preimages as freeze.
            // No table or namespace becomes visible until consume succeeds.
            prepare(selected, &seed.prepared, revision)?;
        }
        let mut changes = Vec::new();
        let mut start = None;
        let slot = match &intent.action {
            OriginalAction::Reserve => {
                if selected
                    .table_cell::<Cell>(seed_key(g, execution).map_err(err)?)?
                    .is_some()
                    || !unclaimed(selected, &seed.prepared)?
                    || !crate::source::apply::iceberg_seed::unclaimed(selected, &seed.prepared)?
                {
                    return Err(conflict());
                }
                for claim in seed.claims() {
                    changes.push(put(Cell::SeedClaim(claim), g, revision)?);
                }
                Box::new(SeedSlot {
                    seed: seed.clone(),
                    reserved: self.applied,
                    phase: Phase::Reserved,
                    cuts: OriginalTransferCuts::reserved(),
                })
            }
            OriginalAction::Commit(_) => return Err(PlanError::Denied),
            action => {
                let mut slot = original(selected, seed)?.ok_or_else(conflict)?;
                slot.advance(action, cmd.intent_sha256, self.applied)
                    .map_err(|_| conflict())?;
                start = Some(action.proof().map_or(cmd.intent_sha256, |p| p.start_sha256));
                slot
            }
        };
        changes.push(put(Cell::Seed(slot), g, revision)?);
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: matches!(intent.action, OriginalAction::Start),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::Materialization(Outcome {
                    action: intent.number(),
                    checkpoint: request.identity.incarnation,
                    epoch: request.epoch,
                    start,
                }),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{
        snapshot::SourceSnapshotContext,
        tests::{publication, semantic_version, source_test_db},
    };
    use meta_protocol::{
        object::transfer::OriginalProof,
        source::materialization::{Identity, Request, CANDIDATE_SCHEMA},
        storage::{PersistedMembership, PersistedStoredMembership},
    };
    use meta_storage::{CommitOutcome, ReadView};

    fn refresh() -> Refresh {
        let definition = semantic_version();
        let original = publication("totals", 1);
        let mut metadata = definition.definition.clone();
        metadata.object_key = "warehouse/gen/metadata/initial.json".into();
        let mut refresh = Refresh {
            bootstrap_create_sha256: None,
            mode_change:None,first_snapshot:None,
            interval:None,dependency:None,
            request: Request {
                owner: published::DdlExecutionOwner {
                    execution_id: "refresh".into(),
                    owner_id: "coord".into(),
                    owner_incarnation: "process".into(),
                    fence: 3,
                    coordinator_certificate_sha256: [25; 32],
                    coordinator_enrollment_revision: 1,
                },
                acceptance: [33; 32],
                revision: 1,
                epoch: 1,
                initial_lag_ms: None,
                identity: Identity {
                    subject: definition.owner,
                    name: original.id.name,
                    catalog_incarnation: original.id.catalog_incarnation,
                    catalog_revision: 2,
                    incarnation: [1; 16],
                    dynamic_table: true,
                    sources: original.sources.into_iter().map(Into::into).collect(),
                },
            },
            prepared: Box::new(ManagedIcebergTable {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "lake-1".into(),
                catalog_revision: 2,
                namespace: CANDIDATE_SCHEMA.into(),
                table: String::new(),
                table_uuid: [7; 16],
                location: "s3://bucket/warehouse/gen".into(),
                metadata_location: format!("s3://bucket/{}", metadata.object_key),
                previous_metadata_location: None,
                format_version: 2,
                head_revision: 1,
                column_tags: Default::default(),
                ordinary: None,
                generated: None,
            }),
            definition_sha256: definition.definition.content_sha256,
            source_heads: vec![2],
            metadata,
        };
        refresh.prepared.table = refresh.candidate();
        refresh
    }

    #[test]
    fn original_claims_exclude_creates_and_require_the_verified_version_at_freeze() {
        let refresh = refresh();
        let seed = refresh.seed();
        let (root, db, bounds) = source_test_db("materialization-seed");
        let cut = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        let mut slot = SeedSlot {
            seed: seed.clone(),
            reserved: cut(3),
            phase: Phase::Reserved,
            cuts: OriginalTransferCuts::reserved(),
        };
        slot.advance(&OriginalAction::Start, [4; 32], cut(4))
            .unwrap();
        assert!(slot
            .clone()
            .advance(&OriginalAction::Start, [4; 32], cut(5))
            .is_err());
        let proof = OriginalProof {
            start_sha256: [4; 32],
            revision: refresh.metadata.clone(),
        };
        slot.advance(&OriginalAction::Ack(proof.clone()), [5; 32], cut(5))
            .unwrap();
        let mut install = AtomicBatch::new(bounds);
        let mut put = |cell: Cell, revision| {
            install
                .put(
                    Family::State,
                    &cell.key(2).unwrap(),
                    &cell.encode(revision).unwrap(),
                )
                .unwrap();
        };
        put(Cell::Seed(Box::new(slot.clone())), 5);
        for claim in seed.claims() {
            put(Cell::SeedClaim(claim), 3);
        }
        assert_eq!(db.commit(install).unwrap(), CommitOutcome::Applied);
        let inspect = |view: &ReadView<'_>, requested: &Refresh| {
            let mut selected = Selected::at_prior(
                view,
                2,
                cut(8),
                PersistedStoredMembership {
                    log_id: None,
                    membership: PersistedMembership {
                        configs: vec![vec![1]],
                        nodes: vec![(1, "node:1".into())],
                    },
                },
                crate::ApplyLimits {
                    max_anchors: 10,
                    max_receipt_bytes: 32768,
                    scan_records: 64,
                    scan_bytes: 1048576,
                },
            );
            let mut other = (*seed.prepared).clone();
            other.location = "s3://bucket/warehouse/other".into();
            assert!(!unclaimed(&mut selected, &other).unwrap());
            other.table_uuid = [9; 16];
            assert!(unclaimed(&mut selected, &other).unwrap());
            other.location.clone_from(&seed.prepared.location);
            assert!(!unclaimed(&mut selected, &other).unwrap());
            consume(&mut selected, requested)
        };
        assert!(inspect(&db.read_view().unwrap(), &refresh).is_err());
        slot.advance(&OriginalAction::Verify(proof), [6; 32], cut(6))
            .unwrap();
        let verified = Cell::Seed(Box::new(slot));
        let mut verify = AtomicBatch::new(bounds);
        let key = verified.key(2).unwrap();
        let value = verified.encode(6).unwrap();
        verify.put(Family::State, &key, &value).unwrap();
        assert_eq!(db.commit(verify).unwrap(), CommitOutcome::Applied);
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let record = published::validate_source_relative_record(false, &key[9..], &value).unwrap();
        let snapshot = |view: &ReadView<'_>| {
            SourceSnapshotContext::new(
                view,
                2,
                cut(8),
                InstantValue {
                    epoch_second: 9,
                    nano: 0,
                },
                &provider,
                10,
                32768,
            )
            .unwrap()
            .check(&record)
        };
        {
            let view = db.read_view().unwrap();
            snapshot(&view).unwrap();
            let mut changed = refresh.clone();
            changed.metadata.version_id = "another-version".into();
            assert!(inspect(&view, &changed).is_err());
            changed = refresh.clone();
            changed.request.owner.fence += 1;
            assert!(inspect(&view, &changed).is_err());
            assert!(matches!(inspect(&view, &refresh), Ok(v) if v.len() == 3));
            let mut torn = AtomicBatch::new(bounds);
            torn.delete(Family::State, &seed.claims()[0].key(2).unwrap())
                .unwrap();
            assert_eq!(db.commit(torn).unwrap(), CommitOutcome::Applied);
            assert!(snapshot(&db.read_view().unwrap()).is_err());
            snapshot(&view).unwrap();
        }
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}
