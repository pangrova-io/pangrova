// SPDX-License-Identifier: Apache-2.0
//! The head CAS, history receipt and release of the original pending run are
//! indivisible. No provider call is made while applying this command.
use super::*;
use crate::source::iceberg;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::{ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent},
    source::{compaction::objects::Publication, maintenance::Terminal},
};

impl Transition<'_> {
    pub(super) fn publish_iceberg_compaction(
        &self,
        selected: &mut Selected<'_, '_>,
        owner: &DdlExecutionOwner,
        v: &Publication,
        first: &Page,
        until: InstantValue,
    ) -> Result<Vec<Change>, PlanError> {
        let g = selected.generation;
        let revision = self.applied.index;
        let now = self.cmd.observed_at;
        let run = selected.open_compaction(&v.page)?.ok_or_else(conflict)?;
        let Some(Cell::Objects(row, _)) =
            selected.compaction_cell(v.page.objects_key(g, None).map_err(err)?)?
        else {
            return Err(conflict());
        };
        if first.id != v.page
            || row.id != v.page
            || row.group.is_some()
            || row.fingerprint != v.fingerprint
            || first.settled.is_none()
            || first.attempts.is_empty() != v.candidate.is_none()
            || row.slots.iter().any(|s| s.state != 3)
        {
            return Err(conflict());
        }
        let parent = objects::authorize(selected, &row, now, until)?;
        let old = parent.table;
        let mut details = run.details.clone();
        if let Some(claim) = v.claim {
            details.insert(
                "iceberg_recovery_publication".into(),
                format!("{}:{}", owner.fence, claim.epoch),
            );
        }
        let mut changes = Vec::new();
        let mut after = run.before.clone();
        let hex = meta_common::hex::encode_lower;
        details.insert("iceberg_compaction_fingerprint".into(), hex(&v.fingerprint));
        if let Some(result) = &v.candidate {
            if result.after == after
                || row.input.snapshot_id == result.snapshot
                || !row.slots.iter().any(|s| s.uri == result.metadata)
            {
                return Err(conflict());
            }
            let closure = membership::publication(selected, &row, result, first, parent.policy)?;
            changes.push(put(g, revision, closure)?);
            let intent = ManagedIcebergCatalogIntent {
                coordinator_certificate_sha256: owner.coordinator_certificate_sha256,
                tenant: old.tenant,
                principal: row.input.principal.clone(),
                catalog: old.catalog,
                catalog_incarnation: old.catalog_incarnation,
                catalog_revision: old.catalog_revision,
                action: ManagedIcebergCatalogAction::CommitTable {
                    namespace: old.namespace,
                    table: old.table,
                    table_uuid: old.table_uuid,
                    expected_head_revision: old.head_revision,
                    expected_metadata_location: old.metadata_location,
                    format_version: old.format_version,
                    next_metadata_location: result.metadata.clone(),
                    permit: None,
                },
            };
            if iceberg::authorize(selected, &intent, &self.cmd.route, now, self.provider)?.is_none()
            {
                return Err(PlanError::Denied);
            }
            let iceberg::PlanDecision::Applied { changes: head, .. } =
                iceberg::plan(selected, &intent, revision)?
            else {
                return Err(conflict());
            };
            changes.extend(head);
            after = result.after.clone();
            details.insert("iceberg_compaction_parent".into(), hex(&result.parent));
            details.insert("iceberg_snapshot_id".into(), result.snapshot.to_string());
            details.insert(
                "iceberg_sequence_number".into(),
                result.sequence.to_string(),
            );
            details.insert("iceberg_membership_sha256".into(), hex(&result.membership));
            details.insert("iceberg_version_after".into(), after.clone());
            details.insert("iceberg_settlement_sha256".into(), hex(&result.settlement));
        } else if !row.slots.is_empty() {
            return Err(conflict());
        }
        let time = now
            .epoch_second
            .checked_mul(1_000_000)
            .and_then(|t| t.checked_add(i64::from(now.nano / 1000)))
            .ok_or_else(conflict)?;
        let terminal = Terminal {
            state: if v.candidate.is_some() { 1 } else { 3 },
            time,
            after,
            details,
        };
        let cells = super::super::maintenance::finish(selected, run, &terminal, false)?;
        changes.extend(source_rows(
            g,
            revision,
            cells
                .into_iter()
                .map(|c| SourceCell::TableMaintenance(Box::new(c)))
                .collect(),
        )?);
        Ok(changes)
    }
}
