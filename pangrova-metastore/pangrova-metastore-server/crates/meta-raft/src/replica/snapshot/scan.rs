//! Stream the selected generation and account for all reserved future records.
mod accounting;
mod bootstrap;
mod shuffle;
mod watch_replay;
use super::{err, ioerr, SnapshotOwner};
use accounting::GenerationQuota;
use meta_protocol::{
    snapshot::{SnapshotContent, SnapshotFamily, SnapshotManifest, SnapshotWriter},
    state::{self, RelativeValue, SnapshotScanRole},
    watch::WatchRelativeValue,
    worker::{self, WorkerLeaseRecord, WorkerRegistryBudget, WorkerRelativeValue},
};
use meta_state_machine::{
    worker::{require_member, WorkerSnapshotProof},
    ApplyLimits,
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::{collections::BTreeSet, io};

impl SnapshotOwner {
    pub(super) fn scan<W: io::Write>(
        &self,
        view: &ReadView<'_>,
        generation: u64,
        manifest: &SnapshotManifest,
        apply: ApplyLimits,
        sink: W,
        allow_partial_reopen: bool,
    ) -> io::Result<(W, SnapshotContent)> {
        let (start, end) = state::generation_range(generation).map_err(ioerr)?;
        let mut writer = SnapshotWriter::new(sink, self.limits);
        if let Some(raw) = view
            .read(
                Family::HardState,
                meta_protocol::group::provision::GROUP_BOOTSTRAP_KEY,
            )
            .map_err(ioerr)?
        {
            return self.scan_target_bootstrap(
                view,
                generation,
                manifest,
                apply,
                raw,
                writer,
                allow_partial_reopen,
            );
        }
        // Original execution_anchor execution_id is globally unique; V362
        // additionally gives each non-null quality_parent_id at most one live
        // child. Prove exact (not probabilistic) uniqueness across the
        // bounded whole generation, even across logical scope prefixes.
        let mut executions = BTreeSet::new();
        let mut parents = BTreeSet::new();
        let mut tokens = BTreeSet::new();
        let token_key = meta_protocol::execution::owner::token_key(generation).map_err(ioerr)?;
        let global_token = view
            .read(Family::State, &token_key)
            .map_err(ioerr)?
            .map(|raw| {
                let (revision, highwater) =
                    meta_protocol::execution::owner::ExecutionTokenHighwater::decode(&raw)
                        .map_err(ioerr)?;
                if revision == 0 || manifest.last_applied.is_none_or(|id| revision > id.index) {
                    return Err(err(
                        "global execution fencing counter exceeds exact selected applied",
                    ));
                }
                Ok::<_, io::Error>(highwater)
            })
            .transpose()?;
        let mut quota = GenerationQuota::new();
        let mut workers = WorkerSnapshotProof::new(
            self.runtime.uniqueness_records,
            self.runtime.uniqueness_bytes,
        )?;
        let worker_scope = worker::WORKER_REGISTRY_SCOPE;
        let worker_budget_key =
            worker::worker_budget_key(generation, worker_scope).map_err(ioerr)?;
        if let Some(raw) = view
            .read(Family::State, &worker_budget_key)
            .map_err(ioerr)?
        {
            let (_, budget) = WorkerRegistryBudget::decode(&raw).map_err(ioerr)?;
            workers.budget(worker_scope, budget)?;
        }

        let mut watch = self.load_watch(view, generation, manifest, apply, worker_scope)?;
        let source_scope = meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE;
        let mut catalog_watch = self.load_watch(view, generation, manifest, apply, source_scope)?;
        // This first typed state machine can only grow original receipts;
        // nonreceipt state is preserved/renewed with fixed canonical lengths.
        // Commit scope maxima must collectively fit the group's local
        // snapshot capability before serving. Local capacity is not a Raft
        // business limit; an undersized voter refuses placement.
        let mut authority = crate::replica::authority::snapshot::AuthorityScan::load(
            view,
            generation,
            manifest,
            self.crypto.as_ref(),
        )?;
        let mut execution =
            crate::replica::execution::snapshot::ExecutionAccounting::load(view, generation)?;
        let mut journal = if let Some(applied) = manifest.last_applied.filter(|id| id.index > 0) {
            crate::replica::query::snapshot::QueryJournalSnapshot::load(
                view,
                generation,
                applied,
                self.crypto.as_ref(),
                allow_partial_reopen,
                apply.scan_records,
                apply.scan_bytes,
            )?
        } else {
            None
        };
        let mut custody = shuffle::Custody::load(view, generation, manifest)?;
        let mut source = crate::replica::source::snapshot::SourceGeneration::load(
            view,
            generation,
            manifest,
            self.crypto.as_ref(),
            allow_partial_reopen,
        )?;
        if source.is_some() != catalog_watch.is_some() {
            return Err(err(
                "source scope and original catalog watch watermark cardinality mismatch",
            ));
        }

        for (family, storage_family) in [
            (SnapshotFamily::State, StateFamily::State),
            (SnapshotFamily::Auxiliary, StateFamily::Auxiliary),
        ] {
            let mut cursor = view
                .state_cursor(storage_family, ScanStart::Inclusive(&start), Some(&end))
                .map_err(ioerr)?;
            loop {
                let page = cursor
                    .next_page(apply.scan_records, apply.scan_bytes)
                    .map_err(ioerr)?;
                if page.records.is_empty() && page.has_more {
                    return Err(err("snapshot cursor made no progress"));
                }
                for row in page.records {
                    let key = self.relative(generation, &row.key)?;
                    let rec = self
                        .typed(manifest, family, &key, &row.value, apply)
                        .map_err(ioerr)?;
                    let authority_owned = authority.record(&rec, row.key.len(), row.value.len())?;
                    self.cross_check(view, generation, manifest, &rec, apply)?;
                    let policy = rec.value.snapshot_policy();
                    if policy.scan_role == SnapshotScanRole::Anchor {
                        let RelativeValue::Anchor(anchor) = &rec.value else {
                            return Err(err("snapshot anchor policy/variant mismatch"));
                        };
                        quota.account_anchor(
                            self,
                            anchor,
                            global_token,
                            &mut tokens,
                            &mut executions,
                            &mut parents,
                        )?;
                    }
                    execution.record(
                        view,
                        generation,
                        manifest,
                        &rec,
                        row.key.len(),
                        row.value.len(),
                        apply.scan_records,
                        apply.scan_bytes,
                    )?;
                    if let RelativeValue::Shuffle(record) = &rec.value {
                        custody
                            .as_mut()
                            .ok_or_else(|| err("shuffle row without custody authority"))?
                            .observe(view, generation, record, row.key.len(), row.value.len())?;
                    }
                    if policy.scan_role == SnapshotScanRole::QueryJournal {
                        let RelativeValue::QueryJournal(record) = &rec.value else {
                            return Err(err("snapshot journal policy/variant mismatch"));
                        };
                        journal
                            .as_mut()
                            .ok_or_else(|| err("journal row without selected original scope"))?
                            .observe(record)?;
                    }
                    if policy.scan_role == SnapshotScanRole::SourceAuthority {
                        let RelativeValue::SourceAuthority(record) = &rec.value else {
                            return Err(err("snapshot source policy/variant mismatch"));
                        };
                        source
                            .as_mut()
                            .ok_or_else(|| {
                                err("source authority row without selected original scope")
                            })?
                            .observe(
                                record,
                                &key,
                                &row.value,
                                catalog_watch
                                    .as_mut()
                                    .ok_or_else(|| err("source watch absent"))?,
                            )?;
                    }
                    if policy.scan_role == SnapshotScanRole::SourceScope && source.is_none() {
                        return Err(err("source scope row without selected policy"));
                    }
                    let execution_owned = rec.scope_id
                        == meta_protocol::root::directory::EXECUTION_OWNER_SCOPE
                        && policy.execution_owned;
                    if !authority_owned
                        && !execution_owned
                        && !policy.source_owned
                        && !policy.generic_future_excluded
                    {
                        quota.account_generic_future(
                            self,
                            &rec,
                            row.key.len(),
                            &row.value,
                            policy,
                        )?;
                    }
                    match policy.scan_role {
                        SnapshotScanRole::ReceiptBudget => {
                            let RelativeValue::ReceiptBudget(budget) = &rec.value else {
                                return Err(err("snapshot receipt budget policy/variant mismatch"));
                            };
                            quota.account_receipt_budget(self, &rec, budget, generation, apply)?;
                        }
                        SnapshotScanRole::Receipt => {
                            let RelativeValue::Receipt(receipt) = &rec.value else {
                                return Err(err("snapshot receipt policy/variant mismatch"));
                            };
                            quota.account_receipt(
                                self,
                                view,
                                generation,
                                &rec,
                                receipt,
                                row.key.len(),
                                &row.value,
                            )?;
                        }
                        SnapshotScanRole::WorkerRegistration => {
                            let RelativeValue::Worker(worker) = &rec.value else {
                                return Err(err("snapshot worker policy/variant mismatch"));
                            };
                            let WorkerRelativeValue::Registration(v) = &worker.value else {
                                return Err(err("snapshot worker registration policy mismatch"));
                            };
                            let scope = &worker.scope_id;
                            let amount = worker.storage_bytes;
                            if !meta_state_machine::worker::verify_inventory(
                                &v.registration.capability_inventory,
                            )? {
                                return Err(err(
                                    "snapshot Worker original capability inventory invalid",
                                ));
                            }
                            let key = worker::lease_key(generation, scope, &v.fence.identity)
                                .map_err(ioerr)?;
                            let lease =
                                WorkerLeaseRecord::decode(&Self::get(view, Family::State, &key)?)
                                    .map_err(ioerr)?;
                            let current = require_member(v.clone(), lease)?;
                            let actor =
                                Self::worker_pool_actor(view, generation, &current.fence.identity)?;
                            if actor.qualified_worker_pool_id != current.qualified_worker_pool_id {
                                return Err(err(
                                    "snapshot worker immutable pool/root process mismatch",
                                ));
                            }
                            workers.registration(scope, &current, amount)?;
                        }
                        SnapshotScanRole::WorkerLease => {
                            let RelativeValue::Worker(worker) = &rec.value else {
                                return Err(err("snapshot worker policy/variant mismatch"));
                            };
                            let WorkerRelativeValue::Lease(lease) = &worker.value else {
                                return Err(err("snapshot worker lease policy mismatch"));
                            };
                            let scope = &worker.scope_id;
                            workers.lease(scope, worker.storage_bytes)?;
                            let process_key =
                                meta_protocol::root::directory::RootActorProcess::worker_identity_key(
                                    generation,
                                    &lease.fence.identity,
                                )
                                .map_err(ioerr)?;
                            let raw_process = view
                                .read(Family::State, &process_key)
                                .map_err(ioerr)?
                                .ok_or_else(|| {
                                    err("current worker lease lacks permanent root identity")
                                })?;
                            let (_, process) =
                                meta_protocol::root::directory::RootActorProcess::decode(
                                    &raw_process,
                                )
                                .map_err(ioerr)?;
                            let actor_key = meta_protocol::root::directory::actor_enrollment_key(
                                generation,
                                process.certificate_sha256,
                            )
                            .map_err(ioerr)?;
                            let raw_actor = view
                                .read(Family::State, &actor_key)
                                .map_err(ioerr)?
                                .ok_or_else(|| {
                                    err("current worker lease lacks exact root enrollment")
                                })?;
                            watch
                                .as_mut()
                                .ok_or_else(|| {
                                    err("worker lease lacks exact durable watch journal")
                                })?
                                .current_worker_lease(lease, &raw_actor, &raw_process)
                                .map_err(|_| {
                                    err("worker transport fence/current lease watch closure invalid")
                                })?;
                        }
                        SnapshotScanRole::WorkerRetired => {
                            let RelativeValue::Worker(worker) = &rec.value else {
                                return Err(err("snapshot worker policy/variant mismatch"));
                            };
                            let WorkerRelativeValue::Retired(_) = &worker.value else {
                                return Err(err("snapshot worker retired policy mismatch"));
                            };
                            workers.retired(&worker.scope_id, worker.storage_bytes)?;
                        }
                        SnapshotScanRole::SnapshotInstallGrant => {
                            let RelativeValue::SnapshotInstallGrant(_) = &rec.value else {
                                return Err(err("snapshot install grant policy/variant mismatch"));
                            };
                            let count = quota.grant_slots.entry(rec.scope_id.clone()).or_default();
                            *count = count
                                .checked_add(1)
                                .ok_or_else(|| err("snapshot install grant slots overflow"))?;
                            if *count > meta_protocol::snapshot::grant::MAX_SCOPE_GRANT_SLOTS {
                                return Err(err("snapshot original install grant slots exceed bounded scope policy"));
                            }
                        }
                        SnapshotScanRole::WatchEvent => {
                            let RelativeValue::Watch(w) = &rec.value else {
                                return Err(err("snapshot watch event policy/variant mismatch"));
                            };
                            if (w.scope_id == worker_scope && watch.is_none())
                                || (w.scope_id == source_scope && catalog_watch.is_none())
                            {
                                return Err(err("watch event lacks original watermark"));
                            }
                        }
                        SnapshotScanRole::WatchWatermark => {
                            let RelativeValue::Watch(w) = &rec.value else {
                                return Err(err(
                                    "snapshot watch watermark policy/variant mismatch",
                                ));
                            };
                            let WatchRelativeValue::Watermark(watermark) = &w.value else {
                                return Err(err("snapshot watch watermark policy mismatch"));
                            };
                            quota.future_records = quota
                                .future_records
                                .checked_add(watermark.max_events)
                                .ok_or_else(|| err("watch future record overflow"))?;
                            quota.future_bytes = quota
                                .future_bytes
                                .checked_add(watermark.max_bytes)
                                .ok_or_else(|| err("watch future byte overflow"))?;
                        }
                        SnapshotScanRole::None
                        | SnapshotScanRole::Anchor
                        | SnapshotScanRole::QueryJournal
                        | SnapshotScanRole::SourceAuthority
                        | SnapshotScanRole::SourceScope => {}
                    }
                    writer.push(family, &key, &row.value, &mut |_, _, _| {
                        Ok(rec.required_features)
                    })?;
                }
                if !page.has_more {
                    break;
                }
            }
        }
        if let Some(watch) = watch {
            watch.finish().map_err(ioerr)?;
        }
        if let Some(watch) = catalog_watch {
            watch.finish().map_err(ioerr)?;
        }
        if let Some(custody) = custody {
            custody.finish(&mut quota)?;
        }
        let query_reserved = journal.map(|v| v.finish()).transpose()?.unwrap_or_default();
        if let Some(b) = execution.finish(query_reserved.pending_exits)? {
            quota.future_records = quota
                .future_records
                .checked_add(b.future_records().map_err(ioerr)?)
                .ok_or_else(|| err("execution future records overflow"))?;
            quota.future_bytes = quota
                .future_bytes
                .checked_add(b.max_bytes)
                .ok_or_else(|| err("execution future bytes overflow"))?;
        }
        if let Some(source) = source {
            let (n, b) = source.finish()?;
            let (fixed_n, fixed_b) = crate::replica::source::snapshot::future_fixed(generation)?;
            quota.future_records = quota
                .future_records
                .checked_add(n)
                .and_then(|v| v.checked_add(fixed_n))
                .ok_or_else(|| err("source future records overflow"))?;
            quota.future_bytes = quota
                .future_bytes
                .checked_add(b)
                .and_then(|v| v.checked_add(fixed_b))
                .ok_or_else(|| err("source future bytes overflow"))?;
        }
        let (worker_records, worker_bytes) = workers.finish()?;
        let (authority_records, authority_bytes) = authority.finish()?;
        quota.future_records = quota
            .future_records
            .checked_add(authority_records)
            .ok_or_else(|| err("authority capacity count overflow"))?;
        quota.future_bytes = quota
            .future_bytes
            .checked_add(authority_bytes)
            .ok_or_else(|| err("authority capacity bytes overflow"))?;
        quota.future_records = quota
            .future_records
            .checked_add(worker_records)
            .ok_or_else(|| err("worker record capacity sum overflow"))?;
        quota.future_bytes = quota
            .future_bytes
            .checked_add(worker_bytes)
            .ok_or_else(|| err("worker byte capacity sum overflow"))?;
        if let Some(raw) = view
            .read(
                Family::State,
                &meta_protocol::root::scope::group_capacity_key(generation).map_err(ioerr)?,
            )
            .map_err(ioerr)?
        {
            let (_, cap) =
                meta_protocol::root::scope::GroupScopeCapacity::decode(&raw).map_err(ioerr)?;
            if quota.future_records > cap.reserved_records
                || quota.future_bytes > cap.reserved_bytes
                || quota.future_hot != cap.reserved_hot_receipts
                || cap.max_records > self.limits.max_records
                || cap.max_bytes > self.limits.max_stream_bytes
            {
                return Err(err(
                    "actual complete group snapshot maxima exceed signed committed reservation",
                ));
            }
        }
        if quota.future_records > self.limits.max_records
            || quota.future_bytes > self.limits.max_stream_bytes
        {
            return Err(err(
                "local snapshot capability cannot cover complete committed scope receipt budgets",
            ));
        }
        for (scope, (budget, count, bytes)) in quota.budgets {
            let expected = if scope == meta_protocol::root::directory::EXECUTION_OWNER_SCOPE {
                query_reserved
            } else {
                crate::replica::query::snapshot::QueryReservedReceipts::default()
            };
            if budget.reserved_count != expected.count || budget.reserved_bytes != expected.bytes {
                return Err(err(
                    "snapshot scope receipt future reserve differs from exact records",
                ));
            }
            if budget.used_count != count || budget.used_bytes != bytes {
                return Err(err(
                    "snapshot scope receipt counter differs from exact records",
                ));
            }
        }
        writer.finish()
    }
}
