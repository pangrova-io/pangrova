//! Stream the selected generation and account for all reserved future records.
use super::{err, ioerr, SnapshotOwner};
use meta_protocol::{
    snapshot::{SnapshotContent, SnapshotFamily, SnapshotManifest, SnapshotWriter},
    state::{self, ReceiptBudget, RelativeValue, SNAPSHOT_SELECTION_KEY},
    storage::max_encoded_envelope_bytes,
    watch::{self, WatchClosure, WatchEvent, WatchRelativeValue, WatchWatermark},
    worker::{self, WorkerLeaseRecord, WorkerRegistryBudget, WorkerRelativeValue},
};
use meta_state_machine::{
    worker::{require_member, WorkerSnapshotProof},
    ApplyLimits,
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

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
            if !allow_partial_reopen
                || view
                    .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
                    .map_err(ioerr)?
                    .is_some()
                || view
                    .read(
                        Family::HardState,
                        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
                    )
                    .map_err(ioerr)?
                    .is_some()
            {
                return Err(err("nonroot target bootstrap cannot publish snapshot before original recovery qualification"));
            }
            let marker = meta_protocol::group::provision::GroupBootstrapMarker::decode(&raw)
                .map_err(ioerr)?;
            let body = marker.body().map_err(ioerr)?;
            if body.target_group_id != self.group
                || body.root_route.cluster_incarnation != self.cluster
                || body.capability_set & !self.limits.supported_features != 0
                || body.max_group_records > self.limits.max_records
                || body.max_group_bytes > self.limits.max_stream_bytes
            {
                return Err(err(
                    "nonroot target immutable body differs from actual placement limits",
                ));
            }
            let cap_key =
                meta_protocol::root::scope::group_capacity_key(generation).map_err(ioerr)?;
            let cap_raw = view.read(Family::State, &cap_key).map_err(ioerr)?;
            match (marker.committed_at, cap_raw.as_ref()) {
                (None, None) => {
                    if manifest.membership.log_id.is_some() {
                        marker
                            .require_initial_membership(
                                &manifest.membership,
                                self.limits.membership,
                            )
                            .map_err(ioerr)?;
                    }
                }
                (Some(at), Some(raw)) => {
                    if manifest.last_applied.is_none_or(|v| !at.at_or_before(v)) {
                        return Err(err(
                            "nonroot target committed proof exceeds selected applied",
                        ));
                    }
                    marker
                        .require_initial_membership(&manifest.membership, self.limits.membership)
                        .map_err(ioerr)?;
                    let (r, cap) = meta_protocol::root::scope::GroupScopeCapacity::decode(raw)
                        .map_err(ioerr)?;
                    let empty = meta_protocol::root::scope::GroupScopeCapacity {
                        max_records: body.max_group_records,
                        max_bytes: body.max_group_bytes,
                        reserved_records: 0,
                        reserved_bytes: 0,
                        reserved_hot_receipts: 0,
                    };
                    let expected = empty
                        .admit(
                            1,
                            u64::try_from(
                                cap_key
                                    .len()
                                    .checked_add(raw.len())
                                    .ok_or_else(|| err("target capacity bound overflow"))?,
                            )
                            .map_err(ioerr)?,
                            0,
                        )
                        .map_err(ioerr)?;
                    if r != at.index || expected.as_ref() != Some(&cap) {
                        return Err(err(
                            "nonroot target initial capacity differs from exact immutable body",
                        ));
                    }
                }
                _ => return Err(err("nonroot target marker/capacity cardinality mismatch")),
            }
            for (family, physical) in [
                (SnapshotFamily::State, StateFamily::State),
                (SnapshotFamily::Auxiliary, StateFamily::Auxiliary),
            ] {
                let mut cursor = view
                    .state_cursor(physical, ScanStart::Inclusive(&start), Some(&end))
                    .map_err(ioerr)?;
                let page = cursor.next_page(2, apply.scan_bytes).map_err(ioerr)?;
                if page.has_more
                    || page.records.len()
                        != usize::from(family == SnapshotFamily::State && cap_raw.is_some())
                {
                    return Err(err(
                        "nonroot target bootstrap generation contains unqualified business state",
                    ));
                }
                for row in page.records {
                    if row.key != cap_key || cap_raw.as_ref() != Some(&row.value) {
                        return Err(err("unexpected nonroot target selected row"));
                    }
                    let relative = self.relative(generation, &row.key)?;
                    let record = self
                        .typed(manifest, family, &relative, &row.value, apply)
                        .map_err(ioerr)?;
                    writer.push(family, &relative, &row.value, &mut |_, _, _| {
                        Ok(record.required_features)
                    })?;
                }
            }
            return writer.finish();
        }
        // Original execution_anchor execution_id is globally unique; V362
        // additionally gives each non-null quality_parent_id at most one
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
        let mut budgets: BTreeMap<Vec<u8>, (ReceiptBudget, u64, u64)> = BTreeMap::new();
        let mut grant_slots: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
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

        let load_watch = |scope: &[u8]| -> io::Result<Option<WatchClosure>> {
            let watch_key = watch::watermark_key(generation, scope).map_err(ioerr)?;
            let watch_raw = view.read(Family::State, &watch_key).map_err(ioerr)?;
            Ok(if let Some(raw) = watch_raw {
                let watermark = WatchWatermark::decode(&raw).map_err(ioerr)?;
                watermark
                    .require_applied(
                        manifest
                            .last_applied
                            .ok_or_else(|| err("watch journal missing full applied identity"))?,
                    )
                    .map_err(ioerr)?;
                if watermark.max_events > self.limits.max_records
                    || watermark.max_bytes > self.limits.max_stream_bytes
                {
                    return Err(err("watch policy exceeds complete snapshot capacity"));
                }
                let mut closure = WatchClosure::new(scope, watermark).map_err(ioerr)?;
                let (lo, hi) = watch::event_range(generation, scope).map_err(ioerr)?;
                let mut cursor = view
                    .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
                    .map_err(ioerr)?;
                loop {
                    let page = cursor
                        .next_page(apply.scan_records, apply.scan_bytes)
                        .map_err(ioerr)?;
                    if page.records.is_empty() && page.has_more {
                        return Err(err("watch closure cursor made no progress"));
                    }
                    for row in page.records {
                        let relative = self.relative(generation, &row.key)?;
                        let event = WatchEvent::decode(&row.value).map_err(ioerr)?;
                        if watch::event_key(generation, scope, event.position.sequence)
                            .map_err(ioerr)?
                            != row.key
                        {
                            return Err(err("watch event key differs from canonical event"));
                        }
                        self.typed(
                            manifest,
                            SnapshotFamily::Auxiliary,
                            &relative,
                            &row.value,
                            apply,
                        )
                        .map_err(ioerr)?;
                        if let watch::WatchChange::WorkerTransportFenced {
                            lease,
                            certificate_sha256,
                            ..
                        } = &event.change
                        {
                            let actor_key = meta_protocol::root::directory::actor_enrollment_key(
                                generation,
                                *certificate_sha256,
                            )
                            .map_err(ioerr)?;
                            let process_key=meta_protocol::root::directory::RootActorProcess::worker_identity_key(generation,&lease.fence.identity).map_err(ioerr)?;
                            let actor=view.read(Family::State,&actor_key).map_err(ioerr)?.ok_or_else(||err("transport-fenced watch event lacks durable root enrollment"))?;
                            let process=view.read(Family::State,&process_key).map_err(ioerr)?.ok_or_else(||err("transport-fenced watch event lacks permanent process identity"))?;
                            event
                                .require_worker_transport_revocation(&actor, &process)
                                .map_err(ioerr)?;
                        }
                        closure
                            .event(&event)
                            .map_err(|_| err("watch retained events are not dense"))?;
                    }
                    if !page.has_more {
                        break;
                    }
                }
                closure
                    .finish_events()
                    .map_err(|_| err("watch retained event coverage differs from watermark"))?;
                Some(closure)
            } else {
                None
            })
        };
        let mut watch = load_watch(worker_scope)?;
        let source_scope = meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE;
        let mut catalog_watch = load_watch(source_scope)?;
        // This first typed state machine can only grow original receipts;
        // nonreceipt state is preserved/renewed with fixed canonical lengths.
        // Commit scope maxima must collectively fit the group's local
        // snapshot capability before serving. Local capacity is not a Raft
        // business limit; an undersized voter refuses placement.
        let mut future_records = 0u64;
        let mut future_bytes = 0u64;
        let mut future_hot = 0u64;
        let mut authority =
            crate::replica::authority::snapshot::Accounting::load(view, generation)?;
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

        let mut unique_records = 0usize;
        let mut unique_bytes = 0usize;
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
                    self.cross_check(view, generation, manifest, &rec, apply)?;
                    if let RelativeValue::Anchor(anchor) = &rec.value {
                        // Root recovery and ordinary executions consume ONE
                        // global fence sequence. Both positive range and exact
                        // uniqueness must survive restart/import; a reverse
                        // index match alone does not prove token uniqueness.
                        let highwater = global_token.ok_or_else(|| {
                            err("execution anchor lacks sole selected global fencing counter")
                        })?;
                        highwater.require_issued(anchor.anchor.fencing_token).map_err(|_|err("snapshot execution fencing token exceeds sole selected global highwater"))?;
                        unique_records = unique_records
                            .checked_add(1)
                            .ok_or_else(|| err("snapshot token uniqueness count overflow"))?;
                        unique_bytes = unique_bytes
                            .checked_add(std::mem::size_of::<u64>())
                            .ok_or_else(|| err("snapshot token uniqueness bytes overflow"))?;
                        if unique_records > self.runtime.uniqueness_records
                            || unique_bytes > self.runtime.uniqueness_bytes
                        {
                            return Err(err(
                                "snapshot exact global token uniqueness proof capacity exhausted",
                            ));
                        }
                        highwater
                            .require_unique_current(anchor.anchor.fencing_token, &mut tokens)
                            .map_err(|_| {
                                err("snapshot duplicate globally issued execution fencing token")
                            })?;
                        for (id, set) in
                            std::iter::once((&anchor.anchor.execution_id, &mut executions)).chain(
                                anchor
                                    .quality_parent
                                    .as_ref()
                                    .map(|(parent, _)| (parent, &mut parents)),
                            )
                        {
                            unique_records = unique_records
                                .checked_add(1)
                                .ok_or_else(|| err("snapshot uniqueness count overflow"))?;
                            unique_bytes = unique_bytes
                                .checked_add(id.len())
                                .ok_or_else(|| err("snapshot uniqueness byte overflow"))?;
                            if unique_records > self.runtime.uniqueness_records
                                || unique_bytes > self.runtime.uniqueness_bytes
                            {
                                return Err(err(
                                    "snapshot exact uniqueness proof capacity exhausted",
                                ));
                            }
                            if !set.insert(id.clone()) {
                                return Err(err(
                                    "snapshot duplicate execution id or quality parent",
                                ));
                            }
                        }
                    }
                    let authority_owned =
                        authority.record(generation, &rec.value, row.key.len(), row.value.len())?;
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
                    if let RelativeValue::QueryJournal(record) = &rec.value {
                        journal
                            .as_mut()
                            .ok_or_else(|| err("journal row without selected original scope"))?
                            .observe(record)?;
                    }
                    if let RelativeValue::SourceAuthority(record) = &rec.value {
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
                    if let RelativeValue::SourceScope(_) = &rec.value {
                        if source.is_none() {
                            return Err(err("source scope row without selected policy"));
                        }
                    }
                    let execution_owned = rec.scope_id
                        == meta_protocol::root::directory::EXECUTION_OWNER_SCOPE
                        && (matches!(
                            &rec.value,
                            RelativeValue::Anchor(_)
                                | RelativeValue::OwnerIndex { .. }
                                | RelativeValue::TaskWindow(_)
                        ) || matches!(&rec.value,RelativeValue::ExecutionOwner(r) if !matches!(r.value,meta_protocol::execution::owner::ExecutionRelativeValue::Budget(_))));

                    if !authority_owned && !execution_owned && !crate::replica::source::snapshot::owns(&rec) && !matches!(&rec.value,RelativeValue::Receipt(_)|RelativeValue::QueryJournal(meta_protocol::journal::acceptance::JournalRelativeRecord{value:meta_protocol::journal::acceptance::JournalRelativeValue::Primary(_)|meta_protocol::journal::acceptance::JournalRelativeValue::Idempotency(_),..}))
                        && !matches!(&rec.value,RelativeValue::SnapshotInstallGrant(_)|RelativeValue::SnapshotArchiveAdminRole(_))
                        && !matches!(&rec.value,RelativeValue::Directory(row) if matches!(&row.value,meta_protocol::root::directory::DirectoryRelativeValue::ScopeRecoveryQualified(_)))
                        && !matches!(&rec.value,RelativeValue::Watch(w) if matches!(&w.value,WatchRelativeValue::Event(_)))
                        && !matches!(&rec.value,RelativeValue::Worker(worker) if !matches!(&worker.value,WorkerRelativeValue::Budget(_))){
                        future_records=future_records.checked_add(1).ok_or_else(||err("snapshot future record count overflow"))?;
                        let value_bound=match &rec.value{
                            RelativeValue::Directory(row) if matches!(&row.value,meta_protocol::root::directory::DirectoryRelativeValue::GenesisHistory(_))=>match &row.value{meta_protocol::root::directory::DirectoryRelativeValue::GenesisHistory(history)=>history.max_encoded_bytes().map_err(ioerr)?,_=>unreachable!()},
                            RelativeValue::QueryJournal(_)=>max_encoded_envelope_bytes(meta_protocol::journal::provider::MAX_JOURNAL_PROVIDER_POLICY_BYTES).map_err(ioerr)?,
                            RelativeValue::ArchiveRoot(_)=>max_encoded_envelope_bytes(meta_protocol::object::MAX_ROOT_REF_BYTES+256).map_err(ioerr)?,
                            RelativeValue::ArchiveRetention(_)=>max_encoded_envelope_bytes(512).map_err(ioerr)?,
                            RelativeValue::ArchiveTransfer(_)=>max_encoded_envelope_bytes(64*1024).map_err(ioerr)?,
                            RelativeValue::ArchiveSafety(_)=>max_encoded_envelope_bytes(if self.limits.supported_features&meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY!=0{meta_protocol::receipt::archive::safety::MAX_BARRIER_BYTES}else{32*1024}).map_err(ioerr)?,
                            RelativeValue::Directory(row) if matches!(&row.value,meta_protocol::root::directory::DirectoryRelativeValue::GroupRecoveryFloor(_))=>meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().map_err(ioerr)?,
                            RelativeValue::RootBackup(_)=>meta_protocol::receipt::archive::backup::max_encoded_bytes().map_err(ioerr)?,
                            RelativeValue::Watch(w) if matches!(&w.value,WatchRelativeValue::Watermark(_))=>max_encoded_envelope_bytes(128).map_err(ioerr)?,
                            _=>row.value.len(),
                        };
                        let stored=row.key.len().checked_add(value_bound).ok_or_else(||err("snapshot future record byte overflow"))?;
                        future_bytes=future_bytes.checked_add(u64::try_from(stored).map_err(ioerr)?).ok_or_else(||err("snapshot future byte overflow"))?;
                    }
                    match &rec.value {
                        RelativeValue::ReceiptBudget(budget) => {
                            // Bounded count and actual scope bytes are included
                            // in the same full-generation proof budget.
                            unique_records = unique_records
                                .checked_add(1)
                                .ok_or_else(|| err("snapshot budget scope count overflow"))?;
                            unique_bytes = unique_bytes
                                .checked_add(rec.scope_id.len())
                                .ok_or_else(|| err("snapshot budget scope byte overflow"))?;
                            if unique_records > self.runtime.uniqueness_records
                                || unique_bytes > self.runtime.uniqueness_bytes
                            {
                                return Err(err("snapshot budget proof capacity exhausted"));
                            }
                            apply.require_committed_budget(budget)?;
                            future_hot = future_hot
                                .checked_add(budget.max_count)
                                .ok_or_else(|| err("committed hot proof roster overflow"))?;
                            if future_hot
                                > meta_protocol::receipt::archive::snapshot::MAX_HOT_PROOF_ROWS
                            {
                                return Err(err("complete group hot proof roster exceeds qualification capacity"));
                            }
                            future_records = future_records
                                .checked_add(budget.max_count)
                                .ok_or_else(|| err("committed scope quota record sum overflow"))?;
                            future_bytes = future_bytes
                                .checked_add(budget.max_bytes)
                                .ok_or_else(|| err("committed scope quota byte sum overflow"))?;
                            if self.limits.supported_features
                                & meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                                != 0
                            {
                                let (records, bytes) =
                                    meta_protocol::snapshot::grant::scope_recovery_capacity(
                                        &rec.scope_id,
                                    )
                                    .map_err(ioerr)?;
                                future_records =
                                    future_records.checked_add(records).ok_or_else(|| {
                                        err("scoped admin future grant records overflow")
                                    })?;
                                future_bytes =
                                    future_bytes.checked_add(bytes).ok_or_else(|| {
                                        err("complete future admin grant bytes overflow")
                                    })?;
                                if rec.scope_id
                                    != meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE
                                {
                                    let key=meta_protocol::scope::recovery::release::scope_recovery_qualified_key(generation,&rec.scope_id).map_err(ioerr)?;
                                    let max=meta_protocol::scope::recovery::release::ScopeRecoveryQualified::max_encoded_bytes().map_err(ioerr)?;
                                    future_records =
                                        future_records.checked_add(1).ok_or_else(|| {
                                            err("scope qualification future count overflow")
                                        })?;
                                    future_bytes = future_bytes
                                        .checked_add(
                                            u64::try_from(key.len().checked_add(max).ok_or_else(
                                                || err("scope qualification future bytes overflow"),
                                            )?)
                                            .map_err(ioerr)?,
                                        )
                                        .ok_or_else(|| {
                                            err("scope qualification future bytes overflow")
                                        })?;
                                }
                            }
                            if budgets.len() >= self.grant_scope_capacity {
                                return Err(err("complete scoped snapshot grant roster exceeds selector capacity"));
                            }
                            if budgets
                                .insert(rec.scope_id.clone(), (*budget, 0, 0))
                                .is_some()
                            {
                                return Err(err("duplicate committed scope receipt budget"));
                            }
                        }
                        RelativeValue::Receipt(receipt) => {
                            let (budget, count, bytes) =
                                budgets.get_mut(&rec.scope_id).ok_or_else(|| {
                                    err("receipt has no exact committed scope budget")
                                })?;
                            // State family precedes auxiliary. Decode/encode
                            // against committed limits in addition to hard
                            // local capability; exact physical storage bytes.
                            let actual = state::decode_operation_receipt(
                                &row.value,
                                budget.max_receipt_payload as usize,
                                budget.max_roster_anchors as usize,
                            )
                            .map_err(ioerr)?;
                            if &actual != receipt {
                                return Err(err("receipt differs under committed scope policy"));
                            }
                            if let state::OperationReceipt::Worker(r) = receipt {
                                let actor = Self::worker_pool_actor(view, generation, &r.identity)?;
                                r.require_qualified_pool(actor.qualified_worker_pool_id.as_deref()).map_err(|_|err("snapshot Worker receipt differs from immutable root-qualified pool"))?;
                            }
                            let amount = state::operation_receipt_storage_bytes(
                                &rec.scope_id,
                                receipt,
                                budget.max_receipt_payload as usize,
                            )
                            .map_err(ioerr)?;
                            if u64::try_from(
                                row.key
                                    .len()
                                    .checked_add(row.value.len())
                                    .ok_or_else(|| err("receipt occupancy overflow"))?,
                            )
                            .map_err(ioerr)?
                                != amount
                            {
                                return Err(err(
                                    "receipt stored bytes differ from canonical occupancy",
                                ));
                            }
                            *count = count
                                .checked_add(1)
                                .ok_or_else(|| err("receipt count overflow"))?;
                            *bytes = bytes
                                .checked_add(amount)
                                .ok_or_else(|| err("receipt bytes overflow"))?;
                            if *count > budget.max_count || *bytes > budget.max_bytes {
                                return Err(err("snapshot scope receipt capacity exceeded"));
                            }
                        }
                        RelativeValue::Worker(worker) => {
                            let scope = &worker.scope_id;
                            let amount = worker.storage_bytes;
                            match &worker.value {
                                WorkerRelativeValue::Registration(v) => {
                                    if !meta_state_machine::worker::verify_inventory(
                                        &v.registration.capability_inventory,
                                    )? {
                                        return Err(err(
                                            "snapshot Worker original capability inventory invalid",
                                        ));
                                    }
                                    let key =
                                        worker::lease_key(generation, scope, &v.fence.identity)
                                            .map_err(ioerr)?;
                                    let lease = WorkerLeaseRecord::decode(&Self::get(
                                        view,
                                        Family::State,
                                        &key,
                                    )?)
                                    .map_err(ioerr)?;
                                    let current = require_member(v.clone(), lease)?;
                                    let actor = Self::worker_pool_actor(
                                        view,
                                        generation,
                                        &current.fence.identity,
                                    )?;
                                    if actor.qualified_worker_pool_id
                                        != current.qualified_worker_pool_id
                                    {
                                        return Err(err(
                                            "snapshot worker immutable pool/root process mismatch",
                                        ));
                                    }
                                    workers.registration(scope, &current, amount)?;
                                }
                                WorkerRelativeValue::Lease(lease) => {
                                    workers.lease(scope, amount)?;
                                    let process_key=meta_protocol::root::directory::RootActorProcess::worker_identity_key(generation,&lease.fence.identity).map_err(ioerr)?;
                                    let raw_process=view.read(Family::State,&process_key).map_err(ioerr)?.ok_or_else(||err("current worker lease lacks permanent root identity"))?;
                                    let (_, process) =
                                        meta_protocol::root::directory::RootActorProcess::decode(
                                            &raw_process,
                                        )
                                        .map_err(ioerr)?;
                                    let actor_key =
                                        meta_protocol::root::directory::actor_enrollment_key(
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
                                    watch.as_mut().ok_or_else(||err("worker lease lacks exact durable watch journal"))?.current_worker_lease(lease,&raw_actor,&raw_process).map_err(|_|err("worker transport fence/current lease watch closure invalid"))?;
                                }
                                WorkerRelativeValue::Retired(_) => {
                                    workers.retired(scope, amount)?
                                }
                                WorkerRelativeValue::Budget(_) => (),
                            }
                        }
                        RelativeValue::SnapshotInstallGrant(_) => {
                            let count = grant_slots.entry(rec.scope_id.clone()).or_default();
                            *count = count
                                .checked_add(1)
                                .ok_or_else(|| err("snapshot install grant slots overflow"))?;
                            if *count > meta_protocol::snapshot::grant::MAX_SCOPE_GRANT_SLOTS {
                                return Err(err("snapshot original install grant slots exceed bounded scope policy"));
                            }
                        }
                        RelativeValue::Watch(w) => match &w.value {
                            WatchRelativeValue::Event(_) => {
                                if (w.scope_id == worker_scope && watch.is_none())
                                    || (w.scope_id == source_scope && catalog_watch.is_none())
                                {
                                    return Err(err("watch event lacks original watermark"));
                                }
                            }
                            WatchRelativeValue::Watermark(watermark) => {
                                future_records =
                                    future_records
                                        .checked_add(watermark.max_events)
                                        .ok_or_else(|| err("watch future record overflow"))?;
                                future_bytes = future_bytes
                                    .checked_add(watermark.max_bytes)
                                    .ok_or_else(|| err("watch future byte overflow"))?;
                            }
                        },
                        _ => (),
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
        if let Some(b) = execution.finish()? {
            future_records = future_records
                .checked_add(b.future_records().map_err(ioerr)?)
                .ok_or_else(|| err("execution future records overflow"))?;
            future_bytes = future_bytes
                .checked_add(b.max_bytes)
                .ok_or_else(|| err("execution future bytes overflow"))?;
        }
        if let Some(source) = source {
            let (n, b) = source.finish()?;
            let (fixed_n, fixed_b) = crate::replica::source::snapshot::future_fixed(generation)?;
            future_records = future_records
                .checked_add(n)
                .and_then(|v| v.checked_add(fixed_n))
                .ok_or_else(|| err("source future records overflow"))?;
            future_bytes = future_bytes
                .checked_add(b)
                .and_then(|v| v.checked_add(fixed_b))
                .ok_or_else(|| err("source future bytes overflow"))?;
        }
        let (worker_records, worker_bytes) = workers.finish()?;
        let (authority_records, authority_bytes) = authority.finish()?;
        future_records = future_records
            .checked_add(authority_records)
            .ok_or_else(|| err("authority capacity count overflow"))?;
        future_bytes = future_bytes
            .checked_add(authority_bytes)
            .ok_or_else(|| err("authority capacity bytes overflow"))?;
        future_records = future_records
            .checked_add(worker_records)
            .ok_or_else(|| err("worker record capacity sum overflow"))?;
        future_bytes = future_bytes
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
            if future_records > cap.reserved_records
                || future_bytes > cap.reserved_bytes
                || future_hot != cap.reserved_hot_receipts
                || cap.max_records > self.limits.max_records
                || cap.max_bytes > self.limits.max_stream_bytes
            {
                return Err(err(
                    "actual complete group snapshot maxima exceed signed committed reservation",
                ));
            }
        }
        if future_records > self.limits.max_records || future_bytes > self.limits.max_stream_bytes {
            return Err(err(
                "local snapshot capability cannot cover complete committed scope receipt budgets",
            ));
        }
        let journal_reserved = journal.map(|v| v.finish()).transpose()?.unwrap_or_default();
        for (scope, (budget, count, bytes)) in budgets {
            let expected = if scope == meta_protocol::root::directory::EXECUTION_OWNER_SCOPE {
                journal_reserved
            } else {
                crate::replica::query::snapshot::QueryJournalReservedReceipts::default()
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
