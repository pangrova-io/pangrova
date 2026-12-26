//! Stage an inactive generation and atomically switch the durable selector.
use super::{
    err,
    install::{FinalGrantCheck, Provenance},
    ioerr, SnapshotData, SnapshotGrantIdentity, SnapshotOwner,
};
use crate::{
    codec::{log_from_library, log_to_library, stored_from_library, MetaConfig},
    replica::apply::{Inner, Selected},
};

#[cfg(test)]
use meta_protocol::state::RelativeValue;
use meta_protocol::{
    scope::recovery::slots::{RecoveryGrantSlots, RecoveryVersionUse},
    snapshot::grant,
    snapshot::{read_snapshot, SnapshotFamily, SnapshotManifest},
    state::{
        self, ACTIVE_GENERATION_KEY, APPLIED_MEMBERSHIP_KEY, GENERATION_HIGH_WATER_KEY,
        LAST_APPLIED_KEY, SNAPSHOT_SELECTION_KEY,
    },
};

#[cfg(test)]
use meta_state_machine::ApplyLimits;
use meta_storage::{AtomicBatch, CommitOutcome, Family, ReadView, ScanStart, StateFamily};
use openraft::type_config::alias::SnapshotMetaOf;
use std::io;

impl SnapshotOwner {
    fn flush_stage(
        &self,
        inner: &Inner,
        batch: &mut AtomicBatch,
        count: &mut usize,
        bytes: &mut usize,
    ) -> io::Result<()> {
        if *count == 0 {
            return Ok(());
        }
        let pending = std::mem::replace(batch, AtomicBatch::new(inner.limits));
        if inner.db.commit(pending).map_err(ioerr)? != CommitOutcome::Applied {
            return inner.corrupt("inactive snapshot generation unexpectedly occupied");
        }
        *count = 0;
        *bytes = 0;
        Ok(())
    }

    #[cfg(test)]
    fn require_empty_archive_fixture(
        &self,
        view: &ReadView<'_>,
        generation: u64,
        apply: ApplyLimits,
    ) -> io::Result<()> {
        let (lo, hi) = state::generation_range(generation).map_err(ioerr)?;
        let mut cursor = view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(ioerr)?;
        loop {
            let page = cursor
                .next_page(apply.scan_records, apply.scan_bytes)
                .map_err(ioerr)?;
            if page.records.is_empty() && page.has_more {
                return Err(err("fixture scan did not advance"));
            }
            for row in page.records {
                let relative = self.relative(generation, &row.key)?;
                let record = state::validate_relative_record(
                    false,
                    &relative,
                    &row.value,
                    apply.max_receipt_bytes,
                    apply.max_anchors,
                )
                .map_err(ioerr)?;
                if matches!(record.value,RelativeValue::ArchiveRoot(ref root) if root.count!=0) {
                    return Err(err(
                        "controlled fixture cannot seed nonempty external archive",
                    ));
                }
            }
            if !page.has_more {
                break;
            }
        }
        Ok(())
    }
    fn stage_install_grants(
        &self,
        view: &ReadView<'_>,
        selected: &Selected,
        manifest: &SnapshotManifest,
        grants: &[SnapshotGrantIdentity],
        now: meta_protocol::command::InstantValue,
        batch: &mut AtomicBatch,
    ) -> io::Result<Option<meta_protocol::command::InstantValue>> {
        if grants.len() > self.grant_scope_capacity {
            return Err(err(
                "snapshot install grant roster exceeds physical selector bound",
            ));
        }
        // A zero-scope manifest requires no original business role grant;
        // peer transport membership was still independently authenticated.
        if grants.is_empty() {
            return Ok(None);
        }
        let mut minimum: Option<meta_protocol::command::InstantValue> = None;
        let mut admin_preimages = meta_state_machine::snapshot::AdminPreimages::default();
        let prior = selected
            .applied
            .0
            .as_ref()
            .map(log_from_library)
            .ok_or_else(|| err("snapshot install requires existing co-located grant authority"))?;
        let incoming = manifest
            .last_applied
            .ok_or_else(|| err("snapshot install grant requires exact incoming full LogId"))?;
        for identity in grants {
            let scope = &identity.route.scope_id;
            let route_key = state::route_key(selected.generation, scope).map_err(ioerr)?;
            let route_raw = Self::get(view, Family::State, &route_key)?;
            let (route_rev, route, _) = state::decode_route(&route_raw).map_err(ioerr)?;
            let grant_key = grant::grant_key(
                selected.generation,
                scope,
                self.placement.node_id,
            )
            .map_err(ioerr)?;
            let grant_raw = Self::get(view, Family::State, &grant_key)?;
            let cell = RecoveryGrantSlots::decode(&grant_raw).map_err(ioerr)?;
            let mut exact = None;
            for v in cell.current.iter().chain(cell.ordinary.iter()) {
                if v.record.last_change_log.index == identity.revision
                    && v.record_sha256().map_err(ioerr)? == identity.sha256
                {
                    if exact.replace(v).is_some() {
                        return Err(err("ambiguous exact snapshot grant identity"));
                    }
                }
            }
            let version = exact.ok_or_else(|| err("snapshot exact selected grant absent"))?;
            match &version.usage {
                RecoveryVersionUse::Ordinary | RecoveryVersionUse::RootOrdinary
                    if route.scope_id
                        == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE =>
                {
                    ()
                }
                RecoveryVersionUse::ScopedOrdinary(_)
                    if route.scope_id
                        != meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE =>
                {
                    ()
                }
                RecoveryVersionUse::Qualified { floor, .. }
                | RecoveryVersionUse::QualifiedAdvance { floor, .. }
                    if *floor == incoming =>
                {
                    ()
                }
                _ => {
                    return Err(err(
                        "snapshot grant use does not authorize exact ordinary or recovery target",
                    ))
                }
            }
            let grant = &version.record;
            if identity.actor.execution_id
                != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
            {
                return Err(err("snapshot exact grant actor not reserved root anchor"));
            }
            let owner_scope = meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE;
            let anchor_key = state::anchor_key(
                selected.generation,
                owner_scope,
                &identity.actor.execution_id,
            )
            .map_err(ioerr)?;
            let anchor_raw = Self::get(view, Family::State, &anchor_key)?;
            let (anchor_rev, anchor) =
                meta_protocol::state::AnchorState::decode(&anchor_raw).map_err(ioerr)?;
            let clock_key = state::clock_key(selected.generation, scope).map_err(ioerr)?;
            let clock_raw = Self::get(view, Family::State, &clock_key)?;
            let (clock_rev, clock_floor) = state::decode_clock(&clock_raw).map_err(ioerr)?;
            if route != identity.route
                || route_rev > prior.index
                || anchor_rev > prior.index
                || clock_rev > prior.index
                || grant.last_change_log.index != identity.revision
                || version.record_sha256().map_err(ioerr)? != identity.sha256
            {
                return Err(err(
                    "snapshot exact co-located original grant preimage changed",
                ));
            }
            let selected_role = match &version.usage {
                RecoveryVersionUse::Ordinary | RecoveryVersionUse::RootOrdinary => {
                    meta_state_machine::snapshot::require_current_admin(
                        view,
                        selected.generation,
                        &route,
                        &identity.actor,
                        &anchor,
                        identity.credential_sha256,
                        meta_protocol::snapshot::role::INSTALL,
                        prior,
                        self.limits.membership,
                        clock_floor,
                        now,
                        &mut admin_preimages,
                    )?
                    .map(|(r, h, _)| (r, h))
                }
                RecoveryVersionUse::ScopedOrdinary(_) => {
                    meta_state_machine::snapshot::require_current_scoped_admin(
                        view,
                        selected.generation,
                        &route,
                        &identity.actor,
                        &anchor,
                        identity.credential_sha256,
                        meta_protocol::snapshot::role::INSTALL,
                        prior,
                        self.limits.membership,
                        clock_floor,
                        now,
                        &mut admin_preimages,
                        true,
                    )?
                    .map(|(r, h, _)| (r, h))
                }
                RecoveryVersionUse::Qualified { .. }
                | RecoveryVersionUse::QualifiedAdvance { .. } => {
                    meta_state_machine::snapshot::require_qualified_recovery_admin(
                        view,
                        selected.generation,
                        &route,
                        &identity.actor,
                        &anchor,
                        identity.credential_sha256,
                        prior,
                        incoming,
                        self.limits.membership,
                        clock_floor,
                        now,
                        &mut admin_preimages,
                    )?
                }
                _ => None,
            };
            let Some((role, role_sha)) = selected_role else {
                return Err(err(
                    "snapshot current original co-located admin role unavailable",
                ));
            };
            if role_sha != grant.original_authority_sha256 {
                return Err(err(
                    "snapshot grant original authority role was revoked or superseded",
                ));
            }
            grant
                .require_current(
                    &route,
                    &self.placement,
                    &identity.actor,
                    identity.credential_sha256,
                    &anchor,
                    prior,
                    incoming,
                    clock_floor,
                    now,
                )
                .map_err(ioerr)?;
            let expires = grant
                .expires_at
                .min(anchor.anchor.expires_at)
                .min(role.expires_at);
            minimum = Some(minimum.map_or(expires, |d| d.min(expires)));
            for (key, raw) in [
                (&route_key, &route_raw),
                (&grant_key, &grant_raw),
                (&anchor_key, &anchor_raw),
                (&clock_key, &clock_raw),
            ] {
                admin_preimages.add_selected_state(key.clone(), raw.clone())?;
            }
        }
        admin_preimages.stage(batch)?;
        Ok(minimum)
    }
    fn selected_root_history(
        &self,
        view: &ReadView<'_>,
        selected: &Selected,
    ) -> io::Result<Option<(Vec<u8>, meta_protocol::root::genesis::RootGenesisHistory)>> {
        use meta_protocol::root::genesis::{
            root_genesis_history_key, RootGenesisCommitment, RootGenesisHistory, ROOT_GENESIS_KEY,
        };
        let key = root_genesis_history_key(selected.generation).map_err(ioerr)?;
        let raw = view
            .read(Family::HardState, ROOT_GENESIS_KEY)
            .map_err(ioerr)?;
        let history = view.read(Family::State, &key).map_err(ioerr)?;
        match (raw, history) {
            (None, None) => Ok(None),
            (Some(raw), Some(history)) => {
                let marker = RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
                let h = RootGenesisHistory::decode(&history).map_err(ioerr)?;
                let id = selected
                    .applied
                    .0
                    .as_ref()
                    .map(log_from_library)
                    .ok_or_else(|| err("root snapshot missing actual selected applied identity"))?;
                h.require_applied(id).map_err(ioerr)?;
                if marker != h.marker {
                    return Err(err(
                        "selected root snapshot history differs from exact local signed marker",
                    ));
                }
                Ok(Some((raw, h)))
            }
            (Some(_), None) => Err(err(
                "pending or missing original root history cannot install a snapshot",
            )),
            (None, Some(_)) => Err(err("root history cannot select a non-root physical owner")),
        }
    }
    fn stage_root_history(
        &self,
        view: &ReadView<'_>,
        selected: &Selected,
        next: u64,
        manifest: &SnapshotManifest,
        authorized: bool,
        batch: &mut AtomicBatch,
    ) -> io::Result<()> {
        use meta_protocol::root::genesis::{
            root_genesis_history_key, RootGenesisHistory, ROOT_GENESIS_KEY,
        };
        let old = self.selected_root_history(view, selected)?;
        let key = root_genesis_history_key(next).map_err(ioerr)?;
        let incoming = view.read(Family::State, &key).map_err(ioerr)?;
        match (old, incoming) {
            (None, None) => Ok(()),
            (Some((raw, old)), Some(incoming)) if authorized => {
                let h = RootGenesisHistory::decode(&incoming).map_err(ioerr)?;
                if h.canonical_genesis != old.canonical_genesis {
                    return Err(err("incoming root history changed original signed body"));
                }
                let id = manifest.last_applied.ok_or_else(|| {
                    err("incoming root history requires complete full applied identity")
                })?;
                h.require_applied(id).map_err(ioerr)?;
                let marker = if h == old && old.marker.ready.is_some() {
                    old.marker.clone()
                } else {
                    h.recover_local_marker(&old.marker, id).map_err(ioerr)?
                };
                batch
                    .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&raw))
                    .map_err(ioerr)?;
                if marker != old.marker {
                    batch
                        .put(
                            Family::HardState,
                            ROOT_GENESIS_KEY,
                            &marker.encode().map_err(ioerr)?,
                        )
                        .map_err(ioerr)?;
                }
                Ok(())
            }
            _ => Err(err(
                "incoming root history lacks exact original committed owner/current authorization",
            )),
        }
    }
    /// Controlled domain-state test only, never root bootstrap evidence. A
    /// fresh empty owner may install a complete canonical Ready fixture and
    /// its exact matching marker in the same selector; later fixtures cannot
    /// change either history or marker. No production ingress can call this.
    #[cfg(test)]
    fn stage_fixture_root_history(
        &self,
        view: &ReadView<'_>,
        selected: &Selected,
        next: u64,
        manifest: &SnapshotManifest,
        apply: ApplyLimits,
        batch: &mut AtomicBatch,
    ) -> io::Result<()> {
        use meta_protocol::root::genesis::{
            root_genesis_history_key, RootGenesisHistory, ROOT_GENESIS_KEY,
        };
        let old = self.selected_root_history(view, selected)?;
        let incoming = view
            .read(
                Family::State,
                &root_genesis_history_key(next).map_err(ioerr)?,
            )
            .map_err(ioerr)?;
        match (old, incoming) {
            (None, None) => Ok(()),
            (Some((raw, old)), Some(wire)) => {
                let h = RootGenesisHistory::decode(&wire).map_err(ioerr)?;
                if h != old {
                    return Err(err("controlled fixture cannot alter original root history"));
                }
                batch
                    .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&raw))
                    .map_err(ioerr)?;
                Ok(())
            }
            (None, Some(wire)) => {
                if selected.applied.0.is_some() {
                    return Err(err("controlled root fixture requires pristine local owner"));
                }
                let (lo, hi) = state::generation_range(selected.generation).map_err(ioerr)?;
                for family in [StateFamily::State, StateFamily::Auxiliary] {
                    let mut cursor = view
                        .state_cursor(family, ScanStart::Inclusive(&lo), Some(&hi))
                        .map_err(ioerr)?;
                    let page = cursor.next_page(1, apply.scan_bytes).map_err(ioerr)?;
                    if !page.records.is_empty() || page.has_more {
                        return Err(err("controlled root fixture requires empty selected state"));
                    }
                }
                let h = RootGenesisHistory::decode(&wire).map_err(ioerr)?;
                h.require_applied(manifest.last_applied.ok_or_else(|| {
                    err("controlled root fixture requires exact full applied identity")
                })?)
                .map_err(ioerr)?;
                if h.marker.ready.is_none() || h.marker.retention_released.is_some() {
                    return Err(err(
                        "controlled root fixture may seed Ready only, not retention release",
                    ));
                }
                batch
                    .compare(Family::HardState, ROOT_GENESIS_KEY, None)
                    .map_err(ioerr)?;
                batch
                    .put(
                        Family::HardState,
                        ROOT_GENESIS_KEY,
                        &h.marker.encode().map_err(ioerr)?,
                    )
                    .map_err(ioerr)?;
                Ok(())
            }
            _ => Err(err(
                "controlled root fixture cannot remove original history",
            )),
        }
    }
    pub(in crate::replica) fn install(
        &self,
        inner: &Inner,
        expected: &SnapshotMetaOf<MetaConfig>,
        data: SnapshotData,
    ) -> io::Result<()> {
        let (mut data, provenance) = data.into_parts();
        if matches!(&provenance, Provenance::IncomingPending(_)) {
            return Err(err(
                "unqualified external snapshot proof cannot enter selector",
            ));
        }
        if let Some(horizon) = inner.live.get() {
            if let Some(id) = expected.last_log_id.as_ref() {
                horizon.check_id(id)?;
            }
            if let Some(id) = expected.last_membership.log_id().as_ref() {
                horizon.check_id(id)?;
            }
        }
        let raw = data.manifest().to_vec();
        // Complete content/metadata validation before allocation or selection.
        let manifest = self.validate_artifact(data.read_handle()?, &raw, inner.apply_limits)?;
        if self.library_meta(&manifest)? != *expected {
            return Err(err(
                "snapshot library metadata differs from canonical manifest",
            ));
        }
        let view = inner.db.read_view().map_err(ioerr)?;
        let old = inner.selected(&view)?;
        let root_history = self.selected_root_history(&view, &old)?;
        if matches!(&provenance, Provenance::Incoming(_))
            && root_history
                .as_ref()
                .is_some_and(|(_, h)| h.marker.ready.is_none())
        {
            return Err(err("root Ready has not been applied locally"));
        }
        let incoming = manifest.last_applied.map(log_to_library);
        if let Provenance::LocalCaptured(owner) = &provenance {
            if !owner.same_instance(&inner.db) || incoming != old.applied.0 {
                return Err(err(
                    "local capture cannot install another owner or applied boundary",
                ));
            }
        }
        #[cfg(test)]
        if let Provenance::Fixture(owner) = &provenance {
            if !owner.same_instance(&inner.db) {
                return Err(err("test fixture belongs to another original owner"));
            }
        }
        if let Some(current) = old.applied.0.as_ref() {
            let Some(next) = incoming.as_ref() else {
                return Err(err("snapshot would regress applied boundary"));
            };
            if next.index() < current.index()
                || next < current
                || (next.index() == current.index() && next != current)
            {
                return Err(err(
                    "snapshot would regress or conflict with applied boundary",
                ));
            }
        }
        if incoming == old.applied.0 {
            if self.library_meta(&manifest)?.last_membership != old.applied.1 {
                return Err(err("same applied snapshot membership conflict"));
            }
            let (_, existing) = self.scan(
                &view,
                old.generation,
                &manifest,
                inner.apply_limits,
                io::sink(),
                false,
            )?;
            if existing != manifest.content {
                return Err(err("same applied snapshot state content conflict"));
            }
            let selected_raw = view
                .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
                .map_err(ioerr)?;
            if selected_raw.as_deref() == Some(raw.as_slice()) {
                let mut final_check = if let Provenance::Incoming(check) = provenance {
                    let mut no_mutation = AtomicBatch::new(inner.limits);
                    let deadline = self.stage_install_grants(
                        &view,
                        &old,
                        &manifest,
                        &check.grants,
                        check.observed_at,
                        &mut no_mutation,
                    )?;
                    Some((check, deadline))
                } else {
                    None
                };
                drop(view);
                let selected = self
                    .selected_snapshot(inner)?
                    .ok_or_else(|| err("exact replay missing selected artifact"))?;
                if selected.snapshot.manifest() != raw.as_slice() || selected.meta != *expected {
                    return inner.corrupt("exact snapshot replay disagrees with selected artifact");
                }
                if let Some((check, deadline)) = &mut final_check {
                    check.require_live(*deadline)?;
                }
                // Original exact durable snapshot installation replay. Never
                // allocate another generation or rewrite state on lost ACK.
                return Ok(());
            }
        }
        if let Provenance::Incoming(check) = &provenance {
            // External proof already consumed outside this state gate.
            // Reject stale local role/grant before allocation; compare the
            // exact same selected authority in the final physical CAS.
            let mut no_mutation = AtomicBatch::new(inner.limits);
            self.stage_install_grants(
                &view,
                &old,
                &manifest,
                &check.grants,
                check.observed_at,
                &mut no_mutation,
            )?;
        }
        drop(view);
        if matches!(&provenance, Provenance::LocalCaptured(_)) {
            return Err(err(
                "local capture is not exact already-selected snapshot replay",
            ));
        }
        self.collect_retired(inner)?;
        self.collect_artifacts(inner)?;
        let view = inner.db.read_view().map_err(ioerr)?;
        let old = inner.selected(&view)?;
        let high_raw = Self::get(&view, Family::HardState, GENERATION_HIGH_WATER_KEY)?;
        let high = state::decode_active_generation(&high_raw).map_err(ioerr)?;
        if high < old.generation {
            return inner.corrupt("generation high water precedes active generation");
        }
        // High-water is a never-reused identity, not a lifetime allocation
        // quota. Bound ACTUAL retained inactive rows and bytes instead.
        let (retired_records, retired_bytes) =
            self.inactive_usage(&view, old.generation, high, inner.apply_limits)?;
        let mut old_manifest = manifest.clone();
        old_manifest.last_applied = old.applied.0.as_ref().map(log_from_library);
        old_manifest.membership = stored_from_library(&old.applied.1);
        let (_, old_content) = self.scan(
            &view,
            old.generation,
            &old_manifest,
            inner.apply_limits,
            io::sink(),
            false,
        )?;
        if retired_records
            .checked_add(old_content.records.max(manifest.content.records))
            .is_none_or(|n| n > self.runtime.max_inactive_records)
            || retired_bytes
                .checked_add(old_content.bytes.max(manifest.content.bytes))
                .is_none_or(|n| n > self.runtime.max_inactive_bytes)
        {
            return Err(err(
                "snapshot inactive generation capacity insufficient; preserve old state",
            ));
        }
        let next = high
            .checked_add(1)
            .ok_or_else(|| err("snapshot generation identity exhausted"))?;
        let next_raw = state::encode_active_generation(next).map_err(ioerr)?;
        let previous_snapshot = view
            .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
            .map_err(ioerr)?;
        // Confirm both inactive generation ranges are empty; never reuse an
        // interrupted or uncertain generation id.
        let (start, end) = state::generation_range(next).map_err(ioerr)?;
        for family in [StateFamily::State, StateFamily::Auxiliary] {
            let mut c = view
                .state_cursor(family, ScanStart::Inclusive(&start), Some(&end))
                .map_err(ioerr)?;
            if !c
                .next_page(1, inner.apply_limits.scan_bytes)
                .map_err(ioerr)?
                .records
                .is_empty()
            {
                return inner.corrupt("unallocated generation already has records");
            }
        }
        drop(view);
        let mut allocation = AtomicBatch::new(inner.limits);
        allocation
            .compare(
                Family::HardState,
                GENERATION_HIGH_WATER_KEY,
                Some(&high_raw),
            )
            .map_err(ioerr)?;
        allocation
            .compare(
                Family::HardState,
                ACTIVE_GENERATION_KEY,
                Some(&old.selector_raw),
            )
            .map_err(ioerr)?;
        allocation
            .put(Family::HardState, GENERATION_HIGH_WATER_KEY, &next_raw)
            .map_err(ioerr)?;
        if inner.db.commit(allocation).map_err(ioerr)? != CommitOutcome::Applied {
            return inner.corrupt("generation allocation changed");
        }

        // The incoming local transport already sealed the exact artifact
        // under THIS store's live immutable lease. Reuse after original
        // full validation; a distinct actual replica needs one bounded copy.
        let mut data = if self.artifacts.owns(&data)? {
            data
        } else {
            let mut local_stage = self.artifacts.new_stage(manifest.content.bytes)?;
            {
                use std::io::Read;
                let cap = manifest
                    .content
                    .bytes
                    .checked_add(1)
                    .ok_or_else(|| err("snapshot transport bound overflow"))?;
                let copied = io::copy(&mut data.read_handle()?.take(cap), local_stage.writer())?;
                if copied != manifest.content.bytes {
                    return Err(err("incoming snapshot file length differs from manifest"));
                }
            }
            self.artifacts.seal(
                local_stage,
                raw.clone(),
                self.limits.max_stream_bytes,
                |file, m| {
                    self.validate_artifact(file, m, inner.apply_limits)
                        .map(|_| ())
                },
            )?
        };

        let prefix = state::generation_prefix(next).map_err(ioerr)?;
        let mut stage_batch = AtomicBatch::new(inner.limits);
        let mut count = 0usize;
        let mut bytes = 0usize;
        read_snapshot(
            data.read_handle()?,
            &manifest,
            &self.cluster,
            &self.group,
            self.limits,
            |f, k, v| {
                self.typed(&manifest, f, k, v, inner.apply_limits)
                    .map(|r| r.required_features)
            },
            |family, relative, value| {
                let mut key = prefix.clone();
                key.extend(relative);
                let amount = key
                    .len()
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(value.len()))
                    .ok_or_else(|| err("snapshot stage byte overflow"))?;
                if amount > self.runtime.stage_bytes {
                    return Err(err("snapshot record exceeds stage batch"));
                }
                if count >= self.runtime.stage_records
                    || bytes
                        .checked_add(amount)
                        .is_none_or(|n| n > self.runtime.stage_bytes)
                {
                    self.flush_stage(inner, &mut stage_batch, &mut count, &mut bytes)?;
                }
                let cf = match family {
                    SnapshotFamily::State => Family::State,
                    SnapshotFamily::Auxiliary => Family::Auxiliary,
                };
                stage_batch.compare(cf, &key, None).map_err(ioerr)?;
                stage_batch.put(cf, &key, value).map_err(ioerr)?;
                count += 1;
                bytes += amount;
                Ok(())
            },
        )?;
        self.flush_stage(inner, &mut stage_batch, &mut count, &mut bytes)?;

        // Full independently re-read staged generation: exact hash/count,
        // every typed value and original local reference closure.
        let view = inner.db.read_view().map_err(ioerr)?;
        let (_, actual) = self.scan(
            &view,
            next,
            &manifest,
            inner.apply_limits,
            io::sink(),
            false,
        )?;
        if actual != manifest.content {
            return inner.corrupt("staged generation differs from canonical content");
        }
        // The sole selected-state owner consumes the original proof after
        // complete staging/readback, checks exact current co-located durable
        // grant/route/anchor/clock, and adds their CAS to the selector batch.
        let mut select = AtomicBatch::new(inner.limits);
        let mut final_check: Option<(
            FinalGrantCheck,
            Option<meta_protocol::command::InstantValue>,
        )> = match provenance {
            Provenance::Incoming(check) => {
                let deadline = self.stage_install_grants(
                    &view,
                    &old,
                    &manifest,
                    &check.grants,
                    check.observed_at,
                    &mut select,
                )?;
                self.stage_root_history(&view, &old, next, &manifest, true, &mut select)?;
                Some((check, deadline))
            }
            Provenance::IncomingPending(_) => {
                return Err(err(
                    "unqualified external snapshot proof cannot activate a generation",
                ))
            }
            Provenance::LocalCaptured(_) => {
                return Err(err("local snapshot cannot activate a new generation"))
            }
            #[cfg(test)]
            Provenance::Fixture(_) => {
                self.require_empty_archive_fixture(&view, next, inner.apply_limits)?;
                self.stage_fixture_root_history(
                    &view,
                    &old,
                    next,
                    &manifest,
                    inner.apply_limits,
                    &mut select,
                )?;
                None
            }
        };
        drop(view);
        // SnapshotData was validated and immutable durable file published by
        // the one local artifact owner; no remote path or alternate authority.
        for (key, value) in [
            (ACTIVE_GENERATION_KEY, Some(old.selector_raw.as_slice())),
            (GENERATION_HIGH_WATER_KEY, Some(next_raw.as_slice())),
            (LAST_APPLIED_KEY, old.applied_raw.as_deref()),
            (APPLIED_MEMBERSHIP_KEY, Some(old.membership_raw.as_slice())),
            (SNAPSHOT_SELECTION_KEY, previous_snapshot.as_deref()),
        ] {
            select
                .compare(Family::HardState, key, value)
                .map_err(ioerr)?
        }
        select
            .put(Family::HardState, ACTIVE_GENERATION_KEY, &next_raw)
            .map_err(ioerr)?;
        if let Some(id) = manifest.last_applied {
            select
                .put(
                    Family::HardState,
                    LAST_APPLIED_KEY,
                    &id.encode().map_err(ioerr)?,
                )
                .map_err(ioerr)?;
        } else {
            select
                .delete(Family::HardState, LAST_APPLIED_KEY)
                .map_err(ioerr)?;
        }
        select
            .put(
                Family::HardState,
                APPLIED_MEMBERSHIP_KEY,
                &manifest
                    .membership
                    .encode(self.limits.membership)
                    .map_err(ioerr)?,
            )
            .map_err(ioerr)?;
        select
            .put(Family::HardState, SNAPSHOT_SELECTION_KEY, &raw)
            .map_err(ioerr)?;
        // The physical original writer owns the final deadline sample after
        // mutex/CAS and native WriteBatch construction, just before sync WAL.
        // This callback only samples the already-authenticated local clock;
        // no provider/network/role mint or storage mutation inside it.
        match inner.db.commit_checked(select, || {
            if let Some((check, deadline)) = &mut final_check {
                check
                    .require_live(*deadline)
                    .map_err(|_| meta_storage::GroupError::CommitAdmissionRejected)?;
            }
            Ok(())
        }) {
            Ok(CommitOutcome::Applied) => (),
            Ok(CommitOutcome::CompareFailed) => {
                return inner.corrupt("snapshot selector CAS failed")
            }
            Err(meta_storage::GroupError::CommitAdmissionRejected) => {
                return Err(err(
                    "snapshot original grant expired before physical selector commit",
                ))
            }
            Err(e) => return Err(ioerr(e)),
        }
        // Previously active generation remains inaccessible to ordinary
        // reads. Later bounded reader-drain owner performs safe reclamation.
        Ok(())
    }
}
