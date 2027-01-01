//! Nonroot target bootstrap snapshot path.
use super::super::{err, ioerr, SnapshotOwner};
use meta_protocol::{
    snapshot::{SnapshotContent, SnapshotFamily, SnapshotManifest, SnapshotWriter},
    state::{self, SNAPSHOT_SELECTION_KEY},
};
use meta_state_machine::ApplyLimits;
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::io;

impl SnapshotOwner {
    pub(super) fn scan_target_bootstrap<W: io::Write>(
        &self,
        view: &ReadView<'_>,
        generation: u64,
        manifest: &SnapshotManifest,
        apply: ApplyLimits,
        raw: Vec<u8>,
        mut writer: SnapshotWriter<W>,
        allow_partial_reopen: bool,
    ) -> io::Result<(W, SnapshotContent)> {
        let (start, end) = state::generation_range(generation).map_err(ioerr)?;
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
        let marker =
            meta_protocol::group::provision::GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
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
        let cap_key = meta_protocol::root::scope::group_capacity_key(generation).map_err(ioerr)?;
        let cap_raw = view.read(Family::State, &cap_key).map_err(ioerr)?;
        match (marker.committed_at, cap_raw.as_ref()) {
            (None, None) => {
                if manifest.membership.log_id.is_some() {
                    marker
                        .require_initial_membership(&manifest.membership, self.limits.membership)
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
                let (r, cap) =
                    meta_protocol::root::scope::GroupScopeCapacity::decode(raw).map_err(ioerr)?;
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
        writer.finish()
    }
}
