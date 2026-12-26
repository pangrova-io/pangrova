//! Physical admission limits for capture, staging, publication and archive verification.
use super::{err, ioerr};
use meta_protocol::{
    index::DEPTH,
    index::pages::MAX_PAGE_BYTES,
    receipt::archive::{
        retention::FEATURE_ARCHIVE,
        snapshot::{SnapshotArchiveBudget, MAX_HOT_PROOF_ROWS},
    },
    snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
    snapshot::{SnapshotLimits, SnapshotManifest},
    state,
    storage::max_encoded_envelope_bytes,
    watch::FEATURE_WATCH_JOURNAL,
    worker,
};
use meta_state_machine::ApplyLimits;
use std::io;

#[derive(Clone, Copy)]
pub struct SnapshotRuntimeLimits {
    pub stage_records: usize,
    pub stage_bytes: usize,
    pub artifact_files: usize,
    pub artifact_bytes: u64,
    pub max_inactive_records: u64,
    pub max_inactive_bytes: u64,
    pub gc_records: usize,
    pub gc_bytes: usize,
    pub uniqueness_records: usize,
    pub uniqueness_bytes: usize,
}

/// The selector reserves ten data operations and two genesis marker operations
/// before accounting for any scope-specific grant comparisons.
fn selector_base_bytes(key: usize, value: usize) -> Option<usize> {
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::max_encoded_bytes().ok()?;
    key.checked_add(value)?
        .checked_mul(10)?
        .checked_add(key.checked_add(marker)?.checked_mul(2)?)
}

fn grant_scope_capacity(
    batch: meta_storage::BatchLimits,
    snapshot: SnapshotLimits,
) -> io::Result<usize> {
    let key = snapshot
        .max_key_bytes
        .checked_add(9)
        .ok_or_else(|| err("snapshot grant key bound overflow"))?;
    let value = state::max_state_value_bytes().map_err(ioerr)?;
    let manifest = max_encoded_envelope_bytes(snapshot.max_manifest_bytes).map_err(ioerr)?;
    let base = selector_base_bytes(key, manifest.max(snapshot.max_value_bytes))
        .ok_or_else(|| err("snapshot selector base bound overflow"))?;
    let per_scope = key
        .checked_add(value)
        .and_then(|n| n.checked_mul(9))
        .and_then(|n| n.checked_add(key.checked_add(snapshot.max_value_bytes)?))
        .ok_or_else(|| err("snapshot grant compare byte overflow"))?;
    let mut result = 0;
    for n in 1usize..=4096 {
        let entries = n
            .checked_mul(10)
            .and_then(|v| v.checked_add(12))
            .ok_or_else(|| err("snapshot grant compare entries overflow"))?;
        let total = per_scope
            .checked_mul(n)
            .and_then(|v| v.checked_add(base))
            .ok_or_else(|| err("snapshot grant compare total overflow"))?;
        if !batch.covers(
            entries,
            key,
            value.max(manifest).max(snapshot.max_value_bytes),
            total,
        ) {
            break;
        }
        result = n;
    }
    if result == 0 {
        return Err(err(
            "physical selector cannot cover one original scoped snapshot grant",
        ));
    }
    Ok(result)
}

#[cfg(test)]
pub(crate) fn qualification_grant_batch_bytes(
    snapshot: SnapshotLimits,
    entries: usize,
    key: usize,
    value: usize,
    scopes: usize,
    ceiling: usize,
) -> io::Result<usize> {
    // Derive the smallest actual complete selector bound with the production
    // checker itself: no duplicate physical accounting formula or weaker test
    // configuration. This is a read-only bounded search, not a data allocation.
    let covers = |total| {
        meta_storage::BatchLimits::new(entries, key, value, total)
            .ok()
            .and_then(|b| grant_scope_capacity(b, snapshot).ok())
            .is_some_and(|n| n >= scopes)
    };
    if scopes == 0 || !covers(ceiling) {
        return Err(err("fixture selector cannot cover signed scope roster"));
    }
    let (mut lower, mut upper) = (1, ceiling);
    while lower < upper {
        let middle = lower + (upper - lower) / 2;
        if covers(middle) {
            upper = middle
        } else {
            lower = middle + 1
        }
    }
    Ok(lower)
}

/// Smallest actual scan byte bound for the existing fully qualified root
/// fixture, without weakening any production configuration check.
#[cfg(test)]
pub(crate) fn qualification_min_scan_bytes(
    batch: meta_storage::BatchLimits,
    entry: meta_protocol::storage::entry::EntryLimits,
    apply: ApplyLimits,
    snapshot: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
    ceiling: usize,
) -> io::Result<usize> {
    let covers = |n| {
        require_configuration(
            batch,
            entry,
            ApplyLimits {
                scan_bytes: n,
                ..apply
            },
            snapshot,
            runtime,
        )
    };
    let (mut lower, mut upper) = (apply.scan_bytes, ceiling);
    if lower > upper {
        return Err(err("invalid original fixture scan byte search"));
    }
    covers(upper)?;
    while lower < upper {
        let mid = lower + (upper - lower) / 2;
        if covers(mid).is_ok() {
            upper = mid
        } else {
            lower = mid + 1
        }
    }
    covers(lower)?;
    if lower > apply.scan_bytes && covers(lower - 1).is_ok() {
        return Err(err("original scan byte search was not minimal"));
    }
    Ok(lower)
}

/// Validate the physical limits before opening the group and reuse the
/// resulting scoped-grant capacity when constructing its snapshot owner.
pub(super) fn require_configuration(
    batch: meta_storage::BatchLimits,
    entry: meta_protocol::storage::entry::EntryLimits,
    apply: ApplyLimits,
    snapshot: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
) -> io::Result<usize> {
    apply.require_physical(batch, entry.membership.max_payload_bytes)?;
    let worker_enabled = entry.supported_features & worker::FEATURE_WORKER_REGISTRY != 0;
    let source_enabled =
        entry.supported_features & meta_protocol::source::acl::FEATURE_SOURCE_PUBLICATION != 0;
    meta_protocol::managed::format::require_source_feature_pair(entry.supported_features)
        .map_err(ioerr)?;
    meta_protocol::managed::format::require_source_feature_pair(snapshot.supported_features)
        .map_err(ioerr)?;
    if (worker_enabled || source_enabled) != (entry.supported_features & FEATURE_WATCH_JOURNAL != 0)
    {
        return Err(err(
            "Worker/source domains and mandatory watch feature must activate together",
        ));
    }
    if entry.supported_features & (FEATURE_ARCHIVE | FEATURE_SNAPSHOT_INSTALL_GRANT)
        != (FEATURE_ARCHIVE | FEATURE_SNAPSHOT_INSTALL_GRANT)
    {
        return Err(err(
            "current scope requires archive and original snapshot-install grant features",
        ));
    }
    let grant_scope_capacity = grant_scope_capacity(batch, snapshot)?;
    let normal_overhead = if worker_enabled {
        worker::MAX_WORKER_STATIC_PAYLOAD
            .checked_add(128 * 1024)
            .ok_or_else(|| err("archive worker entry bound overflow"))?
    } else {
        128 * 1024
    };
    let root_enabled =
        entry.supported_features & meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY != 0;
    let coverage_command = if root_enabled {
        meta_protocol::receipt::archive::control::minimum_coverage_command_bytes(
            apply.max_receipt_bytes,
        )
        .map_err(ioerr)?
    } else {
        0
    };
    let min_command = meta_protocol::receipt::archive::control::MIN_ARCHIVE_COMMAND_BYTES
        .max(coverage_command)
        .max(
            normal_overhead
                .checked_add(apply.max_receipt_bytes)
                .ok_or_else(|| err("archive command receipt bound overflow"))?,
        );
    let min_payload = min_command
        .checked_add(37)
        .ok_or_else(|| err("archive entry payload overflow"))?;
    let encoded = entry.max_encoded_entry_bytes().map_err(ioerr)?;
    if entry.max_command_bytes < min_command
        || entry.max_entry_payload_bytes < min_payload
        || !batch.covers(
            1,
            8,
            encoded,
            encoded
                .checked_add(8)
                .ok_or_else(|| err("archive encoded entry overflow"))?,
        )
    {
        return Err(err(
            "configured physical entry cannot cover canonical archive path/receipt command",
        ));
    }

    if worker_enabled {
        meta_state_machine::worker::WorkerApplyLimits {
            max_receipt_payload: apply.max_receipt_bytes,
        }
        .require_physical(batch, entry.membership.max_payload_bytes)?;
    }
    if runtime.max_inactive_records < snapshot.max_records
        || runtime.max_inactive_bytes < snapshot.max_stream_bytes
        || runtime.stage_records == 0
        || runtime.stage_bytes == 0
        || runtime.gc_records == 0
        || runtime.gc_bytes == 0
        || runtime.uniqueness_records == 0
        || runtime.uniqueness_bytes == 0
    {
        return Err(err("invalid local snapshot owner contract"));
    }
    let a = entry.membership;
    let b = snapshot.membership;
    if a.max_configs != b.max_configs
        || a.max_voters_per_config != b.max_voters_per_config
        || a.max_nodes != b.max_nodes
        || a.max_endpoint_bytes != b.max_endpoint_bytes
        || a.max_payload_bytes != b.max_payload_bytes
        || entry.supported_features != snapshot.supported_features
    {
        return Err(err("snapshot and actual entry canonical limits disagree"));
    }
    let key = snapshot
        .max_key_bytes
        .checked_add(9)
        .ok_or_else(|| err("snapshot key bound overflow"))?;
    let mut min_value = state::max_state_value_bytes()
        .map_err(ioerr)?
        .max(max_encoded_envelope_bytes(apply.max_receipt_bytes).map_err(ioerr)?);
    min_value = min_value.max(max_encoded_envelope_bytes(64 * 1024).map_err(ioerr)?);
    if worker_enabled {
        min_value = min_value.max(
            max_encoded_envelope_bytes(worker::MAX_WORKER_STATIC_PAYLOAD).map_err(ioerr)?,
        );
    }
    if root_enabled {
        min_value = min_value
            .max(meta_protocol::receipt::archive::backup::max_encoded_bytes().map_err(ioerr)?)
            .max(
                meta_protocol::group::provision::GroupProvisionWitness::max_encoded_bytes()
                    .map_err(ioerr)?,
            )
            .max(
                max_encoded_envelope_bytes(
                    meta_protocol::receipt::archive::safety::MAX_BARRIER_BYTES,
                )
                .map_err(ioerr)?,
            );
    }
    if source_enabled {
        min_value = min_value
            .max(meta_protocol::source::policy::max_source_value_bytes().map_err(ioerr)?);
    }
    if entry.supported_features & meta_protocol::task::window::FEATURE_TASK_WINDOW != 0 {
        min_value = min_value
            .max(
                meta_protocol::task::window::TaskWindowRoot::max_encoded_bytes()
                    .map_err(ioerr)?,
            )
            .max(
                meta_protocol::task::window::TaskWindowSlot::max_encoded_bytes()
                    .map_err(ioerr)?,
            );
    }
    let min_key = state::max_state_key_bytes()
        .max(if worker_enabled {
            worker::max_worker_key_bytes()
        } else {
            0
        })
        .max(if source_enabled {
            meta_protocol::source::policy::max_source_key_bytes()
        } else {
            0
        })
        .max(meta_protocol::execution::owner::max_window_key_bytes());
    let min_record = min_key
        .checked_add(min_value)
        .ok_or_else(|| err("snapshot record bound overflow"))?;
    let min_mutation = min_key
        .checked_mul(2)
        .and_then(|n| n.checked_add(min_value))
        .ok_or_else(|| err("snapshot mutation bound overflow"))?;
    if snapshot.max_records == 0
        || key < min_key
        || snapshot.max_value_bytes < min_value
        || snapshot.max_stream_bytes < u64::try_from(min_record).map_err(ioerr)?
        || apply.scan_bytes < min_record
        || snapshot.max_manifest_bytes
            < SnapshotManifest::max_manifest_payload_bytes(entry.membership.max_payload_bytes)
                .map_err(ioerr)?
        || runtime.stage_bytes < min_mutation
        || runtime.gc_bytes < min_mutation
        || u64::try_from(runtime.uniqueness_records).map_err(ioerr)? < snapshot.max_records
        || u64::try_from(runtime.uniqueness_bytes).map_err(ioerr)? < snapshot.max_stream_bytes
        || runtime.artifact_files < 3
        || snapshot
            .max_stream_bytes
            .checked_mul(3)
            .is_none_or(|n| n > runtime.artifact_bytes)
    {
        return Err(err("snapshot configuration cannot cover canonical admitted state and complete uniqueness proof"));
    }
    let entries = runtime
        .stage_records
        .checked_mul(2)
        .ok_or_else(|| err("snapshot stage entries overflow"))?;
    let max_manifest = max_encoded_envelope_bytes(snapshot.max_manifest_bytes).map_err(ioerr)?;
    let select_bytes = selector_base_bytes(key, max_manifest.max(snapshot.max_value_bytes))
        .ok_or_else(|| err("snapshot selector budget overflow"))?;
    let target_marker =
        meta_protocol::group::provision::GroupBootstrapMarker::max_encoded_bytes()
            .map_err(ioerr)?;
    let floor_bound = meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes()
        .map_err(ioerr)?;
    let membership =
        max_encoded_envelope_bytes(snapshot.membership.max_payload_bytes).map_err(ioerr)?;
    let floor_publish_bytes = key
        .checked_mul(6)
        .and_then(|v| v.checked_add(max_manifest.checked_mul(2)?))
        .and_then(|v| v.checked_add(floor_bound))
        .and_then(|v| v.checked_add(snapshot.max_value_bytes))
        .and_then(|v| v.checked_add(membership))
        .and_then(|v| v.checked_add(target_marker))
        .ok_or_else(|| err("floor selector publication bound overflow"))?;
    if !batch.covers(
        6,
        key,
        max_manifest
            .max(snapshot.max_value_bytes)
            .max(membership)
            .max(target_marker)
            .max(floor_bound),
        floor_publish_bytes,
    ) {
        return Err(err(
            "physical batch cannot cover exact floor publication and target marker",
        ));
    }
    let gc_entries = runtime
        .gc_records
        .checked_mul(2)
        .and_then(|n| n.checked_add(2))
        .ok_or_else(|| err("GC operation bound overflow"))?;
    let gc_total = runtime
        .gc_bytes
        .checked_add(
            key.checked_add(max_manifest)
                .and_then(|v| v.checked_mul(2))
                .ok_or_else(|| err("GC selector bound overflow"))?,
        )
        .ok_or_else(|| err("GC byte bound overflow"))?;
    if !batch.covers(entries, key, snapshot.max_value_bytes, runtime.stage_bytes)
        || !batch.covers(
            gc_entries,
            key,
            max_manifest.max(snapshot.max_value_bytes),
            gc_total,
        )
        || !batch.covers(
            12,
            key,
            max_manifest.max(snapshot.max_value_bytes),
            select_bytes,
        )
    {
        return Err(err(
            "physical batch does not cover snapshot stage/selector limits",
        ));
    }
    Ok(grant_scope_capacity)
}

/// Each hot receipt can traverse one authenticated index path, including
/// the leaf. The caller supplies its independently authorized scope count.
pub(in crate::state_machine) fn archive_proof_budget(
    limits: SnapshotLimits,
    max_scopes: usize,
) -> io::Result<SnapshotArchiveBudget> {
    let max_hot_records = limits.max_records.min(MAX_HOT_PROOF_ROWS);
    let max_page_reads = max_hot_records
        .checked_mul(DEPTH as u64 + 1)
        .ok_or_else(|| err("snapshot proof global I/O bound overflow"))?;
    let max_page_bytes = max_page_reads
        .checked_mul(MAX_PAGE_BYTES as u64)
        .ok_or_else(|| err("snapshot proof global bytes overflow"))?;
    Ok(SnapshotArchiveBudget {
        max_scopes,
        max_hot_records,
        max_hot_bytes: limits.max_stream_bytes,
        max_page_reads,
        max_page_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::storage::MembershipLimits;

    #[test]
    fn archive_proof_caps_hot_rows_without_changing_authorized_scopes() {
        let mut limits = SnapshotLimits {
            membership: MembershipLimits {
                max_configs: 4,
                max_voters_per_config: 16,
                max_nodes: 32,
                max_endpoint_bytes: 256,
                max_payload_bytes: 4096,
            },
            supported_features: FEATURE_ARCHIVE,
            max_manifest_bytes: 65536,
            max_records: 0,
            max_stream_bytes: 2 * 1024 * 1024,
            max_key_bytes: 2048,
            max_value_bytes: 131072,
        };
        for (records, expected) in [
            (1, 1),
            (MAX_HOT_PROOF_ROWS, MAX_HOT_PROOF_ROWS),
            (u64::MAX, MAX_HOT_PROOF_ROWS),
        ] {
            limits.max_records = records;
            for scopes in [1, 4, 4096] {
                let budget = archive_proof_budget(limits, scopes).unwrap();
                assert_eq!(budget.max_scopes, scopes);
                assert_eq!(budget.max_hot_bytes, limits.max_stream_bytes);
                assert_eq!(budget.max_hot_records, expected);
                assert_eq!(budget.max_page_reads, expected * 257);
                assert_eq!(
                    budget.max_page_bytes,
                    expected * 257 * MAX_PAGE_BYTES as u64
                );
            }
        }
    }
}
