//! Deterministic capacity used by committed apply.
//!
//! Replicated application may only depend on committed commands, committed
//! state, and protocol constants. Local physical configuration
//! (`ApplyLimits`/`CommittedCapacity`/`EntryLimits`/`BatchLimits`) is validated
//! once at claim/startup via [`CommittedCapacity::require_local`] and must
//! cover the committed capacity before the group serves any command.
use meta_protocol::{
    group::provision::{GroupBootstrapBody, GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY},
    root::genesis::{RootGenesisBody, RootGenesisHistory},
    state::ReceiptBudget,
    storage::{CodecError, MembershipLimits},
};
use meta_storage::{BatchLimits, Family, ReadView};
use std::io;

/// Deterministic upper bound for any canonical membership accepted by the
/// protocol codecs. Protocol descriptors cap replica nodes at 32, configs at
/// 2, configs at 5 voters, and endpoint text at 4096 bytes; these limits are
/// generous enough to decode every valid committed membership on every voter.
pub const PROTOCOL_MEMBERSHIP_LIMITS: MembershipLimits = MembershipLimits {
    max_configs: 4,
    max_voters_per_config: 16,
    max_nodes: 32,
    max_endpoint_bytes: 4096,
    max_payload_bytes: 320 * 1024,
};

/// Union of every committed feature bit this protocol version defines.
/// Local support is checked at claim/startup; apply itself only compares
/// against this deterministic constant.
pub const PROTOCOL_SUPPORTED_FEATURES: u64 = meta_protocol::command::FEATURE_RENEW_OWNED
    | meta_protocol::worker::FEATURE_WORKER_REGISTRY
    | meta_protocol::coordinator::FEATURE_COORDINATOR
    | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
    | meta_protocol::watch::FEATURE_WATCH_JOURNAL
    | meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
    | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
    | meta_protocol::source::acl::FEATURE_SOURCE_PUBLICATION
    | meta_protocol::task::window::FEATURE_TASK_WINDOW
    | meta_protocol::journal::acceptance::FEATURE_QUERY_JOURNAL
    | meta_protocol::managed::format::FEATURE_MANAGED_FORMAT
    | meta_protocol::managed::iceberg::FEATURE_MANAGED_ICEBERG_CATALOG;

/// Deterministic maximum canonical key length derived from protocol helpers.
pub fn protocol_max_key_bytes() -> usize {
    meta_protocol::state::max_state_key_bytes()
        .max(meta_protocol::source::policy::max_source_key_bytes())
        .max(meta_protocol::execution::owner::max_window_key_bytes())
        .max(meta_protocol::journal::acceptance::max_journal_key_bytes())
        .max(meta_protocol::worker::max_worker_key_bytes())
}

/// Deterministic maximum canonical state value length derived from protocol
/// bounds. Failure to compute a protocol constant falls back to `usize::MAX`
/// so apply never panics; the derived bound is deterministic on every voter.
pub fn protocol_max_value_bytes() -> Result<usize, CodecError> {
    let mut max = meta_protocol::state::max_state_value_bytes()?;
    for value in [
        meta_protocol::root::directory::max_group_encoded_bytes()?,
        meta_protocol::root::directory::max_encoded_actor_bytes()?,
        meta_protocol::root::directory::max_encoded_actor_process_bytes()?,
        meta_protocol::source::policy::max_source_value_bytes()?,
        meta_protocol::source::session::max_sql_session_cell_bytes()?,
        meta_protocol::source::session::max_sql_session_head_bytes()?,
        meta_protocol::source::bootstrap::import::max_encoded_progress_bytes()?,
        meta_protocol::storage::max_encoded_envelope_bytes(
            meta_protocol::journal::acceptance::MAX_ACCEPTANCE_RECORD_BYTES,
        )?,
        meta_protocol::execution::owner::max_window_value_bytes()?,
        meta_protocol::receipt::archive::backup::max_encoded_bytes()?,
        meta_protocol::receipt::archive::safety::MAX_BARRIER_BYTES,
        meta_protocol::scope::recovery::slots::RecoveryRoleSlots::max_encoded_bytes()?,
        meta_protocol::scope::recovery::slots::RecoveryGrantSlots::max_encoded_bytes()?,
        meta_protocol::snapshot::role::max_encoded_bytes()?,
        meta_protocol::snapshot::grant::max_encoded_bytes()?,
        meta_protocol::group::provision::GroupProvisionWitness::max_encoded_bytes()?,
        meta_protocol::storage::max_encoded_envelope_bytes(
            meta_protocol::worker::MAX_WORKER_STATIC_PAYLOAD,
        )?,
        meta_protocol::storage::max_encoded_envelope_bytes(
            meta_protocol::coordinator::MAX_COORDINATOR_RECORD_PAYLOAD,
        )?,
        meta_protocol::storage::max_encoded_envelope_bytes(
            meta_protocol::managed::format::MAX_PAIMON_WIRE_BYTES as usize,
        )?,
        usize::try_from(meta_protocol::watch::max_slot_bytes()?).unwrap_or(usize::MAX),
        meta_protocol::storage::max_encoded_envelope_bytes(
            meta_protocol::source::bootstrap::import::MAX_SOURCE_BOOTSTRAP_PAGE_BYTES,
        )?,
        meta_protocol::storage::max_encoded_envelope_bytes(
            meta_protocol::task::window::MAX_TASK_WINDOW_ROOT_PAYLOAD,
        )?,
    ] {
        max = max.max(value);
    }
    Ok(max)
}

/// Deterministic selection bounds used by the committed source/journal
/// planners instead of local `ApplyLimits.scan_*`.
pub const PROTOCOL_SELECTED_RECORDS: usize =
    meta_protocol::source::policy::MAX_SOURCE_SELECTED_RECORDS;
pub const PROTOCOL_SELECTED_BYTES: usize = meta_protocol::source::policy::MAX_SOURCE_SELECTED_BYTES;
/// Deterministic storage cursor page limits. Physical batch configuration must
/// cover these fixed page bounds at claim/startup.
pub const PROTOCOL_SCAN_PAGE_RECORDS: usize = 16;
pub const PROTOCOL_SCAN_PAGE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CommittedRequirement {
    max_records: u64,
    max_bytes: u64,
    capability_set: u64,
    receipt_budget: Option<(u32, u32)>,
}

/// Deterministic committed capacity for one physical group generation.
/// Field names align with the former snapshot/apply policy limits so callers
/// compare against committed bounds rather than local voter configuration.
#[derive(Clone, Copy, Debug)]
pub struct CommittedCapacity {
    pub membership: MembershipLimits,
    pub supported_features: u64,
    pub max_manifest_bytes: usize,
    pub max_records: u64,
    pub max_stream_bytes: u64,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    /// Committed upper bound for one receipt payload (bytes).
    pub max_receipt_payload: usize,
    /// Committed upper bound for receipt roster anchors.
    pub max_roster_anchors: usize,
    /// Deterministic source/journal selection record bound.
    pub scan_records: usize,
    /// Deterministic source/journal selection byte bound.
    pub scan_bytes: usize,
    committed: Option<CommittedRequirement>,
}

impl CommittedCapacity {
    /// Deterministic protocol-wide bounds for pre-genesis or diagnostic groups
    /// that have no committed genesis/target body yet.
    pub fn protocol_defaults() -> Self {
        Self {
            membership: PROTOCOL_MEMBERSHIP_LIMITS,
            supported_features: PROTOCOL_SUPPORTED_FEATURES,
            max_manifest_bytes:
                meta_protocol::snapshot::SnapshotManifest::max_manifest_payload_bytes(
                    PROTOCOL_MEMBERSHIP_LIMITS.max_payload_bytes,
                )
                .unwrap_or(usize::MAX),
            max_records: u64::MAX,
            max_stream_bytes: u64::MAX,
            max_key_bytes: protocol_max_key_bytes(),
            max_value_bytes: protocol_max_value_bytes().unwrap_or(usize::MAX),
            max_receipt_payload: usize::MAX,
            max_roster_anchors: usize::MAX,
            scan_records: PROTOCOL_SELECTED_RECORDS,
            scan_bytes: PROTOCOL_SELECTED_BYTES,
            committed: None,
        }
    }

    fn with_requirement(
        max_records: u64,
        max_bytes: u64,
        capability_set: u64,
        receipt_budget: Option<(u32, u32)>,
    ) -> Self {
        let mut capacity = Self::protocol_defaults();
        capacity.max_records = max_records;
        capacity.max_stream_bytes = max_bytes;
        capacity.supported_features = PROTOCOL_SUPPORTED_FEATURES;
        capacity.max_receipt_payload = receipt_budget.map_or_else(
            || usize::try_from(max_bytes.min(u32::MAX as u64)).unwrap_or(usize::MAX),
            |(payload, _)| payload as usize,
        );
        capacity.max_roster_anchors = receipt_budget.map_or_else(
            || usize::try_from(max_records.min(u32::MAX as u64)).unwrap_or(usize::MAX),
            |(_, anchors)| anchors as usize,
        );
        capacity.committed = Some(CommittedRequirement {
            max_records,
            max_bytes,
            capability_set,
            receipt_budget,
        });
        capacity
    }

    /// Deterministic capacity from the signed root genesis body.
    pub fn from_root_genesis_body(body: &RootGenesisBody) -> Self {
        Self::with_requirement(
            body.max_group_records,
            body.max_group_bytes,
            body.group.capability_set,
            Some((
                body.receipt_budget.max_receipt_payload,
                body.receipt_budget.max_roster_anchors,
            )),
        )
    }

    /// Deterministic capacity from the signed non-root target body.
    pub fn from_target_body(body: &GroupBootstrapBody) -> Self {
        Self::with_requirement(
            body.max_group_records,
            body.max_group_bytes,
            body.capability_set,
            None,
        )
    }

    /// Derive committed capacity from the selected durable generation body.
    /// Falls back to protocol defaults only when no committed genesis/target
    /// body exists yet (pre-genesis or synthetic diagnostic fixtures).
    pub fn from_view(view: &ReadView<'_>, generation: u64) -> io::Result<Self> {
        let history_key =
            meta_protocol::root::genesis::root_genesis_history_key(generation).map_err(ioerr)?;
        if let Some(raw) = view.read(Family::State, &history_key).map_err(ioerr)? {
            let (_, body) = RootGenesisHistory::decode_with_body(&raw).map_err(ioerr)?;
            return Ok(Self::from_root_genesis_body(&body));
        }
        if let Some(raw) = view
            .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
            .map_err(ioerr)?
        {
            let marker = GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
            let body = marker.body().map_err(ioerr)?;
            return Ok(Self::from_target_body(&body));
        }
        Ok(Self::protocol_defaults())
    }

    /// Whether a committed protocol policy's receipt budget fits committed
    /// group capacity. Deterministic on every voter.
    pub fn admit_receipt_budget(&self, budget: &ReceiptBudget) -> bool {
        usize::try_from(budget.max_roster_anchors).is_ok_and(|v| v <= self.max_roster_anchors)
            && usize::try_from(budget.max_receipt_payload)
                .is_ok_and(|v| v <= self.max_receipt_payload)
    }

    pub fn require_committed_budget(&self, budget: &ReceiptBudget) -> io::Result<()> {
        if !self.admit_receipt_budget(budget) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "committed policy receipt budget exceeds committed group capacity",
            ));
        }
        Ok(())
    }

    /// Deterministic protocol snapshot limits derived from committed capacity.
    pub fn protocol_snapshot_limits(self) -> meta_protocol::snapshot::SnapshotLimits {
        meta_protocol::snapshot::SnapshotLimits {
            membership: self.membership,
            supported_features: self.supported_features,
            max_manifest_bytes: self.max_manifest_bytes,
            max_records: self.max_records,
            max_stream_bytes: self.max_stream_bytes,
            max_key_bytes: self.max_key_bytes,
            max_value_bytes: self.max_value_bytes,
        }
    }

    pub fn page_records(self) -> usize {
        PROTOCOL_SCAN_PAGE_RECORDS
    }
    pub fn page_bytes(self) -> usize {
        PROTOCOL_SCAN_PAGE_BYTES
    }

    /// Whether a capability set only uses protocol-defined feature bits.
    pub fn protocol_supports_features(&self, capability_set: u64) -> bool {
        capability_set & !self.supported_features == 0
    }

    /// Startup/claim validation: local physical configuration must cover the
    /// committed capacity. A failure here prevents the group from serving,
    /// instead of diverging or quarantining later during apply.
    pub fn require_local(
        self,
        apply: crate::ApplyLimits,
        snapshot: meta_protocol::snapshot::SnapshotLimits,
        entry: meta_protocol::storage::entry::EntryLimits,
        batch: BatchLimits,
    ) -> io::Result<()> {
        apply.validate()?;
        apply.require_physical(batch, entry.membership.max_payload_bytes)?;
        let page_value = meta_protocol::state::max_state_value_bytes().map_err(ioerr)?;
        if !batch.covers(
            PROTOCOL_SCAN_PAGE_RECORDS,
            meta_protocol::state::max_state_key_bytes(),
            page_value,
            PROTOCOL_SCAN_PAGE_BYTES,
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local physical batch cannot cover deterministic scan page bounds",
            ));
        }
        let Some(requirement) = self.committed else {
            return Ok(());
        };
        if snapshot.max_records < requirement.max_records
            || snapshot.max_stream_bytes < requirement.max_bytes
            || snapshot.max_key_bytes < meta_protocol::state::max_state_key_bytes()
            || snapshot.max_value_bytes
                < meta_protocol::state::max_state_value_bytes().map_err(ioerr)?
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local snapshot capacity cannot cover committed group capacity",
            ));
        }
        if requirement.capability_set & !entry.supported_features != 0
            || requirement.capability_set & !snapshot.supported_features != 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local supported feature set cannot cover committed group capability",
            ));
        }
        if let Some((receipt_payload, receipt_anchors)) = requirement.receipt_budget {
            if apply.max_receipt_bytes < receipt_payload as usize
                || apply.max_anchors < receipt_anchors as usize
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "local apply capacity cannot cover committed root receipt budget",
                ));
            }
        }
        if requirement.capability_set & meta_protocol::source::acl::FEATURE_SOURCE_PUBLICATION != 0
        {
            meta_protocol::source::policy::require_sql_roster_scan_capacity(
                apply.scan_records,
                apply.scan_bytes,
            )
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "local apply scan capacity cannot cover committed SQL roster policy",
                )
            })?;
            let minimum_command =
                meta_protocol::source::bootstrap::import::MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES;
            if entry.max_command_bytes < minimum_command
                || entry.max_entry_payload_bytes
                    < minimum_command.checked_add(37).ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "source bootstrap command bound overflow",
                        )
                    })?
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "local entry capacity cannot cover committed source bootstrap command",
                ));
            }
        }
        Ok(())
    }
}

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        snapshot::SnapshotLimits, state::ReceiptBudget, storage::entry::EntryLimits,
    };
    use meta_storage::BatchLimits;

    fn local_config() -> (crate::ApplyLimits, SnapshotLimits, EntryLimits, BatchLimits) {
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 16,
            max_nodes: 32,
            max_endpoint_bytes: 1024,
            max_payload_bytes: 32768,
        };
        let features = meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
            | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
            | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
        (
            crate::ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 32768,
                scan_records: 64,
                scan_bytes: 1024 * 1024,
            },
            SnapshotLimits {
                membership,
                supported_features: features,
                max_manifest_bytes: 65536,
                max_records: 512,
                max_stream_bytes: 1024 * 1024,
                max_key_bytes: 16375,
                max_value_bytes: 4 * 1024 * 1024,
            },
            EntryLimits {
                max_entry_payload_bytes: 2 * 1024 * 1024 + 256,
                max_command_bytes: 2 * 1024 * 1024,
                membership,
                supported_features: features,
            },
            BatchLimits::new(128, 16384, 1024 * 1024, 32 * 1024 * 1024).unwrap(),
        )
    }

    fn committed() -> CommittedCapacity {
        CommittedCapacity::with_requirement(
            256,
            512 * 1024,
            meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            Some((32768, 8)),
        )
    }

    #[test]
    fn local_capacity_must_cover_committed_capacity_before_claim() {
        let (apply, snapshot, entry, batch) = local_config();
        committed()
            .require_local(apply, snapshot, entry, batch)
            .unwrap();
        CommittedCapacity::protocol_defaults()
            .require_local(apply, snapshot, entry, batch)
            .unwrap();

        let mut low_records = snapshot;
        low_records.max_records = 128;
        assert!(committed()
            .require_local(apply, low_records, entry, batch)
            .is_err());

        let mut low_bytes = snapshot;
        low_bytes.max_stream_bytes = 256 * 1024;
        assert!(committed()
            .require_local(apply, low_bytes, entry, batch)
            .is_err());

        let mut low_features = entry;
        low_features.supported_features = meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY;
        let mut low_snapshot_features = snapshot;
        low_snapshot_features.supported_features = low_features.supported_features;
        assert!(committed()
            .require_local(apply, low_snapshot_features, low_features, batch)
            .is_err());

        let mut low_receipt = apply;
        low_receipt.max_receipt_bytes = 16384;
        assert!(committed()
            .require_local(low_receipt, snapshot, entry, batch)
            .is_err());

        let mut low_anchors = apply;
        low_anchors.max_anchors = 4;
        assert!(committed()
            .require_local(low_anchors, snapshot, entry, batch)
            .is_err());

        let low_page_batch = BatchLimits::new(8, 16384, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        assert!(committed()
            .require_local(apply, snapshot, entry, low_page_batch)
            .is_err());
    }

    #[test]
    fn claim_rejects_batch_that_cannot_move_every_owned_expiry() {
        use meta_protocol::{command::InstantValue, execution::owner, state};
        use meta_storage::{AtomicBatch, BatchError, Family::Auxiliary, Family::State};

        let (apply, snapshot, entry, _) = local_config();
        let limits = |entries| BatchLimits::new(entries, 16384, 1 << 20, 32 << 20).unwrap();
        // Only the changed anchors, even before the shared receipt, route,
        // clock, authorization and progress operations. Tiny values isolate
        // the physical operation count from all byte limits.
        let move_expiries = |limits| -> Result<(), BatchError> {
            let mut batch = AtomicBatch::new(limits);
            let time = |epoch_second| InstantValue {
                epoch_second,
                nano: 0,
            };
            for i in 0..apply.max_anchors {
                let id = format!("query-{i}");
                let key = state::authoritative_anchor_key(1, &id).unwrap();
                let reverse = state::authoritative_owner_index_key(1, "c", "a", &id).unwrap();
                let protection = owner::protection_key(1, &id).unwrap();
                let old = owner::expiry_key(1, time(1), &id).unwrap();
                let new = owner::expiry_key(1, time(2), &id).unwrap();
                batch.compare(State, &key, Some(b"a"))?;
                batch.compare(Auxiliary, &reverse, Some(b"r"))?;
                batch.compare(State, &protection, Some(b"p"))?;
                batch.compare(Auxiliary, &old, Some(b"e"))?;
                batch.compare(Auxiliary, &new, None)?;
                batch.delete(Auxiliary, &old)?;
                batch.put(Auxiliary, &new, b"E")?;
                batch.put(State, &key, b"A")?;
                batch.put(Auxiliary, &reverse, b"R")?;
            }
            Ok(())
        };
        let changed = 9 * apply.max_anchors;
        move_expiries(limits(changed)).unwrap();
        let short = limits(changed - 1);
        assert_eq!(move_expiries(short), Err(BatchError::Bounds));
        assert!(committed()
            .require_local(apply, snapshot, entry, short)
            .is_err());
    }

    #[test]
    fn claim_covers_owner_and_expiry_moves_with_one_large_receipt() {
        let (mut apply, snapshot, entry, _) = local_config();
        apply.max_receipt_bytes = 1 << 20;
        apply.scan_bytes = 2 << 20;
        let check = |entries, bytes| {
            let batch = BatchLimits::new(entries, 16384, 2 << 20, bytes).unwrap();
            committed().require_local(apply, snapshot, entry, batch)
        };
        // ClaimExpired compares six rows per anchor and mutates five.
        // A single large receipt fits without charging it on every index.
        let entries = 33 + apply.max_anchors * 11;
        check(entries, 8 << 20).unwrap();
        assert!(check(entries - 1, 8 << 20).is_err());
        assert!(check(entries, 2 << 20).is_err());
    }

    #[test]
    fn owner_batch_bounds_reject_count_and_byte_overflow() {
        let (mut apply, _, entry, _) = local_config();
        let batch = BatchLimits::new(usize::MAX, usize::MAX, usize::MAX, usize::MAX).unwrap();
        for anchors in [usize::MAX / 11 + 1, usize::MAX / 1024] {
            apply.max_anchors = anchors;
            assert!(apply
                .require_physical(batch, entry.membership.max_payload_bytes)
                .is_err());
        }
    }

    #[test]
    fn committed_receipt_budget_bounds_are_deterministic() {
        let capacity = committed();
        let budget = |anchors: u32, payload: u32| ReceiptBudget {
            max_roster_anchors: anchors,
            max_receipt_payload: payload,
            max_count: 8,
            max_bytes: 65536,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        };
        assert!(capacity.admit_receipt_budget(&budget(8, 32768)));
        assert!(!capacity.admit_receipt_budget(&budget(9, 32768)));
        assert!(!capacity.admit_receipt_budget(&budget(8, 32769)));
    }
}
