//! Actual co-located registry provisioning. One current root authority,
//! bounded original root directory + group capacity + shared archive receipt.
use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::TypedResponse,
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::actor::RootActorRejection,
    root::directory::{
        self, CoverageRange, DirectoryBudget, RouteState, ScopeRoute, ROOT_DIRECTORY_SCOPE,
    },
    root::scope::{
        self, GroupScopeCapacity, RegistryProvisionPolicy, RootScopeCommand, RootScopeReceipt,
        ScopeRecoveryPending,
    },
    state::{self, OperationReceipt, ReceiptBudget},
    watch::WatchWatermark,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use sha2::{Digest, Sha256};
use std::io;

/// Source frame/config providers and all actual co-located archive namespace
/// prefixes must be disjoint even if configured provider scope digests differ
/// (aliases do not prove physically independent storage).
fn require_private_namespaces(
    view: &ReadView<'_>,
    g: u64,
    previous: u64,
    root: &meta_protocol::command::MetaScopeRoute,
    spec: &meta_protocol::root::scope::RootScopeSpec,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    use meta_protocol::{
        receipt::archive::{
            retention::ArchiveRetentionPolicy,
            transfer::{ArchiveNamespace, ArchiveTransferState},
        },
        root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
        source::policy::{private_prefixes_disjoint, source_scope_policy_key, SourceScopePolicy},
    };
    use meta_storage::{ScanStart, StateFamily};
    let stored_key = source_scope_policy_key(g).map_err(err)?;
    let existing = view.read(Family::State, &stored_key).map_err(err)?;
    let policy = match &spec.policy {
        RegistryProvisionPolicy::SecuritySourcePublication(p) => {
            if existing.is_some() {
                return Ok(false);
            }
            Some(p.clone())
        }
        _ => match existing {
            Some(raw) => {
                let (rev, p) = SourceScopePolicy::decode(&raw).map_err(err)?;
                prior(rev, previous)?;
                batch
                    .compare(Family::State, &stored_key, Some(&raw))
                    .map_err(err)?;
                Some(p)
            }
            None => {
                if view
                    .read(
                        Family::State,
                        &directory::scope_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?,
                    )
                    .map_err(err)?
                    .is_some()
                {
                    return Err(err("source route lacks exact private namespace policy"));
                }
                None
            }
        },
    };
    use meta_protocol::{
        journal::provider::{query_journal_provider_key, QueryJournalProviderAuthority},
        root::directory::EXECUTION_OWNER_SCOPE,
    };
    let journal_key = query_journal_provider_key(g).map_err(err)?;
    let journal_existing = view.read(Family::State, &journal_key).map_err(err)?;
    let journal = match &spec.policy {
        RegistryProvisionPolicy::ExecutionOwner {
            journal_provider, ..
        } => {
            if journal_existing.is_some() {
                return Ok(false);
            }
            Some(journal_provider.clone())
        }
        _ => match journal_existing {
            Some(raw) => {
                let (rev, p) = QueryJournalProviderAuthority::decode(&raw).map_err(err)?;
                prior(rev, previous)?;
                batch
                    .compare(Family::State, &journal_key, Some(&raw))
                    .map_err(err)?;
                Some(p.policy)
            }
            None => {
                if view
                    .read(
                        Family::State,
                        &directory::scope_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?,
                    )
                    .map_err(err)?
                    .is_some()
                {
                    return Err(err("execution scope lacks exact journal namespace policy"));
                }
                None
            }
        },
    };
    if let (Some(source), Some(journal)) = (&policy, &journal) {
        if journal
            .require_disjoint(
                source.frame_provider.provider,
                &source.frame_provider.key_prefix,
            )
            .is_err()
            || journal
                .require_disjoint(
                    source.catalog_config_provider.provider,
                    &source.catalog_config_provider.key_prefix,
                )
                .is_err()
        {
            return Ok(false);
        }
    }
    if policy.is_none() && journal.is_none() {
        return Ok(true);
    }
    let disjoint = |namespace: &ArchiveNamespace| -> bool {
        policy.as_ref().is_none_or(|policy| {
            let frame = &policy.frame_provider;
            let config = &policy.catalog_config_provider;
            (namespace.provider != frame.provider
                || private_prefixes_disjoint(&namespace.key_prefix, &frame.key_prefix))
                && (namespace.provider != config.provider
                    || private_prefixes_disjoint(&namespace.key_prefix, &config.key_prefix))
        }) && journal.as_ref().is_none_or(|journal| {
            journal
                .require_disjoint(namespace.provider, &namespace.key_prefix)
                .is_ok()
        })
    };
    if !disjoint(&spec.archive_namespace) {
        return Ok(false);
    }
    let (lo, hi) = directory::scope_range(g).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut count = 0usize;
    let mut source_seen = false;
    let mut journal_seen = false;
    loop {
        let page = cursor.next_page(1, 64 * 1024).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("root namespace roster scan no progress"));
        }
        for row in page.records {
            count = count
                .checked_add(1)
                .ok_or_else(|| err("root namespace roster count overflow"))?;
            if count > meta_protocol::scope::recovery::roster::MAX_RECOVERY_SCOPES {
                return Ok(false);
            }
            let directory = ScopeRoute::decode(&row.value).map_err(err)?;
            let route = directory.binding().map_err(err)?;
            if directory::scope_key(g, &route.scope_id).map_err(err)? != row.key
                || directory.directory_revision > previous
            {
                return Err(err("root namespace selected route mismatch"));
            }
            if route.group_id != root.group_id
                || route.cluster_incarnation != root.cluster_incarnation
                || directory.state != RouteState::Active
                || directory.transfer_id.is_some()
            {
                return Ok(false);
            }
            if route.scope_id == SECURITY_SOURCE_PUBLICATION_SCOPE {
                source_seen = true
            }
            if route.scope_id == EXECUTION_OWNER_SCOPE {
                journal_seen = true
            }
            if route.scope_id != ROOT_DIRECTORY_SCOPE {
                batch
                    .compare(Family::State, &row.key, Some(&row.value))
                    .map_err(err)?;
            }
            let policy_key = state::archive_retention_key(g, &route.scope_id).map_err(err)?;
            let policy_raw = need(view, Family::State, &policy_key)?;
            let (pr, archive_policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
            prior(pr, previous)?;
            let transfer_key = state::archive_transfer_key(g, &route.scope_id).map_err(err)?;
            let transfer_raw = need(view, Family::State, &transfer_key)?;
            let (tr, transfer) =
                ArchiveTransferState::decode(&transfer_raw, archive_policy.max_object_bytes)
                    .map_err(err)?;
            prior(tr, previous)?;
            if archive_policy.scope_id != route.scope_id
                || transfer.scope_id != route.scope_id
                || transfer.cluster_incarnation != route.cluster_incarnation
            {
                return Err(err("actual archive namespace selected scope mismatch"));
            }
            if !disjoint(&transfer.namespace) {
                return Ok(false);
            }
            // Root archive policy is already compared by the original root receipt
            // gate, so do not insert a duplicate batch preimage.
            if route.scope_id != ROOT_DIRECTORY_SCOPE {
                batch
                    .compare(Family::State, &policy_key, Some(&policy_raw))
                    .map_err(err)?;
            }
            batch
                .compare(Family::State, &transfer_key, Some(&transfer_raw))
                .map_err(err)?;
        }
        if !page.has_more {
            break;
        }
    }
    let (dr, directory_budget) = DirectoryBudget::decode(&need(
        view,
        Family::State,
        &directory::directory_budget_key(g).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(dr, previous)?;
    if count == 0 || u64::try_from(count).map_err(err)? != directory_budget.scopes {
        return Err(err(
            "root namespace roster cardinality differs from exact committed directory count",
        ));
    }
    if policy.is_some()
        && !matches!(
            &spec.policy,
            RegistryProvisionPolicy::SecuritySourcePublication(_)
        )
        && !source_seen
    {
        return Err(err("source policy without selected directory route"));
    }
    if journal.is_some()
        && !matches!(&spec.policy, RegistryProvisionPolicy::ExecutionOwner { .. })
        && !journal_seen
    {
        return Err(err("journal policy without selected directory route"));
    }
    Ok(true)
}

fn require_source_policy(
    policy: &meta_protocol::source::policy::SourceScopePolicy,
    apply: crate::ApplyLimits,
    snapshot: meta_protocol::snapshot::SnapshotLimits,
    physical: meta_storage::BatchLimits,
    entry: meta_protocol::storage::entry::EntryLimits,
    root_receipt: ReceiptBudget,
    root_max_leaf_bytes: usize,
) -> io::Result<()> {
    use meta_protocol::source::policy::{
        max_source_key_bytes, max_source_value_bytes, MAX_SOURCE_SELECTED_BYTES,
        MAX_SOURCE_SELECTED_RECORDS,
    };
    let bounds = policy.activation_bounds().map_err(err)?;
    let key = max_source_key_bytes().max(state::max_state_key_bytes());
    let value = max_source_value_bytes().map_err(err)?;
    meta_protocol::source::policy::require_sql_roster_scan_capacity(
        apply.scan_records,
        apply.scan_bytes,
    )
    .map_err(|_| {
        err("actual selected source capacity cannot verify all original SQL session quota heads")
    })?;

    let fixed = meta_protocol::root::directory::max_group_encoded_bytes()
        .map_err(err)?
        .min(snapshot.max_value_bytes)
        .max(state::max_state_value_bytes().map_err(err)?)
        .max(
            meta_protocol::storage::max_encoded_envelope_bytes(apply.max_receipt_bytes)
                .map_err(err)?,
        )
        .max(
            meta_protocol::storage::max_encoded_envelope_bytes(
                snapshot.membership.max_payload_bytes,
            )
            .map_err(err)?,
        );
    let fixed_count = 48usize;
    let fixed_bytes = fixed_count
        .checked_mul(
            key.checked_add(fixed)
                .ok_or_else(|| err("source fixed bytes overflow"))?,
        )
        .ok_or_else(|| err("source fixed bytes overflow"))?;
    let required_records = MAX_SOURCE_SELECTED_RECORDS
        .checked_mul(2)
        .and_then(|v| v.checked_add(fixed_count))
        .ok_or_else(|| err("source mutation count overflow"))?;
    let required_bytes = MAX_SOURCE_SELECTED_BYTES
        .checked_mul(2)
        .and_then(|v| v.checked_add(fixed_bytes))
        .ok_or_else(|| err("source mutation bytes overflow"))?;
    if policy.maximum_records > snapshot.max_records
        || policy.maximum_bytes > snapshot.max_stream_bytes
        || snapshot.max_value_bytes < value
        || snapshot.max_key_bytes.saturating_add(9) < key
        || !physical.covers(required_records, key, value.max(fixed), required_bytes)
    {
        return Err(err(
            "actual physical capacity cannot cover configured source mutation policy",
        ));
    }
    use meta_protocol::source::bootstrap::import::{
        source_bootstrap_command_required_bytes, MAX_SOURCE_BOOTSTRAP_PAGE_BYTES,
        MAX_SOURCE_BOOTSTRAP_PAGE_ROWS,
    };
    // Pending imports cannot rely on unavailable ordinary receipt retirement.
    // The exact independently signed page count plus one qualifier and one
    // complete receipt. Reserve the complete hot budget at provisioning.
    let count = u64::from(policy.initial_authority.pages)
        .checked_add(2)
        .ok_or_else(|| err("source bootstrap receipt count overflow"))?;
    // Exact maximum valid original bootstrap receipt shape (128-byte
    // operation ID, two 32-byte qualification digests; all other fields fixed).
    // The record is sizing-only and is never stored or returned.
    let largest = OperationReceipt::SourceAuthority(
        meta_protocol::source::publication::SourceAuthorityReceipt {
            operation_id: vec![1; 128],
            intent_sha256: [1; 32],
            applied_revision: 1,
            absolute_deadline: meta_protocol::command::InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            outcome: meta_protocol::source::publication::SourceOutcome::CatalogConfigQualified {
                policy_sha256: [1; 32],
                acceptance_sha256: [1; 32],
            },
        },
    );
    let hot_bytes = state::operation_receipt_storage_bytes(
        meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
        &largest,
        root_receipt.max_receipt_payload as usize,
    )
    .map_err(err)?
    .checked_mul(count)
    .ok_or_else(|| err("source bootstrap total receipt byte overflow"))?;
    if root_receipt.max_count < count || root_receipt.max_bytes < hot_bytes {
        return Err(err(
            "source bootstrap hot receipt budget cannot cover complete signed inactive import",
        ));
    }
    let command = source_bootstrap_command_required_bytes(
        root_receipt.max_receipt_payload as usize,
        root_max_leaf_bytes,
    )
    .map_err(err)?;
    // Original PersistedEntry normal header is exactly 24-byte full LogId,
    // kind byte, activation u64 and encoded-command length u32 = 37 bytes.
    let entry_payload = command
        .checked_add(37)
        .ok_or_else(|| err("source bootstrap entry bound overflow"))?;
    if command > entry.max_command_bytes || entry_payload > entry.max_entry_payload_bytes {
        return Err(err(
            "actual entry limits cannot cover signed source bootstrap page and exact archive proof",
        ));
    }
    let import_records = MAX_SOURCE_BOOTSTRAP_PAGE_ROWS
        .checked_mul(3)
        .and_then(|n| n.checked_add(fixed_count))
        .ok_or_else(|| err("source import count overflow"))?;
    let import_bytes = MAX_SOURCE_BOOTSTRAP_PAGE_BYTES
        .checked_mul(3)
        .and_then(|n| n.checked_add(fixed_bytes))
        .ok_or_else(|| err("source import bytes overflow"))?;
    if !physical.covers(import_records, key, value.max(fixed), import_bytes) {
        return Err(err(
            "actual batch cannot cover complete original source bootstrap page",
        ));
    }
    let activation_records = bounds
        .primary_records
        .checked_add(fixed_count)
        .ok_or_else(|| err("source activation count overflow"))?;
    let activation_bytes = bounds
        .primary_bytes
        .checked_add(fixed_bytes)
        .ok_or_else(|| err("source activation bytes overflow"))?;
    if !physical.covers(
        activation_records,
        bounds.max_key_bytes.max(key),
        bounds.max_value_bytes.max(fixed),
        activation_bytes,
    ) {
        return Err(err(
            "actual physical capacity cannot cover signed source authority compare roster",
        ));
    }
    Ok(())
}
pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous_id: Option<meta_protocol::storage::PersistedLogId>,
    applied: meta_protocol::storage::PersistedLogId,
    command: &RootScopeCommand,
    batch: &mut AtomicBatch,
    apply: crate::ApplyLimits,
    snapshot: meta_protocol::snapshot::SnapshotLimits,
    entry_limits: meta_protocol::storage::entry::EntryLimits,
) -> io::Result<TypedResponse> {
    let revision = applied.index;
    let intent = command.intent().map_err(err)?;
    let op = &intent.operation_id;
    let digest = command.intent_sha256;
    let reject = |reason| TypedResponse::RootActorRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let current = match crate::root::admin::authorize(
        view,
        g,
        previous_id,
        &command.route,
        command.activation_version,
        intent.administrator_certificate,
        intent.administrator_revision,
        command.observed_at,
        batch,
        snapshot.membership,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(reject(e)),
    };
    let crate::root::admin::CurrentRootAdmin {
        previous: prev,
        route,
        clock_key,
        clock_raw,
        group,
        group_raw,
        ..
    } = current;
    let reject_capacity = |batch: &mut AtomicBatch| -> io::Result<TypedResponse> {
        batch
            .put(
                Family::State,
                &clock_key,
                &state::encode_clock(command.observed_at, revision).map_err(err)?,
            )
            .map_err(err)?;
        Ok(reject(RootActorRejection::Capacity))
    };
    macro_rules! capacity_or_reject {
        ($batch:expr,$value:expr) => {
            match $value {
                Some(value) => value,
                None => return reject_capacity($batch),
            }
        };
    }
    // The pending root bootstrap must retain every original voter recovery log.
    // Adding a scope would expand the snapshot grant roster beyond the single
    // signed initial recovery proof. Only a genuinely released root may create
    // new scopes; exact already-committed replay above remains safe.
    let marker_key = meta_protocol::root::genesis::ROOT_GENESIS_KEY;
    let marker_raw = need(view, Family::HardState, marker_key)?;
    let marker =
        meta_protocol::root::genesis::RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    // Current RootAdmin authorization already compares this marker in the same batch.
    if marker.retention_released.as_ref().is_none_or(|release| {
        previous_id.is_none_or(|previous| !release.released_at.at_or_before(previous))
    }) {
        return Ok(reject(RootActorRejection::PermissionDenied));
    }
    let scope = intent.spec.policy.scope_id();
    if group.capability_set & intent.spec.policy.feature_set() != intent.spec.policy.feature_set()
        || group.voter_configs.len() != 1
        || group.replica_nodes.iter().any(|n| !n.voter)
    {
        return Ok(reject(RootActorRejection::StaleRoute));
    }
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope: ROOT_DIRECTORY_SCOPE,
            operation: op,
            kind: ReceiptKind::RootScope,
            intent_sha256: digest,
        },
        command.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::RootScope(r)) => {
            if r.absolute_deadline != intent.absolute_deadline
                || r.created_route.scope_id != intent.spec.policy.scope_id()
            {
                return Err(err("root registry provision exact replay mismatch"));
            }
            return Ok(TypedResponse::RootScope(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("root registry provision replay kind mismatch"))
        }
        AdmissionDecision::Conflict => return Ok(reject(RootActorRejection::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    if !crate::recovery::horizon::require_current(
        view,
        g,
        previous_id.ok_or_else(|| err("scope recovery before applied baseline"))?,
        &route,
        command.observed_at,
        snapshot.membership,
        batch,
    )? {
        return Ok(TypedResponse::ArchiveUnavailable {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    }
    batch
        .compare(Family::State, &clock_key, Some(&clock_raw))
        .map_err(err)?;
    // A single physical group recovery transition may be in flight. Its
    // durable marker also bars ordinary new scope use and protects the original
    // necessary recovery log until actual full grant coverage is verified.
    let pending_key = scope::scope_recovery_pending_key(g).map_err(err)?;
    let pending_raw = view.read(Family::State, &pending_key).map_err(err)?;
    batch
        .compare(Family::State, &pending_key, pending_raw.as_deref())
        .map_err(err)?;
    if pending_raw.is_some() {
        return Ok(reject(RootActorRejection::Conflict));
    }

    let new = ScopeRoute {
        cluster_incarnation: route.cluster_incarnation.clone(),
        stable_scope_id: scope.to_vec(),
        parent_id: None,
        coverage: CoverageRange::SingletonSystem,
        home_group_id: route.group_id.clone(),
        owner_epoch: 1,
        directory_revision: revision,
        authority_epoch: 1,
        state: RouteState::Provisioning,
        transfer_id: None,
    };
    let created_route = new.binding().map_err(err)?;
    let pending = ScopeRecoveryPending {
        route: created_route.clone(),
        created: applied,
        membership: group.membership_log_id,
        group_descriptor_sha256: Sha256::digest(&group_raw).into(),
    };
    let pending_value =
        meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending.clone())
            .encode()
            .map_err(err)?;
    if pending_value.len() > snapshot.max_value_bytes
        || pending_key.len().saturating_sub(9) > snapshot.max_key_bytes
    {
        return Err(err(
            "local physical snapshot cannot cover group recovery barrier",
        ));
    }
    let scope_key = directory::scope_key(g, scope).map_err(err)?;
    let existing = view.read(Family::State, &scope_key).map_err(err)?;
    batch
        .compare(Family::State, &scope_key, existing.as_deref())
        .map_err(err)?;
    if existing.is_some() {
        return Ok(reject(RootActorRejection::Conflict));
    }
    let scope_value = new.encode().map_err(err)?;
    // Explicit original typed scope values: no generic user-provided bytes.
    let archive = intent
        .spec
        .archive(&route.cluster_incarnation, command.observed_at)
        .map_err(err)?;
    if !require_private_namespaces(view, g, prev, &route, &intent.spec, batch)? {
        return Ok(reject(RootActorRejection::Conflict));
    }

    let budget = &intent.spec.receipt_budget;
    if apply.require_committed_budget(budget).is_err() {
        return reject_capacity(batch);
    }
    let receipt_bound =
        meta_protocol::storage::max_encoded_envelope_bytes(budget.max_receipt_payload as usize)
            .map_err(err)?;
    if (receipt_bound as u64).min(budget.max_bytes) > snapshot.max_value_bytes as u64 {
        return reject_capacity(batch);
    }
    let domain_value_bound = match &intent.spec.policy {
        RegistryProvisionPolicy::Coordinator(b) => {
            (meta_protocol::storage::max_encoded_envelope_bytes(
                meta_protocol::coordinator::MAX_COORDINATOR_RECORD_PAYLOAD,
            )
            .map_err(err)? as u64)
                .min(b.max_bytes)
        }
        RegistryProvisionPolicy::Worker { budget, .. } => {
            (meta_protocol::storage::max_encoded_envelope_bytes(
                meta_protocol::worker::MAX_WORKER_STATIC_PAYLOAD,
            )
            .map_err(err)? as u64)
                .min(budget.max_bytes)
        }
        RegistryProvisionPolicy::ExecutionOwner { budget: b, .. } => {
            if crate::execution::require_execution_policy(*b, apply, snapshot, batch.limits())
                .is_err()
                || crate::execution::require_bulk_renewal_policy(
                    *budget,
                    apply,
                    snapshot,
                    batch.limits(),
                )
                .is_err()
            {
                return reject_capacity(batch);
            }
            (state::max_state_value_bytes().map_err(err)? as u64).min(b.max_bytes)
        }
        RegistryProvisionPolicy::SecuritySourcePublication(p) => {
            if require_source_policy(
                p,
                apply,
                snapshot,
                batch.limits(),
                entry_limits,
                *budget,
                intent.spec.max_leaf_bytes as usize,
            )
            .is_err()
            {
                return reject_capacity(batch);
            }
            (meta_protocol::source::policy::max_source_value_bytes().map_err(err)? as u64)
                .min(p.maximum_bytes)
        }
    };
    // Canonical owner/member and retired identity keys contain bounded UTF-8
    // identifiers; 1 KiB covers the maximum original coordinator pair, worker
    // original UUID identity, scope and framing. Physical keys/wire never infer
    // smaller capabilities from an initially empty registry.
    if domain_value_bound > snapshot.max_value_bytes as u64 || snapshot.max_key_bytes < 1024 {
        return reject_capacity(batch);
    }

    let lim = archive.retention.limits(budget).map_err(err)?;
    let mut rows = vec![
        (
            state::route_key(g, scope).map_err(err)?,
            state::encode_route(&created_route, 1, revision).map_err(err)?,
            None,
        ),
        (
            state::clock_key(g, scope).map_err(err)?,
            state::encode_clock(command.observed_at, revision).map_err(err)?,
            None,
        ),
        (
            state::receipt_budget_key(g, scope).map_err(err)?,
            budget.encode(revision).map_err(err)?,
            None,
        ),
        (
            state::archive_root_key(g, scope).map_err(err)?,
            archive.root.encode(revision, lim).map_err(err)?,
            Some(
                meta_protocol::storage::max_encoded_envelope_bytes(
                    meta_protocol::object::MAX_ROOT_REF_BYTES + 256,
                )
                .map_err(err)?,
            ),
        ),
        (
            state::archive_retention_key(g, scope).map_err(err)?,
            archive.retention.encode(revision).map_err(err)?,
            Some(meta_protocol::storage::max_encoded_envelope_bytes(512).map_err(err)?),
        ),
        (
            state::archive_transfer_key(g, scope).map_err(err)?,
            archive
                .transfer
                .encode(revision, lim.max_object_bytes)
                .map_err(err)?,
            Some(meta_protocol::storage::max_encoded_envelope_bytes(64 * 1024).map_err(err)?),
        ),
        (
            state::archive_safety_key(g, scope).map_err(err)?,
            archive
                .barrier
                .encode(revision, lim.max_object_bytes)
                .map_err(err)?,
            Some(
                meta_protocol::storage::max_encoded_envelope_bytes(
                    meta_protocol::receipt::archive::safety::MAX_BARRIER_BYTES,
                )
                .map_err(err)?,
            ),
        ),
    ];
    let (recovery_count, recovery_bytes) =
        meta_protocol::snapshot::grant::scope_recovery_capacity(scope).map_err(err)?;
    let qualification_key =
        meta_protocol::scope::recovery::release::scope_recovery_qualified_key(g, scope)
            .map_err(err)?;
    let qualification_max =
        meta_protocol::scope::recovery::release::ScopeRecoveryQualified::max_encoded_bytes()
            .map_err(err)?;
    if qualification_key.len().saturating_sub(9) > snapshot.max_key_bytes
        || qualification_max > snapshot.max_value_bytes
    {
        return Err(err(
            "local physical snapshot cannot cover exact scope qualification",
        ));
    }
    if view
        .read(Family::State, &qualification_key)
        .map_err(err)?
        .is_some()
    {
        return Err(err("unowned pre-existing scope qualification"));
    }
    batch
        .compare(Family::State, &qualification_key, None)
        .map_err(err)?;
    let recovery_count = recovery_count
        .checked_add(1)
        .ok_or_else(|| err("scope qualification count overflow"))?;
    let recovery_bytes = recovery_bytes
        .checked_add(
            u64::try_from(
                qualification_key
                    .len()
                    .checked_add(qualification_max)
                    .ok_or_else(|| err("scope qualification byte overflow"))?,
            )
            .map_err(err)?,
        )
        .ok_or_else(|| err("scope recovery byte overflow"))?;

    let (mut count, mut bytes) = (
        capacity_or_reject!(batch, budget.max_count.checked_add(recovery_count)),
        capacity_or_reject!(batch, budget.max_bytes.checked_add(recovery_bytes)),
    );
    match &intent.spec.policy {
        RegistryProvisionPolicy::Coordinator(b) => {
            rows.push((
                meta_protocol::coordinator::registry_budget_key(g).map_err(err)?,
                b.encode(revision).map_err(err)?,
                None,
            ));
            count = capacity_or_reject!(
                batch,
                count
                    .checked_add(b.max_members)
                    .and_then(|v| v.checked_add(b.max_retired))
                    .and_then(|v| v.checked_add(b.max_credentials))
            );
            bytes = capacity_or_reject!(batch, bytes.checked_add(b.max_bytes));
        }
        RegistryProvisionPolicy::Worker {
            budget,
            watch_events,
        } => {
            let wm = match WatchWatermark::initial(*watch_events) {
                Ok(v) => v,
                Err(meta_protocol::storage::CodecError::Bounds) => return reject_capacity(batch),
                Err(e) => return Err(err(e)),
            };
            rows.push((
                meta_protocol::worker::worker_budget_key(g, scope).map_err(err)?,
                budget.encode(revision).map_err(err)?,
                None,
            ));
            rows.push((
                meta_protocol::watch::watermark_key(g, scope).map_err(err)?,
                wm.encode().map_err(err)?,
                Some(meta_protocol::storage::max_encoded_envelope_bytes(128).map_err(err)?),
            ));
            let worker_records = capacity_or_reject!(batch, budget.max_members.checked_mul(2));
            count = capacity_or_reject!(
                batch,
                count
                    .checked_add(worker_records)
                    .and_then(|v| v.checked_add(budget.max_retired_identities))
                    .and_then(|v| v.checked_add(wm.max_events))
            );
            bytes = capacity_or_reject!(
                batch,
                bytes
                    .checked_add(budget.max_bytes)
                    .and_then(|v| v.checked_add(wm.max_bytes))
            );
        }
        RegistryProvisionPolicy::ExecutionOwner {
            budget: b,
            journal_provider,
        } => {
            rows.push((
                meta_protocol::execution::owner::budget_key(g).map_err(err)?,
                b.encode(revision).map_err(err)?,
                None,
            ));
            let policy = meta_protocol::journal::provider::QueryJournalProviderAuthority {
                policy: journal_provider.clone(),
                scope_policy_sha256: intent.spec.commitment().map_err(err)?,
                evidence: None,
            };
            let maximum = meta_protocol::storage::max_encoded_envelope_bytes(
                meta_protocol::journal::provider::MAX_JOURNAL_PROVIDER_POLICY_BYTES,
            )
            .map_err(err)?;
            rows.push((
                meta_protocol::journal::provider::query_journal_provider_key(g).map_err(err)?,
                policy.encode(revision).map_err(err)?,
                Some(maximum),
            ));
            let future_records = match b.future_records() {
                Ok(v) => v,
                Err(meta_protocol::storage::CodecError::Bounds) => return reject_capacity(batch),
                Err(e) => return Err(err(e)),
            };
            let future_bytes = match b.future_bytes() {
                Ok(v) => v,
                Err(meta_protocol::storage::CodecError::Bounds) => return reject_capacity(batch),
                Err(e) => return Err(err(e)),
            };
            count = capacity_or_reject!(batch, count.checked_add(future_records));
            bytes = capacity_or_reject!(batch, bytes.checked_add(future_bytes));
        }
        RegistryProvisionPolicy::SecuritySourcePublication(p) => {
            let domain = p.domain_budget().map_err(err)?;
            let wm = p.initial_watch().map_err(err)?;
            let policy_key =
                meta_protocol::source::policy::source_scope_policy_key(g).map_err(err)?;
            rows.push((policy_key, p.encode(revision).map_err(err)?, None));
            rows.push((
                meta_protocol::source::budget::source_domain_budget_key(g).map_err(err)?,
                domain.encode(revision).map_err(err)?,
                None,
            ));
            rows.push((
                meta_protocol::watch::watermark_key(g, scope).map_err(err)?,
                wm.encode().map_err(err)?,
                Some(meta_protocol::storage::max_encoded_envelope_bytes(128).map_err(err)?),
            ));
            // One immutable original bootstrap provenance receipt is reserved, but
            // its absence remains real until the explicit authenticated producer.
            let bk = meta_protocol::source::bootstrap::receipt::source_bootstrap_receipt_key(g)
                .map_err(err)?;
            let bv = meta_protocol::storage::max_encoded_envelope_bytes(
                meta_protocol::source::bootstrap::receipt::MAX_RECEIPT_BYTES,
            )
            .map_err(err)?;
            if bk.len().saturating_sub(9) > snapshot.max_key_bytes
                || bv > snapshot.max_value_bytes
                || view.read(Family::State, &bk).map_err(err)?.is_some()
            {
                return Err(err(
                    "source bootstrap receipt physical bound or unexpected preimage",
                ));
            }
            batch.compare(Family::State, &bk, None).map_err(err)?;
            let proof_bytes = u64::try_from(
                bk.len()
                    .checked_add(bv)
                    .ok_or_else(|| err("source bootstrap proof bytes overflow"))?,
            )
            .map_err(err)?;
            let progress_key =
                meta_protocol::source::bootstrap::import::source_bootstrap_import_progress_key(g)
                    .map_err(err)?;
            let progress_value =
                meta_protocol::source::bootstrap::import::max_encoded_progress_bytes()
                    .map_err(err)?;
            if progress_key.len().saturating_sub(9) > snapshot.max_key_bytes
                || progress_value > snapshot.max_value_bytes
                || view
                    .read(Family::State, &progress_key)
                    .map_err(err)?
                    .is_some()
            {
                return Err(err(
                    "source import progress physical bound or unexpected preimage",
                ));
            }
            batch
                .compare(Family::State, &progress_key, None)
                .map_err(err)?;
            let progress_bytes = u64::try_from(
                progress_key
                    .len()
                    .checked_add(progress_value)
                    .ok_or_else(|| err("source import progress bytes overflow"))?,
            )
            .map_err(err)?;
            let config_key =
                meta_protocol::source::qualification::catalog_config_qualification_key(g)
                    .map_err(err)?;
            let config_value = meta_protocol::storage::max_encoded_envelope_bytes(
                meta_protocol::source::qualification::MAX_CATALOG_CONFIG_QUALIFICATION_BYTES,
            )
            .map_err(err)?;
            if config_key.len().saturating_sub(9) > snapshot.max_key_bytes
                || config_value > snapshot.max_value_bytes
                || view
                    .read(Family::State, &config_key)
                    .map_err(err)?
                    .is_some()
            {
                return Err(err(
                    "catalog config qualification physical bound or unexpected preimage",
                ));
            }
            batch
                .compare(Family::State, &config_key, None)
                .map_err(err)?;
            let config_bytes = u64::try_from(
                config_key
                    .len()
                    .checked_add(config_value)
                    .ok_or_else(|| err("catalog config qualification bytes overflow"))?,
            )
            .map_err(err)?;
            let native_key =
                meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)?;
            let native_value = meta_protocol::storage::max_encoded_envelope_bytes(
                meta_protocol::managed::policy::MAX_NATIVE_PROOF_POLICY_BYTES,
            )
            .map_err(err)?;
            if native_key.len().saturating_sub(9) > snapshot.max_key_bytes
                || native_value > snapshot.max_value_bytes
                || view
                    .read(Family::State, &native_key)
                    .map_err(err)?
                    .is_some()
            {
                return Err(err(
                    "native proof policy physical bound or unexpected preimage",
                ));
            }
            batch
                .compare(Family::State, &native_key, None)
                .map_err(err)?;
            let native_bytes = u64::try_from(
                native_key
                    .len()
                    .checked_add(native_value)
                    .ok_or_else(|| err("native proof policy bytes overflow"))?,
            )
            .map_err(err)?;
            count = capacity_or_reject!(
                batch,
                count
                    .checked_add(domain.max_records)
                    .and_then(|n| n.checked_add(wm.max_events))
                    .and_then(|n| n.checked_add(4))
            );
            bytes = capacity_or_reject!(
                batch,
                bytes
                    .checked_add(domain.max_bytes)
                    .and_then(|n| n.checked_add(wm.max_bytes))
                    .and_then(|n| n.checked_add(proof_bytes))
                    .and_then(|n| n.checked_add(progress_bytes))
                    .and_then(|n| n.checked_add(config_bytes))
                    .and_then(|n| n.checked_add(native_bytes))
            );
        }
    }
    for (k, v, bound) in &rows {
        let max = bound.unwrap_or(v.len()).max(v.len());
        if k.len().saturating_sub(9) > snapshot.max_key_bytes || max > snapshot.max_value_bytes {
            return reject_capacity(batch);
        }
        count = capacity_or_reject!(batch, count.checked_add(1));
        bytes = capacity_or_reject!(
            batch,
            u64::try_from(
                k.len()
                    .checked_add(max)
                    .ok_or_else(|| err("scope future bytes overflow"))?
            )
            .ok()
            .and_then(|value| bytes.checked_add(value))
        );
        let raw = view.read(Family::State, k).map_err(err)?;
        if raw.is_some() {
            return Err(err("unowned pre-existing scope row"));
        }
        batch.compare(Family::State, k, None).map_err(err)?;
    }
    let cap_key = scope::group_capacity_key(g).map_err(err)?;
    let cap_raw = need(view, Family::State, &cap_key)?;
    let (cr, cap) = GroupScopeCapacity::decode(&cap_raw).map_err(err)?;
    prior(cr, prev)?;
    if cap.max_records > snapshot.max_records || cap.max_bytes > snapshot.max_stream_bytes {
        return Err(err("local voter cannot cover committed root group policy"));
    }
    batch
        .compare(Family::State, &cap_key, Some(&cap_raw))
        .map_err(err)?;
    let cap = match cap.admit(count, bytes, budget.max_count) {
        Ok(Some(value)) => value,
        Ok(None) | Err(meta_protocol::storage::CodecError::Bounds) => {
            return reject_capacity(batch)
        }
        Err(e) => return Err(err(e)),
    };
    let db_key = directory::directory_budget_key(g).map_err(err)?;
    let db_raw = need(view, Family::State, &db_key)?;
    let (dr, mut db) = DirectoryBudget::decode(&db_raw).map_err(err)?;
    prior(dr, prev)?;
    batch
        .compare(Family::State, &db_key, Some(&db_raw))
        .map_err(err)?;
    db.scopes = db
        .scopes
        .checked_add(1)
        .ok_or_else(|| err("root scope count overflow"))?;
    // Prospective group recovery must fit the actual local physical batch,
    // including the source bootstrap roster in the SAME selector commit.
    let group_recovery = meta_protocol::scope::recovery::roster::activation_batch_bounds(
        usize::try_from(db.scopes).map_err(err)?,
        group.replica_nodes.len(),
        snapshot.membership.max_payload_bytes,
    )
    .map_err(err)?;
    let (source_count, source_bytes, source_key, source_value) =
        if let RegistryProvisionPolicy::SecuritySourcePublication(p) = &intent.spec.policy {
            let b = p.activation_bounds().map_err(err)?;
            (
                b.primary_records,
                b.primary_bytes,
                b.max_key_bytes,
                b.max_value_bytes,
            )
        } else {
            (0, 0, 0, 0)
        };
    let entries = group_recovery
        .entries
        .checked_add(source_count)
        .ok_or_else(|| err("combined scope activation count overflow"))?;
    let bytes = group_recovery
        .total_bytes
        .checked_add(source_bytes)
        .ok_or_else(|| err("combined scope activation bytes overflow"))?;
    if !batch.limits().covers(
        entries,
        group_recovery.key_bytes.max(source_key),
        group_recovery.value_bytes.max(source_value),
        bytes,
    ) {
        return reject_capacity(batch);
    }

    db.bytes = db
        .bytes
        .checked_add(
            u64::try_from(
                scope_key
                    .len()
                    .checked_add(scope_value.len())
                    .ok_or_else(|| err("root directory scope bytes overflow"))?,
            )
            .map_err(err)?,
        )
        .ok_or_else(|| err("root directory scope bytes overflow"))?;
    if db.scopes > db.max_scopes
        || db
            .bytes
            .checked_add(db.reserved_group_bytes)
            .is_none_or(|n| n > db.max_bytes)
    {
        return reject_capacity(batch);
    }
    let receipt_key = state::receipt_key(g, ROOT_DIRECTORY_SCOPE, op).map_err(err)?;
    let rb_key = state::receipt_budget_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, prev)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    let receipt = RootScopeReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        absolute_deadline: intent.absolute_deadline,
        created_route,
    };
    let value = OperationReceipt::RootScope(receipt.clone());
    let amount = match state::operation_receipt_storage_bytes(
        ROOT_DIRECTORY_SCOPE,
        &value,
        rb.max_receipt_payload as usize,
    ) {
        Ok(v) => v,
        Err(meta_protocol::storage::CodecError::Bounds) => return reject_capacity(batch),
        Err(e) => return Err(err(e)),
    };
    let rb = match rb.admit_encoded_bytes(amount) {
        Ok(Some(v)) => v,
        Ok(None) | Err(meta_protocol::storage::CodecError::Bounds) => {
            return reject_capacity(batch)
        }
        Err(e) => return Err(err(e)),
    };
    for (k, v, _) in rows {
        batch.put(Family::State, &k, &v).map_err(err)?;
    }
    batch
        .put(Family::State, &pending_key, &pending_value)
        .map_err(err)?;
    batch
        .put(Family::State, &scope_key, &scope_value)
        .map_err(err)?;
    batch
        .put(Family::State, &cap_key, &cap.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(Family::State, &db_key, &db.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(Family::State, &rb_key, &rb.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(
            Family::Auxiliary,
            &receipt_key,
            &value.encode(rb.max_receipt_payload as usize).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(command.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::RootScope(receipt))
}
