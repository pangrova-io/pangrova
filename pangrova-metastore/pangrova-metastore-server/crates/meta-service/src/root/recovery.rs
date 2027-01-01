//! Canonical actual root admin TLS ingress; one bounded typed request, never
//! a generic proposal API. Current root actor ReadIndex and the deterministic
//! original scope/credential checks are both required before durable mutation.
use crate::error::{root_actor_rejection, root_recovery_reason, root_recovery_unavailable};
use crate::{
    codec::{invalid, required, route, time, wire_log, wire_route, wire_time},
    transport::certificate,
};
use meta_protocol::{
    command::{AnchorReceipt, TypedResponse},
    receipt::archive::transfer::ArchiveActor,
    root::actor::RootActorReceipt,
    root::anchor::{RootRecoveryAnchorAction, RootRecoveryAnchorReceipt},
    root::directory::RootActorRole,
    rpc as wire,
    snapshot::role::{AdminOutcome, GrantAction, RoleAction},
    state::{GroupPlacementIdentity, OperationReceipt},
    storage::PersistedLogId,
};
use meta_protocol::{
    coordinator::CoordinatorRegistryBudget,
    object::ObjectProvider,
    receipt::archive::transfer::ArchiveNamespace,
    root::scope::{RegistryProvisionPolicy, RootScopeReceipt, RootScopeSpec},
    state::ReceiptBudget,
    worker::WorkerRegistryBudget,
};
use meta_raft::{
    node::{
        OriginalRootAdministrator, RootActorEnrollmentRequest, RootRecoveryControlAction,
        RootRecoveryControlRequest, RunningGroup,
    },
    replica::{ReadDeadline, ReadFailure, RootControlOperationStatus, TrustedReadClock},
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
mod slot;
mod transport;
use transport::RootRecoveryTransport;
fn hash(v: Vec<u8>, name: &str) -> Result<[u8; 32], Status> {
    let h: [u8; 32] = v.try_into().map_err(|_| invalid(name))?;
    if h == [0; 32] {
        return Err(invalid(name));
    }
    Ok(h)
}
fn optional_hash(v: Option<Vec<u8>>, name: &str) -> Result<Option<[u8; 32]>, Status> {
    v.map(|v| hash(v, name)).transpose()
}
fn log_id(w: wire::RaftLogId) -> Result<PersistedLogId, Status> {
    Ok(PersistedLogId {
        term: required(w.term, "term presence")?,
        node_id: required(w.node_id, "node presence")?,
        index: required(w.index, "index presence")?,
    })
}
fn actor(w: wire::RootRecoveryActorFence) -> Result<ArchiveActor, Status> {
    let token = required(w.fencing_token, "fencing token presence")?;
    if token <= 0
        || w.execution_id.is_empty()
        || w.owner_id.is_empty()
        || w.owner_incarnation.is_empty()
    {
        return Err(invalid("invalid root recovery actor fence"));
    }
    Ok(ArchiveActor {
        execution_id: w.execution_id,
        owner_id: w.owner_id,
        owner_incarnation: w.owner_incarnation,
        fencing_token: token,
    })
}
fn target(w: wire::RootSnapshotTarget) -> Result<GroupPlacementIdentity, Status> {
    let v = GroupPlacementIdentity {
        cluster_incarnation: w.cluster_incarnation,
        group_id: w.group_id,
        node_id: required(w.node_id, "target node presence")?,
        storage_generation: required(w.storage_generation, "storage generation presence")?,
    };
    v.encode()
        .map_err(|_| invalid("invalid exact target placement"))?;
    Ok(v)
}
fn recovery_attempt(
    v: wire::RootScopeRecoveryAttempt,
) -> Result<meta_protocol::scope::recovery::slots::RecoveryAttemptIdentity, Status> {
    let created = log_id(required(v.created, "pending creation full log id")?)?;
    if v.pending_scope_id.is_empty()
        || v.pending_scope_id == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE
        || created.index == 0
    {
        return Err(invalid("exact pending recovery identity"));
    }
    Ok(
        meta_protocol::scope::recovery::slots::RecoveryAttemptIdentity {
            pending_scope_id: v.pending_scope_id,
            created,
        },
    )
}
fn scoped_archive(
    v: wire::RootScopedArchiveAuthority,
) -> Result<meta_protocol::scope::recovery::slots::ScopedArchiveAuthority, Status> {
    Ok(
        meta_protocol::scope::recovery::slots::ScopedArchiveAuthority {
            activated: log_id(required(v.activated, "exact activated scope full log id")?)?,
            qualification_sha256: hash(v.qualification_sha256, "scope qualification SHA")?,
            policy_config_sha256: hash(v.policy_config_sha256, "archive policy config SHA")?,
        },
    )
}
fn wire_scoped_archive(
    v: meta_protocol::scope::recovery::slots::ScopedArchiveAuthority,
) -> wire::RootScopedArchiveAuthority {
    wire::RootScopedArchiveAuthority {
        activated: Some(wire_log(v.activated)),
        qualification_sha256: v.qualification_sha256.to_vec(),
        policy_config_sha256: v.policy_config_sha256.to_vec(),
    }
}
fn wire_recovery_attempt(
    v: meta_protocol::scope::recovery::slots::RecoveryAttemptIdentity,
) -> wire::RootScopeRecoveryAttempt {
    wire::RootScopeRecoveryAttempt {
        pending_scope_id: v.pending_scope_id,
        created: Some(wire_log(v.created)),
    }
}
fn wire_snapshot_target(
    v: meta_protocol::state::GroupPlacementIdentity,
) -> wire::RootSnapshotTarget {
    wire::RootSnapshotTarget {
        cluster_incarnation: v.cluster_incarnation,
        group_id: v.group_id,
        node_id: Some(v.node_id),
        storage_generation: Some(v.storage_generation),
    }
}
fn floor_attempt(
    v: wire::RootFloorAdvanceAttempt,
) -> Result<meta_protocol::group::floor::advance::FloorAdvanceAttempt, Status> {
    Ok(meta_protocol::group::floor::advance::FloorAdvanceAttempt {
        created: log_id(required(v.created, "floor attempt created")?)?,
        pending_sha256: hash(v.pending_sha256, "floor attempt SHA")?,
    })
}
fn wire_floor_attempt(
    v: meta_protocol::group::floor::advance::FloorAdvanceAttempt,
) -> wire::RootFloorAdvanceAttempt {
    wire::RootFloorAdvanceAttempt {
        created: Some(wire_log(v.created)),
        pending_sha256: v.pending_sha256.to_vec(),
    }
}
fn wire_snapshot_version(
    v: meta_raft::replica::RootSnapshotSlotVersion,
) -> wire::RootSnapshotSlotVersion {
    use meta_protocol::scope::recovery::slots::RecoveryVersionUse;
    use meta_raft::replica::RootSnapshotVersionDetails;
    use wire::root_snapshot_slot_version::{Details, Usage};
    let usage = match v.usage {
        RecoveryVersionUse::Ordinary => Usage::Ordinary(wire::RootSnapshotOrdinaryVersion {}),
        RecoveryVersionUse::RootOrdinary => {
            Usage::RootOrdinary(wire::RootSnapshotRootOrdinaryVersion {})
        }
        RecoveryVersionUse::PendingAdvance(a) => Usage::PendingAdvance(wire_floor_attempt(a)),
        RecoveryVersionUse::QualifiedAdvance {
            attempt,
            floor,
            activation,
            proof_sha256,
        } => Usage::QualifiedAdvance(wire::RootSnapshotQualifiedAdvanceVersion {
            attempt: Some(wire_floor_attempt(attempt)),
            floor: Some(wire_log(floor)),
            activated: Some(wire_log(activation)),
            proof_sha256: proof_sha256.to_vec(),
        }),
        RecoveryVersionUse::ScopedOrdinary(w) => Usage::ScopedOrdinary(wire_scoped_archive(w)),
        RecoveryVersionUse::Pending(a) => Usage::Pending(wire_recovery_attempt(a)),
        RecoveryVersionUse::Qualified {
            attempt,
            floor,
            activation,
            proof_sha256,
        } => Usage::Qualified(wire::RootSnapshotQualifiedVersion {
            attempt: Some(wire_recovery_attempt(attempt)),
            floor: Some(wire_log(floor)),
            activated: Some(wire_log(activation)),
            proof_sha256: proof_sha256.to_vec(),
        }),
    };
    let details = match v.details {
        RootSnapshotVersionDetails::Role { capabilities } => {
            Details::Role(wire::RootSnapshotRoleVersion {
                capabilities: Some(capabilities.into()),
            })
        }
        RootSnapshotVersionDetails::Grant {
            target,
            maximum_target,
            role_sha256,
        } => Details::Grant(wire::RootSnapshotGrantVersion {
            target: Some(wire_snapshot_target(target)),
            maximum_target: Some(wire_log(maximum_target)),
            role_sha256: role_sha256.to_vec(),
        }),
    };
    wire::RootSnapshotSlotVersion {
        record_sha256: v.sha256.to_vec(),
        issued: Some(wire_log(v.issued)),
        changed: Some(wire_log(v.changed)),
        expires_at: Some(wire_time(v.expires_at)),
        active: Some(v.active),
        certificate_sha256: v.credential.to_vec(),
        usage: Some(usage),
        details: Some(details),
    }
}
fn decode(w: wire::RootRecoveryMutationRequest) -> Result<RootRecoveryControlRequest, Status> {
    use wire::{
        root_recovery_mutation_request::Action, root_snapshot_grant_change,
        root_snapshot_role_change,
    };
    let route = route(required(w.route, "route presence")?)?;
    let absolute_deadline = time(required(w.absolute_deadline, "deadline presence")?)?;
    let action = match required(w.action, "root recovery action presence")? {
        Action::Enroll(v) => {
            let role = match v.role {
                1 => RootActorRole::Coordinator,
                2 => RootActorRole::Worker,
                3 => RootActorRole::Administrator,
                4 => RootActorRole::AuthenticationIssuer,
                5 => RootActorRole::BackupProvider,
                6 => RootActorRole::Shuffle,
                7 => RootActorRole::CatalogConfigProvider,
                8 => RootActorRole::QueryJournalProvider,
                9 => RootActorRole::SemanticDefinitionProvider,
                10 => RootActorRole::QualityResultProvider,
                11 => RootActorRole::TaskWindow,
                _ => return Err(invalid("invalid exact enrollment role")),
            };
            RootRecoveryControlAction::Enroll(RootActorEnrollmentRequest {
                certificate_sha256: hash(v.certificate_sha256, "target certificate SHA")?,
                role,
                logical_id: v.logical_id,
                process_incarnation: v.process_incarnation,
                worker_admission_domain_id: v.worker_admission_domain_id,
                qualified_worker_pool_id: v.qualified_worker_pool_id,
                allowed_scopes: v.allowed_scope_ids,
                registry_authority_epoch: required(
                    v.registry_authority_epoch,
                    "registry authority epoch presence",
                )?,
            })
        }
        Action::Revoke(v) => RootRecoveryControlAction::Revoke {
            certificate: hash(v.certificate_sha256, "target certificate SHA")?,
            expected_revision: required(
                v.expected_enrollment_revision,
                "enrollment revision presence",
            )?,
        },
        Action::Acquire(v) => RootRecoveryControlAction::Anchor {
            action: RootRecoveryAnchorAction::Acquire,
            lease_millis: required(v.lease_millis, "lease millis presence")?,
        },
        Action::Renew(v) => RootRecoveryControlAction::Anchor {
            action: RootRecoveryAnchorAction::Renew {
                expected_token: required(v.expected_fencing_token, "expected fence presence")?,
            },
            lease_millis: required(v.lease_millis, "lease millis presence")?,
        },
        Action::Role(v) => {
            let target_route =
                crate::codec::route(required(v.target_route, "exact snapshot target route")?)?;
            let expected_role = optional_hash(v.expected_role_sha256, "role SHA")?;
            let action = match required(v.action, "snapshot role action presence")? {
                root_snapshot_role_change::Action::Issue(i) => RoleAction::Issue {
                    actor: actor(required(i.anchor, "root recovery anchor presence")?)?,
                    capabilities: u8::try_from(required(
                        i.capabilities,
                        "role capability presence",
                    )?)
                    .map_err(|_| invalid("invalid role capability"))?,
                    expires_at: time(required(i.expires_at, "role expiry presence")?)?,
                },
                root_snapshot_role_change::Action::IssueFloorAdvance(i) => {
                    RoleAction::IssueFloorAdvance {
                        attempt: floor_attempt(required(
                            i.attempt,
                            "exact floor advance attempt",
                        )?)?,
                        actor: actor(required(i.anchor, "root recovery anchor")?)?,
                        expires_at: time(required(i.expires_at, "role expiry")?)?,
                    }
                }
                root_snapshot_role_change::Action::IssueRecovery(i) => RoleAction::IssueRecovery {
                    attempt: recovery_attempt(required(
                        i.attempt,
                        "exact pending recovery attempt",
                    )?)?,
                    actor: actor(required(i.anchor, "root recovery anchor presence")?)?,
                    expires_at: time(required(i.expires_at, "role expiry presence")?)?,
                },
                root_snapshot_role_change::Action::IssueScopedArchive(i) => {
                    RoleAction::IssueScopedArchive {
                        actor: actor(required(i.anchor, "root recovery anchor")?)?,
                        capabilities: u8::try_from(required(i.capabilities, "role capability")?)
                            .map_err(|_| invalid("invalid role capability"))?,
                        expires_at: time(required(i.expires_at, "role expiry")?)?,
                        witness: scoped_archive(required(
                            i.witness,
                            "exact scoped archive witness",
                        )?)?,
                        expected_policy_sha256: hash(
                            i.expected_policy_sha256,
                            "archive policy expected SHA",
                        )?,
                    }
                }
                root_snapshot_role_change::Action::RevokeScopedArchive(i) => {
                    RoleAction::RevokeScopedArchive {
                        witness: scoped_archive(required(
                            i.witness,
                            "exact scoped archive witness",
                        )?)?,
                    }
                }
                root_snapshot_role_change::Action::Revoke(_) => RoleAction::Revoke,
            };
            RootRecoveryControlAction::SnapshotRole {
                target_route,
                expected_role,
                action,
            }
        }
        Action::ProvisionScope(v) => {
            use wire::provision_root_scope::Policy;
            use wire::root_scope_archive_policy::Provider;
            let receipt = required(v.receipt, "scope receipt policy")?;
            let archive = required(v.archive, "scope archive policy")?;
            let policy = match required(v.policy, "scope domain policy")? {
                Policy::Coordinator(b) => {
                    RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget {
                        max_lease_ms: required(b.max_lease_millis, "lease")?,
                        max_members: required(b.max_members, "members")?,
                        max_retired: required(b.max_retired, "retired")?,
                        max_credentials: required(b.max_credentials, "credentials")?,
                        max_bytes: required(b.max_bytes, "bytes")?,
                        members: 0,
                        retired: 0,
                        credentials: 0,
                        bytes: 0,
                    })
                }
                Policy::Worker(b) => RegistryProvisionPolicy::Worker {
                    budget: WorkerRegistryBudget {
                        max_lease_millis: required(b.max_lease_millis, "lease")?,
                        max_members: required(b.max_members, "members")?,
                        max_retired_identities: required(b.max_retired_identities, "retired")?,
                        max_bytes: required(b.max_bytes, "bytes")?,
                        used_members: 0,
                        used_retired_identities: 0,
                        used_bytes: 0,
                    },
                    watch_events: required(b.max_watch_events, "watch events")?,
                },
                Policy::ExecutionOwner(b) => {
                    let j = required(b.journal_provider, "journal provider")?;
                    let provider = match Provider::try_from(j.provider).ok() {
                        Some(Provider::S3) => ObjectProvider::S3,
                        Some(Provider::Oss) => ObjectProvider::Oss,
                        _ => return Err(invalid("exact journal provider")),
                    };
                    let max_event = required(j.maximum_event_bytes, "journal event cap")?;
                    RegistryProvisionPolicy::ExecutionOwner {
                        budget: meta_protocol::execution::owner::ExecutionOwnerBudget {
                            max_anchors: required(b.max_anchors, "max anchors")?,
                            max_protections: required(b.max_protections, "max protections")?,
                            max_windows: required(b.max_windows, "max windows")?,
                            max_windows_per_execution: required(
                                b.max_windows_per_execution,
                                "max windows per execution",
                            )?,
                            max_bytes: required(b.max_bytes, "max bytes")?,
                            max_lease_millis: required(b.max_lease_millis, "max lease")?,
                            anchors: 0,
                            protections: 0,
                            windows: 0,
                            bytes: 0,
                            max_journal_records: required(
                                b.max_journal_records,
                                "journal records",
                            )?,
                            max_journal_bytes: required(b.max_journal_bytes, "journal bytes")?,
                            max_journal_event_bytes: max_event,
                            journal_records: 0,
                            journal_bytes: 0,
                            journal_reserved_bytes: 0,
                            max_task_windows: b.max_task_windows.unwrap_or(0),
                            max_task_window_slots: b.max_task_window_slots.unwrap_or(0),
                            max_task_window_credits: b.max_task_window_credits.unwrap_or(0),
                            task_windows: 0,
                            task_window_slots: 0,
                            task_window_credits: 0,
                            released_task_records: 0,
                            table_terms: 0,
                        },
                        journal_provider:
                            meta_protocol::journal::provider::QueryJournalProviderPolicy {
                                provider,
                                scope_sha256: hash(j.provider_scope_sha256, "journal scope")?,
                                key_prefix: j.exact_key_prefix,
                                signer_sha256: hash(j.signer_sha256, "journal signer")?,
                                maximum_event_bytes: max_event,
                            },
                    }
                }
                Policy::ShuffleCustody(b) => RegistryProvisionPolicy::ShuffleCustody(
                    meta_protocol::shuffle::budget::ShuffleBudget::new(
                        required(b.max_records, "shuffle maximum records")?,
                        required(b.max_bytes, "shuffle maximum bytes")?,
                    )
                    .map_err(|_| invalid("shuffle custody limits"))?,
                ),
                Policy::SecuritySourcePublication(b) => {
                    use meta_protocol::{
                        source::input::FrameProviderPolicy,
                        source::policy::{
                            CatalogConfigProviderPolicy, InitialSourceAuthority, SourceScopePolicy,
                        },
                    };
                    let frame = required(b.frame_provider, "source frame provider")?;
                    let config = required(
                        b.catalog_config_provider,
                        "dedicated catalog config provider",
                    )?;
                    let config_provider = match Provider::try_from(config.provider).ok() {
                        Some(Provider::S3) => ObjectProvider::S3,
                        Some(Provider::Oss) => ObjectProvider::Oss,
                        _ => return Err(invalid("exact catalog config provider")),
                    };
                    let init = required(b.initial_authority, "source authority checkpoint")?;
                    let provider = match Provider::try_from(frame.provider).ok() {
                        Some(Provider::S3) => ObjectProvider::S3,
                        Some(Provider::Oss) => ObjectProvider::Oss,
                        _ => return Err(invalid("exact source frame provider")),
                    };
                    RegistryProvisionPolicy::SecuritySourcePublication(SourceScopePolicy {
                        maximum_records: required(b.max_records, "source records")?,
                        maximum_bytes: required(b.max_bytes, "source bytes")?,
                        watch_events: required(b.max_watch_events, "source watch events")?,
                        catalog_baseline_max_records: required(
                            b.catalog_baseline_max_records,
                            "catalog records",
                        )?,
                        catalog_baseline_max_bytes: required(
                            b.catalog_baseline_max_bytes,
                            "catalog bytes",
                        )?,
                        frame_provider: FrameProviderPolicy {
                            provider,
                            scope_sha256: hash(frame.provider_scope_sha256, "source frame scope")?,
                            key_prefix: frame.exact_key_prefix,
                            purpose_mask: u16::try_from(required(
                                frame.purpose_mask,
                                "source frame purposes",
                            )?)
                            .map_err(|_| invalid("source frame purposes"))?,
                        },
                        catalog_config_provider: CatalogConfigProviderPolicy {
                            provider: config_provider,
                            scope_sha256: hash(
                                config.provider_scope_sha256,
                                "catalog config provider scope",
                            )?,
                            key_prefix: config.exact_key_prefix,
                        },
                        catalog_config_signer_sha256: hash(
                            b.catalog_config_signer_sha256,
                            "catalog config signer",
                        )?,
                        native_release_signer_sha256: hash(
                            b.native_release_signer_sha256,
                            "native signer",
                        )?,
                        frame_provider_signer_sha256: hash(
                            b.frame_provider_signer_sha256,
                            "frame signer",
                        )?,
                        bootstrap_authority_signer_sha256: hash(
                            b.bootstrap_authority_signer_sha256,
                            "bootstrap signer",
                        )?,
                        initial_authority: InitialSourceAuthority {
                            exact_manifest: crate::backup::reference(init.exact_manifest)?,
                            semantic_roster_sha256: hash(
                                init.semantic_roster_sha256,
                                "source roster SHA",
                            )?,
                            origin_authority_sha256: hash(
                                init.origin_authority_sha256,
                                "source origin SHA",
                            )?,
                            records: required(init.records, "initial records")?,
                            pages: required(init.pages, "initial signed pages")?,
                            bytes: required(init.bytes, "initial bytes")?,
                            authorization_revision: required(
                                init.authorization_revision,
                                "authorization revision",
                            )?,
                            max_key_bytes: required(init.max_key_bytes, "initial key bound")?,
                            max_value_bytes: required(init.max_value_bytes, "initial value bound")?,
                            reference_records: required(init.reference_records, "reference rows")?,
                            reference_bytes: required(init.reference_bytes, "reference bytes")?,
                        },
                    })
                }
            };
            let provider = match Provider::try_from(archive.provider).ok() {
                Some(Provider::S3) => ObjectProvider::S3,
                Some(Provider::Oss) => ObjectProvider::Oss,
                _ => return Err(invalid("exact archive provider")),
            };
            RootRecoveryControlAction::ProvisionScope(RootScopeSpec {
                policy,
                receipt_budget: ReceiptBudget {
                    max_roster_anchors: required(receipt.max_roster_anchors, "roster")?,
                    max_receipt_payload: required(receipt.max_receipt_payload, "receipt payload")?,
                    max_count: required(receipt.max_count, "receipt count")?,
                    max_bytes: required(receipt.max_bytes, "receipt bytes")?,
                    used_count: 0,
                    used_bytes: 0,
                    reserved_count: 0,
                    reserved_bytes: 0,
                },
                archive_namespace: ArchiveNamespace {
                    provider,
                    scope_sha256: hash(archive.provider_scope_sha256, "archive scope SHA")?,
                    key_prefix: archive.exact_key_prefix,
                },
                min_hot_replay_millis: required(archive.min_hot_replay_millis, "hot replay")?,
                min_archive_protection_millis: required(
                    archive.min_archive_protection_millis,
                    "archive horizon",
                )?,
                max_object_bytes: required(archive.max_object_bytes, "object bound")?,
                max_leaf_bytes: required(archive.max_leaf_bytes, "leaf bound")?,
            })
        }
        Action::Grant(v) => {
            let target_route =
                crate::codec::route(required(v.target_route, "exact snapshot target route")?)?;
            let target = target(required(v.target, "target placement presence")?)?;
            let anchor = actor(required(v.anchor, "root recovery anchor presence")?)?;
            let expected_role = hash(v.expected_role_sha256, "role SHA")?;
            let expected_grant = optional_hash(v.expected_grant_sha256, "grant SHA")?;
            let action = match required(v.action, "snapshot grant action presence")? {
                root_snapshot_grant_change::Action::Issue(i) => GrantAction::Issue {
                    maximum_target: log_id(required(i.maximum_target, "maximum log id presence")?)?,
                    expires_at: time(required(i.expires_at, "grant expiry presence")?)?,
                },
                root_snapshot_grant_change::Action::IssueFloorAdvance(i) => {
                    GrantAction::IssueFloorAdvance {
                        attempt: floor_attempt(required(
                            i.attempt,
                            "exact floor advance attempt",
                        )?)?,
                        maximum_target: log_id(required(i.maximum_target, "maximum full LogId")?)?,
                        expires_at: time(required(i.expires_at, "grant expiry")?)?,
                    }
                }
                root_snapshot_grant_change::Action::IssueRecovery(i) => {
                    GrantAction::IssueRecovery {
                        attempt: recovery_attempt(required(
                            i.attempt,
                            "exact pending recovery attempt",
                        )?)?,
                        maximum_target: log_id(required(
                            i.maximum_target,
                            "maximum log id presence",
                        )?)?,
                        expires_at: time(required(i.expires_at, "grant expiry presence")?)?,
                    }
                }
                root_snapshot_grant_change::Action::IssueScopedArchive(i) => {
                    GrantAction::IssueScopedArchive {
                        maximum_target: log_id(required(i.maximum_target, "maximum log")?)?,
                        expires_at: time(required(i.expires_at, "grant expiry")?)?,
                        witness: scoped_archive(required(
                            i.witness,
                            "exact scoped archive witness",
                        )?)?,
                    }
                }
                root_snapshot_grant_change::Action::RevokeScopedArchive(i) => {
                    GrantAction::RevokeScopedArchive {
                        witness: scoped_archive(required(
                            i.witness,
                            "exact scoped archive witness",
                        )?)?,
                    }
                }
                root_snapshot_grant_change::Action::Revoke(_) => GrantAction::Revoke,
            };
            RootRecoveryControlAction::SnapshotGrant {
                target_route,
                target,
                anchor,
                expected_role,
                expected_grant,
                action,
            }
        }
    };
    let op_required = matches!(
        &action,
        RootRecoveryControlAction::Enroll(_)
            | RootRecoveryControlAction::Revoke { .. }
            | RootRecoveryControlAction::Anchor { .. }
            | RootRecoveryControlAction::ProvisionScope(_)
    );
    if op_required {
        if w.operation_id
            .as_ref()
            .is_none_or(|id| meta_protocol::state::receipt_key(1, &route.scope_id, id).is_err())
        {
            return Err(invalid("invalid original operation id"));
        }
    } else if w.operation_id.is_some() {
        return Err(invalid(
            "role/grant uses exact selected preimage, not an operation receipt",
        ));
    }
    let original_admin = if op_required {
        let cert = hash(
            required(
                w.original_admin_certificate_sha256,
                "original administrator certificate presence",
            )?,
            "original administrator certificate SHA",
        )?;
        let revision = required(
            w.original_admin_enrollment_revision,
            "original administrator revision presence",
        )?;
        if revision == 0 {
            return Err(invalid("invalid original administrator revision"));
        }
        Some(OriginalRootAdministrator {
            certificate_sha256: cert,
            enrollment_revision: revision,
        })
    } else {
        if w.original_admin_certificate_sha256.is_some()
            || w.original_admin_enrollment_revision.is_some()
        {
            return Err(invalid(
                "role/grant has no operation administrator identity",
            ));
        }
        None
    };
    Ok(RootRecoveryControlRequest {
        route,
        operation_id: w.operation_id,
        original_admin,
        absolute_deadline,
        action,
    })
}
fn failure(f: ReadFailure) -> wire::RootRecoveryUnavailable {
    root_recovery_unavailable(f)
}
fn unavailable_reason(
    reason: wire::RootRecoveryUnavailableReason,
) -> wire::RootRecoveryUnavailable {
    root_recovery_reason(reason)
}
fn anchor(a: AnchorReceipt) -> wire::CurrentExecutionAnchor {
    wire::CurrentExecutionAnchor {
        execution_id: a.execution_id,
        owner_id: a.owner_id,
        owner_incarnation: a.owner_incarnation,
        fencing_token: Some(a.fencing_token),
        acquired_at: Some(wire_time(a.acquired_at)),
        expires_at: Some(wire_time(a.expires_at)),
    }
}
fn wire_actor(r: RootActorReceipt) -> wire::RootActorMutationReceipt {
    wire::RootActorMutationReceipt {
        operation_id: r.operation_id,
        intent_sha256: r.intent_sha256.to_vec(),
        applied_revision: Some(r.applied_revision),
        original_deadline: Some(wire_time(r.absolute_deadline)),
        certificate_sha256: r.certificate.to_vec(),
        active: Some(r.active),
    }
}
fn wire_anchor(r: RootRecoveryAnchorReceipt) -> wire::RootRecoveryAnchorMutationReceipt {
    wire::RootRecoveryAnchorMutationReceipt {
        operation_id: r.operation_id,
        intent_sha256: r.intent_sha256.to_vec(),
        applied_revision: Some(r.applied_revision),
        original_deadline: Some(wire_time(r.absolute_deadline)),
        anchor: Some(anchor(r.anchor)),
        anchor_version: Some(r.anchor_version),
    }
}
fn wire_scope(r: RootScopeReceipt) -> wire::RootScopeProvisionReceipt {
    wire::RootScopeProvisionReceipt {
        operation_id: r.operation_id,
        intent_sha256: r.intent_sha256.to_vec(),
        applied_revision: Some(r.applied_revision),
        original_deadline: Some(wire_time(r.absolute_deadline)),
        provisioned_route: Some(wire_route(r.created_route)),
    }
}
fn mutation(outcome: Result<TypedResponse, ReadFailure>) -> wire::RootRecoveryMutationResponse {
    use wire::root_recovery_mutation_response::Result as W;
    let answer = match outcome {
        Ok(TypedResponse::RootActor(r)) => W::Actor(wire_actor(r)),
        Ok(TypedResponse::RootRecoveryAnchor(r)) => W::Anchor(wire_anchor(r)),
        Ok(TypedResponse::RootScope(r)) => W::Scope(wire_scope(r)),
        Ok(TypedResponse::SnapshotAdmin {
            applied_revision,
            outcome,
        }) => match outcome {
            AdminOutcome::Updated {
                record_revision,
                record_sha256,
            } => W::Snapshot(wire::RootSnapshotControlReceipt {
                applied_revision: Some(applied_revision),
                record_revision: Some(record_revision),
                record_sha256: record_sha256.to_vec(),
                replay: Some(false),
            }),
            AdminOutcome::Replay {
                record_revision,
                record_sha256,
            } => W::Snapshot(wire::RootSnapshotControlReceipt {
                applied_revision: Some(applied_revision),
                record_revision: Some(record_revision),
                record_sha256: record_sha256.to_vec(),
                replay: Some(true),
            }),
            AdminOutcome::Denied => W::Unavailable(unavailable_reason(
                wire::RootRecoveryUnavailableReason::PermissionDenied,
            )),
        },
        Ok(TypedResponse::RootActorRejected { reason, .. }) => {
            W::Unavailable(root_actor_rejection(reason))
        }
        Ok(TypedResponse::NotAdmitted { .. }) => W::Unavailable(unavailable_reason(
            wire::RootRecoveryUnavailableReason::Capacity,
        )),
        Ok(TypedResponse::ArchiveUnavailable { .. }) => W::Unavailable(unavailable_reason(
            wire::RootRecoveryUnavailableReason::ArchiveUnavailable,
        )),
        Ok(_) => W::Unavailable(unavailable_reason(
            wire::RootRecoveryUnavailableReason::Unavailable,
        )),
        Err(e) => W::Unavailable(failure(e)),
    };
    wire::RootRecoveryMutationResponse {
        result: Some(answer),
    }
}
fn status(
    outcome: Result<(RootControlOperationStatus, Vec<u8>, [u8; 32]), ReadFailure>,
) -> wire::ResolveRootRecoveryOperationResponse {
    use wire::resolve_root_recovery_operation_response::Result as W;
    let answer = match outcome {
        Ok((RootControlOperationStatus::Receipt(OperationReceipt::RootActor(r)), _, _)) => {
            W::Actor(wire_actor(r))
        }
        Ok((
            RootControlOperationStatus::Receipt(OperationReceipt::RootRecoveryAnchor(r)),
            _,
            _,
        )) => W::Anchor(wire_anchor(r)),
        Ok((RootControlOperationStatus::Receipt(OperationReceipt::RootScope(r)), _, _)) => {
            W::Scope(wire_scope(r))
        }
        Ok((RootControlOperationStatus::KnownMissing { applied }, id, digest)) => {
            W::Missing(wire::RootRecoveryOperationMissing {
                operation_id: id,
                intent_sha256: digest.to_vec(),
                applied: Some(wire_log(applied)),
            })
        }
        Ok((RootControlOperationStatus::Unavailable, _, _)) => W::Unavailable(unavailable_reason(
            wire::RootRecoveryUnavailableReason::ArchiveUnavailable,
        )),
        Ok(_) => W::Unavailable(unavailable_reason(
            wire::RootRecoveryUnavailableReason::Unavailable,
        )),
        Err(e) => W::Unavailable(failure(e)),
    };
    wire::ResolveRootRecoveryOperationResponse {
        result: Some(answer),
    }
}
pub struct RootRecoveryService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}
impl RootRecoveryService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        admission: Arc<Semaphore>,
    ) -> Self {
        Self {
            root,
            clock,
            admission,
        }
    }
    pub fn into_server(self) -> RootRecoveryTransport {
        RootRecoveryTransport::new(self)
    }
}
#[tonic::async_trait]
impl wire::root_recovery_control_service_server::RootRecoveryControlService
    for RootRecoveryService
{
    async fn recover_root_administrator(
        &self,
        request: Request<wire::RecoverRootAdministratorRequest>,
    ) -> Result<Response<wire::RootEmergencyRecoveryResponse>, Status> {
        let presented = certificate(&request)?;
        let signed = emergency_input(required(
            request.into_inner().original,
            "original bounded operator-signed intent",
        )?)?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let intent = signed.details(presented)?;
            let deadline =
                ReadDeadline::for_request(self.clock.as_ref(), intent.absolute_deadline)?;
            self.root
                .recover_root_administrator(signed, presented, deadline, self.clock.clone())
                .await
        }
        .await;
        Ok(Response::new(emergency_output(result)))
    }
    async fn resolve_root_administrator_recovery(
        &self,
        request: Request<wire::ResolveRootAdministratorRecoveryRequest>,
    ) -> Result<Response<wire::RootEmergencyRecoveryResponse>, Status> {
        let presented = certificate(&request)?;
        let raw = request.into_inner();
        let signed = emergency_input(required(
            raw.original,
            "original bounded operator-signed intent",
        )?)?;
        let absolute = time(required(raw.absolute_deadline, "current status deadline")?)?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let deadline = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            self.root
                .resolve_root_administrator_recovery(
                    signed,
                    presented,
                    deadline,
                    self.clock.clone(),
                )
                .await
        }
        .await;
        Ok(Response::new(emergency_output(result)))
    }

    async fn read_root_snapshot_slot(
        &self,
        request: Request<wire::ReadRootSnapshotSlotRequest>,
    ) -> Result<Response<wire::ReadRootSnapshotSlotResponse>, Status> {
        slot::read(self, request).await
    }
    async fn read_root_scope_status(
        &self,
        request: Request<wire::ReadRootScopeStatusRequest>,
    ) -> Result<Response<wire::ReadRootScopeStatusResponse>, Status> {
        use meta_raft::replica::RootScopeRecoveryState;
        use wire::{read_root_scope_status_response::Result as W, root_scope_status::State};
        let certificate = certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.root_route, "root route")?)?;
        let absolute = time(required(w.absolute_deadline, "scope read deadline")?)?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let v = self
                .root
                .read_root_scope_status(r, w.scope_id, certificate, d, self.clock.clone())
                .await?;
            let state = match v.state {
                RootScopeRecoveryState::Pending(p) => {
                    State::Pending(wire::RootScopePendingRecovery {
                        route: Some(wire_route(p.route)),
                        created: Some(wire_log(p.created)),
                        membership: Some(wire_log(p.membership)),
                        group_descriptor_sha256: p.group_descriptor_sha256.to_vec(),
                    })
                }
                RootScopeRecoveryState::Active(q) => State::Active(wire::RootScopeActiveRecovery {
                    route: Some(wire_route(q.route)),
                    created: Some(wire_log(q.created)),
                    activated: Some(wire_log(q.activated)),
                    recoverable_floor: Some(wire_log(q.floor_applied)),
                    proof_sha256: q.proof_sha256.to_vec(),
                    retained_through: Some(wire_time(q.retained_through)),
                }),
            };
            Ok(W::Status(wire::RootScopeStatus {
                applied: Some(wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                state: Some(state),
            }))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(failure(e)));
        Ok(Response::new(wire::ReadRootScopeStatusResponse {
            result: Some(result),
        }))
    }
    async fn read_root_recovery_actor(
        &self,
        request: Request<wire::ReadRootRecoveryActorRequest>,
    ) -> Result<Response<wire::ReadRootRecoveryActorResponse>, Status> {
        use wire::read_root_recovery_actor_response::Result as W;
        let cert = certificate(&request)?;
        let w = request.into_inner();
        let route = route(required(w.route, "route presence")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline presence")?)?;
        let deadline = match ReadDeadline::for_request(self.clock.as_ref(), absolute) {
            Ok(v) => v,
            Err(e) => {
                return Ok(Response::new(wire::ReadRootRecoveryActorResponse {
                    result: Some(W::Unavailable(failure(e))),
                }))
            }
        };
        let Ok(_permit) = self.admission.try_acquire() else {
            return Ok(Response::new(wire::ReadRootRecoveryActorResponse {
                result: Some(W::Unavailable(failure(ReadFailure::Unavailable))),
            }));
        };
        let result = match self
            .root
            .read_root_recovery_actor(route, cert, deadline, self.clock.clone())
            .await
        {
            Ok(a) => W::Actor(wire::CurrentRootRecoveryActor {
                route: Some(wire_route(a.route)),
                certificate_sha256: a.identity.certificate_sha256.to_vec(),
                enrollment_revision: Some(a.identity.enrollment_revision),
                logical_id: a.logical_id,
                process_incarnation: a.process_incarnation,
                applied: Some(wire_log(a.applied)),
                observed_at: Some(wire_time(a.observed)),
            }),
            Err(e) => W::Unavailable(failure(e)),
        };
        Ok(Response::new(wire::ReadRootRecoveryActorResponse {
            result: Some(result),
        }))
    }
    async fn mutate_root_recovery(
        &self,
        request: Request<wire::RootRecoveryMutationRequest>,
    ) -> Result<Response<wire::RootRecoveryMutationResponse>, Status> {
        let cert = certificate(&request)?;
        let w = decode(request.into_inner())?;
        let deadline = match ReadDeadline::for_request(self.clock.as_ref(), w.absolute_deadline) {
            Ok(v) => v,
            Err(e) => return Ok(Response::new(mutation(Err(e)))),
        };
        let Ok(_permit) = self.admission.try_acquire() else {
            return Ok(Response::new(mutation(Err(ReadFailure::Unavailable))));
        };
        Ok(Response::new(mutation(
            self.root
                .mutate_root_recovery(w, cert, deadline, self.clock.clone())
                .await,
        )))
    }
    async fn resolve_root_recovery_operation(
        &self,
        request: Request<wire::ResolveRootRecoveryOperationRequest>,
    ) -> Result<Response<wire::ResolveRootRecoveryOperationResponse>, Status> {
        let cert = certificate(&request)?;
        let w = request.into_inner();
        let original = decode(required(w.original, "original root mutation presence")?)?;
        if original.operation_id.is_none() {
            return Err(invalid(
                "only original actor/anchor/scope operation status has shared receipt",
            ));
        }
        let absolute = time(required(w.status_deadline, "status deadline presence")?)?;
        let deadline = match ReadDeadline::for_request(self.clock.as_ref(), absolute) {
            Ok(v) => v,
            Err(e) => return Ok(Response::new(status(Err(e)))),
        };
        let Ok(_permit) = self.admission.try_acquire() else {
            return Ok(Response::new(status(Err(ReadFailure::Unavailable))));
        };
        let result = self
            .root
            .resolve_root_recovery_operation(original, cert, deadline, self.clock.clone())
            .await;
        Ok(Response::new(status(result)))
    }
}

fn emergency_input(
    v: wire::SignedRootEmergencyIntent,
) -> Result<meta_raft::node::SignedRootEmergencyIntent, Status> {
    if v.canonical_body.is_empty()
        || v.canonical_body.len() > meta_protocol::root::emergency::MAX_EMERGENCY_BODY_BYTES
        || v.detached_signature.len() != 64
    {
        return Err(invalid("invalid original signed emergency body/signature"));
    }
    Ok(meta_raft::node::SignedRootEmergencyIntent {
        canonical_body: v.canonical_body,
        operator_key: hash(v.operator_public_key, "operator public key")?,
        detached_signature: v.detached_signature,
    })
}
fn emergency_output(
    result: Result<meta_raft::node::OriginalEmergencyReceipt, ReadFailure>,
) -> wire::RootEmergencyRecoveryResponse {
    use wire::root_emergency_recovery_response::Result as W;
    let result = match result {
        Ok(value) => match value
            .receipt
            .encode(meta_protocol::root::emergency::RootEmergencyReceipt::MAX_PAYLOAD_BYTES)
        {
            Ok(canonical_receipt) => W::Receipt(wire::RootEmergencyRecoveryReceipt {
                canonical_receipt,
                observed_applied: Some(wire_log(value.observed_applied)),
            }),
            Err(_) => W::Unavailable(failure(ReadFailure::Unavailable)),
        },
        Err(e) => W::Unavailable(failure(e)),
    };
    wire::RootEmergencyRecoveryResponse {
        result: Some(result),
    }
}
