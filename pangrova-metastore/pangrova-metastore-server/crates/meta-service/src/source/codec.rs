//! Wire conversion of original mutations and receipts shared by the source methods.
use crate::codec::{invalid, required, route, time, wire_time};
use meta_protocol::rpc as wire;
use meta_protocol::source_file_model::{FileSpaceState, StorageProfileState};
use meta_protocol::source_publication_model::{
    SourceAuthorityReceipt, SourceAuthorityRejection, SourceIntent, SourceOutcome,
};
use meta_protocol::source_sql_session_model::SqlProperty;
use meta_raft::state_machine::{ReadFailure, SourceAuthorityOriginal};
use tonic::Status;

pub(super) fn digest(v: Vec<u8>) -> Result<[u8; 32], Status> {
    let h: [u8; 32] = v
        .try_into()
        .map_err(|_| invalid("exact source intent SHA"))?;
    if h == [0; 32] {
        return Err(invalid("zero source intent SHA"));
    }
    Ok(h)
}
pub(super) fn decode(
    w: wire::SourceAuthorityMutationRequest,
) -> Result<SourceAuthorityOriginal, Status> {
    use wire::source_authority_mutation_request::Action;
    let route = route(required(w.route, "original source route")?)?;
    let (tag, body) = match required(w.action, "exact original source action")? {
        Action::Accept(v) => (22, v.canonical_original_body),
        Action::Revoke(v) => (23, v.canonical_original_body),
        Action::Subject(v) => (24, v.canonical_original_body),
        Action::Session(v) => (25, v.canonical_original_body),
        Action::FreezeQuery(v) => (26, v.canonical_original_body),
        Action::Catalog(v) => (27, v.canonical_original_body),
        Action::Prepare(v) => (28, v.canonical_original_body),
        Action::Stage(v) => (29, v.canonical_original_body),
        Action::Task(v) => (30, v.canonical_original_body),
        Action::Qualify(v) => (31, v.canonical_original_body),
        Action::ManagedFormat(v) => (37, v.canonical_original_body),
        Action::FileSpace(v) => (
            meta_protocol::source_file_model::FILE_SPACE_INTENT_TAG,
            v.canonical_original_body,
        ),
        Action::StorageProfile(v) => (
            meta_protocol::source_file_model::STORAGE_PROFILE_INTENT_TAG,
            v.canonical_original_body,
        ),
        Action::ManagedIceberg(v) => (
            meta_protocol::managed_iceberg_catalog::MANAGED_ICEBERG_INTENT_TAG,
            v.canonical_original_body,
        ),
    };
    let intent = SourceIntent::decode_body(tag, &body)
        .map_err(|_| invalid("invalid canonical original source action body"))?;
    if matches!(&intent, SourceIntent::QualifyCatalogConfig(_)) {
        return Err(invalid(
            "pending qualifier requires dedicated source bootstrap action",
        ));
    }
    let operation_id = w.operation_id;
    if meta_protocol::state_model::receipt_key(1, &route.scope_id, &operation_id).is_err() {
        return Err(invalid("invalid original source operation identity"));
    }
    Ok(SourceAuthorityOriginal {
        route,
        operation_id,
        absolute_deadline: time(required(w.absolute_deadline, "original source deadline")?)?,
        intent_sha256: digest(w.intent_sha256)?,
        intent,
        archive_evidence: None,
    })
}
pub(super) fn wire_properties(
    v: meta_protocol::source_sql_session_model::SqlProperties,
) -> Vec<wire::SourceSqlProperty> {
    use wire::source_sql_property::Value;
    v.0.into_iter()
        .map(|p| wire::SourceSqlProperty {
            value: Some(match p {
                SqlProperty::Catalog(v) => Value::Catalog(v),
                SqlProperty::Schema(v) => Value::Schema(v),
                SqlProperty::Timezone(v) => Value::Timezone(v),
                SqlProperty::Locale(v) => Value::Locale(v),
            }),
        })
        .collect()
}
pub(super) fn wire_file_space(v: &FileSpaceState) -> wire::FileRegistryFileSpace {
    wire::FileRegistryFileSpace {
        file_space_id: v.id.to_vec(),
        space_type: v.space_type.as_u8().into(),
        catalog: v.catalog.clone(),
        schema: v.schema.clone(),
        name: v.name.clone(),
        external: v.external,
        storage_profile: v.storage_profile.clone(),
        location: v.location.clone(),
        managed_root: v.managed_root.clone(),
        directory_enabled: v.directory_enabled,
        comment: v.comment.clone(),
        owner: v.owner.clone(),
        created_at: Some(wire_time(v.created_at)),
        updated_at: Some(wire_time(v.updated_at)),
    }
}
pub(super) fn wire_storage_profile(v: &StorageProfileState) -> wire::FileRegistryStorageProfile {
    wire::FileRegistryStorageProfile {
        name: v.definition.name.clone(),
        storage_type: v.definition.storage_type.as_u8().into(),
        bucket: v.definition.bucket.clone(),
        prefix: v.definition.prefix.clone(),
        endpoint: v.definition.endpoint.clone(),
        region: v.definition.region.clone(),
        options: v
            .definition
            .options
            .iter()
            .map(|(key, value)| wire::FileRegistryStorageProfileOption {
                key: key.clone(),
                value: value.clone(),
            })
            .collect(),
        incarnation_id: v.incarnation_id.to_vec(),
        revision: v.revision,
    }
}
pub(super) fn receipt(
    r: SourceAuthorityReceipt,
) -> Result<wire::SourceAuthorityMutationReceipt, ReadFailure> {
    use wire::source_authority_mutation_receipt::Outcome as O;
    let outcome = match r.outcome {
        SourceOutcome::Accepted {
            native_root_sha256,
            version,
            head_revision,
            manifest_sha256,
        } => O::Accepted(wire::SourceAcceptedOutcome {
            native_root_sha256: native_root_sha256.to_vec(),
            version: Some(version),
            head_revision: Some(head_revision),
            manifest_sha256: manifest_sha256.to_vec(),
        }),
        SourceOutcome::RevokedInsert {
            removed_count,
            authorization_revision,
            recorded_at,
        } => O::RevokedInsert(wire::SourceRevokedInsertOutcome {
            removed_count: Some(removed_count),
            authorization_revision: Some(authorization_revision),
            recorded_at: Some(wire_time(recorded_at)),
        }),
        SourceOutcome::SubjectAttested { attestation_sha256 } => {
            O::SubjectAttested(wire::SourceSubjectAttestedOutcome {
                attestation_sha256: attestation_sha256.to_vec(),
            })
        }
        SourceOutcome::SqlSession {
            session_id,
            revision,
            expires_at,
            properties,
            closed,
        } => {
            let properties = wire_properties(properties);
            O::SqlSession(wire::SourceSqlSessionOutcome {
                session_id: session_id.to_vec(),
                revision: Some(revision),
                expires_at: Some(wire_time(expires_at)),
                properties,
                closed: Some(closed),
            })
        }
        SourceOutcome::QueryFrozen {
            admission_sha256,
            admitted_at,
            expires_at,
        } => O::QueryFrozen(wire::SourceQueryFrozenOutcome {
            admission_sha256: admission_sha256.to_vec(),
            admitted_at: Some(wire_time(admitted_at)),
            expires_at: Some(wire_time(expires_at)),
        }),
        SourceOutcome::CatalogChanged {
            descriptor_sha256,
            revision,
        } => O::CatalogChanged(wire::SourceCatalogChangedOutcome {
            descriptor_sha256: descriptor_sha256.map(|v| v.to_vec()),
            revision: Some(revision),
        }),
        SourceOutcome::SourceAllocated { allocation_sha256 } => {
            O::Allocated(wire::SourceAllocatedOutcome {
                allocation_sha256: allocation_sha256.to_vec(),
            })
        }
        SourceOutcome::SourcePrepared {
            allocation_sha256,
            stage_sha256,
            candidate_sha256,
        } => O::Prepared(wire::SourcePreparedOutcome {
            allocation_sha256: allocation_sha256.to_vec(),
            stage_sha256: stage_sha256.to_vec(),
            candidate_sha256: candidate_sha256.to_vec(),
        }),
        SourceOutcome::StageProgress {
            action,
            phase,
            ordinal,
            state_sha256,
        } => O::StageProgress(wire::SourceStageProgressOutcome {
            action: Some(action.into()),
            phase: Some(phase.into()),
            ordinal: ordinal.map(u32::from),
            state_sha256: state_sha256.to_vec(),
        }),
        SourceOutcome::TaskProgress {
            action,
            state_sha256,
        } => O::TaskProgress(wire::SourceTaskProgressOutcome {
            action: Some(action.into()),
            state_sha256: state_sha256.to_vec(),
        }),
        SourceOutcome::Qualified {
            stable_scope_sha256,
            native_acceptance_sha256,
            frame_authority_sha256,
        } => O::Qualified(wire::SourceQualifiedOutcome {
            stable_scope_sha256: stable_scope_sha256.to_vec(),
            native_acceptance_sha256: native_acceptance_sha256.to_vec(),
            frame_authority_sha256: frame_authority_sha256.to_vec(),
        }),
        SourceOutcome::CatalogConfigProgress {
            action,
            phase,
            transfer_sha256,
        } => O::CatalogConfigProgress(wire::SourceCatalogConfigProgressOutcome {
            action: Some(action.into()),
            phase: Some(phase.into()),
            transfer_sha256: transfer_sha256.to_vec(),
        }),
        SourceOutcome::ManagedFormat {
            format,
            action,
            journal_sha256,
            head_sha256,
            effect_state_sha256,
        } => O::ManagedFormat(wire::ManagedFormatOutcome {
            format: format.tag().into(),
            action: Some(action.into()),
            journal_sha256: journal_sha256.to_vec(),
            head_sha256: head_sha256.to_vec(),
            effect_state_sha256: effect_state_sha256.map(|h| h.to_vec()),
        }),
        SourceOutcome::FileSpace {
            action,
            space,
            changed,
        } => O::FileSpace(wire::SourceFileSpaceOutcome {
            action: action.into(),
            space: space.as_deref().map(wire_file_space),
            changed,
        }),
        SourceOutcome::StorageProfile {
            action,
            profile,
            changed,
        } => O::StorageProfile(wire::SourceStorageProfileOutcome {
            action: action.into(),
            profile: profile.as_deref().map(wire_storage_profile),
            changed,
        }),
        SourceOutcome::NativeProofPolicyQualified {
            policy_sha256,
            exclusive_namespace_sha256,
            custody_root_sha256,
        } => O::NativeProofPolicyQualified(wire::NativeProofPolicyQualifiedOutcome {
            policy_sha256: policy_sha256.to_vec(),
            exclusive_namespace_sha256: exclusive_namespace_sha256.to_vec(),
            custody_root_sha256: custody_root_sha256.to_vec(),
        }),
        SourceOutcome::ManagedIcebergCatalog(outcome) => {
            O::ManagedIcebergCatalog(wire::ManagedIcebergCatalogOutcome {
                action: outcome.action.into(),
                catalog: outcome.catalog,
                namespace: outcome.namespace,
                table: outcome.table,
                table_uuid: outcome.table_uuid.to_vec(),
                namespace_revision: outcome.namespace_revision,
                head_revision: outcome.head_revision,
                metadata_location: outcome.metadata_location,
            })
        }
        SourceOutcome::CatalogConfigQualified { .. }
        | SourceOutcome::BootstrapPage { .. }
        | SourceOutcome::BootstrapComplete { .. } => return Err(ReadFailure::PermissionDenied),
    };
    Ok(wire::SourceAuthorityMutationReceipt {
        operation_id: r.operation_id,
        intent_sha256: r.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(r.absolute_deadline)),
        applied_revision: Some(r.applied_revision),
        outcome: Some(outcome),
    })
}
pub(super) fn unavailable(reason: i32) -> wire::SourceAuthorityUnavailable {
    wire::SourceAuthorityUnavailable { reason }
}
pub(super) fn failure(f: ReadFailure) -> wire::SourceAuthorityUnavailable {
    unavailable(match f {
        ReadFailure::NoQuorum => 7,
        ReadFailure::StaleRoute => 1,
        ReadFailure::PermissionDenied => 2,
        ReadFailure::DeadlineExceeded => 8,
        ReadFailure::Unavailable => 10,
    })
}
pub(super) fn rejected(r: SourceAuthorityRejection) -> wire::SourceAuthorityUnavailable {
    unavailable(match r {
        SourceAuthorityRejection::StaleRoute => 1,
        SourceAuthorityRejection::PermissionDenied => 2,
        SourceAuthorityRejection::Conflict => 3,
        SourceAuthorityRejection::Capacity => 4,
        SourceAuthorityRejection::Unsupported => 5,
        SourceAuthorityRejection::ClockRegression => 6,
    })
}
