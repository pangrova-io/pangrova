//! Wire conversion of original mutations and receipts shared by the source methods.
use crate::codec::{invalid, required, route, time, wire_time};
use meta_protocol::rpc as wire;
use meta_protocol::source::file::{FileSpaceState, StorageProfileState};
use meta_protocol::source::publication::{
    SourceAuthorityReceipt, SourceAuthorityRejection, SourceIntent, SourceOutcome,
};
use meta_protocol::source::session::SqlProperty;
use meta_raft::replica::{ReadFailure, SourceAuthorityOriginal};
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
    let route = route(required(w.route, "original source route")?)?;
    let intent = SourceIntent::try_from(required(w.action, "exact original source action")?)
        .map_err(|_| invalid("invalid source intent envelope or canonical body"))?;
    if matches!(&intent, SourceIntent::QualifyCatalogConfig(_)) {
        return Err(invalid(
            "pending qualifier requires dedicated source bootstrap action",
        ));
    }
    let operation_id = w.operation_id;
    if meta_protocol::state::receipt_key(1, &route.scope_id, &operation_id).is_err() {
        return Err(invalid("invalid original source operation identity"));
    }
    let absolute_deadline = time(required(w.absolute_deadline, "original source deadline")?)?;
    let intent_sha256 = digest(w.intent_sha256)?;
    if meta_protocol::source::publication::SourceAuthorityCommand::intent_digest(
        &route.scope_id,
        &operation_id,
        absolute_deadline,
        &intent,
    )
    .map_err(|_| invalid("invalid source intent"))?
        != intent_sha256
    {
        return Err(invalid("original source intent digest mismatch"));
    }
    Ok(SourceAuthorityOriginal {
        route,
        operation_id,
        absolute_deadline,
        intent_sha256,
        intent,
        archive_evidence: None,
    })
}
pub(super) fn wire_properties(
    v: meta_protocol::source::session::SqlProperties,
) -> Vec<wire::SourceSqlProperty> {
    v.0.into_iter().map(wire_property).collect()
}
pub(super) fn wire_property(p: SqlProperty) -> wire::SourceSqlProperty {
    use wire::source_sql_property::Value;
    wire::SourceSqlProperty {
        value: Some(match p {
            SqlProperty::Catalog(v) => Value::Catalog(v),
            SqlProperty::Schema(v) => Value::Schema(v),
            SqlProperty::Timezone(v) => Value::Timezone(v),
            SqlProperty::Locale(v) => Value::Locale(v),
        }),
    }
}
pub(super) fn wire_registration(
    v: &meta_protocol::source::file::declaration::SnapshotRegistration,
) -> wire::FileRegistrySnapshotRegistration {
    wire::FileRegistrySnapshotRegistration {
        tenant: v.snapshot.tenant.clone(),
        dataset_uri: v.snapshot.dataset_uri.clone(),
        version: v.snapshot.version,
        manifest_path: v.snapshot.manifest_path.clone(),
        manifest_sha256: v.snapshot.manifest_sha256.to_vec(),
        schema_sha256: v.snapshot.schema_sha256.to_vec(),
        registered_at: Some(wire_time(v.registered_at)),
    }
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
            ..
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
        SourceOutcome::External(v) => O::ExternalRegistrationSha256(v.to_vec()),
        SourceOutcome::SnapshotRegistration(v, created) => {
            O::SnapshotRegistration(wire::SourceSnapshotRegistrationOutcome {
                registration: Some(wire_registration(&v)),
                created,
            })
        }
        SourceOutcome::StorageProfile {
            action,
            profile,
            changed,
        } => O::StorageProfile(wire::SourceStorageProfileOutcome {
            action: action.into(),
            profile: profile.as_deref().map(wire_storage_profile),
            changed,
        }),
        SourceOutcome::NativeOriginInspection(d) => O::NativeOriginObservationSha256(d.to_vec()),
        SourceOutcome::NativeProofPolicyQualified {
            policy_sha256,
            exclusive_namespace_sha256,
            custody_root_sha256,
        } => O::NativeProofPolicyQualified(wire::NativeProofPolicyQualifiedOutcome {
            policy_sha256: policy_sha256.to_vec(),
            exclusive_namespace_sha256: exclusive_namespace_sha256.to_vec(),
            custody_root_sha256: custody_root_sha256.to_vec(),
        }),
        SourceOutcome::PaimonDropEmpty(d) => O::PaimonDropEmptySha256(d.to_vec()),
        SourceOutcome::PaimonDropPublished(d) => O::PaimonDropPublishedSha256(d.to_vec()),
        SourceOutcome::PaimonRename(d) => O::PaimonRenameSha256(d.to_vec()),
        SourceOutcome::PaimonAddColumn(d) => {
            O::PaimonAddColumn(wire::SourcePaimonAddColumnOutcome {
                evolution_sha256: d.to_vec(),
            })
        }
        SourceOutcome::PaimonCreate(d) => O::PaimonCreate(wire::SourcePaimonCreateOutcome {
            declaration_sha256: d.to_vec(),
        }),
        SourceOutcome::Embedding(d) => O::Embedding(wire::SourceEmbeddingOutcome {
            model_sha256: d.to_vec(),
        }),
        SourceOutcome::AiModel(d) => O::AiModel(wire::SourceAiModelOutcome {
            model_sha256: d.to_vec(),
        }),
        SourceOutcome::IndexBuild(o) => O::IndexBuild(wire::SourceIndexBuildOutcome {
            operation_sha256: o.operation.to_vec(),
            accepted: o.accepted,
            heartbeat: o.heartbeat.map(wire_time),
        }),
        SourceOutcome::IndexPublication(d) => O::IndexPublicationSha256(d.to_vec()),
        SourceOutcome::Generation(d) => O::GenerationSha256(d.to_vec()),
        SourceOutcome::CompactionPage(d) => O::CompactionPageSha256(d.to_vec()),
        SourceOutcome::PaimonPublication(d) => O::PaimonPublicationSha256(d.to_vec()),
        SourceOutcome::TableMaintenance(d) => O::TableMaintenanceSha256(d.to_vec()),
        SourceOutcome::SecurityAudit(d) => O::SecurityAudit(wire::SourceSecurityAuditOutcome {
            event_sha256: d.to_vec(),
        }),
        SourceOutcome::LineageDelivery(o) => {
            O::LineageDelivery(wire::SourceLineageDeliveryOutcome {
                action: u32::from(o.action),
                event_sha256: o.event_sha256.to_vec(),
                payload_sha256: o.payload_sha256.to_vec(),
                claim_revision: o.claim_revision,
                claim_expires_at: o.expires_at.map(wire_time),
            })
        }
        SourceOutcome::Index(o) => O::Index(wire::SourceIndexOutcome {
            index_id: o.index_id.to_vec(),
            generation: Some(o.generation),
            dropped: Some(o.dropped),
        }),
        SourceOutcome::EventPublication(d) => O::EventPublicationSha256(d.to_vec()),
        SourceOutcome::EventSlot(d) => O::EventSlotSha256(d.to_vec()),
        SourceOutcome::LanceOrdinarySlot(d) => O::LanceOrdinarySlotSha256(d.to_vec()),
        SourceOutcome::GeneratedPublication(d) => O::GeneratedPublicationSha256(d.to_vec()),
        SourceOutcome::LanceDeclaration(d) => O::LanceDeclarationSha256(d.to_vec()),
        SourceOutcome::LanceNamespace(d) => O::LanceNamespaceSha256(d.to_vec()),
        SourceOutcome::TrainingDataset(d) => O::TrainingDatasetSha256(d.to_vec()),
        SourceOutcome::FeatureCatalog(d) => O::FeatureCatalogSha256(d.to_vec()),
        SourceOutcome::StreamCheckpoint(d) => O::StreamCheckpointSha256(d.to_vec()),
        SourceOutcome::MaterializationRefresh(d) => O::MaterializationRefreshSha256(d.to_vec()),
        SourceOutcome::IcebergCreateSeed(d) => O::IcebergCreateSeedSha256(d.to_vec()),
        SourceOutcome::OrdinaryIcebergAppend(d) => O::OrdinaryIcebergAppendSha256(d.to_vec()),
        SourceOutcome::LanceProtectedRead(d) => O::LanceProtectedReadSha256(d.to_vec()),
        SourceOutcome::LanceBlobReader(d) => O::LanceBlobReaderSha256(d.1.to_vec()),
        SourceOutcome::LanceOfficialBtree(d) => O::LanceOfficialBtreeSha256(d.1.to_vec()),
        SourceOutcome::LanceBlobReadControl(d) => O::LanceBlobReadControlSha256(d.1.to_vec()),
        SourceOutcome::PaimonReader(d) => O::PaimonReaderSha256(d.1.to_vec()),
        SourceOutcome::PaimonQualityReader(d) => O::PaimonQualityReaderSha256(d.1.to_vec()),
        SourceOutcome::LanceQualityReader(d) => O::LanceQualityReaderSha256(d.1.to_vec()),
        SourceOutcome::MaterializationGc(d) => O::MaterializationGcSha256(d.to_vec()),
        SourceOutcome::MaterializationReader(d) => O::MaterializationReaderSha256(d.to_vec()),
        SourceOutcome::MaterializationReaderSelected(o)=>O::MaterializationReaderSha256(o.intent_sha256.to_vec()),
        SourceOutcome::MaterializationIntervalPreparation(d)=>O::MaterializationIntervalPreparationSha256(d.to_vec()),
        SourceOutcome::MaterializationModeChange(o)=>O::MaterializationModeChange(wire::SourceMaterializationOutcome{action:u32::from(o.action),epoch:Some(o.epoch),incarnation:o.checkpoint.to_vec(),start_sha256:o.start.map(|v|v.to_vec()).unwrap_or_default()}),
        SourceOutcome::Materialization(o) => {
            O::Materialization(wire::SourceMaterializationOutcome {
                action: u32::from(o.action),
                incarnation: o.checkpoint.to_vec(),
                epoch: Some(o.epoch),
                start_sha256: o.start.map(|s| s.to_vec()).unwrap_or_default(),
            })
        }
        SourceOutcome::Stream(o) => O::Stream(wire::SourceStreamOutcome {
            action: u32::from(o.action),
            checkpoint: o.checkpoint.to_vec(),
            epoch: o.epoch,
            start_sha256: o.start.map(|s| s.to_vec()).unwrap_or_default(),
        }),
        SourceOutcome::StageImport(d) => O::StageImportSha256(d.to_vec()),
        SourceOutcome::Cdc(o) => O::Cdc(wire::SourceCdcOutcome {
            stream_id: o.stream_id.to_vec(),
            registered: o.registered,
            observed_at: Some(wire_time(o.observed)),
        }),
        SourceOutcome::Privilege(o) => O::Privilege(wire::SourcePrivilegeOutcome {
            confirmed: Some(o.0.is_some()),
            authorization_revision: o.0.as_ref().map(|v| v.authorization_revision),
            changed_grants: o.0.as_ref().map(|v| v.changed),
            recorded_at: o.0.as_ref().map(|v| wire_time(v.recorded_at)),
        }),
        SourceOutcome::TenantMembership(o) => {
            O::TenantMembership(wire::SourceTenantMembershipOutcome {
                changed: Some(o.changed),
                authorization_revision: Some(o.authorization_revision),
            })
        }
        SourceOutcome::QualityAudit(o) => O::QualityAudit(wire::SourceQualityAuditOutcome {
            occurrence_sha256: o.occurrence_sha256.to_vec(),
            epoch: o.epoch,
            rule_id: o.rule_id,
            scheduled_epoch_second: o.scheduled_epoch_second,
            report: o.report.into(),
            observed: o.observed as u32,
            evidence_revision: o.evidence_revision,
            observed_at: Some(wire_time(o.observed_at)),
        }),
        SourceOutcome::QualityResult(outcome) => {
            O::QualityResult(wire::SourceQualityResultOutcome {
                action: outcome.action.into(),
                event_sha256: outcome.event_sha256.to_vec(),
                content_sha256: outcome.content_sha256.to_vec(),
                start_sha256: outcome.start_sha256.map(|v| v.to_vec()),
                committed_at: outcome.committed_at.map(wire_time),
            })
        }
        SourceOutcome::Quality(outcome) => O::QualityRule(wire::SourceQualityRuleOutcome {
            action: outcome.action.into(),
            rule_id: outcome.rule_id,
            committed_at: Some(wire_time(outcome.committed_at)),
        }),
        SourceOutcome::Semantic(outcome) => O::Semantic(wire::SourceSemanticOutcome {
            action: outcome.action.into(),
            version: outcome.version,
            definition_sha256: outcome.definition_sha256.to_vec(),
            start_sha256: outcome.start_sha256.map(|v| v.to_vec()),
            publication_epoch: outcome.publication_epoch,
            existing: outcome.existing,
            committed_at: outcome.committed_at.map(wire_time),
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
pub(super) fn failure(f: ReadFailure) -> wire::SourceAuthorityUnavailable {
    crate::error::source_authority_unavailable(f)
}
pub(super) fn rejected(r: SourceAuthorityRejection) -> wire::SourceAuthorityUnavailable {
    crate::error::source_authority_rejection(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        command::InstantValue,
        root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
        source::{
            publication::SourceAuthorityCommand,
            session::{
                SessionActor, SqlOwner, SqlProperties, SqlSessionIntent, SqlSessionMutation,
            },
        },
    };
    use sha2::{Digest, Sha256};
    use wire::source_authority_mutation_request::Action;

    #[test]
    fn source_envelope_binds_version_action_and_body_before_admission() {
        let session = SqlSessionIntent {
            actor: SessionActor {
                owner: SqlOwner {
                    tenant: "t".into(),
                    principal: "alice".into(),
                },
                issuer_certificate_sha256: [7; 32],
                enrollment_revision: 2,
            },
            mutation: SqlSessionMutation::Open {
                session_id: [1; 16],
                open_key_sha256: [2; 32],
                properties: SqlProperties(vec![]),
                lifetime_ms: 1000,
            },
        };
        let operation_id = session.shared_operation_id().unwrap();
        let intent = SourceIntent::SqlSession(session);
        let body = intent.encode_body().unwrap();
        let deadline = InstantValue {
            epoch_second: 200,
            nano: 0,
        };
        let digest = SourceAuthorityCommand::intent_digest(
            SECURITY_SOURCE_PUBLICATION_SCOPE,
            &operation_id,
            deadline,
            &intent,
        )
        .unwrap();
        let envelope = wire::IntentEnvelope {
            schema_version: Some(1),
            kind: Some(25),
            intent_sha256: Some(Sha256::digest(&body).to_vec()),
            canonical_original_body: body,
        };
        let request = |value| wire::SourceAuthorityMutationRequest {
            route: Some(wire::ReadRoute {
                cluster_incarnation: vec![1],
                group_id: vec![2],
                scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                owner_epoch: Some(1),
                directory_revision: Some(1),
                authority_epoch: Some(1),
            }),
            operation_id: operation_id.clone(),
            absolute_deadline: Some(wire_time(deadline)),
            intent_sha256: digest.to_vec(),
            action: Some(Action::Session(value)),
        };
        assert_eq!(decode(request(envelope.clone())).unwrap().intent, intent);
        for invalid in [
            wire::IntentEnvelope {
                schema_version: None,
                ..envelope.clone()
            },
            wire::IntentEnvelope {
                schema_version: Some(2),
                ..envelope.clone()
            },
            wire::IntentEnvelope {
                kind: Some(24),
                ..envelope.clone()
            },
            wire::IntentEnvelope {
                kind: None,
                ..envelope.clone()
            },
            wire::IntentEnvelope {
                intent_sha256: None,
                ..envelope.clone()
            },
            wire::IntentEnvelope {
                intent_sha256: Some(digest.to_vec()),
                ..envelope.clone()
            },
        ] {
            assert!(
                matches!(decode(request(invalid)), Err(e) if e.code() == tonic::Code::InvalidArgument)
            );
        }
        let mut wrong_intent = request(envelope);
        wrong_intent.intent_sha256[0] ^= 1;
        assert!(matches!(decode(wrong_intent), Err(e) if e.code() == tonic::Code::InvalidArgument));
    }
}
