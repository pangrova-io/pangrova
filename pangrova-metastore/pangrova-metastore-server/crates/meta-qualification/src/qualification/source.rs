//! Source catalog qualification payloads shared by registry and budget scenarios.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectRef,
    rpc as wire,
    source::policy::SourceScopePolicy,
    source::qualification::InstallCatalogConfigQualification,
};

pub(super) fn frame_u16(out: &mut Vec<u8>, value: &[u8]) {
    out.extend(u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend(value);
}

fn wire_object_revision(value: &ImmutableObjectRef) -> wire::MetaBackupObjectRevision {
    wire::MetaBackupObjectRevision {
        target: Some(wire::MetaBackupObjectTarget {
            provider: value.provider as i32,
            provider_scope_sha256: value.scope_sha256.to_vec(),
            object_key: value.object_key.clone(),
            size_bytes: Some(value.size_bytes),
            content_sha256: value.content_sha256.to_vec(),
        }),
        version_id: value.version_id.clone(),
    }
}

pub(super) fn wire_source_policy(
    policy: &SourceScopePolicy,
) -> wire::RootSecuritySourceScopePolicy {
    let authority = &policy.initial_authority;
    wire::RootSecuritySourceScopePolicy {
        max_records: Some(policy.maximum_records),
        max_bytes: Some(policy.maximum_bytes),
        max_watch_events: Some(policy.watch_events),
        catalog_baseline_max_records: Some(policy.catalog_baseline_max_records),
        catalog_baseline_max_bytes: Some(policy.catalog_baseline_max_bytes),
        frame_provider: Some(wire::RootSourceFramePolicy {
            provider: policy.frame_provider.provider as i32,
            provider_scope_sha256: policy.frame_provider.scope_sha256.to_vec(),
            exact_key_prefix: policy.frame_provider.key_prefix.clone(),
            purpose_mask: Some(u32::from(policy.frame_provider.purpose_mask)),
        }),
        native_release_signer_sha256: policy.native_release_signer_sha256.to_vec(),
        frame_provider_signer_sha256: policy.frame_provider_signer_sha256.to_vec(),
        bootstrap_authority_signer_sha256: policy.bootstrap_authority_signer_sha256.to_vec(),
        initial_authority: Some(wire::RootSourceAuthorityCheckpoint {
            exact_manifest: Some(wire_object_revision(&authority.exact_manifest)),
            semantic_roster_sha256: authority.semantic_roster_sha256.to_vec(),
            origin_authority_sha256: authority.origin_authority_sha256.to_vec(),
            records: Some(authority.records),
            bytes: Some(authority.bytes),
            authorization_revision: Some(authority.authorization_revision),
            max_key_bytes: Some(authority.max_key_bytes),
            max_value_bytes: Some(authority.max_value_bytes),
            reference_records: Some(authority.reference_records),
            reference_bytes: Some(authority.reference_bytes),
            pages: Some(authority.pages),
        }),
        catalog_config_provider: Some(wire::RootCatalogConfigProviderPolicy {
            provider: policy.catalog_config_provider.provider as i32,
            provider_scope_sha256: policy.catalog_config_provider.scope_sha256.to_vec(),
            exact_key_prefix: policy.catalog_config_provider.key_prefix.clone(),
        }),
        catalog_config_signer_sha256: policy.catalog_config_signer_sha256.to_vec(),
    }
}

pub(super) fn catalog_intent_digest(
    root_route: &MetaScopeRoute,
    target_route: &MetaScopeRoute,
    operation_id: &[u8],
    deadline: InstantValue,
    qualification: &InstallCatalogConfigQualification,
    now: InstantValue,
) -> [u8; 32] {
    let transport = meta_protocol::source::transport::SourceTransportActor {
        certificate_sha256: [1; 32],
        enrollment_revision: 1,
        enrollment_sha256: [2; 32],
        permanent_process_sha256: [3; 32],
        root_route: root_route.clone(),
        registry_route: root_route.clone(),
    };
    let command = meta_protocol::source::publication::SourceAuthorityCommand {
        transport_actor: transport,
        route: target_route.clone(),
        operation_id: operation_id.to_vec(),
        absolute_deadline: deadline,
        intent: meta_protocol::source::publication::SourceIntent::QualifyCatalogConfig(
            qualification.clone(),
        ),
        intent_sha256: [0; 32],
        observed_at: now,
        activation_version: 1,
        archive_evidence: None,
    };
    command.digest().unwrap()
}
