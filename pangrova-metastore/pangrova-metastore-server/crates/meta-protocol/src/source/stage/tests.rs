use super::*;
use super::{inventory::*, observation::*};
use crate::{object::ImmutableObjectRef, source::publication as source};
use crate::{
    object::ObjectProvider,
    source::acl::TableIdentity,
    source::publication::SourceIdentity,
    worker::{WorkerIdentity, WorkerRegistration},
};
use prost::Message;

fn t(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}

fn route(scope: &[u8]) -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: scope.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 2,
    }
}

fn allocation() -> OriginalPublicationAllocation {
    let fp = [8; 32];
    OriginalPublicationAllocation {
        source: SourceIdentity {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "events".into(),
            },
            table_id: "table-id".into(),
            dataset_uri: "s3://bucket/events".into(),
            generation: 1,
            deployment_incarnation: "deployment".into(),
            deployment_revision: 2,
            exact_storage_scope_sha256: [7; 32],
        },
        execution_id: "write".into(),
        fingerprint: fp,
        base_head_revision: 2,
        base_version: 1,
        base_rows: 2,
        base_schema_sha256: [12; 32],
        base_root_sha256: [13; 32],
        base_pack_sha256: Some([14; 32]),
        base_data_objects: 4,
        base_data_bytes: 128,
        blob_field_id: Some(1),
        semantic_schema_sha256: Some([15; 32]),
        exact_elected_journal_sha256: [16; 32],
        elected_cohort_sha256: [17; 32],
        elected_rows: 2,
        manifest_relative_path: format!("_pangrova/prepared/{}.manifest", source::hex(&fp)),
    }
}

fn worker(id: &str, inc: &str, cert: u8) -> (StageWorker, RootActorEnrollment, WorkerMember) {
    let identity = WorkerIdentity {
        worker_id: id.into(),
        admission_domain_id: "01234567-89ab-cdef-0123-456789abcdef".into(),
        incarnation_id: inc.into(),
    };
    let fence = WorkerFence {
        identity: identity.clone(),
        generation: 1,
        token: 2,
    };
    let enrollment = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: b"cluster".to_vec(),
        certificate_sha256: [cert; 32],
        role: RootActorRole::Worker,
        logical_id: id.into(),
        process_incarnation: inc.into(),
        worker_admission_domain_id: Some(identity.admission_domain_id.clone()),
        root_authority_epoch: 2,
        registry_authority_epoch: 2,
        active: true,
        allowed_scopes: vec![WORKER_REGISTRY_SCOPE.to_vec()],
    };
    let member = WorkerMember {
        qualified_worker_pool_id: None,
        registration: WorkerRegistration {
            identity,
            host: format!("host-{id}"),
            http_port: 1,
            transport_port: 2,
            protocol_version: 2,
            rack_id: None,
            data_locality: vec![],
            result_port: 3,
            capability_inventory: vec![1, 2, 3],
            copy_tls_port: 4,
            shuffle: None,
            cdc_ingest_supported: false,
            stage: None,
        },
        fence: fence.clone(),
        lifecycle: WorkerLifecycle::Ready,
        registered_at: t(1),
        expires_at: t(100),
        revision: 6,
        registration_revision: 5,
    };
    (
        StageWorker {
            fence,
            certificate_sha256: [cert; 32],
            enrollment_revision: 3,
            registration_revision: 5,
        },
        enrollment,
        member,
    )
}

/// Pure directed typed lifecycle with synthetic selected worker/SDK callback
/// facts. This is not a signed production qualification or provider IO test.
#[test]
fn exact_original_prefix_pack_and_distinct_independent_observer() {
    run_stage(false);
}

#[test]
fn genesis_has_no_parent_and_requires_the_same_independent_native_join() {
    run_stage(true);
}

fn run_stage(genesis: bool) {
    let mut a = allocation();
    let (field, semantic) = (a.blob_field_id.unwrap(), a.semantic_schema_sha256.unwrap());
    if genesis {
        a.base_version = 0;
        a.base_head_revision = 1;
        a.base_rows = 0;
        a.base_data_objects = 0;
        a.base_data_bytes = 0;
        a.base_pack_sha256 = None;
        a.blob_field_id = None;
        a.semantic_schema_sha256 = None;
        let mut detached = a.clone();
        detached.base_pack_sha256 = Some([33; 32]);
        assert!(detached.commitment().is_err());
    }
    let (producer, producer_enrollment, producer_member) =
        worker("producer", "12345678-89ab-cdef-0123-456789abcdef", 3);
    let (observer, observer_enrollment, observer_member) =
        worker("observer", "22345678-89ab-cdef-0123-456789abcdef", 4);
    let root = route(ROOT_DIRECTORY_SCOPE);
    let registry = route(WORKER_REGISTRY_SCOPE);
    let target = route(SECURITY_SOURCE_PUBLICATION_SCOPE);
    let release = SignedSourceQualification {
        stable_scope_sha256: a.source.stable_scope(&a.base_schema_sha256).unwrap(),
        acceptance_sha256: [18; 32],
        inventory_sha256: Sha256::digest(&producer_member.registration.capability_inventory).into(),
        retirement_enabled: true,
        frame_provider: crate::source::input::FrameProviderPolicy {
            provider: crate::object::ObjectProvider::S3,
            scope_sha256: [21; 32],
            key_prefix: "private/original-frames".into(),
            purpose_mask: 15,
        },
        frame_authority_sha256: [19; 32],
    };
    let current = CurrentStageWorker {
        source_route: &target,
        root_route: &root,
        worker_registry_route: &registry,
        selected_enrollment: &producer_enrollment,
        enrollment_revision: 3,
        selected_worker: &producer_member,
        selected_signed_source_release: &release,
        current_at: t(2),
    };
    let issue = OriginalStageIssue {
        allocation_sha256: a.commitment().unwrap(),
        producer: producer.clone(),
        signed_release_sha256: release.acceptance_sha256,
        invocation_id: "stage".into(),
        request_sha256: [37; 32],
        transaction_uuid: original_worker_transaction(&a, 50, &producer).unwrap(),
        timestamp_nanos: 50,
        stage_bytes: 1024,
        metadata_bytes: 2 * MAX_PACK_BYTES,
    };
    issue.require(&a, &current).unwrap();
    let mut wrong_scope = producer_enrollment.clone();
    wrong_scope.allowed_scopes = vec![SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()];
    let wrong_current = CurrentStageWorker {
        selected_enrollment: &wrong_scope,
        ..current
    };
    assert!(issue.require(&a, &wrong_current).is_err());
    let current = CurrentStageWorker {
        selected_enrollment: &producer_enrollment,
        ..wrong_current
    };
    let foreign = CurrentStageWorker {
        selected_enrollment: &observer_enrollment,
        selected_worker: &observer_member,
        ..current
    };
    assert!(issue.require(&a, &foreign).is_err());
    let current = CurrentStageWorker {
        selected_enrollment: &producer_enrollment,
        selected_worker: &producer_member,
        ..foreign
    };

    let expired = CurrentStageWorker {
        current_at: t(100),
        ..current
    };
    assert!(issue.require(&a, &expired).is_err());
    let current = CurrentStageWorker {
        current_at: t(2),
        ..expired
    };
    let members = vec![
        OriginalStageMember {
            role: MemberRole::Manifest,
            relative_path: a.manifest_relative_path.clone(),
            bytes: 80,
            sha256: [21; 32],
        },
        OriginalStageMember {
            role: MemberRole::Transaction,
            relative_path: format!(
                "_transactions/{}-{}.txn",
                a.base_version,
                uuid_text(issue.transaction_uuid)
            ),
            bytes: 40,
            sha256: [22; 32],
        },
        OriginalStageMember {
            role: MemberRole::Data,
            relative_path: "data/new.lance".into(),
            bytes: 32,
            sha256: [23; 32],
        },
    ];
    let initial = OriginalStageInitial {
        original_response_sha256: [24; 32],
        inventory_sha256: original_inventory_digest(&members, false).unwrap(),
        original_delta_rows: 2,
        semantic_schema_sha256: semantic,
        physical_schema_sha256: a.base_schema_sha256,
        producer_row_root_sha256: [25; 32],
        blob_field_id: field,
        members,
    };
    let (header, slots) = initial.verify(&a, &issue, &current).unwrap();
    let verify = |s: &OriginalStageSlot| {
        let started = s.start([26; 32]).unwrap();
        assert!(started.start([26; 32]).is_err());
        let revision = ImmutableObjectRef {
            provider: s.target.provider,
            scope_sha256: s.target.scope_sha256,
            object_key: s.target.object_key.clone(),
            version_id: format!("version-{}", s.ordinal),
            size_bytes: s.target.size_bytes,
            content_sha256: s.target.content_sha256,
        };
        let mut wrong = revision.clone();
        wrong.scope_sha256 = [99; 32];
        assert!(started.acknowledge([26; 32], wrong).is_err());
        let ack = started.acknowledge([26; 32], revision.clone()).unwrap();
        assert!(ack.verify([26; 32], &revision, &[0; 32]).is_err());
        ack.verify([26; 32], &revision, &revision.content_sha256)
            .unwrap()
    };
    let mut verified = slots.iter().map(verify).collect::<Vec<_>>();
    assert!(verified_prefix_digest(&a, &header, &verified[..2]).is_err());
    let prefix = verified_prefix_digest(&a, &header, &verified).unwrap();
    assert_eq!(verified_original_prefix(&a.source,a.fingerprint,&header,&verified).unwrap(),prefix);
    assert!(verified_original_prefix(&a.source,[0;32],&header,&verified).is_err());
    let mut foreign_source=a.source.clone();
    foreign_source.exact_storage_scope_sha256=[101;32];
    assert!(verified_original_prefix(&foreign_source,a.fingerprint,&header,&verified).is_err());
    let mut swapped=verified.clone();swapped.swap(0,1);
    assert!(verified_original_prefix(&a.source,a.fingerprint,&header,&swapped).is_err());

    let pack_sha = [27; 32];
    let pack = OriginalStageMember {
        role: MemberRole::ExtentPack,
        relative_path: format!(
            "_pangrova/blob-extents/{}/{}.bin",
            source::hex(&a.fingerprint),
            source::hex(&pack_sha)
        ),
        bytes: 100,
        sha256: pack_sha,
    };
    let mut all = initial.members.clone();
    all.push(pack.clone());
    let terminal = OriginalStageTerminal {
        original_response_sha256: [28; 32],
        original_initial_sha256: initial.original_response_sha256,
        verified_prefix_sha256: prefix,
        terminal_inventory_sha256: original_inventory_digest(&all, true).unwrap(),
        row_root_sha256: header.row_root_sha256,
        member_root_sha256: [29; 32],
        index_sha256: [30; 32],
        index_bytes: 20,
        parent_pack_sha256: a.base_pack_sha256,
        cumulative_rows: a.base_rows + 2,
        cumulative_objects: a.base_data_objects + 1,
        cumulative_bytes: a.base_data_bytes + 32,
        blob_field_id: field,
        pack,
    };
    let mut wrong = terminal.clone();
    wrong.parent_pack_sha256 = Some([99; 32]);
    assert!(wrong
        .verify(&a, &issue, &header, &verified, &current)
        .is_err());
    let pack_slot = terminal
        .verify(&a, &issue, &header, &verified, &current)
        .unwrap();
    assert!(stage_verified_objects(&a, &header, &terminal, &verified).is_err());
    verified.push(verify(&pack_slot));
    let (manifest, pack, _) = stage_verified_objects(&a, &header, &terminal, &verified).unwrap();
    let mut raw_retirement =
        meta_capability::original_v2::pangrova::protocol::v2::LanceBlobStageControlResult {
            invocation_id: issue.invocation_id.clone(),
            request_sha256: issue.request_sha256.to_vec(),
            state: 2,
            inventory: None,
        };
    assert!(OriginalStageRetirement::from_original_response(
        &a,
        &issue,
        &current,
        &raw_retirement.encode_to_vec()
    )
    .is_err());
    raw_retirement.state = 3;
    let retirement = OriginalStageRetirement::from_original_response(
        &a,
        &issue,
        &current,
        &raw_retirement.encode_to_vec(),
    )
    .unwrap();
    let observer_call = OriginalObserverIssue {
        observer: observer.clone(),
        invocation_id: "observer".into(),
        request_sha256: [32; 32],
        selection_sha256: [36; 32],
        selection_frame: None,
    };
    let observer_current = CurrentStageWorker {
        source_route: &target,
        root_route: &root,
        worker_registry_route: &registry,
        selected_enrollment: &observer_enrollment,
        enrollment_revision: 3,
        selected_worker: &observer_member,
        selected_signed_source_release: &release,
        current_at: t(3),
    };
    assert!(issue_observer(
        &a,
        &issue,
        &header,
        &terminal,
        &verified,
        &retirement,
        &observer_call,
        &current
    )
    .is_err());
    issue_observer(
        &a,
        &issue,
        &header,
        &terminal,
        &verified,
        &retirement,
        &observer_call,
        &observer_current,
    )
    .unwrap();
    use meta_capability::original_v2::pangrova::protocol::v2::{
        lance_blob_candidate_observe_result::FieldRows, LanceBlobCandidateObserveResult,
        LanceBlobExtentRoot, LanceBlobObserverInvocation, WorkerExecutionIdentity,
    };
    let original_root = LanceBlobExtentRoot {
        format_version: 1,
        source_scope_sha256: a
            .source
            .stable_scope(&a.base_schema_sha256)
            .unwrap()
            .to_vec(),
        publication_intent_sha256: a.fingerprint.to_vec(),
        version: a.base_version + 1,
        rows: a.base_rows + 2,
        data_objects: terminal.cumulative_objects,
        data_bytes: terminal.cumulative_bytes,
        blob_field_id: Some(field as i32),
        row_root_sha256: terminal.row_root_sha256.to_vec(),
        member_root_sha256: terminal.member_root_sha256.to_vec(),
        pack_index_sha256: terminal.index_sha256.to_vec(),
        pack_index_bytes: terminal.index_bytes,
        pack_bytes: pack.size_bytes as u64,
        pack_sha256: pack.content_sha256.to_vec(),
        parent_pack_sha256: a.base_pack_sha256.map_or_else(Vec::new, |h| h.to_vec()),
    };
    let mut original = LanceBlobCandidateObserveResult {
        selection_sha256: observer_call.selection_sha256.to_vec(),
        inventory_sha256: terminal.terminal_inventory_sha256.to_vec(),
        physical_schema_sha256: a.base_schema_sha256.to_vec(),
        semantic_schema_sha256: semantic.to_vec(),
        rows: a.base_rows + 2,
        sdk_joined: true,
        closure_profile: 2,
        field_rows: vec![FieldRows {
            field_id: Some(field as i32),
            rows_sha256: Vec::new(),
            segment_seal: None,
            tree_seal: None,
            extent_root: Some(original_root.clone()),
        }],
        original_observer: Some(LanceBlobObserverInvocation {
            invocation_id: observer_call.invocation_id.clone(),
            request_sha256: observer_call.request_sha256.to_vec(),
            target_worker: Some(WorkerExecutionIdentity {
                admission_domain_id: observer.fence.identity.admission_domain_id.clone(),
                incarnation_id: observer.fence.identity.incarnation_id.clone(),
            }),
        }),
    };
    original.field_rows[0]
        .extent_root
        .as_mut()
        .unwrap()
        .row_root_sha256 = [99; 32].to_vec();
    assert!(observe_candidate(
        &a,
        &issue,
        &header,
        &terminal,
        &verified,
        &retirement,
        &observer_call,
        &observer_current,
        &original.encode_to_vec()
    )
    .is_err());
    original.field_rows[0].extent_root = Some(original_root);
    let sealed = observe_candidate(
        &a,
        &issue,
        &header,
        &terminal,
        &verified,
        &retirement,
        &observer_call,
        &observer_current,
        &original.encode_to_vec(),
    )
    .unwrap();
    // Captured from the original stage and slot encoding before moving the codecs.
    let stage = state::SourceStageState {
        fingerprint: a.fingerprint,
        issue: issue.clone(),
        initial: Some(header.clone()),
        terminal: Some(Box::new(terminal.clone())),
        retirement: Some(retirement.clone()),
        observer: Some(observer_call.clone()),
        observed_seal_sha256: Some(sealed.commitment().unwrap()),
    };
    // The newly introduced empty-declaration phase stores its elected field and semantic digest
    // (+36 bytes), and has no inherited parent pack (-32 bytes). The positive-version wire fixture
    // below predates GENESIS and remains byte-for-byte fixed.
    let mut genesis_wire = Vec::new();
    for (cell, length, digest) in [
        (
            source::SourceCell::Stage(stage),
            1485,
            "7ccda2cf459ff2982fe58383d4cabf3806ea04e29ea94fcd291c85ce5db8ee21",
        ),
        (
            source::SourceCell::StageSlot(verified[0].clone()),
            618,
            "5cf9caea20239a60cff491413aaceb0bfe9665b29b0b259b5054a3a5155e05cf",
        ),
    ] {
        let bytes = cell.encode(29).unwrap();
        let actual = meta_common::hex::encode_lower(&meta_common::digest::sha256(&bytes));
        if genesis {
            let new_len = if matches!(cell, source::SourceCell::Stage(_)) {
                length + 4
            } else {
                length
            };
            assert_eq!(bytes.len(), new_len);
            genesis_wire.push(actual);
        } else {
            assert_eq!(bytes.len(), length);
            assert_eq!(actual, digest);
        }
        assert_eq!(source::SourceCell::decode(&bytes).unwrap(), (29, cell));
        assert!(source::SourceCell::decode(&bytes[..bytes.len() - 1]).is_err());
    }
    if genesis {
        assert_eq!(
            genesis_wire,
            [
                "20340f79397b22d4db2f092012d45097e9c8c8f73ff7b0f5e45f398c45476bac",
                "5cf9caea20239a60cff491413aaceb0bfe9665b29b0b259b5054a3a5155e05cf"
            ]
        );
    }
    assert_eq!(sealed.candidate.manifest, manifest);
    assert_eq!(sealed.prepare(&a).unwrap().candidate.rows, a.base_rows + 2);
    assert_eq!(sealed.candidate.extent_pack.provider, ObjectProvider::S3);
}
