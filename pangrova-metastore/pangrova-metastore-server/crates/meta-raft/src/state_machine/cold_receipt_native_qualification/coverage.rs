//! A committed retention extension can be observed for reconciliation.
//! The observation cannot dispatch another physical extension.
use super::*;
use crate::node::{
    CoverageExtensionAuthorityClaim as Claim, CoverageExtensionReconcileClaim,
    CoverageExtensionStartClaim,
};
use meta_protocol::receipt::archive::{
    index::coverage::{
        extension::{CoverageExtensionKind, ExtensionPhase},
        CoveragePageEvidence,
    },
    safety::ArchiveSafetyBarrier,
};

pub(super) async fn qualify(
    group: &RootGroup,
    db: &GroupDb,
    storage: &ActualColdProvider,
    owner: &ArchiveAuthority,
    provider: &ProviderIdentity,
    limits: ArchiveLimits,
    base: InstantValue,
) {
    let clock = storage.clock.clone();
    let now = clock.now().unwrap();
    let (route, activation) = source_route_for(db, EXECUTION_OWNER_SCOPE);
    let g = state_model::decode_active_generation(
        &db.read(Family::HardState, state_model::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let key = state_model::archive_safety_key(g, &route.scope_id).unwrap();
    let safety = || db.read(Family::State, &key).unwrap().unwrap();
    let progress = || {
        ArchiveSafetyBarrier::decode(&safety(), limits.max_object_bytes)
            .unwrap()
            .1
            .coverage
            .progress
            .unwrap()
    };
    let start_deadline = shift(now, 10);
    let deadline = || ReadDeadline::start(now, start_deadline).unwrap();
    let submit = |action| {
        let command = source_control(db, &route, activation, owner, action, now, limits);
        group.submit_root_control_with_id(command, deadline(), clock.clone())
    };
    let required = shift(base, 350);
    let (_, reply) = submit(ArchiveAction::BeginCoverage {
        expected_safety: sha(&safety()),
        provider: provider.clone(),
        required,
    })
    .await
    .unwrap();
    updated(reply);

    // The exact execution receipt and index were retired earlier in this group.
    // The receipt has enough retention, only its index needs an extension.
    let objects = storage.objects.get().unwrap();
    let (chunk, raw) = &objects[0];
    let (index, page) = &objects[1];
    let before = FixedRetentionEvidence::from_provider_observation(
        index,
        now,
        shift(base, 200),
        shift(base, 300),
        limits.max_object_bytes,
    )
    .unwrap();
    let evidence = CoveragePageEvidence {
        page: page.clone(),
        receipt: raw.clone(),
        page_retention: before.clone(),
        receipt_retention: FixedRetentionEvidence::from_provider_observation(
            chunk,
            now,
            required,
            shift(base, 400),
            limits.max_object_bytes,
        )
        .unwrap(),
    };
    let (_, reply) = submit(ArchiveAction::PrepareCoverageExtension {
        expected_progress: progress().commitment().unwrap(),
        provider: provider.clone(),
        evidence,
    })
    .await
    .unwrap();
    updated(reply);

    let kind = CoverageExtensionKind::Page;
    let (started, reply) = submit(ArchiveAction::StartCoverageExtension {
        expected_progress: progress().commitment().unwrap(),
        provider: provider.clone(),
        kind,
        deadline: start_deadline,
    })
    .await
    .unwrap();
    updated(reply);
    let selected = progress();
    let start = CoverageExtensionStartClaim {
        route: route.clone(),
        progress: selected.commitment().unwrap(),
        kind,
        original: index.clone(),
        owner: owner.clone(),
        started,
        absolute_deadline: start_deadline,
        before,
        required,
    };
    let certificate = provider.certificate_sha256;
    let caller = owner.credential_sha256;
    let (preview, preview_proof) = group
        .read_coverage_extension_authority(
            Claim::Preview(start.clone()),
            certificate,
            caller,
            deadline(),
            clock.clone(),
        )
        .await
        .unwrap();
    preview_proof.check(clock.as_ref()).unwrap();
    assert_eq!(&preview.provider, provider);
    let claim = preview.preview_claim_id.unwrap();
    assert_eq!(claim, selected.extension_claim(kind, provider).unwrap());
    let admit = || {
        group.admit_coverage_extension(
            start.clone(),
            certificate,
            caller,
            claim,
            provider.enrollment_revision,
            deadline(),
            clock.clone(),
        )
    };
    let admitted = admit().await.unwrap();
    let held = progress();
    assert_eq!(admitted.admitted_progress, held.commitment().unwrap());
    assert_eq!(
        held.extension.unwrap().page.phase,
        ExtensionPhase::Admitted(admitted.admission.clone())
    );
    let preserved = safety();
    assert_eq!(admit().await.unwrap_err(), ReadFailure::PermissionDenied);

    // The original START deadline has passed. Only a fresh observation
    // under the current recovery owner can resolve the committed admission.
    let later = shift(start_deadline, 1);
    *clock.0.lock().unwrap() = later;
    let end = shift(later, 5);
    let request = CoverageExtensionReconcileClaim {
        original_start: start,
        original_admission: admitted.admission,
        progress: admitted.admitted_progress,
        owner: owner.clone(),
        absolute_deadline: end,
    };
    let read = |reconcile, peer| {
        group.read_coverage_extension_authority(
            Claim::Reconcile(reconcile),
            certificate,
            peer,
            ReadDeadline::start(later, end).unwrap(),
            clock.clone(),
        )
    };
    let (observed, proof) = read(request.clone(), caller).await.unwrap();
    proof.check(clock.as_ref()).unwrap();
    assert_eq!(&observed.provider, provider);
    assert_eq!(observed.provider_logical_id, admitted.provider_logical_id);
    assert_eq!(
        observed.provider_process_incarnation,
        admitted.provider_process_incarnation
    );
    assert_eq!(observed.preview_claim_id, None);
    assert!(request
        .original_admission
        .admitted
        .at_or_before(observed.applied));
    assert!(later < observed.expires_at && observed.expires_at <= end);
    assert_eq!(
        read(request.clone(), [99; 32]).await.unwrap_err(),
        ReadFailure::PermissionDenied
    );
    let mut stale = request.clone();
    stale.progress = stale.original_start.progress;
    assert_eq!(
        read(stale, caller).await.unwrap_err(),
        ReadFailure::PermissionDenied
    );
    let mut changed = request.clone();
    changed.original_admission.claim[0] ^= 1;
    assert_eq!(
        read(changed, caller).await.unwrap_err(),
        ReadFailure::PermissionDenied
    );
    let (again, repeated_proof) = read(request, caller).await.unwrap();
    repeated_proof.check(clock.as_ref()).unwrap();
    assert_eq!(again, observed);
    assert_eq!(safety(), preserved);
}
