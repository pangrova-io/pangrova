//! An execution mutation must retain its first ReadIndex actor and archive
//! activation before opening a provider session, even for an absent operation.
use super::*;
use crate::replica::{ReceiptAdmissionRequest, ReceiptAdmissionResult};

pub(super) async fn qualify(
    group: &RootGroup,
    provider: &ActualColdProvider,
    request: ReceiptAdmissionRequest,
    deadline: ReadDeadline,
) -> ReceiptAdmissionResult {
    let activity = || {
        (
            provider.opens.load(Ordering::SeqCst),
            provider.reads.load(Ordering::SeqCst),
        )
    };
    let before = activity();
    let selected = group
        .receipt_admission_selection(request.clone(), deadline, provider.clock.clone())
        .await
        .unwrap();
    assert!(selected.archive.hot_receipt.is_none());
    assert!(selected.archive.root.count > 0);
    assert_eq!(activity(), before);
    let activation = selected.archive.activation_version;
    let actor = selected.actor;

    // Only the preceding selection changes. The request and live provider
    // remain valid, so transport rejection cannot mask a missing comparison.
    let mut member = actor.clone();
    member.coordinator.as_mut().unwrap().member_revision += 1;
    let mut certificate = actor.clone();
    certificate.certificate_sha256[0] ^= 1;
    for (field, expected, version) in [
        ("coordinator member revision", &member, activation),
        ("caller certificate", &certificate, activation),
        ("archive activation", &actor, activation + 1),
    ] {
        expected.commitment(request.intent.purpose()).unwrap();
        let result = group
            .cold_receipt_admission(
                request.clone(),
                deadline,
                provider.clock.clone(),
                expected,
                version,
            )
            .await;
        assert_eq!(activity(), before, "{field} changed before cold admission");
        assert!(
            matches!(result, Err(ReadFailure::PermissionDenied)),
            "must deny a changed {field}"
        );
    }

    // The same live selection must now reach the original archived index.
    let result = group
        .cold_receipt_admission(
            request,
            deadline,
            provider.clock.clone(),
            &actor,
            activation,
        )
        .await
        .unwrap();
    let (opens, reads) = activity();
    assert_eq!(opens, before.0 + 1);
    assert!(reads > before.1);
    result
}
