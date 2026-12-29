// SPDX-License-Identifier: Apache-2.0
//! A fresh registration must sample time in proposal order, not selection order.
use super::*;

pub(super) async fn qualify_registration_queue(
    ingress: &FixtureIngress,
    f: &domain::QualifiedExecutionFixture,
) {
    let group = ingress.qualification_group();
    let registry = f
        .root
        .active_scopes
        .iter()
        .find(|route| route.scope_id == membership::COORDINATOR_REGISTRY_SCOPE)
        .unwrap();
    let identity = CoordinatorIdentity {
        coordinator_id: "history-reader".into(),
        incarnation: "new-process".into(),
    };
    let cert = [18; 32];
    let mut scopes = vec![
        registry.scope_id.clone(),
        SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        f.route.scope_id.clone(),
    ];
    scopes.sort();
    let start = shift(f.root.base, 5);
    let selected = shift(start, 1);
    let intervening = shift(start, 2);
    let resumed = shift(start, 3);
    let signed = shift(start, 4);
    let deadline = || ReadDeadline::start(start, signed).unwrap();
    let clock = Arc::new(QueueClock(Mutex::new(start)));
    let enroll = RootActorIntent {
        operation_id: b"enroll-history-reader".to_vec(),
        administrator_certificate: [7; 32],
        administrator_revision: 1,
        absolute_deadline: signed,
        change: RootActorChange::Enroll(RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: f.route.cluster_incarnation.clone(),
            certificate_sha256: cert,
            role: RootActorRole::Coordinator,
            logical_id: identity.coordinator_id.clone(),
            process_incarnation: identity.incarnation.clone(),
            worker_admission_domain_id: None,
            root_authority_epoch: f.root.route.authority_epoch,
            registry_authority_epoch: registry.authority_epoch,
            active: true,
            allowed_scopes: scopes,
        }),
    };
    let command = TypedCommand::RootActor(RootActorCommand {
        route: f.root.route.clone(),
        intent_sha256: enroll.digest().unwrap(),
        intent: enroll,
        observed_at: start,
        activation_version: 1,
        archive_evidence: Some(f.root.evidence.clone()),
    });
    let enrolled = group
        .submit_root_control_command(command, deadline(), clock.clone())
        .await
        .unwrap();
    let TypedResponse::RootActor(enrolled) = enrolled else {
        panic!("unexpected enrollment: {enrolled:?}")
    };
    let register = CoordinatorMembershipIntent {
        operation_id: b"register-history-reader".to_vec(),
        certificate_sha256: cert,
        enrollment_revision: enrolled.applied_revision,
        absolute_deadline: signed,
        action: CoordinatorMembershipAction::Register {
            registration: CoordinatorRegistration {
                identity,
                host: "reader".into(),
                http_port: 9010,
                capabilities: None,
            },
            expected: None,
            lease_millis: 60_000,
        },
    };
    *clock.0.lock().unwrap() = selected;
    let (observed, activation, evidence) = crate::replica::coordinator::membership::prepare(
        &ingress.qualification_raft(),
        registry.clone(),
        cert,
        register.clone(),
        deadline(),
        clock.clone(),
    )
    .await
    .unwrap();
    let prepared = CoordinatorMembershipCommand::from_intent(
        &register,
        registry.clone(),
        observed,
        activation,
        evidence,
    )
    .unwrap();

    // A different process renews between the authenticated read and proposal.
    *clock.0.lock().unwrap() = intervening;
    let renew = CoordinatorMembershipIntent {
        operation_id: b"incumbent-renew".to_vec(),
        certificate_sha256: f.certificate,
        enrollment_revision: f.enrollment_revision,
        absolute_deadline: signed,
        action: CoordinatorMembershipAction::Renew {
            expected: f.coordinator.clone(),
            lease_millis: 60_000,
        },
    };
    let renewed = group
        .mutate_coordinator_membership(
            registry.clone(),
            renew.clone(),
            renew.digest().unwrap(),
            f.certificate,
            deadline(),
            clock.clone(),
        )
        .await
        .unwrap();
    assert!(
        matches!(renewed, TypedResponse::CoordinatorMembership(_)),
        "renewal failed: {renewed:?}"
    );
    let submit = group.submit_root_control_command(
        TypedCommand::CoordinatorMembership(prepared),
        deadline(),
        clock.clone(),
    );
    let result = Box::pin(release_queued(ingress, submit, &clock, resumed))
        .await
        .unwrap();
    let TypedResponse::CoordinatorMembership(receipt) = result else {
        panic!("sorted registration rejected: {result:?}")
    };
    assert_eq!(receipt.expires_at, shift(resumed, 60));
    assert_eq!(receipt.intent_sha256, register.digest().unwrap());
    assert_eq!(receipt.absolute_deadline, signed);
    let status = group
        .resolve_coordinator_membership(
            registry.clone(),
            register.clone(),
            register.digest().unwrap(),
            cert,
            deadline(),
            clock.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        status,
        crate::replica::CoordinatorOperationStatus::Receipt(receipt.clone())
    );

    // Move back across the selected sample, but stay within the outer RPC
    // budget. The serialized gate must refuse to append or renew this lease.
    for (operation, resume, expected) in [
        ("rollback", intervening, ReadFailure::Unavailable),
        ("deadline", signed, ReadFailure::DeadlineExceeded),
    ] {
        *clock.0.lock().unwrap() = resumed;
        let next = CoordinatorMembershipIntent {
            operation_id: operation.as_bytes().to_vec(),
            action: CoordinatorMembershipAction::Renew {
                expected: receipt.fence.clone(),
                lease_millis: 60_000,
            },
            ..register.clone()
        };
        let pending = group.mutate_coordinator_membership(
            registry.clone(),
            next.clone(),
            next.digest().unwrap(),
            cert,
            deadline(),
            clock.clone(),
        );
        assert_eq!(
            Box::pin(release_queued(ingress, pending, &clock, resume))
                .await
                .err(),
            Some(expected)
        );
    }
}
