//! Emergency recovery against the actual reopened leader, followed by the
//! final owner release check on all three hosts.
use super::{mtls_channel, PersistedLogId, RunningHost, SignedRootCluster};
use crate::{
    pki,
    qualification::{hex, pem_leaf, private_file, shift},
};
use meta_protocol::{
    command::InstantValue,
    receipt::archive::backup::RootBackupTransfer,
    root::directory::{RootActorEnrollment, RootActorProcess},
    root::emergency::{RootEmergencyIntent, RootEmergencyReceipt},
    rpc as wire,
};
use meta_raft::{
    node::RunningGroup,
    replica::{ReadDeadline, TrustedReadClock},
};
use sha2::{Digest, Sha256};
use std::{fs, sync::Arc};

impl SignedRootCluster {
    pub(super) async fn recover_administrator_and_stop(
        &self,
        genesis: PersistedLogId,
        mut hosts: Vec<RunningHost>,
        leader: Arc<RunningGroup>,
    ) {
        let dir = &self.root.0;
        let clock = self.clock();
        let body = &self.body;
        let admin_cert = self.admin_cert;
        let recovery_admin = self.recovery_admin;
        // Real dedicated mTLS emergency ingress on the same peer quorum after
        // the original signed bootstrap expired. The newly presented leaf has
        // no ordinary root role until the actual signed durable transition.
        let route = body.route(genesis.index).unwrap().binding().unwrap();
        let now = clock.now().unwrap();
        let status_deadline = ReadDeadline::start(now, shift(now, 10)).unwrap();
        let actor = leader
            .read_root_recovery_actor(route.clone(), admin_cert, status_deadline, clock.clone())
            .await
            .unwrap();
        assert_eq!(actor.identity.enrollment_revision, genesis.index);
        let old = body.admin.encode(genesis.index).unwrap();
        let old_process = RootActorProcess::for_actor(&body.admin)
            .unwrap()
            .encode(genesis.index)
            .unwrap();
        let a = body.archive().unwrap();
        let archive_limits = a.retention.limits(&body.receipt_budget).unwrap();
        let replacement = RootActorEnrollment {
            certificate_sha256: recovery_admin,
            logical_id: "recovery-admin".into(),
            process_incarnation: "recovery-inc".into(),
            ..body.admin.clone()
        };
        let emergency = RootEmergencyIntent {
            route: route.clone(),
            operation_id: b"original-emergency".to_vec(),
            root_genesis_sha256: self.command.digest().unwrap(),
            signed_manifest_sha256: self.verified.body_sha256(),
            old_certificate: admin_cert,
            old_enrollment_revision: genesis.index,
            old_enrollment_sha256: Sha256::digest(old).into(),
            old_process_sha256: Sha256::digest(old_process).into(),
            old_anchor: None,
            old_scope_role_sha256: None,
            transfer_sha256: Sha256::digest(
                a.transfer
                    .encode(genesis.index, archive_limits.max_object_bytes)
                    .unwrap(),
            )
            .into(),
            backup_transfer_sha256: Sha256::digest(
                RootBackupTransfer::empty().encode(genesis.index).unwrap(),
            )
            .into(),
            post_release: None,
            new_administrator: replacement,
            not_before: shift(now, -1),
            absolute_deadline: shift(now, 30),
            lease_millis: 60_000,
        };
        let canonical = emergency.canonical_bytes().unwrap();
        private_file(&dir.join("emergency.bin"), &canonical);
        private_file(
            &dir.join("emergency.sig"),
            &pki::sign_operator(dir, &canonical),
        );
        let original = wire::SignedRootEmergencyIntent {
            canonical_body: canonical,
            operator_public_key: self.key.to_vec(),
            detached_signature: fs::read(dir.join("emergency.sig")).unwrap(),
        };
        let node = leader.placement().node_id;
        let idx = hosts
            .iter()
            .position(|h| h.group(b"root").unwrap().placement().node_id == node)
            .unwrap();
        let final_owners = hosts
            .iter()
            .map(|h| Arc::downgrade(&h.group(b"root").unwrap()))
            .collect::<Vec<_>>();
        let host = hosts.swap_remove(idx);
        let mut cfg = self.validated_host(node);
        let serving = host
            .start_user_listener(
                b"root",
                cfg.take_user_listener().unwrap(),
                clock.clone(),
                self.crypto.clone(),
            )
            .await
            .unwrap();
        use wire::root_recovery_control_service_client::RootRecoveryControlServiceClient;
        let address = self.addrs[3 + node as usize];
        let mut wrong =
            RootRecoveryControlServiceClient::new(mtls_channel(dir, address, "admin").await);
        use wire::root_emergency_recovery_response::Result as Response;
        assert!(matches!(
            wrong
                .recover_root_administrator(wire::RecoverRootAdministratorRequest {
                    original: Some(original.clone())
                })
                .await
                .unwrap()
                .into_inner()
                .result,
            Some(Response::Unavailable(_))
        ));
        let mut fresh = RootRecoveryControlServiceClient::new(
            mtls_channel(dir, address, "recovery-admin").await,
        );
        let mut tampered = original.clone();
        tampered.detached_signature[0] ^= 1;
        assert!(matches!(
            fresh
                .recover_root_administrator(wire::RecoverRootAdministratorRequest {
                    original: Some(tampered)
                })
                .await
                .unwrap()
                .into_inner()
                .result,
            Some(Response::Unavailable(_))
        ));
        let first_result = fresh
            .recover_root_administrator(wire::RecoverRootAdministratorRequest {
                original: Some(original.clone()),
            })
            .await
            .unwrap()
            .into_inner()
            .result;
        let Some(Response::Receipt(first)) = first_result else {
            panic!("actual original signed emergency did not commit: {first_result:?}")
        };
        let receipt = RootEmergencyReceipt::decode(
            &first.canonical_receipt,
            RootEmergencyReceipt::MAX_PAYLOAD_BYTES,
        )
        .unwrap();
        assert_eq!(receipt.new_certificate, recovery_admin);
        assert_eq!(receipt.previous_certificate, admin_cert);
        assert_eq!(receipt.intent_sha256, emergency.digest().unwrap());
        let replay_result = fresh
            .recover_root_administrator(wire::RecoverRootAdministratorRequest {
                original: Some(original.clone()),
            })
            .await
            .unwrap()
            .into_inner()
            .result;
        let Some(Response::Receipt(replayed)) = replay_result else {
            panic!("exact original recovery replay unavailable: {replay_result:?}")
        };
        assert_eq!(replayed.canonical_receipt, first.canonical_receipt);
        let at = shift(clock.now().unwrap(), 10);
        let resolve_result = fresh
            .resolve_root_administrator_recovery(wire::ResolveRootAdministratorRecoveryRequest {
                original: Some(original),
                absolute_deadline: Some(wire::AnchorInstant {
                    epoch_second: Some(at.epoch_second),
                    nano: Some(at.nano),
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .result;
        let Some(Response::Receipt(resolved)) = resolve_result else {
            panic!("exact original current administrator receipt unavailable: {resolve_result:?}")
        };
        assert_eq!(resolved.canonical_receipt, first.canonical_receipt);
        // Exercise the actual operator transport with the same original signed bytes
        // and new/old TLS leaf, without opening another host or generating a new intent.
        private_file(&dir.join("operator.raw"), &self.key);
        let args_for = |mode: &str, leaf: &str| {
            vec![
                mode.to_string(),
                format!("https://{address}"),
                "127.0.0.1".into(),
                hex(&pem_leaf(&dir.join(format!("user-{node}.pem")))),
                dir.join("ca.pem").display().to_string(),
                dir.join(format!("{leaf}.pem")).display().to_string(),
                dir.join(format!("{leaf}.key")).display().to_string(),
                dir.join("emergency.bin").display().to_string(),
                dir.join("operator.raw").display().to_string(),
                dir.join("emergency.sig").display().to_string(),
                "5000".into(),
            ]
        };
        assert_eq!(
            meta_server::operator::emergency::run_with_clock(
                &args_for("submit-root-emergency", "recovery-admin"),
                clock.as_ref()
            )
            .await
            .unwrap(),
            first.canonical_receipt
        );
        assert_eq!(
            meta_server::operator::emergency::run_with_clock(
                &args_for("resolve-root-emergency", "recovery-admin"),
                clock.as_ref()
            )
            .await
            .unwrap(),
            first.canonical_receipt
        );
        let denied = meta_server::operator::emergency::run_with_clock(
            &args_for("resolve-root-emergency", "admin"),
            clock.as_ref(),
        )
        .await
        .unwrap_err();
        assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied);
        // An expired submission cannot authorize another mutation. The original
        // signed bytes can still resolve the committed receipt over the same mTLS endpoint.
        struct ExpiredClient(InstantValue);
        impl TrustedReadClock for ExpiredClient {
            fn now(&self) -> std::io::Result<InstantValue> {
                Ok(self.0)
            }
        }
        let expired = ExpiredClient(emergency.absolute_deadline);
        let late = meta_server::operator::emergency::run_with_clock(
            &args_for("submit-root-emergency", "recovery-admin"),
            &expired,
        )
        .await
        .unwrap_err();
        assert_eq!(late.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            meta_server::operator::emergency::run_with_clock(
                &args_for("resolve-root-emergency", "recovery-admin"),
                &expired
            )
            .await
            .unwrap(),
            first.canonical_receipt
        );
        let mut forged = receipt.clone();
        forged.anchor.owner_id = "foreign-owner".into();
        let substituted = wire::RootEmergencyRecoveryReceipt {
            canonical_receipt: forged
                .encode(RootEmergencyReceipt::MAX_PAYLOAD_BYTES)
                .unwrap(),
            observed_applied: first.observed_applied.clone(),
        };
        assert!(meta_server::operator::emergency::receipt_result(
            &emergency,
            wire::RootEmergencyRecoveryResponse {
                result: Some(Response::Receipt(substituted))
            }
        )
        .is_err());
        let mut wrong_pin = args_for("resolve-root-emergency", "recovery-admin");
        wrong_pin[3] = hex(&admin_cert);
        assert!(
            meta_server::operator::emergency::run_with_clock(&wrong_pin, clock.as_ref())
                .await
                .is_err()
        );

        let d = ReadDeadline::start(clock.now().unwrap(), shift(clock.now().unwrap(), 10)).unwrap();
        assert!(leader
            .read_root_recovery_actor(route.clone(), admin_cert, d, clock.clone())
            .await
            .is_err());
        assert!(leader
            .read_root_recovery_actor(route.clone(), recovery_admin, d, clock.clone())
            .await
            .is_ok());
        // Verify QueryJournalService is live on the sole production mTLS user listener:
        // oversized ordinary requests fail pre-decode and unauthorized roles fail closed
        // with typed unavailable (never UNIMPLEMENTED).
        {
            let channel = mtls_channel(dir, address, "recovery-admin").await;
            let mut journal =
                wire::query_journal_service_client::QueryJournalServiceClient::new(channel)
                    .max_encoding_message_size(64 * 1024);
            let oversized = wire::ReadCurrentJournalProviderActorRequest {
                execution_route: Some(wire::ReadRoute {
                    scope_id: vec![1; 16 * 1024 + 1],
                    ..Default::default()
                }),
                ..Default::default()
            };
            let status = journal
                .read_current_journal_provider_actor(oversized)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    status.code(),
                    tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
                ),
                "{status:?}"
            );
            let at = shift(clock.now().unwrap(), 10);
            let wire_route = wire::ReadRoute {
                cluster_incarnation: route.cluster_incarnation.clone(),
                group_id: route.group_id.clone(),
                scope_id: route.scope_id.clone(),
                owner_epoch: Some(route.owner_epoch),
                directory_revision: Some(route.directory_revision),
                authority_epoch: Some(route.authority_epoch),
            };
            let reply = journal
                .read_current_journal_provider_actor(wire::ReadCurrentJournalProviderActorRequest {
                    execution_route: Some(wire_route),
                    absolute_deadline: Some(wire::AnchorInstant {
                        epoch_second: Some(at.epoch_second),
                        nano: Some(at.nano),
                    }),
                })
                .await
                .unwrap()
                .into_inner();
            assert!(
                matches!(
                    reply.result,
                    Some(wire::read_current_source_actor_response::Result::Unavailable(_))
                ),
                "{reply:?}"
            );
        }
        drop(fresh);
        drop(wrong);
        drop(leader);
        serving.shutdown().await.unwrap();
        let mut closing = tokio::task::JoinSet::new();
        for h in hosts {
            closing.spawn(h.shutdown());
        }
        while let Some(r) = closing.join_next().await {
            r.unwrap().unwrap();
        }
        assert!(
            final_owners.iter().all(|owner| owner.upgrade().is_none()),
            "stopped emergency serving host retained a physical owner"
        );
    }
}
