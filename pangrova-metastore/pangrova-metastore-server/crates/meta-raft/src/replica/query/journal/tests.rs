//! Compare both cold purposes with the durable coordinator registration
//! used by the execution and SQL fixture.
use super::select_cold_journal_actor;
use crate::replica::{
    archive::admission::{require_cold_continuation, transport_actor_cut},
    RaftReplica, ReadFailure,
};
use meta_protocol::{
    coordinator::{self, CoordinatorCredentialIndex, CoordinatorMembershipCell},
    journal::command::{JournalTransportRole, QueryJournalCommand},
    receipt::admission::{ReceiptAdmissionIntent, ReceiptCoordinatorCut},
};
use meta_storage::Family;

pub(in crate::replica) async fn assert_cold_actor(
    replica: &RaftReplica,
    cmd: &QueryJournalCommand,
) {
    let cmd = cmd.clone();
    replica
        .current_read_core()
        .run(move |inner| {
            let view = inner.db.read_view().unwrap();
            let selected = inner.selected(&view)?;
            let applied = crate::codec::log_from_library(&selected.applied.0.unwrap());
            let generation = selected.generation;
            let (role, certificate, _) = cmd.intent.transport_subject();
            let mut expected = transport_actor_cut(&cmd.transport, cmd.route.clone());
            if role == JournalTransportRole::Coordinator {
                let key = coordinator::credential_key(generation, certificate).unwrap();
                let raw = view.read(Family::Auxiliary, &key).unwrap().unwrap();
                let (credential_revision, credential) =
                    CoordinatorCredentialIndex::decode(&raw).unwrap();
                let key =
                    coordinator::member_key(generation, &credential.fence.identity.coordinator_id)
                        .unwrap();
                let raw = view.read(Family::State, &key).unwrap().unwrap();
                let (member_revision, cell) = CoordinatorMembershipCell::decode(&raw).unwrap();
                assert_eq!(cell.member.fence, credential.fence);
                expected.coordinator = Some(ReceiptCoordinatorCut {
                    fence: credential.fence,
                    member_revision,
                    credential_revision,
                    expires_at: cell.member.expires_at,
                });
            }
            for resolve in [true, false] {
                let intent = ReceiptAdmissionIntent::QueryJournal {
                    intent: cmd.intent.clone(),
                    absolute_deadline: cmd.absolute_deadline,
                    resolve,
                };
                let (actor, end) = select_cold_journal_actor(
                    inner,
                    &view,
                    &selected,
                    &cmd.route.cluster_incarnation,
                    &cmd.route.group_id,
                    applied,
                    cmd.observed_at,
                    &cmd.route,
                    certificate,
                    &intent,
                    !resolve,
                    cmd.absolute_deadline,
                )?
                .unwrap();
                let check = |cut| {
                    require_cold_continuation(
                        intent.purpose(),
                        &actor,
                        cmd.activation_version,
                        cut,
                        cmd.activation_version,
                    )
                };
                assert_eq!(
                    check(&expected),
                    Ok(()),
                    "cold {:?} for {role:?}",
                    intent.purpose()
                );
                let mut changed = expected.clone();
                changed.permanent_process_sha256[0] ^= 1;
                assert_eq!(check(&changed), Err(ReadFailure::PermissionDenied));
                assert_eq!(
                    require_cold_continuation(
                        intent.purpose(),
                        &actor,
                        cmd.activation_version + 1,
                        &expected,
                        cmd.activation_version,
                    ),
                    Err(ReadFailure::PermissionDenied)
                );
                if let Some(member) = &expected.coordinator {
                    assert!(end <= member.expires_at);
                    let mut changed = expected.clone();
                    changed.coordinator.as_mut().unwrap().member_revision += 1;
                    assert_eq!(check(&changed), Err(ReadFailure::PermissionDenied));
                    let mut changed = expected.clone();
                    changed.coordinator.as_mut().unwrap().credential_revision += 1;
                    assert_eq!(check(&changed), Err(ReadFailure::PermissionDenied));
                    let mut changed = expected.clone();
                    changed
                        .coordinator
                        .as_mut()
                        .unwrap()
                        .expires_at
                        .epoch_second += 1;
                    assert_eq!(check(&changed), Err(ReadFailure::PermissionDenied));
                } else {
                    assert!(actor.coordinator.is_none());
                }
            }
            Ok(())
        })
        .await
        .unwrap();
}
