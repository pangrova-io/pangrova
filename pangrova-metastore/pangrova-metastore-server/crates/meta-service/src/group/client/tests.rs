use super::{GroupCommand, GroupOperation};
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair},
};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    group_provision_model::{GroupBootstrapRefresh, RootGroupAction, RootGroupIntent},
    root_directory_model::ROOT_DIRECTORY_SCOPE,
    storage_model::PersistedLogId,
};
use meta_raft::state_machine::read_deadline::DeadlineFailure;
use std::{io::ErrorKind, time::Duration};

fn time(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}

fn refresh(deadline: i64) -> Vec<u8> {
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let signer = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let mut authorization = GroupBootstrapRefresh {
        original_manifest_sha256: [1; 32],
        created: PersistedLogId {
            term: 2,
            node_id: 1,
            index: 8,
        },
        previous_authorization_sha256: [1; 32],
        current_root_route: MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 2,
            authority_epoch: 3,
        },
        current_root_membership: PersistedLogId {
            term: 1,
            node_id: 1,
            index: 2,
        },
        current_root_descriptor_sha256: [2; 32],
        not_before: time(10),
        expires_at: time(20),
        operator_key: signer.public_key().as_ref().try_into().unwrap(),
        signature: [0; 64],
    };
    authorization.signature = signer
        .sign(&authorization.canonical_bytes().unwrap())
        .as_ref()
        .try_into()
        .unwrap();
    RootGroupIntent {
        operation_id: format!("refresh-{deadline}").into_bytes(),
        administrator_certificate: [3; 32],
        administrator_revision: 4,
        absolute_deadline: time(deadline),
        action: RootGroupAction::Refresh {
            group_id: b"target".to_vec(),
            authorization,
        },
    }
    .canonical()
    .unwrap()
}

#[test]
fn expired_refresh_rejects_submit_but_allows_bounded_resolve_and_read() {
    use GroupOperation::{Read, Resolve, Submit};
    let cap = Duration::from_secs(5);
    // The intent can close before the operator's grant, or the grant can close first.
    for (deadline, stop) in [(14, 14), (25, 20)] {
        let raw = refresh(deadline);
        let submit = GroupCommand::prepare(Submit, &raw).unwrap();
        assert_eq!(
            submit.deadline(time(9), cap).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            submit.deadline(time(10), cap).unwrap().absolute_deadline(),
            time(stop.min(15))
        );
        let last = submit.deadline(time(stop - 1), cap).unwrap();
        assert_eq!(last.absolute_deadline(), time(stop));
        assert_eq!(last.check(time(stop), None), Err(DeadlineFailure::Exceeded));
        for now in [stop, 26] {
            assert_eq!(
                submit.deadline(time(now), cap).unwrap_err().kind(),
                ErrorKind::TimedOut
            );
            for operation in [Resolve, Read] {
                let query = GroupCommand::prepare(operation, &raw).unwrap();
                let status = query.deadline(time(now), Duration::from_secs(2)).unwrap();
                assert_eq!(status.absolute_deadline(), time(now + 2));
                assert_eq!(
                    status.check(time(now + 2), None),
                    Err(DeadlineFailure::Exceeded)
                );
            }
        }
    }
}
