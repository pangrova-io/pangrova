//! Observe the first scoped role inputs before any ordinary role exists.
//! Neither an expired nor a revoked slot authorizes a fresh dispatch.
use super::*;
use crate::{
    node::{RootRecoveryControlAction, RootRecoveryControlRequest},
    state_machine::RootSnapshotSlot,
};

// Keep the scoped role shorter than both the root floor and retention.
// The Reserved test must isolate current authorization from those bounds.
pub(super) fn scoped_expiry(base: InstantValue) -> InstantValue {
    shift(base, 60)
}

pub(super) async fn issue(
    group: &RootGroup,
    root: &MetaScopeRoute,
    target: &MetaScopeRoute,
    admin: &ArchiveAuthority,
    clock: &Arc<ActualClock>,
    base: InstantValue,
) -> ArchiveAuthority {
    let leaf = admin.credential_sha256;
    let deadline = || {
        let now = clock.now().unwrap();
        ReadDeadline::start(now, shift(now, 4)).unwrap()
    };
    let read = |route: MetaScopeRoute, slot, selection, caller| {
        group.read_root_snapshot_slot(
            root.clone(),
            route,
            slot,
            None,
            selection,
            caller,
            deadline(),
            clock.clone(),
        )
    };
    let observe = || read(target.clone(), RootSnapshotSlot::Role, true, leaf);
    let ordinary = read(target.clone(), RootSnapshotSlot::Role, false, leaf)
        .await
        .unwrap();
    assert!(ordinary.scoped_archive.is_none());
    assert!(ordinary.ordinary_scoped.is_none());
    assert!(read(root.clone(), RootSnapshotSlot::Role, true, leaf)
        .await
        .is_err());
    assert!(read(
        target.clone(),
        RootSnapshotSlot::Grant(group.placement().clone()),
        true,
        leaf
    )
    .await
    .is_err());
    assert!(read(target.clone(), RootSnapshotSlot::Role, true, [5; 32])
        .await
        .is_err());
    let mut foreign = target.clone();
    foreign.group_id = b"another-group".to_vec();
    assert!(read(foreign, RootSnapshotSlot::Role, true, leaf)
        .await
        .is_err());

    let first = observe().await.unwrap();
    assert_eq!(first.current, ordinary.current);
    assert!(first.ordinary_scoped.is_none());
    let selected = first.scoped_archive.unwrap();
    let issue = |expires_at| RoleAction::IssueScopedArchive {
        actor: admin.actor.clone(),
        capabilities: INSTALL | RETENTION,
        expires_at,
        witness: selected.witness.clone(),
        expected_policy_sha256: selected.policy_record_sha256,
    };
    let write = |expected_role, action| {
        let d = deadline();
        group.mutate_root_recovery(
            RootRecoveryControlRequest {
                route: root.clone(),
                operation_id: None,
                original_admin: None,
                absolute_deadline: d.absolute_deadline(),
                action: RootRecoveryControlAction::SnapshotRole {
                    target_route: target.clone(),
                    expected_role,
                    action,
                },
            },
            leaf,
            d,
            clock.clone(),
        )
    };
    let expires = scoped_expiry(base);
    for change_policy in [false, true] {
        let mut changed = issue(expires);
        let RoleAction::IssueScopedArchive {
            witness,
            expected_policy_sha256,
            ..
        } = &mut changed
        else {
            unreachable!()
        };
        if change_policy {
            expected_policy_sha256[0] ^= 1
        } else {
            witness.qualification_sha256[0] ^= 1
        }
        assert!(matches!(
            write(None, changed).await.unwrap(),
            TypedResponse::SnapshotAdmin {
                outcome: AdminOutcome::Denied,
                ..
            }
        ));
        assert!(observe().await.unwrap().ordinary_scoped.is_none());
    }

    let expires_early = shift(clock.now().unwrap(), 1);
    let updated = |result| match result {
        TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Updated { record_sha256, .. },
            ..
        } => record_sha256,
        other => panic!("explicit scoped role not updated: {other:?}"),
    };
    let prior = updated(write(None, issue(expires_early)).await.unwrap());
    *clock.0.lock().unwrap() = expires_early;
    let expired = observe().await.unwrap();
    let version = expired.ordinary_scoped.unwrap();
    assert_eq!(version.sha256, prior);
    assert!(version.expires_at <= expired.observed);
    assert_eq!(expired.scoped_archive.as_ref(), Some(&selected));
    let revoked = updated(
        write(
            Some(prior),
            RoleAction::RevokeScopedArchive {
                witness: selected.witness.clone(),
            },
        )
        .await
        .unwrap(),
    );
    let retired = observe().await.unwrap().ordinary_scoped.unwrap();
    assert!(!retired.active);
    assert_eq!(retired.sha256, revoked);
    assert!(matches!(
        write(Some(prior), issue(expires)).await.unwrap(),
        TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Denied,
            ..
        }
    ));
    let digest = updated(write(Some(revoked), issue(expires)).await.unwrap());
    let current = observe().await.unwrap();
    assert_eq!(current.current, ordinary.current);
    assert!(current.pending.is_none());
    let role = current.ordinary_scoped.unwrap();
    assert!(role.active && role.expires_at > current.observed);
    assert_eq!(role.sha256, digest);
    assert!(read(target.clone(), RootSnapshotSlot::Role, false, leaf)
        .await
        .unwrap()
        .scoped_archive
        .is_none());
    ArchiveAuthority {
        actor: admin.actor.clone(),
        credential_sha256: leaf,
        scoped_role_sha256: digest,
    }
}
