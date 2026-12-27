use super::*;
use meta_protocol::source::bootstrap::import::MAX_SOURCE_BOOTSTRAP_PAGE_ROWS;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Scenario {
    RegistryLifecycle,
    Principal513,
}

#[test]
fn actual_user_listener_worker_registry_and_coordinator_membership() {
    run_qualification("meta-user-listener-qualification", || {
        exercise_listener(Scenario::RegistryLifecycle)
    });
}

#[test]
fn actual_user_listener_resolves_principal_with_513_signed_memberships() {
    run_qualification("meta-signed-membership-513", || {
        exercise_listener(Scenario::Principal513)
    });
}

async fn exercise_listener(scenario: Scenario) {
    include!("membership/scene_01_setup_source_fixture.rs");
}
