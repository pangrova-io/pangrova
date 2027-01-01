use super::*;

#[test]
fn actual_three_voter_scope_budgets_and_runtime_admissions() {
    run_qualification("meta-budget-admission-qualification", || {
        run(Scenario::Admissions)
    });
}

#[test]
fn actual_three_voter_peer_recovery_proofs() {
    run_qualification("meta-three-voter-peer-recovery-proofs", || {
        run(Scenario::PeerRecovery)
    });
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Scenario {
    Admissions,
    PeerRecovery,
}

async fn run(scenario: Scenario) {
    include!("limits/scene_01_setup_and_budget_provision.rs");
}
