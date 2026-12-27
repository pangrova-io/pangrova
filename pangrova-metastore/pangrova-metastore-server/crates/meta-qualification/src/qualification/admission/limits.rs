use super::*;

#[test]
fn actual_three_voter_scope_budgets_and_runtime_admissions() {
    run_qualification(
        "meta-budget-admission-qualification",
        actual_three_voter_scope_budgets_and_runtime_admissions_inner,
    );
}

async fn actual_three_voter_scope_budgets_and_runtime_admissions_inner() {
    include!("limits/scene_01_setup_and_budget_provision.rs");
}
