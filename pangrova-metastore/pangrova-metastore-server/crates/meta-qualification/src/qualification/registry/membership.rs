use super::*;
use meta_protocol::source::bootstrap::import::MAX_SOURCE_BOOTSTRAP_PAGE_ROWS;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Scenario {
    RegistryLifecycle,
    Principal513,
    SourceBootstrapRejections,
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

#[test]
fn actual_user_listener_preserves_source_bootstrap_rejections() {
    run_qualification("meta-source-bootstrap-rejections", || {
        exercise_listener(Scenario::SourceBootstrapRejections)
    });
}

fn current_catalog_bytes(rows: &[SourceBootstrapCell]) -> u64 {
    rows.iter()
        .filter(|row| row.is_current_catalog())
        .map(|row| {
            let (key, raw) = row.encode_selected(1, 1).unwrap();
            (key.len() + raw.len()) as u64
        })
        .sum()
}

async fn check_import_rejections(
    dir: &Path,
    client: &mut SourceClient,
    original: &meta_protocol::source::bootstrap::command::SourceBootstrapIntent,
    request: &wire::SourceBootstrapMutationRequest,
) {
    use meta_protocol::source::catalog::CatalogCell;
    use wire::RootRecoveryUnavailableReason as Reason;

    let SourceBootstrapAction::ImportPage(page) = &original.action else {
        panic!("expected signed import page")
    };
    assert_eq!(page.verified_original_authority.pages, 1);
    let mut short = page.clone();
    short.rows.pop().unwrap();
    // Preserve total records and physical bytes. Only Current is charged to
    // the catalog budget. Moving one byte there must fail before finalization.
    let mut over = page.clone();
    for row in &mut over.rows {
        match row {
            SourceBootstrapCell::Catalog(CatalogCell::Current(d)) => d.content.version_id.push('x'),
            SourceBootstrapCell::Catalog(CatalogCell::Revision(d)) => {
                d.content.version_id.pop().unwrap();
            }
            _ => {}
        }
    }
    assert_eq!(
        current_catalog_bytes(&over.rows),
        current_catalog_bytes(&page.rows) + 1
    );
    assert_eq!(
        over.canonical_signed_body().unwrap().len(),
        page.canonical_signed_body().unwrap().len()
    );
    let revision = original.administrator_revision;
    let mut reasons = Vec::new();
    for (mut rejected, admin_revision) in [
        (over.clone(), revision + 1),
        (short, revision),
        (over, revision),
    ] {
        rejected.signature = sign_ed25519(
            dir,
            "source-signer",
            &rejected.canonical_signed_body().unwrap(),
        );
        let mut intent = original.clone();
        intent.administrator_revision = admin_revision;
        let bytes = rejected.encode().unwrap();
        intent.action = SourceBootstrapAction::ImportPage(rejected);
        assert_eq!(
            intent.operation_id().unwrap(),
            original.operation_id().unwrap()
        );
        let mut input = request.clone();
        input.original_admin_enrollment_revision = Some(admin_revision);
        input.intent_sha256 = intent.digest().unwrap().to_vec();
        input.action = Some(wire::source_bootstrap_mutation_request::Action::ImportPage(
            wire::SourceBootstrapImport {
                signed_canonical_page: bytes,
            },
        ));
        let result = client
            .mutate_source_bootstrap(input)
            .await
            .unwrap()
            .into_inner()
            .result;
        let Some(wire::source_bootstrap_mutation_response::Result::Unavailable(rejection)) = result
        else {
            panic!("rejected page must not return a receipt: {result:?}")
        };
        reasons.push(Reason::try_from(rejection.reason).unwrap());
    }
    assert_eq!(
        reasons,
        [Reason::PermissionDenied, Reason::Conflict, Reason::Capacity]
    );
}

async fn exercise_listener(scenario: Scenario) {
    include!("membership/scene_01_setup_source_fixture.rs");
}
