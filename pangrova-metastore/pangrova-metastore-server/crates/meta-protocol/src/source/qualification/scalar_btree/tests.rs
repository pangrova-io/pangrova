// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::worker::{WorkerIdentity, WorkerRegistration};
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair},
};

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
fn member(name: &str, n: u8) -> WorkerMember {
    let identity = WorkerIdentity {
        worker_id: name.into(),
        admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
        incarnation_id: format!("00000000-0000-0000-0000-0000000000{n:02}"),
    };
    WorkerMember {
        registration: WorkerRegistration {
            identity: identity.clone(),
            host: "worker.example".into(),
            http_port: 8010,
            transport_port: 8011,
            protocol_version: 2,
            rack_id: None,
            data_locality: vec![],
            result_port: 0,
            capability_inventory: vec![8, 2],
            copy_tls_port: 0,
            shuffle: None,
            cdc_ingest_supported: false,
            stage: None,
        },
        qualified_worker_pool_id: None,
        fence: WorkerFence {
            identity,
            generation: 1,
            token: i64::from(n),
        },
        lifecycle: WorkerLifecycle::Ready,
        registered_at: at(1),
        expires_at: at(9),
        revision: 4,
        registration_revision: 2,
    }
}
#[test]
fn signed_oss_btree_publication_and_read_require_original_roles_inventory_and_distinct_process() {
    let k = Ed25519KeyPair::from_pkcs8(
        Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .unwrap()
            .as_ref(),
    )
    .unwrap();
    let public: Hash = k.public_key().as_ref().try_into().unwrap();
    let mut policy = crate::source::policy::tests::policy();
    policy.native_release_signer_sha256 = Sha256::digest(public).into();
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let sign = |role: Role, m: &WorkerMember, report: Hash| {
        let claim = OriginalRoleAcceptance {
            role: role.name().into(),
            source_commit: "a".repeat(40),
            release_tag: "v17".into(),
            classifier: "linux-x86_64".into(),
            ci_run_id: "49".into(),
            ci_run_attempt: "1".into(),
            coordinator: [3; 32],
            worker: [4; 32],
            native: [5; 32],
            inventory: Sha256::digest(&m.registration.capability_inventory).into(),
            name: "original-acceptance".into(),
            acceptance: report,
            cohort: role.cohort(&m.fence.identity.worker_id),
        };
        let body = claim.canonical().unwrap();
        SignedOriginalReleaseRole {
            signer_key: public,
            signature: k.sign(&body).as_ref().try_into().unwrap(),
            body,
        }
    };
    let build = member("one", 1);
    let observe = member("two", 2);
    let reader = member("one", 3);
    let base = [7; 32];
    let published = [8; 32];
    let producer = sign(Role::Build, &build, base);
    let observer = sign(Role::IndependentObserve, &observe, base);
    let select = sign(Role::SelectedRead, &reader, published);
    let check = |r, p: &SignedOriginalReleaseRole, m: &WorkerMember, h| {
        verify(r, p, m, at(6), h, &policy, &provider)
    };
    let b = check(Role::Build, &producer, &build, base).unwrap();
    let o = check(Role::IndependentObserve, &observer, &observe, base).unwrap();
    let q = check(Role::SelectedRead, &select, &reader, published).unwrap();
    assert!(original_pair(&b, &o));
    // A durable pre-I/O claim only accepts the precise signed pair. Merely encoding an
    // arbitrary detached signature does not verify it, and selected-read cannot be substituted.
    use crate::source::lance::official_btree::{
        claim::{Intent, Named, Original},
        input::Capture,
    };
    use crate::source::{
        acl::TableIdentity,
        publication::{DdlExecutionOwner, SourceIdentity},
        session::SqlOwner,
        stage::StageWorker,
    };
    use crate::storage::{Cursor, PersistedLogId};
    let uuid = "aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff";
    let c = Capture {
        owner: DdlExecutionOwner {
            execution_id: "real-create".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "original".into(),
            fence: 10,
            coordinator_certificate_sha256: [17; 32],
            coordinator_enrollment_revision: 2,
        },
        acceptance: [18; 32],
        actor: SqlOwner {
            tenant: "tenant".into(),
            principal: "owner".into(),
        },
        authorization_revision: 3,
        source: SourceIdentity {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "db".into(),
                table: "docs".into(),
            },
            table_id: uuid.into(),
            dataset_uri: format!("oss://bucket/wh/{uuid}.lance"),
            generation: 1,
            deployment_incarnation: "inc".into(),
            deployment_revision: 4,
            exact_storage_scope_sha256: [19; 32],
        },
        index: "by_id".into(),
        version: 2,
        fingerprint: [20; 32],
    };
    let make = |worker: &str, p: &SignedOriginalReleaseRole| Named {
        worker: worker.to_owned(),
        report: p.clone(),
    };
    let i = Intent {
        source: c,
        builder: make("one", &producer),
        observer: make("two", &observer),
    };
    let proc = |m: &WorkerMember, cert| StageWorker {
        fence: m.fence.clone(),
        certificate_sha256: [cert; 32],
        enrollment_revision: 1,
        registration_revision: m.registration_revision,
    };
    let row = Original {
        at: PersistedLogId {
            term: 2,
            node_id: 1,
            index: 5,
        },
        intent: i.clone(),
        builder: proc(&build, 7),
        observer: proc(&observe, 8),
        manifest: base,
        membership: [21; 32],
        count: 2,
        schema: [22; 32],
    };
    crate::source::lance::official_btree::schema::tests::sdk_contract(&row);
    issuance_chain(&row);
    let mut raw = Vec::new();
    row.append(&mut raw).unwrap();
    let mut cur = Cursor::new(&raw);
    assert_eq!(Original::read(&mut cur).unwrap(), row);
    cur.finish().unwrap();
    assert!(historical_pair(
        ("one", &producer),
        ("two", &observer),
        base,
        policy.native_release_signer_sha256,
        &provider
    )
    .is_ok());
    assert!(historical_pair(
        ("one", &producer),
        ("two", &select),
        base,
        policy.native_release_signer_sha256,
        &provider
    )
    .is_err());
    assert!(historical_pair(
        ("one", &producer),
        ("two", &observer),
        published,
        policy.native_release_signer_sha256,
        &provider
    )
    .is_err());
    let mut changed = i.clone();
    changed.observer = make("one", &observer);
    assert!(changed.digest().is_err());
    let mut distinct = row.clone();
    distinct.observer.certificate_sha256 = distinct.builder.certificate_sha256;
    assert!(distinct.digest().is_err());
    let mut stale = row.clone();
    stale.membership = [23; 32];
    assert_ne!(stale.digest().unwrap(), row.digest().unwrap());
    let mut wrong = i.clone();
    wrong.source.version += 1;
    assert_eq!(wrong.operation_id().unwrap(), i.operation_id().unwrap()); // the same original cannot allocate a fresh retry
    assert_ne!(wrong.digest().unwrap(), i.digest().unwrap());

    assert!(selected_reader(&q, &b, &o));
    // Same logical ID may have a fresh incarnation, but neither publishing process may read.
    let same = check(Role::SelectedRead, &select, &build, published).unwrap();
    assert!(!selected_reader(&same, &b, &o));
    assert!(!original_pair(&b, &b));
    assert!(check(Role::SelectedRead, &producer, &reader, published).is_err());
    assert!(check(Role::IndependentObserve, &observer, &build, base).is_err());
    assert!(check(Role::Build, &producer, &build, published).is_err());
    let mut newer = build.clone();
    newer.registration.capability_inventory.push(1);
    assert!(check(Role::Build, &producer, &newer, base).is_err());
    let mut stale = build.clone();
    stale.expires_at = at(6);
    assert!(check(Role::Build, &producer, &stale, base).is_err());
    let mut drain = observe.clone();
    drain.lifecycle = WorkerLifecycle::Draining;
    assert!(check(Role::IndependentObserve, &observer, &drain, base).is_err());
    let mut wrong = select.clone();
    wrong.signature[3] ^= 1;
    assert!(check(Role::SelectedRead, &wrong, &reader, published).is_err());
    assert!(producer.append(&mut Vec::new()).is_err()); // Not a generic Native/source-frame role.
}

/// Codec and ordering only. The SDK transcript and original object checks are
/// required separately before a structurally linked ledger can be applied.
fn issuance_chain(row: &crate::source::lance::official_btree::claim::Original) {
    use crate::source::{
        lance::official_btree::claim::{Command, Ledger},
        publication::{SourceCell, MAX_SOURCE_CELL_BYTES},
    };
    use crate::storage::{Cursor, PersistedLogId};
    let at = |index| PersistedLogId { index, ..row.at };
    let decode = |tag: u8, revision: u64, receipt: [u8; 32], body: &[u8]| {
        let mut raw = vec![tag];
        crate::command::framed(&mut raw, &row.intent.source.canonical().unwrap()).unwrap();
        raw.extend(revision.to_be_bytes());
        raw.extend(receipt);
        raw.extend(body);
        let mut c = Cursor::new(&raw);
        let action = Command::read(&mut c)?;
        c.finish()?;
        let mut encoded = vec![];
        action.append(&mut encoded)?;
        assert_eq!(encoded, raw);
        Ok::<_, crate::storage::CodecError>(action)
    };
    let q = row.digest().unwrap();
    let mut ledger = Ledger::new(row.clone());
    let scan = decode(4, 5, q, &[0, 0, 0, 1, 9]).unwrap();
    let substitute = decode(4, 5, q, &[0, 0, 0, 1, 8]).unwrap();
    assert!(scan.dispatches());
    assert_eq!(
        scan.operation_id().unwrap(),
        substitute.operation_id().unwrap()
    );
    assert_ne!(scan.digest().unwrap(), substitute.digest().unwrap());
    assert!(decode(4, 5, q, &(16_385u32).to_be_bytes()).is_err());
    assert!(ledger
        .issue(
            &decode(4, 5, [7; 32], &[0, 0, 0, 1, 9]).unwrap(),
            at(6),
            2,
            8000
        )
        .is_err());
    let issued = ledger.issue(&scan, at(6), 2, 8000).unwrap();
    assert!(!ledger.next(&scan));
    assert!(ledger.contains(&scan));
    assert!(!ledger.contains(&substitute));
    let mut body = vec![71; 32];
    body.extend(6u64.to_be_bytes());
    body.extend(issued);
    body.extend(65536u32.to_be_bytes());
    body.extend([1u8; 65536]);
    body.extend([0, 0, 0, 1, 5]);
    let build = decode(2, 5, q, &body).unwrap();
    assert!(ledger.issue(&build, at(6), 2, 8000).is_err());
    assert!(ledger.issue(&build, at(7), 3, 8000).is_err());
    assert!(ledger.issue(&build, at(7), 2, 8001).is_err());
    let ack = ledger.issue(&build, at(7), 2, 8000).unwrap();
    assert!(!ledger.next(&decode(9, 7, ack, &[]).unwrap()));
    let mut raw = SourceCell::LanceOfficialBtree(Box::new(ledger.clone()))
        .encode(7)
        .unwrap();
    assert!(raw.len() > MAX_SOURCE_CELL_BYTES);
    assert_eq!(
        SourceCell::decode(&raw).unwrap(),
        (7, SourceCell::LanceOfficialBtree(Box::new(ledger)))
    );
    raw.pop();
    assert!(SourceCell::decode(&raw).is_err());
}
