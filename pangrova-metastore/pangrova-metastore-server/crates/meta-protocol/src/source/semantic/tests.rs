// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::object::ObjectProvider;
use meta_common::digest::sha256;

fn cut(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 5,
        node_id: 1,
        index,
    }
}

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 1_000,
    }
}

fn version(number: u64) -> SemanticVersion {
    let body = format!(r#"{{"logicalTables":[{{"source":"lake.sales.orders{number}"}}]}}"#);
    let hash = sha256(body.as_bytes());
    SemanticVersion {
        id: SemanticViewId {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "sales".into(),
            view: "summary".into(),
        },
        version: number,
        owner: SqlOwner {
            tenant: "tenant".into(),
            principal: "creator".into(),
        },
        created_at: at(100),
        definition: ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            object_key: format!("private/semantic/{number}"),
            version_id: format!("exact-{number}"),
            size_bytes: body.len() as i64,
            content_sha256: hash,
        },
        definition_sha256: hash,
        sources: vec![TableIdentity {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "sales".into(),
            table: format!("orders{number}"),
        }],
        validation: SemanticValidation::Validated,
        reserved_at: cut(1),
        transfer: OriginalTransferCuts::reserved()
            .started(cut(2))
            .unwrap()
            .acknowledged(cut(3))
            .unwrap()
            .verified(cut(4))
            .unwrap(),
    }
}

fn publish(
    v: &SemanticVersion,
    prior: Option<&SemanticPublication>,
    epoch: Option<u64>,
) -> Result<PublishDecision, CodecError> {
    let actor = SqlOwner {
        tenant: v.id.tenant.clone(),
        principal: "publisher".into(),
    };
    plan_publish(&v.id, v.version, Some(v), prior, epoch, actor, at(101))
}

fn published(
    v: &SemanticVersion,
    prior: Option<&SemanticPublication>,
    epoch: Option<u64>,
) -> SemanticPublication {
    let PublishDecision::Publish(value) = publish(v, prior, epoch).unwrap() else {
        panic!("publication expected")
    };
    value
}

#[test]
fn schema_range_is_scoped_and_sorts_by_name_then_descending_version() {
    let a = SemanticViewId {
        view: "a".into(),
        ..version(1).id
    };
    let mut b = a.clone();
    b.view = "ab".into();
    let mut c = a.clone();
    c.view = "z".into();
    let prefix = semantic_schema_prefix(1, "tenant", "lake", "sales").unwrap();
    let k = |id: &SemanticViewId, n| semantic_version_key(1, id, n).unwrap();
    let keys = [
        k(&a, i64::MAX as u64),
        k(&a, 2),
        k(&a, 1),
        k(&b, 1),
        k(&c, 1),
    ];
    assert!(keys.iter().all(|key| key.starts_with(&prefix)));
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    let first = semantic_version_prefix(1, &a).unwrap();
    assert!(!k(&b, 1).starts_with(&first));
    assert!(!semantic_publication_key(1, &a)
        .unwrap()
        .starts_with(&prefix));
    assert!(!semantic_digest_key(1, &a, &[1; 32])
        .unwrap()
        .starts_with(&prefix));
    assert!(!semantic_version_key(2, &a, 1).unwrap().starts_with(&prefix));
    b.tenant = "other".into();
    assert!(!k(&b, 1).starts_with(&prefix));
    for name in ["", "*", "x\0suffix", "   "] {
        b.view = name.into();
        assert!(semantic_version_key(1, &b, 1).is_err());
    }
    assert!(semantic_version_key(0, &a, 1).is_err());
    assert!(semantic_digest_key(1, &a, &[0; 32]).is_err());
}

#[test]
fn create_checks_both_uniqueness_keys_and_preserves_the_original() {
    let v = version(1);
    let index = v.digest_index();
    assert_eq!(
        plan_create(&v, None, None, false),
        Ok(CreateDecision::Insert(index.clone()))
    );
    let mut retry = v.clone();
    retry.owner.principal = "later".into();
    retry.created_at = at(110);
    retry.definition.version_id = "orphan".into();
    assert_eq!(
        plan_create(&retry, Some(&v), Some(&index), true),
        Ok(CreateDecision::Existing)
    );
    assert_eq!(
        plan_create(&retry, Some(&v), Some(&index), false),
        Ok(CreateDecision::Conflict)
    );
    let changed = SemanticVersion {
        version: 1,
        ..version(2)
    };
    assert_eq!(
        plan_create(&changed, Some(&v), None, true),
        Ok(CreateDecision::Conflict)
    );
    retry.version = 2;
    assert_eq!(
        plan_create(&retry, None, Some(&index), true),
        Ok(CreateDecision::Conflict)
    );
    assert_eq!(v.owner.principal, "creator");
}

#[test]
fn create_rejects_dangling_index_foreign_view_and_mismatched_dependencies() {
    let v = version(1);
    let index = v.digest_index();
    assert!(plan_create(&v, None, Some(&index), true).is_err());
    assert!(plan_create(&v, Some(&v), None, true).is_err());
    let mut wrong = index.clone();
    wrong.version = 2;
    assert!(plan_create(&v, Some(&v), Some(&wrong), true).is_err());
    wrong.id.schema = "other".into();
    assert!(plan_create(&v, None, Some(&wrong), true).is_err());
    let mut replaced = v.clone();
    replaced.sources[0].table = "other".into();
    assert!(plan_create(&replaced, Some(&v), Some(&index), true).is_err());
}

#[test]
fn publish_is_an_epoch_cas_even_when_republishing_the_same_version_or_rolling_back() {
    let a = version(1);
    let b = version(2);
    let initial = published(&a, None, None);
    assert_eq!((initial.active_version, initial.epoch), (1, 1));
    assert_eq!(initial.publisher.principal, "publisher");
    assert_eq!(publish(&a, None, Some(1)), Ok(PublishDecision::StaleEpoch));
    assert_eq!(
        publish(&b, Some(&initial), None),
        Ok(PublishDecision::StaleEpoch)
    );
    let next = published(&b, Some(&initial), Some(1));
    assert_eq!((next.active_version, next.epoch), (2, 2));
    assert_eq!(
        publish(&a, Some(&next), Some(1)),
        Ok(PublishDecision::StaleEpoch)
    );
    let rollback = published(&a, Some(&next), Some(2));
    assert_eq!((rollback.active_version, rollback.epoch), (1, 3));
    let repeated = published(&a, Some(&rollback), Some(3));
    assert_eq!((repeated.active_version, repeated.epoch), (1, 4));
}

#[test]
fn publish_rejects_missing_invalid_and_foreign_targets_and_stale_time() {
    let v = version(1);
    let head = published(&v, None, None);
    let ordinary = |selected: Option<&SemanticVersion>, actor| {
        plan_publish(&v.id, 1, selected, None, None, actor, at(101))
    };
    assert_eq!(
        ordinary(None, v.owner.clone()),
        Ok(PublishDecision::Missing)
    );
    assert!(ordinary(Some(&version(2)), v.owner.clone()).is_err());
    assert!(ordinary(
        Some(&v),
        SqlOwner {
            tenant: "other".into(),
            principal: "owner".into()
        }
    )
    .is_err());
    assert!(plan_publish(
        &v.id,
        1,
        None,
        Some(&head),
        Some(1),
        v.owner.clone(),
        at(102)
    )
    .is_err());
    assert!(plan_publish(
        &v.id,
        1,
        Some(&v),
        Some(&head),
        Some(1),
        v.owner.clone(),
        at(100)
    )
    .is_err());
    let mut invalid = version(2);
    invalid.validation = SemanticValidation::Invalid("missing column".into());
    assert_eq!(
        publish(&invalid, Some(&head), Some(1)),
        Ok(PublishDecision::Invalid)
    );
    assert!(head.require_version(&invalid).is_err());
    invalid.validation = SemanticValidation::Invalid(" ".into());
    assert!(invalid.validate().is_err());
    invalid.validation = SemanticValidation::Invalid("x".repeat(2049));
    assert!(invalid.validate().is_err());
}

#[test]
fn java_signed_long_limits_cannot_wrap_epoch_or_version() {
    let max = i64::MAX as u64;
    let target = version(max);
    let mut head = published(&target, None, None);
    head.epoch = max - 1;
    let final_head = published(&target, Some(&head), Some(max - 1));
    assert_eq!(final_head.epoch, max);
    assert_eq!(
        publish(&target, Some(&final_head), Some(max)),
        Err(CodecError::Bounds)
    );
    for bad in [0, max + 1, u64::MAX] {
        assert!(version(bad).validate().is_err());
        assert!(semantic_version_key(1, &target.id, bad).is_err());
        assert!(publish(&target, None, Some(bad)).is_err());
    }
}

#[test]
fn provider_cuts_and_exact_version_must_precede_creation() {
    let v = version(1);
    v.require_at(cut(5)).unwrap();
    assert!(v.require_at(cut(4)).is_err());
    assert!(v.require_at(PersistedLogId { term: 4, ..cut(6) }).is_err());
    assert!(SemanticCell::Version(Box::new(v.clone()))
        .encode(4)
        .is_err());
    let mut wrong = v.clone();
    wrong.reserved_at = cut(2);
    assert!(wrong.validate().is_err());
    wrong = v.clone();
    wrong.transfer = OriginalTransferCuts::reserved()
        .started(cut(2))
        .unwrap()
        .acknowledged(cut(3))
        .unwrap();
    assert!(wrong.validate().is_err());
    for alter in [
        |v: &mut SemanticVersion| v.definition.version_id = "null".into(),
        |v: &mut SemanticVersion| v.definition.scope_sha256 = [0; 32],
        |v: &mut SemanticVersion| v.definition.content_sha256 = [1; 32],
        |v: &mut SemanticVersion| v.definition.size_bytes = 1_048_577,
        |v: &mut SemanticVersion| v.created_at.nano = 1,
        |v: &mut SemanticVersion| v.owner.tenant = "other".into(),
        |v: &mut SemanticVersion| v.owner.principal = "a".repeat(513),
        |v: &mut SemanticVersion| v.id.view = "界".repeat(256),
    ] {
        let mut damaged = v.clone();
        alter(&mut damaged);
        assert!(damaged.validate().is_err());
    }
}

#[test]
fn dependency_vector_is_nonempty_local_canonical_and_bounded_by_encoded_size() {
    let mut v = version(1);
    let first = v.sources.pop().unwrap();
    assert!(v.validate().is_err());
    v.sources.push(first.clone());
    v.sources.push(first.clone());
    assert!(v.validate().is_err());
    v.sources[1].table = "orders2".into();
    v.validate().unwrap();
    v.sources.reverse();
    assert!(v.validate().is_err());
    v.sources.reverse();
    v.sources[1].tenant = "foreign".into();
    assert!(v.validate().is_err());
    v.sources = (0..500)
        .map(|n| TableIdentity {
            table: format!("{}{:04}", "x".repeat(200), n),
            ..first.clone()
        })
        .collect();
    assert!(v.validate().is_err());
}

#[test]
fn exact_envelopes_reject_corruption_suffixes_and_unknown_cell_tags() {
    let v = version(1);
    for cell in [
        SemanticCell::Version(Box::new(v.clone())),
        SemanticCell::Digest(v.digest_index()),
        SemanticCell::Publication(published(&v, None, None)),
    ] {
        assert!(cell.encode(0).is_err());
        let bytes = cell.encode(12).unwrap();
        let (rev, reopened) = SemanticCell::decode(&bytes).unwrap();
        assert_eq!(rev, 12);
        assert_eq!(reopened, cell);
        assert_eq!(reopened.key(1).unwrap(), cell.key(1).unwrap());
        let mut damaged = bytes.clone();
        damaged[30] ^= 1;
        assert_eq!(SemanticCell::decode(&damaged), Err(CodecError::Checksum));
        let mut extended = bytes.clone();
        extended.push(0);
        assert!(SemanticCell::decode(&extended).is_err());
        assert!(SemanticCell::decode(&bytes[..bytes.len() - 1]).is_err());
        let (_, _, payload) = storage::decode(
            Kind::SourceSemantic,
            &bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_CELL,
        )
        .unwrap();
        let bad = storage::encode(Kind::SourceSemantic, 12, 0, payload, MAX_CELL).unwrap();
        assert_eq!(SemanticCell::decode(&bad), Err(CodecError::Feature));
    }
    let bad = storage::encode(
        Kind::SourceSemantic,
        12,
        FEATURE_SOURCE_PUBLICATION,
        &[u8::MAX],
        MAX_CELL,
    )
    .unwrap();
    assert_eq!(SemanticCell::decode(&bad), Err(CodecError::Kind));
    let truncated = storage::encode(
        Kind::SourceSemantic,
        12,
        FEATURE_SOURCE_PUBLICATION,
        &[TRANSFER],
        MAX_CELL,
    )
    .unwrap();
    assert_eq!(SemanticCell::decode(&truncated), Err(CodecError::Truncated));
}

#[test]
fn checksummed_cells_still_require_the_original_tenant_revision_and_digest() {
    let v = version(1);
    let bytes = SemanticCell::Version(Box::new(v.clone()))
        .encode(5)
        .unwrap();
    let (_, features, payload) = storage::decode(
        Kind::SourceSemantic,
        &bytes,
        FEATURE_SOURCE_PUBLICATION,
        MAX_CELL,
    )
    .unwrap();
    let forged = |revision, body: &[u8]| {
        storage::encode(Kind::SourceSemantic, revision, features, body, MAX_CELL).unwrap()
    };
    // A correctly re-checksummed old cut cannot contain a later verification.
    assert_eq!(
        SemanticCell::decode(&forged(4, payload)),
        Err(CodecError::Inconsistent)
    );
    let mut body = payload.to_vec();
    body[3] ^= 1; // First tenant byte, keeping the actor and source tenant unchanged.
    assert_eq!(
        SemanticCell::decode(&forged(5, &body)),
        Err(CodecError::Inconsistent)
    );
    let mut body = payload.to_vec();
    let start = body
        .windows(32)
        .position(|row| row == v.definition_sha256)
        .unwrap();
    body[start] ^= 1;
    assert_eq!(
        SemanticCell::decode(&forged(5, &body)),
        Err(CodecError::Inconsistent)
    );
}

#[test]
fn semantic_publication_epoch_requires_a_revision_after_each_publication() {
    let mut head = published(&version(7), None, None);
    head.epoch = 12;
    let cell = SemanticCell::Publication(head);
    assert!(cell.encode(12).is_err());
    let valid = cell.encode(13).unwrap();
    let (_, _, payload) = storage::decode(
        Kind::SourceSemantic,
        &valid,
        FEATURE_SOURCE_PUBLICATION,
        MAX_CELL,
    )
    .unwrap();
    let forged = storage::encode(
        Kind::SourceSemantic,
        12,
        FEATURE_SOURCE_PUBLICATION,
        payload,
        MAX_CELL,
    )
    .unwrap();
    assert!(SemanticCell::decode(&forged).is_err());
}
