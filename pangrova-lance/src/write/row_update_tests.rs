use super::*;
use crate::{
    table::control_metadata::observe, storage::exact_object::ExactObject, write::snapshot_change::{
        prepare_existing_from_original_winners, prepare_initial_from_original_winners,
        read_original_ordinary_base,
    }, write::staged_writer::ModernStagedWriter,
};
use arrow_array::{Array, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance_file::version::ConcreteFileVersion;
use lance_table::{
    format::pb,
    io::commit::{ManifestNamingScheme, RenameCommitHandler},
    transaction::{Transaction, TransactionBuilder},
};
use object_store::{memory::InMemory, path::Path, ObjectStore as Store, ObjectStoreExt};
use prost::Message;
use sha2::{Digest, Sha256};
use std::sync::Arc;

const BUDGET: u64 = 8 << 20;
const TIME: u128 = 1_765_000_000_000_000_000;

struct Fixture {
    store: Arc<dyn Store>,
    root: Path,
    arrow: Arc<Schema>,
    fence: [u8; 32],
}

impl Fixture {
    fn new() -> Self {
        let arrow = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
        Self { store: Arc::new(InMemory::new()), root: Path::from("ordinary"),
            fence: crate::read::physical_file::legacy_digest(&arrow).unwrap(), arrow }
    }

    async fn put(&self, path: &Path, bytes: Vec<u8>) -> (ExactObject, [u8; 32]) {
        let digest = Sha256::digest(&bytes).into();
        self.store.put(path, bytes.into()).await.unwrap();
        let actual = observe(self.store.as_ref(), path, None).await.unwrap();
        (ExactObject::new(self.store.clone(), actual, 64 * 1024).unwrap(), digest)
    }

    async fn winner(&self, version: u64, files: &[&[i64]]) -> OriginalInitialWinner {
        let schema = ModernStagedWriter::initial_dataset_schema(self.arrow.as_ref()).unwrap();
        let mut data = Vec::new();
        let mut fragments = Vec::new();
        let mut rows = 0;
        for values in files {
            let mut writer = ModernStagedWriter::open_for_accepted_schema(&std::env::temp_dir(),
                1024 * 1024, 64 * 1024, ConcreteFileVersion::V2_0, &schema).unwrap();
            let batch = RecordBatch::try_new(self.arrow.clone(),
                vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap();
            writer.write(&batch).await.unwrap();
            writer.finish().await.unwrap().unwrap();
            let mut bytes = Vec::new();
            writer.closed_stage().unwrap().transfer_into(&mut bytes, &mut [0; 257]).unwrap();
            let file = format!("{}.lance", Uuid::new_v4());
            let receipt = self.put(&self.root.clone().join("data").join(file.as_str()), bytes).await;
            fragments.push(writer.closed_facts().unwrap().fragment_after_readback(
                &schema, ConcreteFileVersion::V2_0, &file, receipt.1).unwrap());
            data.push(receipt);
            rows += values.len() as u64;
            writer.close_completed_stage().unwrap();
        }
        let operation = if version == 0 {
            Operation::Overwrite { fragments, schema, config_upsert_values: None, initial_bases: None }
        } else {
            Operation::Append { fragments }
        };
        let expected_uuid = Uuid::new_v4();
        let transaction = TransactionBuilder::new(version, operation)
            .uuid(expected_uuid.hyphenated().to_string()).build();
        let path = self.root.clone().join(format!("{expected_uuid}.pb"));
        let (transaction, transaction_sha256) = self.put(
            &path, pb::Transaction::try_from(&transaction).unwrap().encode_to_vec()).await;
        OriginalInitialWinner { data, transaction, transaction_sha256, expected_uuid, rows }
    }

    async fn reopen(&self, change: PreparedSnapshotChange) -> (Manifest, [u8; 32], u64) {
        let update = matches!(&change.transaction.operation, Operation::Update { .. });
        let frozen = change.freeze_in_memory(BUDGET).await.unwrap();
        let reference = super::super::initial_ordinary_tests::accepted_ref(
            "s3://bucket/ordinary", frozen.version, &frozen.publication_intent_id, self.fence, &frozen);
        let manifest = read_original_ordinary_base(&frozen.manifest_bytes, &reference).await.unwrap();
        let mut oss = reference.clone();
        oss.dataset_uri = "oss://bucket/ordinary".into();
        let (reopened, index) = crate::write::snapshot_change::read_ordinary_write_base(
            &frozen.manifest_bytes, &oss, true).await.unwrap();
        assert_eq!(reopened.version, manifest.version);
        assert_eq!(reopened.next_row_id, manifest.next_row_id);
        assert!(index.is_none());
        oss.version += 1;
        assert!(crate::write::snapshot_change::read_ordinary_write_base(
            &frozen.manifest_bytes, &oss, true).await.is_err());
        let wire = pb::Transaction::decode(frozen.transaction_bytes.as_slice()).unwrap();
        let actual = Transaction::try_from(wire).unwrap();
        assert_eq!(actual.read_version + 1, frozen.version);
        if update {
            assert!(matches!(actual.operation, Operation::Update { update_mode: Some(UpdateMode::RewriteRows), .. }));
        }
        self.store.put(&ManifestNamingScheme::V2.manifest_path(&self.root, frozen.version),
            frozen.manifest_bytes.into()).await.unwrap();
        self.store.put(&self.root.clone().join("_transactions").join(frozen.transaction_file),
            frozen.transaction_bytes.into()).await.unwrap();
        (manifest, frozen.candidate_manifest_sha256, reference.size_bytes)
    }

    // Bind the official SDK to the exact in-memory store holding the closed DATA,
    // transaction and manifest. Do not use another file system for this check.
    #[allow(deprecated)]
    async fn rows(&self, version: u64) -> Vec<(u64, i64)> {
        let uri = "memory:///ordinary";
        let dataset = lance::dataset::builder::DatasetBuilder::from_uri(uri)
            .with_object_store(self.store.clone(), url::Url::parse(uri).unwrap(), Arc::new(RenameCommitHandler))
            .with_version(version).load().await.unwrap();
        let mut scan = dataset.scan();
        scan.with_row_id();
        let batches: Vec<_> = scan.try_into_stream().await.unwrap().try_collect().await.unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch.column_by_name("_rowid").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
            let values = batch.column_by_name("value").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            for row in 0..batch.num_rows() {
                assert!(!ids.is_null(row) && !values.is_null(row));
                rows.push((ids.value(row), values.value(row)));
            }
        }
        rows.sort_unstable();
        rows
    }
}

#[test]
fn official_merge_updates_only_live_rows_and_reopens_across_append() {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let fixture = Fixture::new();
        let original = fixture.winner(0, &[&[10, 11, 12], &[13, 14, 15]]).await;
        let initial = prepare_initial_from_original_winners(&fixture.root, &[original], fixture.fence,
            &"a".repeat(64), Uuid::new_v4(), TIME, BUDGET).await.unwrap();
        let (base, sha, size) = fixture.reopen(initial).await;
        let winners = [fixture.winner(1, &[&[104], &[101, 16]]).await,
            fixture.winner(1, &[&[102]]).await];
        for (mode, ids) in [
            (Mutation::Update, vec![&[4, 1][..], &[2][..]]),
            (Mutation::Merge, vec![&[4, 1][..], &[4][..]]),
            (Mutation::Merge, vec![&[4, 1][..], &[6][..]]),
            (Mutation::Merge, vec![&[4, 1][..]]),
        ] {
            assert!(prepare_from_winners(mode, &fixture.root, &base, sha, size, &winners, &ids,
                fixture.fence, &"b".repeat(64), Uuid::new_v4(), TIME + 1, BUDGET).await.is_err());
        }
        let transaction = Uuid::new_v4();
        let (merged, rows) = prepare_from_winners(Mutation::Merge, &fixture.root, &base, sha, size,
            &winners, &[&[4, 1], &[2]], fixture.fence, &"b".repeat(64),
            transaction, TIME + 1, BUDGET).await.unwrap();
        assert!(removed_data_paths(&base, &merged).unwrap().is_empty());
        let (replay, _) = prepare_from_winners(Mutation::Merge, &fixture.root, &base, sha, size,
            &winners, &[&[4, 1], &[2]], fixture.fence, &"b".repeat(64),
            transaction, TIME + 1, BUDGET).await.unwrap();
        assert_eq!(merged.transaction_bytes, replay.transaction_bytes);
        let replay_digest = replay.freeze_in_memory(BUDGET).await.unwrap().candidate_manifest_sha256;
        assert_eq!(rows, 7);
        let (base, sha, size) = fixture.reopen(merged).await;
        assert_eq!(sha, replay_digest);
        assert_eq!(base.next_row_id, 7);
        assert_eq!(fixture.rows(2).await, [(0, 10), (1, 101), (2, 102), (3, 13), (4, 104), (5, 15), (6, 16)]);

        // ID 4 still exists as an old tombstone and now also has one live
        // occurrence. Moving it again must retain its original creation version.
        let winner = fixture.winner(2, &[&[204, 206]]).await;
        let (changed, count) = prepare_from_winners(Mutation::Update, &fixture.root, &base, sha, size,
            &[winner], &[&[4, 6]], fixture.fence, &"c".repeat(64), Uuid::new_v4(), TIME + 2, BUDGET).await.unwrap();
        assert_eq!(count, 7);
        let retired = format!("data/{}\0", base.fragments[2].files[0].path);
        assert_eq!(removed_data_paths(&base, &changed).unwrap(), retired.as_bytes());
        let (base, sha, size) = fixture.reopen(changed).await;
        assert_eq!(base.next_row_id, 7);
        let winner = fixture.winner(3, &[&[17]]).await;
        let (appended, count) = prepare_existing_from_original_winners(LanceWriteOperation::Append, &fixture.root,
            &base, sha, size, &[winner], fixture.fence, &"d".repeat(64), Uuid::new_v4(), TIME + 3, BUDGET)
            .await.unwrap();
        assert_eq!(count, 8);
        let (base, _, _) = fixture.reopen(appended).await;
        assert_eq!(base.next_row_id, 8);
        assert_eq!(fixture.rows(4).await, [(0, 10), (1, 101), (2, 102), (3, 13), (4, 204),
            (5, 15), (6, 206), (7, 17)]);
        assert_eq!(fixture.rows(1).await, [(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)]);
    });
}


#[test]
fn official_update_preserves_deleted_ids_and_retires_the_last_original_file() {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let fixture = Fixture::new();
        let initial = prepare_initial_from_original_winners(&fixture.root,
            &[fixture.winner(0, &[&[10, 11, 12]]).await], fixture.fence, &"a".repeat(64),
            Uuid::new_v4(), TIME, BUDGET).await.unwrap();
        let (base, sha, _) = fixture.reopen(initial).await;
        let mut fragment = base.fragments[0].clone();
        let original_path = format!("data/{}\0", fragment.files[0].path);
        let mut budget = BUDGET;
        fragment.deletion_file = Some(extend_inline_deletion(&ObjectStore::memory(), fragment.id,
            base.version, &DeletionVector::NoDeletions, &[1], MAX_INLINE_BYTES, &mut budget).await.unwrap());
        let deleted = build_ordinary_change(&base, sha, Operation::Delete {
            updated_fragments: vec![fragment], deleted_fragment_ids: vec![], predicate: "_rowid IN (1)".into(),
        }, &"b".repeat(64), Uuid::new_v4(), TIME + 1, BUDGET).unwrap();
        let (base, sha, size) = fixture.reopen(deleted).await;
        assert_eq!(fixture.rows(2).await, [(0, 10), (2, 12)]);
        let empty = fixture.winner(2, &[]).await;
        let (noop, count) = prepare_from_winners(Mutation::Update, &fixture.root, &base, sha, size,
            &[empty], &[&[]], fixture.fence, &"c".repeat(64), Uuid::new_v4(), TIME + 2, BUDGET).await.unwrap();
        assert_eq!(count, 2);
        assert!(removed_data_paths(&base, &noop).unwrap().is_empty());
        assert_eq!(noop.manifest.fragments, base.fragments);
        let (base, sha, size) = fixture.reopen(noop).await;
        let winners = [fixture.winner(3, &[&[302, 300]]).await];
        let stale = prepare_from_winners(Mutation::Update, &fixture.root, &base, sha, size,
            &winners, &[&[1, 0]], fixture.fence, &"d".repeat(64), Uuid::new_v4(), TIME + 3, BUDGET)
            .await.err().unwrap();
        assert!(stale.to_string().contains("requires live IDs"));
        let (changed, rows) = prepare_from_winners(Mutation::Update, &fixture.root, &base, sha, size,
            &winners, &[&[2, 0]], fixture.fence, &"d".repeat(64), Uuid::new_v4(), TIME + 3, BUDGET)
            .await.unwrap();
        assert_eq!(rows, 2);
        assert_eq!(removed_data_paths(&base, &changed).unwrap(), original_path.as_bytes());
        let (base, _, _) = fixture.reopen(changed).await;
        assert_eq!(base.next_row_id, 3);
        assert_eq!(base.fragments.len(), 1);
        assert!(base.fragments[0].deletion_file.is_none());
        assert_eq!(fixture.rows(4).await, [(0, 300), (2, 302)]);
        assert_eq!(fixture.rows(2).await, [(0, 10), (2, 12)]);
    });
}

#[test]
fn official_stable_mutation_retires_one_complete_btree_without_changing_history() {
    exercise_index_retirement(false);
}

#[test]
fn official_stable_mutation_retires_exactly_three_sdk_segments_without_changing_history() {
    exercise_index_retirement(true);
}

#[allow(deprecated)]
fn exercise_index_retirement(three: bool) {
    use lance::index::DatasetIndexExt;
    use lance_index::{IndexType, scalar::{BuiltinIndexType, ScalarIndexParams}};
    use lance_table::{format::ManifestBuildConfig, io::commit::write_manifest_file_to_path};
    use crate::write::snapshot_change::read_ordinary_write_base;
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let fixture = Fixture::new();
        let original = if three {
            fixture.winner(0, &[&[10], &[11], &[12]]).await
        } else {
            fixture.winner(0, &[&[10, 11], &[12]]).await
        };
        let initial = prepare_initial_from_original_winners(&fixture.root, &[original], fixture.fence,
            &"a".repeat(64), Uuid::new_v4(), TIME, BUDGET).await.unwrap();
        let (base, _, _) = fixture.reopen(initial).await;
        let uri = "memory:///ordinary";
        let mut dataset = lance::dataset::builder::DatasetBuilder::from_uri(uri)
            .with_object_store(fixture.store.clone(), url::Url::parse(uri).unwrap(), Arc::new(RenameCommitHandler))
            .with_version(1).load().await.unwrap();
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
        let mut indices = Vec::new();
        if three {
            for id in 0..3 {
                indices.push(dataset.create_index_builder(&["value"], IndexType::BTree, &params)
                    .name("by_value".to_owned()).fragments(vec![id]).execute_uncommitted().await.unwrap());
            }
            indices.sort_unstable_by_key(|segment| segment.uuid);
        } else {
            indices.push(dataset.create_index_builder(&["value"], IndexType::BTree, &params)
                .name("by_value".to_owned()).execute_uncommitted().await.unwrap());
        }
        let index = indices[0].clone();
        let member = "b".repeat(64);
        let txn = TransactionBuilder::new(1, Operation::CreateIndex {
            new_indices: indices, removed_indices: vec![],
        }).tag(Some(member.clone())).build();
        let config = ManifestBuildConfig::new().with_timestamp_nanos(TIME + 1)
            .with_use_stable_row_ids(true).with_disable_transaction_file(false);
        let (mut indexed, roster) = txn.build_manifest(Some(&base), vec![],
            &format!("1-{}.txn", txn.uuid), &config).unwrap();
        let sdk = crate::storage::sdk::scoped_lance_store(fixture.store.clone());
        let path = ManifestNamingScheme::V2.manifest_path(&fixture.root, 2);
        write_manifest_file_to_path(&sdk, &mut indexed, Some(roster.clone()), &path,
            Some(lance_table::format::Transaction::try_from(&txn).unwrap())).await.unwrap();
        let bytes = fixture.store.get(&path).await.unwrap().bytes().await.unwrap();
        let sha: [u8; 32] = Sha256::digest(&bytes).into();
        use crate::canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, Checksum, checksum};
        let digest = |value: [u8; 32]| Some(Checksum {
            algorithm: checksum::Algorithm::Sha256 as i32, digest: value.to_vec(),
        });
        let reference = AcceptedSourceSnapshotRef {
            dataset_uri: "s3://bucket/ordinary".into(), membership_id: member, version: 2, naming_scheme: "V2".into(),
            manifest_sha256: digest(sha), physical_schema_sha256: digest(fixture.fence),
            size_bytes: bytes.len() as u64, exact_revision_scope_sha256: vec![7; 32], ..Default::default()
        };
        assert!(read_original_ordinary_base(&bytes, &reference).await.is_err());
        let mut duplicate = roster.clone();
        duplicate.push(index.clone());
        assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &duplicate).is_err());
        let mut stale = roster.clone();
        stale[0].dataset_version += 1;
        assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &stale).is_err());
        let mut wrong_field = roster.clone();
        wrong_field[0].fields = vec![999];
        assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &wrong_field).is_err());
        let mut missing = roster.clone();
        missing[0].fragment_bitmap = None;
        assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &missing).is_err());
        if three {
            let mut bad = roster.clone();
            bad[1].fragment_bitmap = bad[0].fragment_bitmap.clone();
            assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &bad).is_err());
            let mut bad = roster.clone();
            bad[2].name.push_str("_other");
            assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &bad).is_err());
            let mut bad = roster.clone();
            bad[1].uuid = bad[0].uuid;
            assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &bad).is_err());
            assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &roster[..2]).is_err());
        }
        let covered = roster[0].fragment_bitmap.as_ref().unwrap().iter().next().unwrap();
        let mut partial = roster.clone();
        partial[0].fragment_bitmap.as_mut().unwrap().remove(covered);
        assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &partial).is_err());
        let mut foreign = roster.clone();
        foreign[0].fragment_bitmap.as_mut().unwrap().remove(covered);
        foreign[0].fragment_bitmap.as_mut().unwrap().insert(42);
        assert!(InvalidatedBtree::from_original(&mut indexed.clone(), &foreign).is_err());
        let (base, retired) = read_ordinary_write_base(&bytes, &reference, true).await.unwrap();
        let winner = fixture.winner(2, &[&[111, 13]]).await;
        let (mut result, rows) = prepare_from_winners(Mutation::Merge, &fixture.root, &base,
            sha, reference.size_bytes, &[winner], &[&[1]], fixture.fence, &"c".repeat(64),
            Uuid::new_v4(), TIME + 2, BUDGET).await.unwrap();
        assert_eq!(rows, 4);
        retired.unwrap().attach(&mut result, BUDGET).unwrap();
        let sealed = Transaction::try_from(pb::Transaction::decode(result.transaction_bytes.as_slice())
            .unwrap()).unwrap();
        let properties = sealed.transaction_properties.unwrap();
        let status: serde_json::Value = serde_json::from_str(&properties["pangrova.invalidated_index"]).unwrap();
        assert_eq!(status.get("name").unwrap(), "by_value");
        if three {
            assert!(status.get("uuid").is_none());
            let expected = roster.iter().map(|segment| serde_json::json!({
                "uuid": segment.uuid.to_string(),
                "fragment": segment.fragment_bitmap.as_ref().unwrap().iter().next().unwrap(),
            })).collect::<Vec<_>>();
            assert_eq!(status.get("segments").unwrap().as_array().unwrap(), &expected);
        } else {
            assert_eq!(status.get("uuid").unwrap(), index.uuid.to_string().as_str());
        }
        assert_eq!(status.get("status").unwrap(), "INVALIDATED");
        assert_eq!(status.get("coveredRows").unwrap(), 0);
        let (current, _, _) = fixture.reopen(result).await;
        assert!(current.index_section.is_none());
        assert_eq!(fixture.rows(3).await, [(0, 10), (1, 111), (2, 12), (3, 13)]);
        assert_eq!(fixture.rows(2).await, [(0, 10), (1, 11), (2, 12)]);
        assert_eq!(fixture.store.get(&path).await.unwrap().bytes().await.unwrap(), bytes);
    });
}
