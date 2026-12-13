//! Independent SDK consumer of the exact files exported by the public CLI/JDBC E2E.
//! No Pangrova reader, mutation codec or storage implementation is linked here.
#![cfg(feature = "official-candidate")]

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use arrow_array::{Array, Int64Array, UInt64Array};
use futures::TryStreamExt;
use lance::Dataset;

#[test]
#[ignore = "Requires the four exact revisions exported by IndependentLancePartitionDatasetE2ETest"]
fn public_delete_preserves_stable_ids() {
    let root = PathBuf::from(std::env::var_os("PANGROVA_LANCE_DELETE_ORACLE_ROOT").unwrap());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut original = BTreeMap::new();
            let expected: [&[i64]; 4] = [&[101, 205, 303, 409], &[101, 409], &[409], &[]];
            for (offset, keys) in expected.into_iter().enumerate() {
                let version = offset as u64 + 1;
                let dir = root.join(version.to_string());
                let dataset = Dataset::open(dir.to_str().unwrap()).await.unwrap();
                assert_eq!(dataset.manifest().version, version);
                assert!(dataset.manifest().uses_stable_row_ids());
                let mut scanner = dataset.scan();
                scanner.with_row_id().batch_size(2);
                let mut batches = scanner.try_into_stream().await.unwrap();
                let mut rows = BTreeMap::new();
                while let Some(batch) = batches.try_next().await.unwrap() {
                    let column = |name| {
                        batch
                            .column_by_name(name)
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                    };
                    let ids = batch
                        .column_by_name(lance_core::ROW_ID)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .unwrap();
                    let (key, score, payload) = (column("id"), column("score"), column("payload"));
                    for row in 0..batch.num_rows() {
                        assert!(
                            ids.is_valid(row)
                                && key.is_valid(row)
                                && score.is_valid(row)
                                && payload.is_valid(row)
                        );
                        let value = (ids.value(row), score.value(row), payload.value(row));
                        assert!(rows.insert(key.value(row), value).is_none());
                    }
                }
                assert_eq!(rows.keys().copied().collect::<Vec<_>>(), keys);
                if version == 1 {
                    let ids: BTreeSet<_> = rows.values().map(|row| row.0).collect();
                    assert_eq!(ids.len(), keys.len());
                    for (key, score, payload) in
                        [(101, 10, 1), (205, 20, 2), (303, 20, 3), (409, 40, 4)]
                    {
                        assert_eq!((rows[&key].1, rows[&key].2), (score, payload));
                    }
                    original.clone_from(&rows);
                }
                for key in keys {
                    assert_eq!(rows[key], original[key]);
                }
                println!("Lance SDK version={version} key_to_stable_id_and_values={rows:?}");
            }
        });
}
