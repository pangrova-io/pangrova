//! Independent SDK consumer of the exact files exported by the public CLI/JDBC E2E.
//! No Pangrova reader, mutation codec or storage implementation is linked here.
#![cfg(feature = "official-candidate")]

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use arrow_array::{Array, Int64Array, UInt64Array};
use futures::TryStreamExt;
use lance::Dataset;

#[test]
#[ignore = "Requires the ten exact revisions exported by IndependentLancePartitionDatasetE2ETest"]
fn public_delete_preserves_stable_ids() {
    let root = PathBuf::from(std::env::var_os("PANGROVA_LANCE_DELETE_ORACLE_ROOT").unwrap());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut original = BTreeMap::new();
            let expected: [&[i64]; 10] = [
                &[101, 205, 303, 409],
                &[101, 409],
                &[409],
                &[],
                &[551, 602],
                &[551],
                &[551, 703],
                &[551, 703, 804],
                &[101],
                &[101, 1001],
            ];
            let mut allocated = BTreeSet::new();
            let mut fields = Vec::new();
            for (offset, keys) in expected.into_iter().enumerate() {
                let version = offset as u64 + 1;
                let dir = root.join(version.to_string());
                let dataset = Dataset::open(dir.to_str().unwrap()).await.unwrap();
                assert_eq!(dataset.manifest().version, version);
                assert!(dataset.manifest().uses_stable_row_ids());
                let ids: Vec<_> = dataset.schema().fields.iter().map(|field| field.id).collect();
                assert_eq!(ids.len(), 3);
                if version == 9 {
                    let high = *fields.iter().max().unwrap();
                    assert!(ids.iter().all(|&id| id > high));
                    assert_eq!(dataset.manifest().fragments.len(), 1);
                    assert!(dataset.manifest().fragments[0].deletion_file.is_none());
                    original.clear();
                } else if version > 1 {
                    assert_eq!(fields, ids);
                }
                fields = ids;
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
                let fresh: &[(i64, i64, i64)] = match version {
                    1 => &[(101, 10, 1), (205, 20, 2), (303, 20, 3), (409, 40, 4)],
                    5 => &[(551, 50, 5), (602, 60, 6)],
                    7 => &[(703, 70, 7)],
                    8 => &[(804, 80, 8)],
                    9 => &[(101, 90, 9)],
                    10 => &[(1001, 100, 10)],
                    _ => &[],
                };
                for &(key, score, payload) in fresh {
                    assert_eq!((rows[&key].1, rows[&key].2), (score, payload));
                    assert!(allocated.insert(rows[&key].0));
                    assert!(original.insert(key, rows[&key]).is_none());
                }
                let frontier = dataset.manifest().next_row_id;
                assert_eq!(frontier, allocated.len() as u64);
                assert!(allocated.iter().copied().eq(0..frontier));
                for key in keys {
                    assert_eq!(rows[key], original[key]);
                }
                println!("Lance SDK version={version} key_to_stable_id_and_values={rows:?}");
            }
        });
}
