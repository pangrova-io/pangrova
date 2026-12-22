//! Read exactly the object revisions exported by the public SQL test, using only Lance 15.
#![cfg(feature = "official-candidate")]

use arrow_array::{Array, StringArray, StructArray, UInt32Array, UInt64Array, UInt8Array};
use futures::TryStreamExt;
use lance::Dataset;
use lance_core::datatypes::BlobKind;
use std::path::PathBuf;
use std::sync::Arc;

#[test]
#[ignore = "Requires the ten exact revisions exported by managedBlobSqlPreservesNullAndEmptyAcrossAppend"]
fn sql_blob_preserves_presence_and_value() {
    let root = PathBuf::from(std::env::var_os("PANGROVA_LANCE_BLOB_ORACLE_ROOT").unwrap());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            for version in 1..=10 {
                let dir = root.join(version.to_string());
                let dataset = Arc::new(Dataset::open(dir.to_str().unwrap()).await.unwrap());
                assert_eq!(dataset.manifest().version, version);
                assert_eq!(dataset.manifest().next_row_id, version);
                assert_eq!(dataset.count_rows(None).await.unwrap(), version as usize);
                // Never resolve an absolute URI via SDK discovery. Inspect
                // the physical locator and read through the retained source below.
                let indices: Vec<u64> = (0..version).filter(|row| *row != 8).collect();
                let mut cells = dataset
                    .take_blobs_by_indices(&indices, "payload")
                    .await
                    .unwrap();
                assert_eq!(cells.len(), indices.len());
                let bytes = cells[0].take().unwrap();
                assert_eq!(bytes.size(), 3);
                assert_eq!(bytes.read_range(1..3).await.unwrap().as_ref(), &[255, 0]);
                assert_eq!(bytes.read_range(0..1).await.unwrap().as_ref(), &[65]);
                bytes.close().await.unwrap();
                if version >= 2 {
                    let empty = cells[1].take().unwrap();
                    assert_eq!(empty.size(), 0);
                    empty.close().await.unwrap();
                }
                if version >= 3 {
                    assert!(cells[2].is_none());
                }
                if version >= 4 {
                    let packed = cells[3].take().unwrap();
                    let expected = [65, 255, 0].repeat(32 * 1024);
                    assert_eq!(packed.size(), expected.len() as u64);
                    for range in [65530..65552, 0..7, 98300..98304, 0..98304] {
                        let actual = packed.read_range(range.clone()).await.unwrap();
                        assert_eq!(actual.as_ref(), &expected[range.start as usize..range.end as usize]);
                    }
                    if version >= 9 {
                        let locator = std::fs::read_to_string(root.join("external-locator")).unwrap();
                        let mut scan = dataset.scan();
                        scan.with_row_id();
                        let mut batches = scan.try_into_stream().await.unwrap();
                        let mut physical = std::collections::BTreeMap::new();
                        while let Some(batch) = batches.try_next().await.unwrap() {
                            let ids = batch.column_by_name(lance_core::ROW_ID).unwrap()
                                .as_any().downcast_ref::<UInt64Array>().unwrap();
                            let column = batch.column_by_name("payload").unwrap()
                                .as_any().downcast_ref::<StructArray>().unwrap();
                            for row in 0..batch.num_rows() {
                                if !matches!(ids.value(row), 3 | 8) { continue; }
                                assert!(column.is_valid(row));
                                let kind = column.column(0).as_any().downcast_ref::<UInt8Array>().unwrap().value(row);
                                let number = |index| column.column(index).as_any().downcast_ref::<UInt64Array>().unwrap().value(row);
                                let base = column.column(3).as_any().downcast_ref::<UInt32Array>().unwrap().value(row);
                                let uri = column.column(4).as_any().downcast_ref::<StringArray>().unwrap().value(row);
                                assert_eq!(base, 0);
                                assert!(physical.insert(ids.value(row), (kind, number(1), number(2), uri.to_owned())).is_none());
                            }
                        }
                        let source = &physical[&3];
                        assert_eq!(source.0, BlobKind::Managed as u8);
                        assert_eq!(source.2, packed.size());
                        assert!(locator.ends_with(&format!("/{}", source.3)));
                        let reference = &physical[&8];
                        assert_eq!(reference, &(BlobKind::External as u8, source.1 + 23, 70_001, locator));
                        let start = reference.1 - source.1;
                        let bytes = packed.read_range(start..start + reference.2).await.unwrap();
                        assert_eq!(bytes.as_ref(), &expected[23..70_024]);
                    }
                    packed.close().await.unwrap();
                    if version >= 5 {
                        let copied = cells[4].take().unwrap();
                        let slice = &expected[17..expected.len() - 12];
                        assert_eq!(copied.size(), slice.len() as u64);
                        let actual = copied.read_range(0..copied.size()).await.unwrap();
                        assert_eq!(actual.as_ref(), slice);
                        copied.close().await.unwrap();
                    }
                    if version >= 10 {
                        let later = cells[8].take().unwrap();
                        assert_eq!(later.size(), 3);
                        assert_eq!(later.read_range(0..3).await.unwrap().as_ref(), &[65, 255, 0]);
                        later.close().await.unwrap();
                    }
                    for (index, value) in [(5, expected.as_slice()), (6, &[255, 0][..]), (7, &[65, 255, 0][..])] {
                        if index >= cells.len() { break; }
                        let copied = cells[index].take().unwrap();
                        assert_eq!(copied.size(), value.len() as u64);
                        let actual = copied.read_range(0..copied.size()).await.unwrap();
                        assert_eq!(actual.as_ref(), value);
                        copied.close().await.unwrap();
                    }
                }
                println!("Lance Blob SDK version={version} authenticated_rows={indices:?}");
            }
        });
}
