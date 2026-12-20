//! Read exactly the object revisions exported by the public SQL test, using only Lance 15.
#![cfg(feature = "official-candidate")]

use lance::Dataset;
use std::path::PathBuf;
use std::sync::Arc;

#[test]
#[ignore = "Requires the eight exact revisions exported by managedBlobSqlPreservesNullAndEmptyAcrossAppend"]
fn sql_blob_preserves_presence_and_value() {
    let root = PathBuf::from(std::env::var_os("PANGROVA_LANCE_BLOB_ORACLE_ROOT").unwrap());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            for version in 1..=8 {
                let dir = root.join(version.to_string());
                let dataset = Arc::new(Dataset::open(dir.to_str().unwrap()).await.unwrap());
                assert_eq!(dataset.manifest().version, version);
                assert_eq!(dataset.manifest().next_row_id, version);
                assert_eq!(dataset.count_rows(None).await.unwrap(), version as usize);
                let indices: Vec<u64> = (0..version).collect();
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
                    packed.close().await.unwrap();
                    if version >= 5 {
                        let copied = cells[4].take().unwrap();
                        let slice = &expected[17..expected.len() - 12];
                        assert_eq!(copied.size(), slice.len() as u64);
                        let actual = copied.read_range(0..copied.size()).await.unwrap();
                        assert_eq!(actual.as_ref(), slice);
                        copied.close().await.unwrap();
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
