//! Representation-only adapter for Object Store 0.14. The control metadata
//! policy and exact read implementation are the same source as production.
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::{GetResult, GetResultPayload};

pub(crate) type ObjectOffset = u64;

/// Wrap an already-selected exact owner using the official SDK constructor.
/// The constant URL only labels SDK IO; it never selects or opens a provider.
/// Keep the generic remote-reader path and explicit small proof IO policy.
/// Native authority must independently latch terminal failures before retries.
#[cfg(feature = "catalog")]
pub(crate) fn scoped_lance_store(
    owner: std::sync::Arc<dyn object_store::ObjectStore>,
) -> lance_io::object_store::ObjectStore {
    lance_io::object_store::ObjectStore::new(
        owner,
        url::Url::parse("pangrova-exact://selected/").expect("constant exact SDK label"),
        Some(4 * 1024),
        None,
        false,
        false,
        2,
        0,
        None,
    )
}

pub(crate) fn wrap_get_stream(
    original: GetResult,
    wrap: impl FnOnce(
        BoxStream<'static, object_store::Result<Bytes>>,
    ) -> BoxStream<'static, object_store::Result<Bytes>>,
) -> GetResult {
    let meta = original.meta.clone();
    let attributes = original.attributes.clone();
    let range = original.range.clone();
    let extensions = original.extensions.clone();
    let payload = GetResultPayload::Stream(wrap(original.into_stream()));
    GetResult {
        payload,
        meta,
        range,
        attributes,
        extensions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{local::LocalFileSystem, memory::InMemory, path::Path, ObjectStoreExt};

    #[cfg(feature = "catalog")]
    #[test]
    fn direct_official_scoped_reader_preserves_selected_bytes_and_io_accounting() {
        use crate::exact_object::{ExactObject, ExactReadOnlyStore, MetadataReadBudget};
        use std::sync::Arc;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let source: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
            let path = Path::from("selected");
            source.put(&path, "selected-bytes".into()).await.unwrap();
            let observed = crate::control_metadata::observe(source.as_ref(), &path, None)
                .await
                .unwrap();
            let exact = ExactObject::new(source, observed, 64).unwrap();
            let budget = MetadataReadBudget::new(64);
            let scope = Arc::new(ExactReadOnlyStore::with_budget(exact, budget.clone()));
            let sdk = scoped_lance_store(scope);
            assert_eq!(sdk.scheme(), "pangrova-exact");
            assert!(!sdk.has_direct_local_paths());
            let reader = sdk.open(&path).await.unwrap();
            assert_eq!(reader.block_size(), 4 * 1024);
            assert_eq!(reader.io_parallelism(), 2);
            assert_eq!(reader.size().await.unwrap(), b"selected-bytes".len());
            assert_eq!(reader.get_range(2..6).await.unwrap().as_ref(), b"lect");
            assert_eq!(budget.remaining(), 60);
            let stats = sdk.io_stats_snapshot();
            assert_eq!(stats.read_iops, 2);
            assert_eq!(stats.read_bytes, 4);
            assert_eq!(stats.write_iops, 0);
        });
    }

    #[test]
    fn modern_get_result_preserves_transport_extensions_when_bounded() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let store = InMemory::new();
            let path = Path::from("metadata");
            store.put(&path, "content".into()).await.unwrap();
            let mut original = store.get(&path).await.unwrap();
            original.extensions.insert("trace-marker".to_owned());
            let converted = wrap_get_stream(original, |source| source);
            assert_eq!(
                converted.extensions.get::<String>().map(String::as_str),
                Some("trace-marker")
            );
            assert_eq!(converted.bytes().await.unwrap().as_ref(), b"content");
        });
    }

    #[test]
    fn actual_sparse_object_beyond_four_gib_is_observed_without_truncation_and_rejected_before_allocation(
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let file = std::env::temp_dir()
                .join(format!("pangrova-modern-bound-{}", uuid::Uuid::new_v4()));
            let storage = std::fs::File::create(&file).unwrap();
            let size = 5_u64 * 1024 * 1024 * 1024 + 7;
            storage.set_len(size).unwrap();
            let path = Path::from_absolute_path(&file).unwrap();
            let store = LocalFileSystem::new();
            assert_eq!(
                crate::control_metadata::observe(&store, &path, None)
                    .await
                    .unwrap()
                    .size,
                size
            );
            assert!(
                crate::control_metadata::read(&store, &path, None, 64 * 1024 * 1024, None)
                    .await
                    .is_err()
            );
            // Local fixture cleanup only, never a production reclamation path.
            drop(storage);
            std::fs::remove_file(file).unwrap();
        });
    }
}
