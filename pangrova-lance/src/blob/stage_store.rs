//! Official SDK provider SPI for the existing private managed Blob owner.
use std::sync::Arc;
use async_trait::async_trait;
use lance_core::{Error as LanceError, Result as LanceResult};
use lance_io::object_store::{
    ObjectStore as LanceStore, ObjectStoreParams, providers::ObjectStoreProvider,
};
use object_store::path::Path;
use url::Url;
use crate::write::private_generated_stage::GeneratedStageStore;

/// Official SDK provider SPI for only this private staging owner. No ambient
/// file/cloud provider or external URI is installed in the session registry.
#[derive(Debug)]
pub(crate) struct ManagedBlobStageProvider(pub(crate) Arc<GeneratedStageStore>);
pub(crate) const STAGE_URI: &str = "pangrova-blob-stage:///dataset";
#[async_trait]
impl ObjectStoreProvider for ManagedBlobStageProvider {
    async fn new_store(&self, url: Url, _: &ObjectStoreParams) -> LanceResult<LanceStore> {
        if url.scheme() != "pangrova-blob-stage" || url.host().is_some() {
            return Err(LanceError::invalid_input("Unexpected managed Blob stage owner"));
        }
        Ok(LanceStore::new(self.0.clone(), url, Some(4 * 1024), None, false, false, 2, 0, None))
    }
    fn extract_path(&self, url: &Url) -> LanceResult<Path> {
        let path = Path::from_url_path(url.path())?;
        if url.scheme() != "pangrova-blob-stage" || url.host().is_some() || path.as_ref() != "dataset" {
            return Err(LanceError::invalid_input("Unexpected managed Blob stage location"));
        }
        Ok(self.0.root().clone())
    }
}
