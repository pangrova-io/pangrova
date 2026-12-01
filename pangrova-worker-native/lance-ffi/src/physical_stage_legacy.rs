//! Object Store 0.10 representation of the shared private physical stage.
use async_trait::async_trait;
use futures::{stream::BoxStream, StreamExt};
use object_store::{
    path::Path, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOpts, PutOptions, PutPayload, PutResult, Result,
};

use crate::physical_stage::{error, BoundedStore};

#[async_trait]
impl ObjectStore for BoundedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.put_bounded(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOpts,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.put_multipart_bounded(location, opts).await
    }
    async fn get_opts(&self, location: &Path, opts: GetOptions) -> Result<GetResult> {
        self.get_bounded(location, opts).await
    }
    async fn delete(&self, location: &Path) -> Result<()> {
        self.require(location)?;
        self.inner.delete(location).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'_, Result<ObjectMeta>> {
        if prefix != Some(&self.object) {
            return futures::stream::once(async {
                Err(error("Physical stage listing escapes its file allocation"))
            })
            .boxed();
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        if prefix != Some(&self.object) {
            return Err(error("Physical stage listing escapes its file allocation"));
        }
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, _: &Path, _: &Path) -> Result<()> {
        Err(error("Physical staging does not support copy"))
    }
    async fn copy_if_not_exists(&self, _: &Path, _: &Path) -> Result<()> {
        Err(error("Physical staging does not support copy"))
    }
}
