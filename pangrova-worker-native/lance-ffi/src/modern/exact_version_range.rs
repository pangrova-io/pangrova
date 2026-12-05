//! Same raw exact response contract as the existing Native S3 SPI, using
//! the released Object Store 0.14 HttpRequest/AwsAuthorizer and its official
//! HttpClient. Provider route, task admission and credentials remain external.
use std::{sync::Arc, time::Duration};

use futures::StreamExt;
use object_store::{
    aws::{AmazonS3, AwsAuthorizer, AwsCredential},
    client::{HttpClient, HttpErrorKind, HttpRequest, HttpRequestBody},
    path::Path,
};
use reqwest::header;
use url::Url;

use crate::{exact_range_policy, exact_s3_transport};
pub(crate) use crate::exact_s3_transport::require_s3_scope;
pub(crate) use crate::exact_range_policy::{
    ExactStatFailure, ExactVersionStat, MAX_RANGE_BYTES,
};

pub(crate) struct ExactVersionReader {
    client: HttpClient,
    url: Url,
    credential: Arc<AwsCredential>,
    region: String,
    version: String,
    object_size: u64,
}

impl ExactVersionReader {
    #[cfg(test)]
    pub(crate) async fn s3(
        store: &AmazonS3, path: &Path, region: &str, version: &str, object_size: u64,
    ) -> Result<Self, String> {
        let (url, credential) = exact_s3_transport::route(store, path, version).await?;
        let client = HttpClient::new(exact_s3_transport::client(&url)?);
        Ok(Self { client, url, credential, region: region.to_owned(),
            version: version.to_owned(), object_size })
    }

    /// One admitted provider route and its official HTTP connection pool are
    /// shared across original members. Only the immutable version and key
    /// differ per reader; the caller retains its existing task/lease owner.
    pub(crate) async fn in_session(
        store: &AmazonS3, client: &HttpClient, path: &Path, region: &str,
        version: &str, object_size: u64, tls: bool,
    ) -> Result<Self, String> {
        let (url, credential) = exact_s3_transport::route(store, path, version).await?;
        let expected_scheme = if tls { "https" } else { "http" };
        if url.scheme() != expected_scheme {
            return Err("Exact original differs from its admitted S3 transport".into());
        }
        Ok(Self { client: client.clone(), url, credential, region: region.to_owned(),
            version: version.to_owned(), object_size })
    }

    fn request(&self, method: &str, range: Option<String>) -> Result<HttpRequest, String> {
        // HttpRequest is Request<HttpRequestBody>; http 1.x exposes
        // builder() only on Request<()>. Populate the concrete request.
        let mut request = HttpRequest::new(HttpRequestBody::empty());
        *request.method_mut() = method.parse()
            .map_err(|_| "Cannot construct scoped exact object request")?;
        *request.uri_mut() = self.url.as_str().parse()
            .map_err(|_| "Cannot construct scoped exact object request")?;
        request.headers_mut().insert(header::ACCEPT_ENCODING, header::HeaderValue::from_static("identity"));
        if let Some(range) = range {
            let range = range.parse::<header::HeaderValue>()
                .map_err(|_| "Cannot construct scoped exact object request")?;
            request.headers_mut().insert(header::RANGE, range);
        }
        AwsAuthorizer::new(&self.credential, "s3", &self.region)
            .try_authorize(&mut request, None)
            .map_err(|_| "Cannot authorize scoped exact object request")?;
        Ok(request)
    }

    pub(crate) async fn stat(&self, timeout: Duration) -> Result<ExactVersionStat, ExactStatFailure> {
        let timeout = timeout.min(Duration::from_secs(30));
        if timeout.is_zero() {
            return Err(ExactStatFailure::Deadline);
        }
        tokio::time::timeout(timeout, async {
            let request = self.request("HEAD", None).map_err(|_| ExactStatFailure::Transport)?;
            let response = self.client.execute(request).await.map_err(|error| {
                if error.kind() == HttpErrorKind::Timeout {
                    ExactStatFailure::Deadline
                } else {
                    ExactStatFailure::Transport
                }
            })?;
            exact_range_policy::require_stat(response.status(), response.headers(),
                &self.version, self.object_size)
        }).await.map_err(|_| ExactStatFailure::Deadline)?
    }

    /// Status-aware HEAD of this exact version. Cleanup needs to distinguish an
    /// absent version (404) from an unexpected provider answer, which the
    /// stat() failure taxonomy intentionally collapses.
    pub(crate) async fn head_status(&self) -> Result<u16, String> {
        let request = self
            .request("HEAD", None)
            .map_err(|_| "Cannot construct scoped exact object request".to_owned())?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|_| "Scoped exact object request was not acknowledged".to_owned())?;
        Ok(response.status().as_u16())
    }

    /// One authorized DELETE of this exact version. No retry and no fallback to
    /// an unversioned delete.
    pub(crate) async fn delete_version(&self) -> Result<(), String> {
        let request = self
            .request("DELETE", None)
            .map_err(|_| "Cannot construct scoped exact object request".to_owned())?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|_| "Scoped exact object request was not acknowledged".to_owned())?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(format!("Exact S3 DELETE: {}", response.status()))
        }
    }

    /// Synchronous callers own and retain the destination until this future
    /// joins; failure invalidates every output byte. No payload allocation
    /// beyond one received bounded chunk and no SDK automatic retry.
    pub(crate) async fn read(&self, offset: u64, destination: &mut [u8]) -> Result<(), String> {
        let count = destination.len();
        if count == 0 || count > MAX_RANGE_BYTES || offset > self.object_size
            || count as u64 > self.object_size - offset
        {
            return Err("Invalid scoped exact object range".into());
        }
        let last = offset + count as u64 - 1;
        let request = self.request("GET", Some(format!("bytes={offset}-{last}")))?;
        let response = self.client.execute(request).await
            .map_err(|_| "Scoped exact object request was not acknowledged")?;
        exact_range_policy::require_range(response.status(), response.headers(), offset, last,
            count, self.object_size, &self.version)?;
        let mut stream = response.into_body().bytes_stream();
        let mut read = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| "Scoped exact object response failed")?;
            exact_range_policy::copy_chunk(destination, &mut read, &chunk)?;
        }
        exact_range_policy::finish_range(count, read)
    }
}

#[cfg(test)]
#[path = "../../sdk-tests/modern-catalog/src/exact_version_range_tests.rs"]
pub(crate) mod tests;
