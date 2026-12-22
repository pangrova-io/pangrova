//! Bounded owned control-object reads, independent of the table format and data-plane readers.
//! A HEAD is an observation, not a permanent historical identity. A read must use its exact
//! provider version when available, otherwise its conditional ETag, and verify bytes at the caller.
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::StreamExt;
use object_store::{path::Path, Error, GetOptions, GetRange, GetResult, ObjectMeta, ObjectStore};
use std::ops::Range;

use crate::storage::sdk::{ObjectOffset, wrap_get_stream};

fn violation(message: &'static str) -> Error {
    Error::Generic {
        store: "managed control metadata",
        source: std::io::Error::other(message).into(),
    }
}

fn exact_version(value: Option<&str>) -> Option<&str> {
    value.filter(|value| !value.is_empty() && *value != "null")
}

fn version_valid(value: &str) -> bool {
    value.len() <= 1024 && !value.chars().any(char::is_control)
}

fn etag_valid(value: &str) -> bool {
    !value.is_empty() && value != "*" && !value.chars().any(char::is_control)
}

/// Metadata-only observation. Explicit historical reads never fall back to the latest object.
pub(crate) async fn observe(
    store: &dyn ObjectStore,
    path: &Path,
    version: Option<&str>,
) -> object_store::Result<ObjectMeta> {
    if let Some(version) = version {
        if exact_version(Some(version)).is_none() || !version_valid(version) {
            return Err(violation("Invalid exact control-object storage version"));
        }
    }
    // Both SDK cohorts expose the same explicit HEAD options; historical
    // version and conditional semantics must not use a latest-object fallback.
    let meta = store.get_opts(path, GetOptions {
        head: true,
        version: version.map(str::to_owned),
        ..Default::default()
    }).await?.meta;
    if &meta.location != path || version.is_some_and(|version| exact_version(meta.version.as_deref()) != Some(version)) {
        return Err(violation("Control-object HEAD differs from its requested identity"));
    }
    Ok(meta)
}

fn require_size(meta: &ObjectMeta, expected: Option<usize>, maximum: usize) -> object_store::Result<usize> {
    // SDK 0.14 returns a u64 size even on 32-bit platforms. Convert only at the
    // bounded control allocation boundary, never truncate a storage offset.
    let size: usize = meta.size.try_into()
        .map_err(|_| violation("Control-object size cannot be represented in memory"))?;
    if size == 0 || size > maximum || expected.is_some_and(|expected| expected != size) {
        return Err(violation("Control-object size mismatch before download"));
    }
    Ok(size)
}

pub(crate) struct ObservedRevision<'a> {
    metadata: &'a ObjectMeta,
    version: Option<&'a str>,
    etag: Option<&'a str>,
}

impl<'a> ObservedRevision<'a> {
    pub(crate) fn new(metadata: &'a ObjectMeta) -> object_store::Result<Self> {
        let version = exact_version(metadata.version.as_deref());
        let etag = metadata.e_tag.as_deref().filter(|value| etag_valid(value));
        if version.is_some_and(|value| !version_valid(value)) || (version.is_none() && etag.is_none()) {
            return Err(violation("Control-object observation has no exact storage identity"));
        }
        Ok(Self { metadata, version, etag })
    }

    pub(crate) fn version(&self) -> Option<&str> {
        self.version
    }

    pub(crate) fn constrain_options(&self, mut options: GetOptions) -> GetOptions {
        // Keep the SDK caller's existing conditions. Add the observed ETag only when it cannot
        // supersede the caller's If-Unmodified-Since condition. The response is compared again below.
        options.version = self.version().map(str::to_owned);
        if options.if_match.is_none() && options.if_unmodified_since.is_none() {
            options.if_match = self.etag.map(str::to_owned);
        }
        options
    }

    fn constrain(&self, options: GetOptions, range: Range<ObjectOffset>) -> GetOptions {
        let mut options = self.constrain_options(options);
        options.range = Some(range.into());
        options
    }

    pub(crate) fn require_metadata(&self, actual: &ObjectMeta) -> object_store::Result<()> {
        if actual.location != self.metadata.location || actual.size != self.metadata.size
            || exact_version(actual.version.as_deref()) != self.version
            || self.etag.is_some_and(|value| actual.e_tag.as_deref() != Some(value))
        {
            return Err(violation("Object metadata differs from its observed exact identity"));
        }
        Ok(())
    }

    fn require_response(&self, response: &GetResult, range: &Range<ObjectOffset>) -> object_store::Result<()> {
        self.require_metadata(&response.meta)?;
        if &response.range != range {
            return Err(violation("Control-object GET differs from its exact byte range"));
        }
        Ok(())
    }
}

/// Exact observed-generation range, bounded independently of the full object
/// size. This shared operation is suitable for large immutable physical
/// objects as well as bounded control metadata; it never infers a new owner or
/// storage revision from a URI. Empty ranges have no GET representation.
pub(crate) async fn read_exact_range_observed(
    store: &dyn ObjectStore,
    observed: &ObjectMeta,
    requested: Range<ObjectOffset>,
    maximum_range: usize,
    options: GetOptions,
) -> object_store::Result<GetResult> {
    if requested.start >= requested.end || requested.end > observed.size || options.head
        || options.version.as_deref().is_some_and(|version| {
            exact_version(Some(version)).is_none() || !version_valid(version)
                || exact_version(Some(version)) != exact_version(observed.version.as_deref())
        })
    {
        return Err(violation("Requested range differs from its exact observed object"));
    }
    let length: usize = (requested.end - requested.start).try_into()
        .map_err(|_| violation("Object range cannot be represented in memory"))?;
    if length > maximum_range {
        return Err(violation("Object range exceeds its independent byte bound"));
    }
    let revision = ObservedRevision::new(observed)?;
    let response = store.get_opts(&observed.location,
        revision.constrain(options, requested.clone())).await?;
    revision.require_response(&response, &requested)?;
    Ok(wrap_get_stream(response, |source| bound_stream(source, length)))
}

/// Reads exactly an already observed generation and byte count, never collecting an unbounded response.
pub(crate) async fn read_observed(
    store: &dyn ObjectStore,
    observed: &ObjectMeta,
    expected: Option<usize>,
    maximum: usize,
) -> object_store::Result<Vec<u8>> {
    let bounded_size = require_size(observed, expected, maximum)?;
    let response = read_exact_range_observed(store, observed, 0..observed.size,
        maximum, GetOptions::default()).await?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(bounded_size)
        .map_err(|_| violation("Control-object allocation exceeds available memory"))?;
    let mut chunks = response.into_stream();
    while let Some(chunk) = chunks.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok(bytes)
}

pub(crate) async fn read(
    store: &dyn ObjectStore,
    path: &Path,
    expected: Option<usize>,
    maximum: usize,
    version: Option<&str>,
) -> object_store::Result<Vec<u8>> {
    let observed = observe(store, path, version).await?;
    read_observed(store, &observed, expected, maximum).await
}

/// Validate the SDK's requested range before exposing any aggregate metadata payload to its reader.
pub(crate) fn expected_range(requested: Option<&GetRange>, size: ObjectOffset) -> object_store::Result<Range<ObjectOffset>> {
    match requested {
        None => Ok(0..size),
        Some(GetRange::Bounded(range)) if range.start < range.end && range.start < size => {
            Ok(range.start..range.end.min(size))
        }
        Some(GetRange::Offset(offset)) if *offset < size => Ok(*offset..size),
        Some(GetRange::Suffix(count)) if *count > 0 => Ok(size.saturating_sub(*count)..size),
        _ => Err(violation("Invalid control-object byte range")),
    }
}

/// Protect SDK-owned aggregate transaction reads too, while preserving its range and conditions.
pub(crate) async fn sdk_get(
    store: &dyn ObjectStore,
    path: &Path,
    options: GetOptions,
    maximum: usize,
) -> object_store::Result<GetResult> {
    if options.head {
        let version = options.version.clone();
        if version.as_deref().is_some_and(|version| exact_version(Some(version)).is_none() || !version_valid(version)) {
            return Err(violation("Invalid exact control-object storage version"));
        }
        // HEAD already carries the SDK's conditions; no extra observation or payload request is necessary.
        let response = store.get_opts(path, options).await?;
        require_size(&response.meta, None, maximum)?;
        if response.meta.location != *path
            || version.as_deref().is_some_and(|version| exact_version(response.meta.version.as_deref()) != Some(version)) {
            return Err(violation("Control-object SDK HEAD differs from its requested identity"));
        }
        return Ok(response);
    }
    let observed = observe(store, path, options.version.as_deref()).await?;
    require_size(&observed, None, maximum)?;
    let requested = expected_range(options.range.as_ref(), observed.size)?;
    read_exact_range_observed(store, &observed, requested, maximum, options).await
}

/// A stream cannot allocate or forward bytes beyond the independently checked range, and must reach exact EOF.
fn bound_stream(
    source: BoxStream<'static, object_store::Result<Bytes>>,
    expected: usize,
) -> BoxStream<'static, object_store::Result<Bytes>> {
    stream::unfold((source, Some(expected)), |(mut source, remaining)| async move {
        let remaining = remaining?;
        let item = match source.next().await {
            Some(Ok(chunk)) if !chunk.is_empty() && chunk.len() <= remaining => {
                let next = remaining - chunk.len();
                return Some((Ok(chunk), (source, Some(next))));
            }
            Some(Ok(_)) => Err(violation("Control-object response exceeds exact bounded range")),
            Some(Err(error)) => Err(error),
            None if remaining == 0 => return None,
            None => Err(violation("Control-object response ended before exact bounded range")),
        };
        Some((item, (source, None)))
    })
    .boxed()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use object_store::aws::AmazonS3Builder;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
    }

    #[test]
    fn local_file_read_is_exact_and_bounded() {
        runtime().block_on(async {
            let store = LocalFileSystem::new();
            let root = std::env::temp_dir().join(format!("pangrova-control-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&root).unwrap();
            let file = root.join("metadata");
            std::fs::write(&file, b"abc").unwrap();
            let path = Path::from_absolute_path(&file).unwrap();
            assert_eq!(read(&store, &path, Some(3), 3, None).await.unwrap(), b"abc");
            assert!(read(&store, &path, Some(2), 3, None).await.is_err());
            assert!(read(&store, &path, None, 2, None).await.is_err());
            std::fs::remove_file(file).unwrap();
            std::fs::remove_dir(root).unwrap();
        });
    }

    #[test]
    fn conditional_read_rejects_replacement_after_head() {
        runtime().block_on(async {
            let store = InMemory::new();
            let path = Path::from("candidate");
            store.put_opts(&path, Bytes::from_static(b"abc").into(), Default::default()).await.unwrap();
            let old = observe(&store, &path, None).await.unwrap();
            store.put_opts(&path, Bytes::from_static(b"xyz").into(), Default::default()).await.unwrap();
            assert!(read_observed(&store, &old, Some(3), 3).await.is_err());
            assert_eq!(read(&store, &path, Some(3), 3, None).await.unwrap(), b"xyz");
        });
    }

    #[test]
    fn sdk_aggregate_metadata_preserves_range_and_hard_bound() {
        runtime().block_on(async {
            let store = InMemory::new();
            let path = Path::from("transaction");
            store.put_opts(&path, Bytes::from_static(b"abcdef").into(), Default::default()).await.unwrap();
            let options = || GetOptions { range: Some((2..4).into()), ..Default::default() };
            let result = sdk_get(&store, &path, options(), 6).await.unwrap();
            assert_eq!(result.range, 2..4);
            assert_eq!(result.bytes().await.unwrap().as_ref(), b"cd");
            assert!(sdk_get(&store, &path, options(), 5).await.is_err());
            let denied = GetOptions {
                if_match: Some("unrelated-etag".into()),
                range: Some((2..4).into()),
                ..Default::default()
            };
            assert!(sdk_get(&store, &path, denied, 6).await.is_err());
            let options = GetOptions { head: true, ..Default::default() };
            assert_eq!(sdk_get(&store, &path, options, 6).await.unwrap().meta.size, 6);
        });
    }

    #[test]
    fn exact_data_range_has_independent_byte_budget_and_rejects_invalid_revision() {
        runtime().block_on(async {
            let store = InMemory::new();
            let path = Path::from("physical-object");
            store.put_opts(&path, Bytes::from_static(b"abcdef").into(), Default::default()).await.unwrap();
            let receipt = observe(&store, &path, None).await.unwrap();
            let result = read_exact_range_observed(&store, &receipt, 2..4, 2, Default::default()).await.unwrap();
            assert_eq!(result.range, 2..4);
            assert_eq!(result.bytes().await.unwrap().as_ref(), b"cd");
            assert!(read_exact_range_observed(&store, &receipt, 2..4, 1, Default::default()).await.is_err());
            assert!(read_exact_range_observed(&store, &receipt, 2..2, 2, Default::default()).await.is_err());
            assert!(read_exact_range_observed(&store, &receipt, 5..7, 2, Default::default()).await.is_err());
            for version in ["", "null", "wrong-version"] {
                let options = GetOptions {version: Some(version.to_owned()), ..Default::default()};
                assert!(read_exact_range_observed(&store, &receipt, 2..4, 2, options).await.is_err());
            }
        });
    }

    #[test]
    fn bounded_response_rejects_early_eof_and_additional_bytes() {
        runtime().block_on(async {
            let mut short = bound_stream(stream::iter([Ok(Bytes::from_static(b"ab"))]).boxed(), 3);
            assert_eq!(short.next().await.unwrap().unwrap().as_ref(), b"ab");
            assert!(short.next().await.unwrap().is_err());
            assert!(short.next().await.is_none());
            let mut extra = bound_stream(stream::iter([
                Ok(Bytes::from_static(b"abc")), Ok(Bytes::from_static(b"x"))
            ]).boxed(), 3);
            assert_eq!(extra.next().await.unwrap().unwrap().as_ref(), b"abc");
            assert!(extra.next().await.unwrap().is_err());
            assert!(extra.next().await.is_none());
            let mut oversized = bound_stream(stream::iter([Ok(Bytes::from_static(b"abcd"))]).boxed(), 3);
            assert!(oversized.next().await.unwrap().is_err());
            assert!(oversized.next().await.is_none());
        });
    }

    fn request(stream: &mut TcpStream) -> String {
        // On macOS accept can inherit the listener's nonblocking flag.
        // Apply the per-request timeout to a blocking stream on every host.
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            assert!(bytes.len() < 65_536);
            bytes.push(byte[0]);
        }
        String::from_utf8(bytes).unwrap().to_ascii_lowercase()
    }

    pub(crate) enum HistoricalS3Get {
        Exact,
        DifferentVersion,
        ServiceUnavailable,
    }

    // The same ordinary synthetic endpoint serves the shared reader and the
    // modern joined-owner adapter qualification. No real provider is accessed.
    pub(crate) fn historical_s3_fixture(
        head_count: usize,
        size: u64,
        get: Option<HistoricalS3Get>,
        exercise: impl FnOnce(object_store::aws::AmazonS3),
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            for head in (0..head_count).map(|_| true).chain(get.as_ref().map(|_| false)) {
                let deadline = Instant::now() + Duration::from_secs(15);
                let mut connection = loop {
                    match listener.accept() {
                        Ok((connection, _)) => break connection,
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                            std::thread::sleep(Duration::from_millis(5)),
                        Err(err) => panic!("Local HTTP fixture did not receive expected request: {err}"),
                    }
                };
                let actual = request(&mut connection);
                assert!(actual.contains("authorization: aws4-hmac-sha256"));
                assert!(actual.lines().next().unwrap().contains("versionid=historical-7"));
                if head {
                    assert!(actual.starts_with("head "));
                    write!(connection, "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nETag: \"etag-seven\"\r\nLast-Modified: Sun, 27 Oct 2024 12:00:00 GMT\r\nx-amz-version-id: historical-7\r\nConnection: close\r\n\r\n").unwrap();
                } else {
                    assert!(actual.starts_with("get "));
                    assert!(actual.contains("range: bytes=0-3"));
                    assert!(actual.contains("if-match: \"etag-seven\""));
                    match get.as_ref().unwrap() {
                        HistoricalS3Get::ServiceUnavailable => {
                            connection.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        }
                        reply => {
                            let version = if matches!(reply, HistoricalS3Get::DifferentVersion) {
                                "other-version"
                            } else {
                                "historical-7"
                            };
                            write!(connection, "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/4\r\nETag: \"etag-seven\"\r\nLast-Modified: Sun, 27 Oct 2024 12:00:00 GMT\r\nx-amz-version-id: {version}\r\nConnection: close\r\n\r\nmeta").unwrap();
                        }
                    }
                }
            }
        });
        let store = AmazonS3Builder::new().with_bucket_name("metadata")
            .with_region("us-east-1").with_endpoint(endpoint)
            .with_access_key_id("test-access").with_secret_access_key("test-secret")
            .with_allow_http(true)
            .with_retry(object_store::RetryConfig { max_retries: 0, ..Default::default() })
            .build().unwrap();
        exercise(store);
        server.join().unwrap();
    }

    fn s3_response(mismatch: bool) {
        let get = if mismatch { HistoricalS3Get::DifferentVersion } else { HistoricalS3Get::Exact };
        historical_s3_fixture(1, 4, Some(get), |store| {
            runtime().block_on(async {
                let result = read(&store, &Path::from("accepted"), Some(4), 4, Some("historical-7")).await;
                if mismatch {
                    assert!(result.is_err(), "A changed provider version must not be admitted");
                } else {
                    assert_eq!(result.unwrap(), b"meta");
                }
            });
        });
    }

    #[test]
    fn real_sdk_requests_exact_historical_head_and_conditional_range() { s3_response(false); }

    #[test]
    fn real_sdk_rejects_wrong_historical_response_even_for_same_length() { s3_response(true); }

    #[test]
    fn real_sdk_reports_unavailable_historical_range_without_retrying() {
        historical_s3_fixture(1, 4, Some(HistoricalS3Get::ServiceUnavailable), |store| {
            runtime().block_on(async {
                assert!(read(&store, &Path::from("accepted"), Some(4), 4, Some("historical-7"))
                    .await.is_err());
            });
        });
    }
}
