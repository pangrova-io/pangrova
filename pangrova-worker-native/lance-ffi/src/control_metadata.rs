//! Bounded owned control-object reads, independent of the table format and data-plane readers.
//! A HEAD is an observation, not a permanent historical identity. A read must use its exact
//! provider version when available, otherwise its conditional ETag, and verify bytes at the caller.
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::StreamExt;
use object_store::{path::Path, Error, GetOptions, GetRange, GetResult, ObjectMeta, ObjectStore};
use std::ops::Range;

use crate::storage_sdk::{ObjectOffset, wrap_get_stream};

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

struct ObservedRevision<'a> {
    metadata: &'a ObjectMeta,
    version: Option<&'a str>,
    etag: Option<&'a str>,
}

impl<'a> ObservedRevision<'a> {
    fn new(metadata: &'a ObjectMeta) -> object_store::Result<Self> {
        let version = exact_version(metadata.version.as_deref());
        let etag = metadata.e_tag.as_deref().filter(|value| etag_valid(value));
        if version.is_some_and(|value| !version_valid(value)) || (version.is_none() && etag.is_none()) {
            return Err(violation("Control-object observation has no exact storage identity"));
        }
        Ok(Self { metadata, version, etag })
    }

    fn constrain(&self, mut options: GetOptions, range: Range<ObjectOffset>) -> GetOptions {
        // Keep the SDK caller's existing conditions. Add the observed ETag only when it cannot
        // supersede the caller's If-Unmodified-Since condition. The response is compared again below.
        options.version = self.version.map(str::to_owned);
        if options.if_match.is_none() && options.if_unmodified_since.is_none() {
            options.if_match = self.etag.map(str::to_owned);
        }
        options.range = Some(range.into());
        options
    }

    fn require_response(&self, response: &GetResult, range: &Range<ObjectOffset>) -> object_store::Result<()> {
        if response.meta.location != self.metadata.location || response.meta.size != self.metadata.size
            || exact_version(response.meta.version.as_deref()) != self.version
            || self.etag.is_some_and(|value| response.meta.e_tag.as_deref() != Some(value))
            || &response.range != range {
            return Err(violation("Control-object GET differs from its observed identity or exact byte range"));
        }
        Ok(())
    }
}

/// Reads exactly an already observed generation and byte count, never collecting an unbounded response.
pub(crate) async fn read_observed(
    store: &dyn ObjectStore,
    observed: &ObjectMeta,
    expected: Option<usize>,
    maximum: usize,
) -> object_store::Result<Vec<u8>> {
    let bounded_size = require_size(observed, expected, maximum)?;
    let revision = ObservedRevision::new(observed)?;
    let requested = 0..observed.size;
    let response = store.get_opts(&observed.location,
        revision.constrain(GetOptions::default(), requested.clone())).await?;
    revision.require_response(&response, &requested)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(bounded_size)
        .map_err(|_| violation("Control-object allocation exceeds available memory"))?;
    let mut chunks = bound_stream(response.into_stream(), bounded_size);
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
fn expected_range(requested: Option<&GetRange>, size: ObjectOffset) -> object_store::Result<Range<ObjectOffset>> {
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
    let revision = ObservedRevision::new(&observed)?;
    let response = store.get_opts(path, revision.constrain(options, requested.clone())).await?;
    revision.require_response(&response, &requested)?;
    let length: usize = (requested.end - requested.start).try_into()
        .map_err(|_| violation("Control-object range cannot be represented in memory"))?;
    Ok(wrap_get_stream(response, |source| bound_stream(source, length)))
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
mod tests {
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

    fn s3_response(mismatch: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            for head in [true, false] {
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
                    connection.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"etag-seven\"\r\nLast-Modified: Sun, 27 Oct 2024 12:00:00 GMT\r\nx-amz-version-id: historical-7\r\nConnection: close\r\n\r\n").unwrap();
                } else {
                    assert!(actual.starts_with("get "));
                    assert!(actual.contains("range: bytes=0-3"));
                    assert!(actual.contains("if-match: \"etag-seven\""));
                    let version = if mismatch { "other-version" } else { "historical-7" };
                    write!(connection, "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/4\r\nETag: \"etag-seven\"\r\nLast-Modified: Sun, 27 Oct 2024 12:00:00 GMT\r\nx-amz-version-id: {version}\r\nConnection: close\r\n\r\nmeta").unwrap();
                }
            }
        });
        runtime().block_on(async {
            let store = AmazonS3Builder::new().with_bucket_name("metadata")
                .with_region("us-east-1").with_endpoint(endpoint)
                .with_access_key_id("test-access").with_secret_access_key("test-secret")
                .with_allow_http(true).build().unwrap();
            let result = read(&store, &Path::from("accepted"), Some(4), 4, Some("historical-7")).await;
            if mismatch {
                assert!(result.is_err(), "A changed provider version must not be admitted");
            } else {
                assert_eq!(result.unwrap(), b"meta");
            }
        });
        server.join().unwrap();
    }

    #[test]
    fn real_sdk_requests_exact_historical_head_and_conditional_range() { s3_response(false); }

    #[test]
    fn real_sdk_rejects_wrong_historical_response_even_for_same_length() { s3_response(true); }
}
