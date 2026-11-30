//! Shared scoped exact-version range transport. The existing object_store
//! provider resolves the URL and signs requests; reqwest supplies explicit
//! one-attempt, bounded response policy. Never interprets OSS as S3.
use object_store::aws::{AmazonS3, AwsAuthorizer, AwsCredential};
use object_store::path::Path;
use object_store::signer::Signer;
use reqwest::{header, Client, Method, StatusCode};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use url::Url;

pub(crate) const MAX_RANGE_BYTES: usize = 8 * 1024 * 1024;

pub(crate) struct ExactVersionReader {
    client: Client,
    url: Url,
    credential: Arc<AwsCredential>,
    region: String,
    version: String,
    object_size: u64,
}

impl ExactVersionReader {
    // Resolve the route using the same configured SDK as existing artifacts.
    // The first signing operation only resolves the provider URL locally;
    // discard its query before a real, version-bound signed network request.
    pub(crate) async fn s3(
        store: &AmazonS3,
        path: &Path,
        region: &str,
        version: &str,
        object_size: u64,
    ) -> Result<Self, String> {
        if version.trim().is_empty()
            || version == "null"
            || version.len() > 1024
            || version.chars().any(char::is_control)
        {
            return Err("Invalid exact object version".into());
        }
        let credential = store
            .credentials()
            .get_credential()
            .await
            .map_err(|_| "Cannot resolve scoped object credential")?;
        let mut url = store
            .signed_url(Method::GET, path, Duration::from_secs(60))
            .await
            .map_err(|_| "Cannot resolve scoped object route")?;
        url.set_query(None);
        url.query_pairs_mut().append_pair("versionId", version);
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err("Invalid scoped object transport origin".into());
        }
        let client = Client::builder()
            .https_only(url.scheme() == "https")
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| "Cannot initialize scoped exact object transport")?;
        Ok(Self {
            client,
            url,
            credential,
            region: region.to_owned(),
            version: version.to_owned(),
            object_size,
        })
    }

    // The destination belongs to the synchronous caller, remains live until
    // completion, and is unusable on failure. No detached writer, no whole
    // object or error response buffering, no automatic retry or latest fallback.
    pub(crate) async fn read(&self, offset: u64, destination: &mut [u8]) -> Result<(), String> {
        let count = destination.len();
        if count == 0
            || count > MAX_RANGE_BYTES
            || offset > self.object_size
            || count as u64 > self.object_size - offset
        {
            return Err("Invalid scoped exact object range".into());
        }
        let last = offset + count as u64 - 1;
        let mut request = self
            .client
            .get(self.url.clone())
            .header(header::RANGE, format!("bytes={offset}-{last}"))
            .header(header::ACCEPT_ENCODING, "identity")
            .build()
            .map_err(|_| "Cannot construct scoped exact object request")?;
        AwsAuthorizer::new(&self.credential, "s3", &self.region).authorize(&mut request, None);
        let mut response = self
            .client
            .execute(request)
            .await
            .map_err(|_| "Scoped exact object request was not acknowledged")?;
        // Do not consume error or redirect bodies even if they claim tiny
        // lengths. All successful metadata must describe this precise range.
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err("Scoped exact object response is not 206".into());
        }
        let headers = response.headers();
        let content_range = format!("bytes {offset}-{last}/{}", self.object_size);
        if single_header(headers, "content-range") != Some(content_range.as_bytes())
            || single_header(headers, "content-length") != Some(count.to_string().as_bytes())
            || single_header(headers, "x-amz-version-id") != Some(self.version.as_bytes())
            || headers.contains_key(header::TRANSFER_ENCODING)
            || headers.get_all(header::CONTENT_ENCODING).iter().count() > 1
            || headers
                .get(header::CONTENT_ENCODING)
                .is_some_and(|value| value.as_bytes() != b"identity")
        {
            return Err(
                "Scoped exact object response differs from original version, size or range".into(),
            );
        }
        let mut read = 0;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "Scoped exact object response failed")?
        {
            if chunk.len() > count - read {
                return Err("Scoped exact object response exceeded its admitted range".into());
            }
            destination[read..read + chunk.len()].copy_from_slice(&chunk);
            read += chunk.len();
        }
        if read != count {
            return Err("Incomplete scoped exact object response".into());
        }
        Ok(())
    }
}

fn single_header<'a>(headers: &'a header::HeaderMap, name: &str) -> Option<&'a [u8]> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    Some(value.as_bytes())
}

// Same canonical filesystem route as ObjectLocation.revisionScopeSha256.
// This is a scope identity, not a credential or a physical retention grant.
pub(crate) fn require_s3_scope(
    profile: &str,
    root_uri: &str,
    endpoint: &str,
    region: &str,
    path_style: &str,
    scope: &[u8],
) -> Result<(), String> {
    if scope.len() != 32 || !root_uri.starts_with("s3://") || root_uri.contains('%') {
        return Err("Invalid exact managed source storage scope".into());
    }
    let (bucket, path) = root_uri
        .trim_start_matches("s3://")
        .split_once('/')
        .ok_or("Managed source scope requires a canonical bucket and key")?;
    let prefix = path.trim_end_matches('/');
    if bucket.is_empty()
        || prefix.is_empty()
        || path.contains("//")
        || !bucket.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'-')
        })
    {
        return Err("Invalid managed source scope route".into());
    }
    let mut digest = Sha256::new();
    for value in [
        "pangrova-object-route-v1",
        profile,
        "S3",
        bucket,
        prefix,
        endpoint,
        region,
        prefix,
        path_style,
        "",
        "",
    ] {
        let length = u32::try_from(value.len()).map_err(|_| "Source route field exceeds u32")?;
        digest.update(length.to_be_bytes());
        digest.update(value.as_bytes());
    }
    if digest.finalize().as_slice() != scope {
        return Err(
            "Managed source original scope differs from actual Native storage route".into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{aws::AmazonS3Builder, RetryConfig};
    use std::io::{BufRead, BufReader, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::Instant;

    // Actual pinned SDK signer and actual reqwest wire, not mocked HTTP API.
    const SIZE: u64 = 100 * 1024 * 1024 * 1024;
    const OFFSET: u64 = 8 * 1024 * 1024 * 1024 + 13;
    const VERSION: &str = "old+version/=";

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    }
    fn listener() -> TcpListener {
        let value = TcpListener::bind("127.0.0.1:0").unwrap();
        value.set_nonblocking(true).unwrap();
        value
    }
    fn accept(listener: &TcpListener) -> TcpStream {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    stream
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    stream
                        .set_write_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    return stream;
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(10))
                }
                Err(error) => panic!("expected exactly scoped fixture request: {error}"),
            }
        }
    }
    fn request(reader: &mut BufReader<TcpStream>, long_offset: u64) {
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            headers.push_str(&line);
        }
        assert!(headers.starts_with(
            "GET /bucket/warehouse/file.parquet?versionId=old%2Bversion%2F%3D HTTP/1.1"
        ));
        let lower = headers.to_ascii_lowercase();
        assert!(lower.contains(&format!(
            "range: bytes={long_offset}-{}\r\n",
            long_offset + 3
        )));
        assert!(lower.contains("accept-encoding: identity\r\n"));
        assert!(lower.contains("authorization: aws4-hmac-sha256 credential=fixture-access/"));
        assert!(lower.contains("/test-region/s3/aws4_request"));
        assert!(lower.contains("x-amz-security-token: fixture-session\r\n"));
        let signature = lower
            .lines()
            .find(|line| line.starts_with("authorization: "))
            .unwrap();
        assert!(
            signature.contains("signedheaders=accept-encoding;") && signature.contains(";range;")
        );
    }
    fn store(listener: &TcpListener) -> AmazonS3 {
        AmazonS3Builder::new()
            .with_bucket_name("bucket")
            .with_endpoint(format!("http://{}", listener.local_addr().unwrap()))
            .with_region("test-region")
            .with_allow_http(true)
            .with_access_key_id("fixture-access")
            .with_secret_access_key("fixture-secret")
            .with_token("fixture-session")
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .unwrap()
    }
    async fn reader(store: &AmazonS3) -> ExactVersionReader {
        ExactVersionReader::s3(
            store,
            &Path::parse("warehouse/file.parquet").unwrap(),
            "test-region",
            VERSION,
            SIZE,
        )
        .await
        .unwrap()
    }

    #[test]
    fn route_scope_matches_java_shared_filesystem_golden_and_rejects_drift() {
        // ObjectLocation.forRoot("ordinary-source-file-v1", S3, warehouse,
        // the literal endpoint, region and path style) produced these bytes.
        let hex = "73249d7e56c99e55bfa2416b8f68f9e5759f1f42774708bf138b6c23eba50766";
        let scope: Vec<u8> = (0..64)
            .step_by(2)
            .map(|offset| u8::from_str_radix(&hex[offset..offset + 2], 16).unwrap())
            .collect();
        for (profile, root, endpoint, region, path_style, allowed) in [
            (
                "ordinary-source-file-v1",
                "s3://bucket/warehouse",
                "http://127.0.0.1:9000",
                "test-region",
                "true",
                true,
            ),
            (
                "ordinary-source-file-v1",
                "s3://bucket/warehouse/",
                "http://127.0.0.1:9000",
                "test-region",
                "true",
                true,
            ),
            (
                "managed-source-v2",
                "s3://bucket/warehouse",
                "http://127.0.0.1:9000",
                "test-region",
                "true",
                false,
            ),
            (
                "ordinary-source-file-v1",
                "s3://bucket/other",
                "http://127.0.0.1:9000",
                "test-region",
                "true",
                false,
            ),
            (
                "ordinary-source-file-v1",
                "s3://other/warehouse",
                "http://127.0.0.1:9000",
                "test-region",
                "true",
                false,
            ),
            (
                "ordinary-source-file-v1",
                "oss://bucket/warehouse",
                "http://127.0.0.1:9000",
                "test-region",
                "true",
                false,
            ),
            (
                "ordinary-source-file-v1",
                "s3://bucket/warehouse",
                "http://127.0.0.1:9001",
                "test-region",
                "true",
                false,
            ),
            (
                "ordinary-source-file-v1",
                "s3://bucket/warehouse",
                "http://127.0.0.1:9000",
                "other-region",
                "true",
                false,
            ),
            (
                "ordinary-source-file-v1",
                "s3://bucket/warehouse",
                "http://127.0.0.1:9000",
                "test-region",
                "false",
                false,
            ),
        ] {
            assert_eq!(
                require_s3_scope(profile, root, endpoint, region, path_style, &scope).is_ok(),
                allowed
            );
        }
    }

    #[test]
    fn exact_signed_range_reuses_lease_across_large_file_offsets() {
        let listener = listener();
        let store = store(&listener);
        let server = thread::spawn(move || {
            let mut client = BufReader::new(accept(&listener));
            for (index, start) in [OFFSET, OFFSET + 400].into_iter().enumerate() {
                request(&mut client, start);
                let connection = if index == 0 { "keep-alive" } else { "close" };
                write!(client.get_mut(), "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {start}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}\r\nConnection: {connection}\r\n\r\nold!", start+3).unwrap();
            }
        });
        runtime().block_on(async {
            let reader = reader(&store).await;
            for start in [OFFSET, OFFSET + 400] {
                let mut output = [0u8; 4];
                reader.read(start, &mut output).await.unwrap();
                assert_eq!(output, *b"old!");
            }
        });
        server.join().unwrap();
    }

    #[test]
    fn reject_all_invalid_headers_before_body_and_never_follow_or_retry() {
        for response in [
            format!("200 OK\r\nContent-Length: {SIZE}"),
            format!("206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: newest", OFFSET+3),
            format!("206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{}\r\nx-amz-version-id: {VERSION}", OFFSET+3, SIZE+1),
            format!("206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}", OFFSET+4),
            format!("206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}", OFFSET+3),
            format!("206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}\r\nx-amz-version-id: newest", OFFSET+3),
            format!("206 Partial Content\r\nContent-Length: 5\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}", OFFSET+3),
            format!("206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}\r\nContent-Encoding: gzip", OFFSET+3),
            format!("404 Missing\r\nContent-Length: {SIZE}"),
            format!("503 Unavailable\r\nContent-Length: {SIZE}"),
            format!("301 Redirect\r\nContent-Length: {SIZE}\r\nLocation: /must-not-follow"),
        ] {
            let listener = listener();
            let store = store(&listener);
            let (done, released) = std::sync::mpsc::channel();
            let server = thread::spawn(move || {
                let mut client = BufReader::new(accept(&listener));
                request(&mut client, OFFSET);
                write!(client.get_mut(), "HTTP/1.1 {response}\r\nConnection: close\r\n\r\n").unwrap();
                // Withhold the entire declared body. A bounded adapter must
                // reject solely from status/headers, never aggregate it.
                released.recv_timeout(Duration::from_secs(5)).unwrap();
                thread::sleep(Duration::from_millis(100));
                assert_eq!(listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
            });
            runtime().block_on(async {
                let reader = reader(&store).await;
                let mut output = [0x55u8; 4];
                let result = tokio::time::timeout(Duration::from_secs(3), reader.read(OFFSET, &mut output)).await;
                assert!(result.unwrap().is_err());
                assert_eq!(output, [0x55u8; 4]);
            });
            done.send(()).unwrap();
            server.join().unwrap();
        }
    }

    #[test]
    fn truncated_success_and_invalid_requested_range_fail_closed() {
        let listener = listener();
        let store = store(&listener);
        assert!(runtime().block_on(async {
            let reader = reader(&store).await;
            reader.read(SIZE - 1, &mut [0; 2]).await.is_err()
                && reader.read(0, &mut []).await.is_err()
                && reader
                    .read(0, &mut vec![0; MAX_RANGE_BYTES + 1])
                    .await
                    .is_err()
        }));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        let server = thread::spawn(move || {
            let mut client = BufReader::new(accept(&listener));
            request(&mut client, OFFSET);
            write!(client.get_mut(), "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}\r\nConnection: close\r\n\r\nxy", OFFSET+3).unwrap();
        });
        runtime().block_on(async {
            let reader = reader(&store).await;
            assert!(reader.read(OFFSET, &mut [0; 4]).await.is_err());
        });
        server.join().unwrap();
    }
}
