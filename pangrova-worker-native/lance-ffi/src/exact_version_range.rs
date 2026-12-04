//! Shared scoped exact-version range transport. The existing object_store
//! provider resolves the URL and signs requests; reqwest supplies explicit
//! one-attempt, bounded response policy. Never interprets OSS as S3.
use object_store::aws::{AmazonS3, AwsAuthorizer, AwsCredential};
use object_store::path::Path;
use reqwest::{header, Client};
use std::{sync::Arc, time::{Duration, Instant}};
use url::Url;

pub(crate) use crate::exact_range_policy::{
    ExactStatFailure, ExactVersionStat, MAX_RANGE_BYTES, MAX_STAT_ETAG_BYTES,
    MAX_STAT_VERSION_BYTES,
};
pub(crate) use crate::exact_s3_transport::require_s3_scope;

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
        let (url, credential) = crate::exact_s3_transport::route(store, path, version).await?;
        let client = crate::exact_s3_transport::client(&url)?;
        Ok(Self {
            client,
            url,
            credential,
            region: region.to_owned(),
            version: version.to_owned(),
            object_size,
        })
    }

    // Same original signed object/credential/route as range GET. A positive
    // HEAD is a distinct operation, never a current-version lookup or empty GET.
    pub(crate) async fn stat(&self, timeout: Duration) -> Result<ExactVersionStat, ExactStatFailure> {
        let timeout = timeout.min(Duration::from_secs(30));
        let start = Instant::now();
        if timeout.is_zero() {
            return Err(ExactStatFailure::Deadline);
        }
        let mut request = self.client
            .head(self.url.clone())
            .header(header::ACCEPT_ENCODING, "identity")
            .build()
            .map_err(|_| ExactStatFailure::Transport)?;
        AwsAuthorizer::new(&self.credential, "s3", &self.region).authorize(&mut request, None);
        let remaining = timeout.checked_sub(start.elapsed()).filter(|value| !value.is_zero())
            .ok_or(ExactStatFailure::Deadline)?;
        *request.timeout_mut() = Some(remaining);
        let response = self.client.execute(request).await.map_err(|failure| {
            if failure.is_timeout() { ExactStatFailure::Deadline } else { ExactStatFailure::Transport }
        })?;
        crate::exact_range_policy::require_stat(
            response.status(), response.headers(), &self.version, self.object_size,
        )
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
        crate::exact_range_policy::require_range(
            response.status(), response.headers(), offset, last, count,
            self.object_size, &self.version,
        )?;
        let mut read = 0;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "Scoped exact object response failed")?
        {
            crate::exact_range_policy::copy_chunk(destination, &mut read, &chunk)?;
        }
        crate::exact_range_policy::finish_range(count, read)
    }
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
    fn stat_request(client: &mut BufReader<TcpStream>) {
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            assert_ne!(client.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" { break; }
            headers.push_str(&line);
        }
        assert!(headers.starts_with(
            "HEAD /bucket/warehouse/file.parquet?versionId=old%2Bversion%2F%3D HTTP/1.1"
        ));
        let lower = headers.to_ascii_lowercase();
        assert!(lower.contains("accept-encoding: identity\r\n"));
        assert!(!lower.contains("\r\nrange:"));
        assert!(lower.contains("authorization: aws4-hmac-sha256 credential=fixture-access/"));
        assert!(lower.contains("/test-region/s3/aws4_request"));
        assert!(lower.contains("x-amz-security-token: fixture-session\r\n"));
        assert!(lower.lines().find(|line| line.starts_with("authorization: "))
            .unwrap().contains("signedheaders=accept-encoding;"));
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
    fn exact_stat_observes_original_large_object_and_reuses_same_reader_for_ranges() {
        let listener = listener();
        let store = store(&listener);
        let server = thread::spawn(move || {
            let mut head = BufReader::new(accept(&listener));
            stat_request(&mut head);
            write!(head.get_mut(), "HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nx-amz-version-id: {VERSION}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"original-etag\"\r\nConnection: close\r\n\r\n").unwrap();
            drop(head);
            let mut get = BufReader::new(accept(&listener));
            request(&mut get, OFFSET);
            write!(get.get_mut(), "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}\r\nConnection: close\r\n\r\nold!", OFFSET+3).unwrap();
        });
        runtime().block_on(async {
            let reader = reader(&store).await;
            let actual = reader.stat(Duration::from_secs(3)).await.unwrap();
            assert_eq!(actual.version, VERSION);
            assert_eq!(actual.size, SIZE);
            assert_eq!(actual.last_modified_seconds, 1445412480);
            assert_eq!(actual.etag.as_deref(), Some("\"original-etag\""));
            let mut output = [0; 4];
            reader.read(OFFSET, &mut output).await.unwrap();
            assert_eq!(output, *b"old!");
        });
        server.join().unwrap();
    }

    #[test]
    fn exact_stat_requires_positive_historical_version_size_and_actual_timestamp() {
        for (status, headers, expected) in [
            ("200 OK", format!("Content-Length: {SIZE}\r\nx-amz-version-id: newer\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT"), ExactStatFailure::Response),
            ("200 OK", format!("Content-Length: 4\r\nx-amz-version-id: {VERSION}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT"), ExactStatFailure::Response),
            ("200 OK", format!("Content-Length: {SIZE}\r\nx-amz-version-id: {VERSION}"), ExactStatFailure::Response),
            ("403 Forbidden", "Content-Length: 0".into(), ExactStatFailure::Authorization),
            ("404 Not Found", "Content-Length: 0".into(), ExactStatFailure::Response),
        ] {
            let listener = listener();
            let store = store(&listener);
            let server = thread::spawn(move || {
                let mut client = BufReader::new(accept(&listener));
                stat_request(&mut client);
                write!(client.get_mut(), "HTTP/1.1 {status}\r\n{headers}\r\nConnection: close\r\n\r\n").unwrap();
            });
            runtime().block_on(async {
                let reader = reader(&store).await;
                assert!(matches!(reader.stat(Duration::from_secs(3)).await, Err(failure) if failure == expected));
            });
            server.join().unwrap();
        }
    }

    #[test]
    fn exact_stat_uses_the_call_timeout_and_does_not_retry() {
        let listener = listener();
        let store = store(&listener);
        let server = thread::spawn(move || {
            let mut client = BufReader::new(accept(&listener));
            stat_request(&mut client);
            // Legitimate retained-object metadata response is delayed beyond
            // its admitted call deadline. Do not open a second connection.
            thread::sleep(Duration::from_millis(600));
            let _ = write!(client.get_mut(), "HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nx-amz-version-id: {VERSION}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\n");
            thread::sleep(Duration::from_millis(100));
            assert_eq!(listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        });
        runtime().block_on(async {
            let reader = reader(&store).await;
            assert!(matches!(reader.stat(Duration::from_millis(300)).await, Err(ExactStatFailure::Deadline)));
        });
        server.join().unwrap();
    }

    #[test]
    fn exact_stat_zero_size_and_optional_etag_are_real_metadata_not_empty_range() {
        let listener = listener();
        let store = store(&listener);
        let server = thread::spawn(move || {
            let mut client = BufReader::new(accept(&listener));
            stat_request(&mut client);
            write!(client.get_mut(), "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nx-amz-version-id: {VERSION}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\n").unwrap();
        });
        runtime().block_on(async {
            let reader = ExactVersionReader::s3(
                &store, &Path::parse("warehouse/file.parquet").unwrap(), "test-region", VERSION, 0
            ).await.unwrap();
            assert!(matches!(reader.stat(Duration::ZERO).await, Err(ExactStatFailure::Deadline)));
            let actual = reader.stat(Duration::from_secs(3)).await.unwrap();
            assert_eq!((actual.size, actual.version.as_str()), (0, VERSION));
            assert_eq!(actual.last_modified_seconds, 1445412480);
            assert!(actual.etag.is_none());
        });
        server.join().unwrap();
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
