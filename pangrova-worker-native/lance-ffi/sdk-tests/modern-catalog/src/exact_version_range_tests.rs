//! Real official 0.14 S3 signer, one-attempt HTTP transport and original
//! logical object range. The local provider fixture emits positive actual
//! HEAD metadata and four bounded bytes at an offset beyond 8 GiB.
use super::*;
use object_store::{aws::AmazonS3Builder, RetryConfig};
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Instant,
};

pub(crate) const SIZE: u64 = 100 * 1024 * 1024 * 1024;
pub(crate) const OFFSET: u64 = 8 * 1024 * 1024 * 1024 + 13;
pub(crate) const VERSION: &str = "ordinary-historical-7";

fn accept(listener: &TcpListener) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
                return stream;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
                && Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
            Err(error) => panic!("Expected normal original range request: {error}"),
        }
    }
}

fn request(reader: &mut BufReader<TcpStream>) -> String {
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" { break; }
        headers.push_str(&line);
        assert!(headers.len() <= 65_536);
    }
    let lower = headers.to_ascii_lowercase();
    assert!(lower.contains("authorization: aws4-hmac-sha256 credential=fixture-access/"));
    assert!(lower.contains("/us-east-1/s3/aws4_request"));
    assert!(lower.contains("x-amz-security-token: fixture-session\r\n"));
    assert!(lower.contains("accept-encoding: identity\r\n"));
    headers
}

pub(crate) fn historical_fixture(exercise: impl FnOnce(&str)) {
    historical_fixture_for_key("warehouse/file.lance", exercise);
}

pub(crate) fn historical_fixture_for_key(key: &'static str, exercise: impl FnOnce(&str)) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let mut head = BufReader::new(accept(&listener));
        let headers = request(&mut head);
        assert!(headers.starts_with(&format!("HEAD /bucket/{key}?versionId={VERSION} HTTP/1.1")));
        assert!(!headers.to_ascii_lowercase().contains("\r\nrange:"));
        write!(head.get_mut(), "HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nx-amz-version-id: {VERSION}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"original-etag\"\r\nConnection: close\r\n\r\n").unwrap();
        drop(head);
        let mut get = BufReader::new(accept(&listener));
        let headers = request(&mut get);
        assert!(headers.starts_with(&format!("GET /bucket/{key}?versionId={VERSION} HTTP/1.1")));
        assert!(headers.to_ascii_lowercase().contains(&format!("range: bytes={OFFSET}-{}\r\n", OFFSET+3)));
        write!(get.get_mut(), "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {VERSION}\r\nConnection: close\r\n\r\nold!", OFFSET+3).unwrap();
    });
    exercise(&endpoint);
    server.join().unwrap();
}

#[test]
fn released_modern_sdk_reads_actual_original_stat_and_large_bounded_range() {
    historical_fixture(|endpoint| {
        let store = AmazonS3Builder::new()
            .with_bucket_name("bucket").with_region("us-east-1")
            .with_endpoint(endpoint).with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_access_key_id("fixture-access").with_secret_access_key("fixture-secret")
            .with_token("fixture-session")
            .with_retry(RetryConfig { max_retries: 0, ..Default::default() })
            .build().unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(async {
            let reader = ExactVersionReader::s3(&store, &Path::parse("warehouse/file.lance").unwrap(),
                "us-east-1", VERSION, SIZE).await.unwrap();
            let actual = reader.stat(Duration::from_secs(3)).await.unwrap();
            assert_eq!(actual.version, VERSION);
            assert_eq!(actual.size, SIZE);
            assert_eq!(actual.last_modified_seconds, 1445412480);
            assert_eq!(actual.etag.as_deref(), Some("\"original-etag\""));
            let mut output = [0u8; 4];
            reader.read(OFFSET, &mut output).await.unwrap();
            assert_eq!(output, *b"old!");
        });
    });
}

#[test]
fn shared_filesystem_c_abi_reads_actual_original_from_retained_runtime() {
    use pangrova_native_filesystem::ffi::*;
    historical_fixture(|endpoint| {
        let store = AmazonS3Builder::new()
            .with_bucket_name("bucket").with_region("us-east-1")
            .with_endpoint(endpoint).with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_access_key_id("fixture-access").with_secret_access_key("fixture-secret")
            .with_token("fixture-session")
            .with_retry(RetryConfig { max_retries: 0, ..Default::default() })
            .build().unwrap();
        assert_eq!(pangrova_fs_abi_version(), 2);
        assert_eq!(pangrova_fs_runtime_init(), 0);
        let runtime = pangrova_native_filesystem::runtime().unwrap();
        let reader = runtime.block_on(ExactVersionReader::s3(
            &store, &Path::parse("warehouse/file.lance").unwrap(), "us-east-1", VERSION, SIZE)).unwrap();
        let reader = Box::into_raw(Box::new(PangrovaFsVersionReader::from_exact(reader, runtime)));
        // The exact reader retains its actual runtime until the joined close.
        pangrova_fs_runtime_shutdown();
        let mut stat = PangrovaFsObjectStat::default();
        let mut output = [0u8; 4];
        unsafe {
            assert_eq!(pangrova_fs_version_reader_stat(reader, 3000, &mut stat), 0);
            assert_eq!(pangrova_fs_version_reader_read(reader, OFFSET, output.as_mut_ptr(), output.len(), 3000), 0);
            pangrova_fs_version_reader_close(reader);
        }
        assert_eq!(stat.size, SIZE);
        assert_eq!(stat.last_modified_seconds, 1445412480);
        assert_eq!(&stat.version[..stat.version_len as usize], VERSION.as_bytes());
        assert_eq!(&stat.etag[..stat.etag_len as usize], b"\"original-etag\"");
        assert_eq!(output, *b"old!");
    });
}


#[test]
fn ordinary_and_retained_publication_sources_use_one_neutral_filesystem_open() {
    use crate::canonical::pangrova::protocol::v2::{
        CatalogExecutionBinding, Checksum, ObjectStoreExecutionBinding, S3ExecutionSettings,
        checksum::Algorithm,
    };
    use crate::filesystem_source_ffi::pangrova_fs_source_version_reader_open;
    use pangrova_native_filesystem::ffi::*;
    use prost::Message;
    use sha2::{Digest, Sha256};
    use std::{ffi::CString, ptr};

    // Each independent local provider fixture records the actual pinned original
    // HEAD and bounded GET at >8 GiB, not a synthetic successful SDK callback.
    for (profile, connector, profile_name, root, key, table_root) in [
        (0u32, "iceberg", "ordinary-source-file-v1", "warehouse", "warehouse/file.lance", None),
        (1u32, "iceberg", "iceberg-warehouse", "warehouse/table", "warehouse/table/file.lance", Some("s3://bucket/warehouse/table")),
        (2u32, "paimon", "paimon-retained-source-v1", "warehouse/table", "warehouse/table/file.lance", Some("s3://bucket/warehouse/table")),
    ] {
        // Independently read via the temporary old wrapper and its new exact
        // neutral counterpart. Both must return the same actual original bytes/stat.
        for neutral in [false, true] {
            historical_fixture_for_key(key, |endpoint| {
                let catalog = CatalogExecutionBinding {
                    catalog_name: "lake".into(), connector_provider: connector.into(),
                    catalog_incarnation_id: "fixture-incarnation".into(), catalog_revision: 7,
                    configuration_fingerprint: Some(Checksum { algorithm: Algorithm::Sha256 as i32,
                        digest: vec![42; 32] }),
                    ..Default::default()
                };
                let catalog_bytes = catalog.encode_to_vec();
                let binding = ObjectStoreExecutionBinding {
                    catalog: Some(catalog), tenant_id: "tenant-a".into(),
                    warehouse_uri: "s3://bucket/warehouse".into(),
                    s3: Some(S3ExecutionSettings { endpoint: endpoint.into(), region: "us-east-1".into(),
                        path_style_access: true, tls_enabled: false, access_key: "fixture-access".into(),
                        secret_key: "fixture-secret".into(), security_token: "fixture-session".into(),
                        ..Default::default() }), oss: None,
                    ..Default::default()
                }.encode_to_vec();
                let mut digest = Sha256::new();
                for value in ["pangrova-object-route-v1", profile_name, "S3", "bucket", root,
                    endpoint, "us-east-1", root, "true", "", ""] {
                    digest.update((value.len() as u32).to_be_bytes());
                    digest.update(value.as_bytes());
                }
                let scope = digest.finalize();
                let uri = CString::new(format!("s3://bucket/{key}")).unwrap();
                let version = CString::new(VERSION).unwrap();
                let tenant = CString::new("tenant-a").unwrap();
                let table = table_root.map(|value| CString::new(value).unwrap());
                let table_ptr = table.as_ref().map_or(ptr::null(), |value| value.as_ptr());
                let mut stat = PangrovaFsObjectStat::default();
                let mut output = [0u8; 4];
                unsafe {
                    let reader = if neutral {
                        pangrova_fs_source_version_reader_open(binding.as_ptr(), binding.len(), uri.as_ptr(),
                            version.as_ptr(), SIZE, scope.as_ptr(), catalog_bytes.as_ptr(), catalog_bytes.len(),
                            tenant.as_ptr(), profile, table_ptr)
                    } else {
                        use crate::{modern_storage_ffi::{lance_ffi_storage_open, lance_ffi_storage_close}, source_version_ffi::*};
                        let owner = lance_ffi_storage_open(binding.as_ptr(), binding.len());
                        assert!(!owner.is_null());
                        let reader = match profile {
                            0 => lance_ffi_source_version_reader_open(owner, uri.as_ptr(), version.as_ptr(), SIZE,
                                scope.as_ptr(), catalog_bytes.as_ptr(), catalog_bytes.len(), tenant.as_ptr()),
                            1 => lance_ffi_iceberg_source_version_reader_open(owner, uri.as_ptr(), version.as_ptr(), SIZE,
                                scope.as_ptr(), catalog_bytes.as_ptr(), catalog_bytes.len(), tenant.as_ptr(), table_ptr),
                            _ => lance_ffi_paimon_source_version_reader_open(owner, uri.as_ptr(), version.as_ptr(), SIZE,
                                scope.as_ptr(), catalog_bytes.as_ptr(), catalog_bytes.len(), tenant.as_ptr(), table_ptr),
                        };
                        // As before, the exact reader owns its provider/runtime; the SDK handle may close.
                        lance_ffi_storage_close(owner);
                        reader
                    };
                    assert!(!reader.is_null());
                    assert_eq!(pangrova_fs_version_reader_stat(reader, 3000, &mut stat), 0);
                    assert_eq!(pangrova_fs_version_reader_read(reader, OFFSET, output.as_mut_ptr(), output.len(), 3000), 0);
                    pangrova_fs_version_reader_close(reader);
                }
                assert_eq!(stat.size, SIZE);
                assert_eq!(stat.last_modified_seconds, 1445412480);
                assert_eq!(&stat.version[..stat.version_len as usize], VERSION.as_bytes());
                assert_eq!(&stat.etag[..stat.etag_len as usize], b"\"original-etag\"");
                assert_eq!(output, *b"old!");
            });
        }
    }
}

/// Both original members must reuse the same live HTTP/1.1 connection from
/// one admitted official SDK session. No latest GET or fixture-side retries.
pub(crate) fn pooled_historical_fixture(exercise: impl FnOnce(&str)) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let mut transport = BufReader::new(accept(&listener));
        for (key, version, payload) in [
            ("file.lance", VERSION, "old!"),
            ("second.lance", "ordinary-historical-8", "new!"),
        ] {
            let head = request(&mut transport);
            assert!(head.starts_with(&format!("HEAD /bucket/warehouse/{key}?versionId={version} HTTP/1.1")));
            assert!(!head.to_ascii_lowercase().contains("\r\nrange:"));
            write!(transport.get_mut(), "HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nx-amz-version-id: {version}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"original-etag\"\r\nConnection: keep-alive\r\n\r\n").unwrap();
            transport.get_mut().flush().unwrap();
            let get = request(&mut transport);
            assert!(get.starts_with(&format!("GET /bucket/warehouse/{key}?versionId={version} HTTP/1.1")));
            assert!(get.to_ascii_lowercase().contains(&format!("range: bytes={OFFSET}-{}\r\n", OFFSET+3)));
            write!(transport.get_mut(), "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes {OFFSET}-{}/{SIZE}\r\nx-amz-version-id: {version}\r\nConnection: keep-alive\r\n\r\n{payload}", OFFSET+3).unwrap();
            transport.get_mut().flush().unwrap();
        }
    });
    exercise(&endpoint);
    server.join().unwrap();
}
