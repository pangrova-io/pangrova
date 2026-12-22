//! Exact reserved-object cleanup on the one modern SDK graph. Deletes only an
//! exact bounded authority reservation; it never discovers storage objects.
use std::time::Duration;

use object_store::{aws::AmazonS3, client::HttpClient, path::Path};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::canonical::pangrova::protocol::v2 as wire;
use crate::storage::exact_version_range::ExactVersionReader;
use crate::table::managed_reference::remaining_commit_time;
use crate::ffi::dataset_writer::object_path;
use crate::write::preparation::proof;
use crate::ffi::reader::ffi;
use crate::ffi::storage::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage};
use crate::storage::execution_context::StorageContext;

/// One admitted scoped S3 route plus its official single-attempt client.
pub(crate) struct ScopedS3 {
    store: AmazonS3,
    client: HttpClient,
    base: Path,
    region: String,
    tls: bool,
}

impl ScopedS3 {
    pub(crate) fn from_storage(storage: &StorageContext, dataset_uri: &str) -> Result<Self, String> {
        let (store, client, base) = storage.artifact_transport(dataset_uri)?;
        let region = storage
            .options_value("aws_region")
            .ok_or("Missing exact S3 region")?;
        let tls = storage.options_value("aws_allow_http").as_deref() != Some("true");
        Ok(Self {
            store,
            client,
            base,
            region,
            tls,
        })
    }
}

pub(crate) async fn cleanup_objects(
    access: &ScopedS3,
    request: wire::CleanupSourceObjectsRequest,
) -> Result<wire::CleanupSourceObjectsResult, String> {
    if request.encoded_len() > 8 * 1024 * 1024
        || request.objects.is_empty()
        || request.objects.len() > 512
        || request.execution_id.is_empty()
        || request.control_epoch == 0
        || request.cleanup_id.len() != 32
        || request.commit_fingerprint.len() != 64
        || !request
            .cleanup_id
            .bytes()
            .chain(request.commit_fingerprint.bytes())
            .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
    {
        return Err("Incomplete authoritative cleanup reservation".into());
    }
    if !request.exact_revision_scope_sha256.is_empty()
        || !request.exact_revisions.is_empty()
        || request.exact_receipt_sha256.is_some()
        || request.objects.iter().any(|object| object.exact_revision.is_some())
    {
        return Err("Typed winner cleanup must use the shared filesystem exact reclaim route".into());
    }
    let owner = request
        .execution_owner
        .as_ref()
        .ok_or("Missing cleanup owner")?;
    if owner.owner_id.is_empty()
        || owner.owner_incarnation.is_empty()
        || owner.fencing_token == 0
    {
        return Err("Incomplete cleanup execution owner".into());
    }
    let security = request
        .security
        .as_ref()
        .ok_or("Missing cleanup security")?;
    if security.tenant_id.is_empty() || security.principal.is_empty() {
        return Err("Missing cleanup identity".into());
    }
    let mut digest = Sha256::new();
    let mut previous = "";
    for object in &request.objects {
        if object.relative_path.as_str() <= previous {
            return Err("Cleanup objects are unordered".into());
        }
        proof(object, &mut digest)?;
        previous = &object.relative_path;
    }
    let expected = request
        .objects_sha256
        .as_ref()
        .ok_or("Missing cleanup SHA-256")?;
    if expected.algorithm != wire::checksum::Algorithm::Sha256 as i32
        || expected.digest != digest.finalize().to_vec()
    {
        return Err("Cleanup object proof differs from the authority reservation".into());
    }
    if request
        .objects
        .iter()
        .any(|object| object.s3_version_id.is_empty())
    {
        return Err("Object cleanup lacks a write-time storage generation".into());
    }
    for object in &request.objects {
        let path = object_path(&access.base, &object.relative_path)?;
        let reader = ExactVersionReader::in_session(
            &access.store,
            &access.client,
            &path,
            &access.region,
            &object.s3_version_id,
            object.size_bytes,
            access.tls,
        )
        .await?;
        match reader.head_status().await? {
            404 => continue,
            200 => {
                // The existing stat contract proves the winning version and size.
                reader
                    .stat(Duration::from_secs(30))
                    .await
                    .map_err(|_| "Exact S3 HEAD differs from the winning version and size".to_owned())?;
                reader.delete_version().await?;
                if reader.head_status().await? != 404 {
                    return Err("The original S3 version remains after deletion".into());
                }
            }
            _ => return Err("Exact S3 HEAD unconfirmed".into()),
        }
    }
    Ok(wire::CleanupSourceObjectsResult {
        cleanup_id: request.cleanup_id,
        objects_sha256: request.objects_sha256,
        deleted_count: request.objects.len() as u32,
        sdk_joined: true,
        exact_receipt_sha256: None,
        exact_absences: Vec::new(),
        exact_absence_sha256: None,
    })
}

/// Actual joined deletion of the exact catalog-reserved object page.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_cleanup_objects(
    storage: *const LanceCStorage,
    request_bytes: *const u8,
    request_len: usize,
    out_result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if request_bytes.is_null()
            || request_len == 0
            || request_len > 8 * 1024 * 1024
            || out_result.is_null()
        {
            return Err("Canonical bounded cleanup request and output are required".to_owned());
        }
        unsafe {
            *out_result = LanceCBuffer {
                data: std::ptr::null_mut(),
                len: 0,
                capacity: 0,
            };
        }
        let bytes = unsafe { std::slice::from_raw_parts(request_bytes, request_len) };
        let request = wire::CleanupSourceObjectsRequest::decode(bytes)
            .ok()
            .filter(|value| value.encode_to_vec() == bytes)
            .ok_or("Cleanup request is not canonical protobuf")?;
        remaining_commit_time(request.deadline_epoch_ms)?;
        let security = request
            .security
            .as_ref()
            .ok_or("Missing cleanup security")?;
        let tenant = security.tenant_id.clone();
        let catalog = request
            .catalog
            .as_ref()
            .ok_or("Missing cleanup catalog")?
            .clone();
        let uri = request.dataset_uri.clone();
        let scoped = scoped_storage(storage, &uri, Some(&tenant))?;
        scoped.require_binding(&catalog, &tenant)?;
        scoped.require_uri(&uri, Some(&tenant))?;
        let access = ScopedS3::from_storage(&scoped, &uri)?;
        let runtime = crate::ffi::reader::runtime()?;
        let result = runtime.block_on(cleanup_objects(&access, request))?;
        unsafe { *out_result = into_c_buffer(result.encode_to_vec()) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reservation(objects: Vec<wire::PreparedSourceObject>) -> wire::CleanupSourceObjectsRequest {
        let mut digest = Sha256::new();
        for object in &objects {
            proof(object, &mut digest).expect("proof");
        }
        wire::CleanupSourceObjectsRequest {
            execution_id: "query-1".into(),
            control_epoch: 1,
            cleanup_id: "c".repeat(32),
            commit_fingerprint: "a".repeat(64),
            execution_owner: Some(wire::ExecutionOwnerIdentity {
                owner_id: "owner".into(),
                owner_incarnation: "incarnation".into(),
                fencing_token: 1,
            }),
            security: Some(wire::SecurityContext {
                tenant_id: "tenant".into(),
                principal: "principal".into(),
                ..Default::default()
            }),
            catalog: Some(wire::CatalogExecutionBinding::default()),
            dataset_uri: "s3://warehouse/table.lance".into(),
            objects_sha256: Some(wire::Checksum {
                algorithm: wire::checksum::Algorithm::Sha256 as i32,
                digest: digest.finalize().to_vec(),
            }),
            objects,
            ..Default::default()
        }
    }

    fn object(relative_path: &str, version: &str) -> wire::PreparedSourceObject {
        wire::PreparedSourceObject {
            relative_path: relative_path.into(),
            size_bytes: 23,
            purpose: wire::SourceObjectPurpose::WinnerSidecar as i32,
            s3_version_id: version.into(),
            exact_revision: None,
        }
    }

    fn access() -> ScopedS3 {
        ScopedS3 {
            store: object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("warehouse")
                .with_region("us-east-1")
                .with_access_key_id("key")
                .with_secret_access_key("secret")
                .with_endpoint("http://127.0.0.1:1")
                .with_allow_http(true)
                .build()
                .expect("scoped store"),
            client: HttpClient::new(
                crate::storage::exact_s3_transport::client(
                    &url::Url::parse("http://127.0.0.1:1").expect("origin"),
                )
                .expect("client"),
            ),
            base: Path::from("warehouse/table.lance"),
            region: "us-east-1".into(),
            tls: false,
        }
    }

    #[test]
    fn typed_winner_and_unordered_reservations_are_refused_before_any_request() {
        let runtime = crate::ffi::reader::runtime().expect("runtime");
        let mut typed = reservation(vec![object("attempt-1/sidecar.pb", "v1")]);
        typed.exact_revision_scope_sha256 = vec![7_u8; 32];
        assert!(runtime.block_on(cleanup_objects(&access(), typed)).is_err());

        let unordered = reservation(vec![
            object("attempt-2/sidecar.pb", "v1"),
            object("attempt-1/sidecar.pb", "v2"),
        ]);
        assert!(runtime.block_on(cleanup_objects(&access(), unordered)).is_err());

        let missing_version = reservation(vec![object("attempt-1/sidecar.pb", "")]);
        assert!(runtime
            .block_on(cleanup_objects(&access(), missing_version))
            .is_err());
    }

    #[test]
    fn membership_proof_mismatch_is_refused_before_any_request() {
        let runtime = crate::ffi::reader::runtime().expect("runtime");
        let mut request = reservation(vec![object("attempt-1/sidecar.pb", "v1")]);
        request.objects_sha256 = Some(wire::Checksum {
            algorithm: wire::checksum::Algorithm::Sha256 as i32,
            digest: vec![0_u8; 32],
        });
        assert!(runtime.block_on(cleanup_objects(&access(), request)).is_err());
    }

    #[test]
    fn exact_cleanup_deletes_only_the_reserved_version_and_proves_absence() {
        use object_store::aws::AmazonS3Builder;
        use object_store::RetryConfig;
        use std::io::{BufRead, BufReader, Write};
        use std::net::{TcpListener, TcpStream};
        use std::thread;
        use std::time::Instant;

        const VERSION: &str = "winner-version-1";
        const SIZE: u64 = 23;
        const KEY: &str = "warehouse/table.lance/attempt-1/sidecar.pb";

        fn accept(listener: &TcpListener) -> TcpStream {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                        stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
                        return stream;
                    }
                    Err(error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("Expected normal cleanup request: {error}"),
                }
            }
        }

        fn headers(reader: &mut BufReader<TcpStream>) -> String {
            let mut captured = String::new();
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                captured.push_str(&line);
            }
            captured
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let present = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nx-amz-version-id: {VERSION}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"original-etag\"\r\nConnection: close\r\n\r\n"
            );
            // The reserved version is observed twice: presence, then the strict
            // version/size validation before any delete.
            for _ in 0..2 {
                let mut head = BufReader::new(accept(&listener));
                let request = headers(&mut head);
                assert!(
                    request.starts_with(&format!("HEAD /bucket/{KEY}?versionId={VERSION} HTTP/1.1")),
                    "unexpected HEAD: {request}"
                );
                write!(head.get_mut(), "{present}").unwrap();
                drop(head);
            }
            let mut delete = BufReader::new(accept(&listener));
            let request = headers(&mut delete);
            assert!(
                request.starts_with(&format!("DELETE /bucket/{KEY}?versionId={VERSION} HTTP/1.1")),
                "unexpected DELETE: {request}"
            );
            write!(delete.get_mut(), "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .unwrap();
            drop(delete);
            let mut absent = BufReader::new(accept(&listener));
            let request = headers(&mut absent);
            assert!(
                request.starts_with(&format!("HEAD /bucket/{KEY}?versionId={VERSION} HTTP/1.1")),
                "unexpected recheck: {request}"
            );
            write!(
                absent.get_mut(),
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
        });

        let store = AmazonS3Builder::new()
            .with_bucket_name("bucket")
            .with_region("us-east-1")
            .with_endpoint(&endpoint)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_access_key_id("fixture-access")
            .with_secret_access_key("fixture-secret")
            .with_token("fixture-session")
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .expect("scoped store");
        let client = HttpClient::new(
            crate::storage::exact_s3_transport::client(&url::Url::parse(&endpoint).expect("origin"))
                .expect("client"),
        );
        let access = ScopedS3 {
            store,
            client,
            base: Path::from("warehouse/table.lance"),
            region: "us-east-1".into(),
            tls: false,
        };
        let request = reservation(vec![wire::PreparedSourceObject {
            relative_path: "attempt-1/sidecar.pb".into(),
            size_bytes: SIZE,
            purpose: wire::SourceObjectPurpose::WinnerSidecar as i32,
            s3_version_id: VERSION.into(),
            exact_revision: None,
        }]);
        let runtime = crate::ffi::reader::runtime().expect("runtime");
        let result = runtime
            .block_on(cleanup_objects(&access, request))
            .expect("exact cleanup");
        assert!(result.sdk_joined);
        assert_eq!(result.deleted_count, 1);
        server.join().unwrap();
    }
}
