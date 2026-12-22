//! Ordinary scoped immutable artifact transfer over the official S3 SDK.
//! This is an isolated positive loopback protocol fixture, not cloud qualification.
use super::*;
use crate::{
    canonical::pangrova::protocol::v2::{
        CatalogExecutionBinding, ObjectStoreExecutionBinding, S3ExecutionSettings,
    },
    modern_storage_ffi::{lance_ffi_buffer_free, lance_ffi_storage_close, lance_ffi_storage_open},
};
use prost::Message;
use std::{
    ffi::{c_void, CString},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, atomic::{AtomicUsize, Ordering}},
    thread,
    time::{Duration, Instant},
};

struct StorageOwner(*mut LanceCStorage);
impl Drop for StorageOwner {
    fn drop(&mut self) {
        unsafe { lance_ffi_storage_close(self.0); }
    }
}

fn fixture_binding(listener: &TcpListener) -> Vec<u8> {
    ObjectStoreExecutionBinding {
        catalog: Some(CatalogExecutionBinding {
            catalog_name: "lake".into(), connector_provider: "lance".into(),
            catalog_incarnation_id: "fixture".into(), catalog_revision: 1,
            ..Default::default()
        }),
        tenant_id: "tenant".into(),
        warehouse_uri: "s3://test-bucket/warehouse".into(),
        s3: Some(S3ExecutionSettings {
            endpoint: format!("http://{}", listener.local_addr().unwrap()),
            region: "test-region".into(), path_style_access: true, tls_enabled: false,
            access_key: "fixture-access".into(), secret_key: "fixture-secret".into(),
            security_token: String::new(),
        }),
        ..Default::default()
    }.encode_to_vec()
}

fn fixture_storage(listener: &TcpListener) -> StorageOwner {
    let wire = fixture_binding(listener);
    let owner = StorageOwner(unsafe { lance_ffi_storage_open(wire.as_ptr(), wire.len()) });
    assert!(!owner.0.is_null());
    owner
}

struct Allocation {
    bytes: Vec<u8>,
    releases: Arc<AtomicUsize>,
}
unsafe extern "C" fn release(owner: *mut c_void) {
    let owner = unsafe { Box::from_raw(owner.cast::<Allocation>()) };
    owner.releases.fetch_add(1, Ordering::AcqRel);
}

fn accept(listener: &TcpListener) -> TcpStream {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
                return stream;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("Ordinary provider fixture did not join: {error}"),
        }
    }
}

fn request(stream: &mut TcpStream) -> (String, Vec<u8>) {
    let mut reader = BufReader::new(stream);
    let mut header = String::new();
    loop {
        let mut line = String::new();
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" { break; }
        header.push_str(&line);
    }
    let length = header.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().unwrap())
    }).unwrap_or(0);
    let mut payload = vec![0; length];
    reader.read_exact(&mut payload).unwrap();
    (header, payload)
}

fn empty_buffer() -> LanceCBuffer {
    LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 }
}

fn artifact_server(listener: TcpListener, ranges: Vec<(usize, usize)>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut first = accept(&listener);
        let (header, payload) = request(&mut first);
        assert!(header.starts_with("PUT /test-bucket/warehouse/dataset/object HTTP/1.1"));
        assert!(header.to_ascii_lowercase().contains("if-none-match: *"));
        assert_eq!(payload, b"abcd");
        write!(first, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"etag\"\r\nx-amz-version-id: ack-version\r\nConnection: close\r\n\r\n").unwrap();
        drop(first);
        for (offset, count) in ranges {
            let mut next = accept(&listener);
            let (header, _) = request(&mut next);
            assert!(header.starts_with("GET /test-bucket/warehouse/dataset/object?"));
            assert!(header.contains("versionId=ack-version"));
            let last = offset + count - 1;
            assert!(header.to_ascii_lowercase().contains(&format!("range: bytes={offset}-{last}")));
            write!(next, "HTTP/1.1 206 Partial Content\r\nContent-Length: {count}\r\nContent-Range: bytes {offset}-{last}/4\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"etag\"\r\nx-amz-version-id: ack-version\r\nConnection: close\r\n\r\n").unwrap();
            next.write_all(&payload[offset..offset + count]).unwrap();
        }
    })

}

#[test]
fn modern_sdk_preserves_original_conditional_create_and_versioned_range() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let storage = fixture_storage(&listener);
    let server = artifact_server(listener, vec![(1, 2)]);
    let uri = CString::new("s3://test-bucket/warehouse/dataset/object").unwrap();
    let releases = Arc::new(AtomicUsize::new(0));
    let mut allocation = Box::new(Allocation { bytes: b"abcd".to_vec(), releases: releases.clone() });
    let digest = Sha256::digest(&allocation.bytes);
    let payload = NativePayload {
        data: allocation.bytes.as_mut_ptr(), len: allocation.bytes.len(),
        owner: Box::into_raw(allocation).cast(), release: Some(release),
    };
    let mut receipt = empty_buffer();
    assert_eq!(unsafe { lance_ffi_artifact_put_versioned(storage.0, uri.as_ptr(),
        digest.as_ptr(), payload, &mut receipt) }, 0);
    assert_eq!(releases.load(Ordering::Acquire), 1);
    assert!(!receipt.data.is_null());
    let version = CString::new(unsafe { slice::from_raw_parts(receipt.data, receipt.len) }).unwrap();
    assert_eq!(version.to_bytes(), b"ack-version");
    unsafe { lance_ffi_buffer_free(receipt); }

    let mut range = empty_buffer();
    assert_eq!(unsafe { lance_ffi_artifact_read_version_range(storage.0, uri.as_ptr(), version.as_ptr(),
        4, 1, 2, &mut range) }, 0);
    assert_eq!(range.len, 2);
    assert_eq!(unsafe { slice::from_raw_parts(range.data, range.len) }, b"bc");
    unsafe { lance_ffi_buffer_free(range); }
    server.join().unwrap();
}

#[test]
fn shared_filesystem_abi_put_and_read_preserve_actual_provider_receipt() {
    use pangrova_native_filesystem::ffi::*;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let wire = fixture_binding(&listener);
    let storage = unsafe { pangrova_native_filesystem::ffi::pangrova_fs_s3_open(wire.as_ptr(), wire.len()) };
    assert!(!storage.is_null());
    let server = artifact_server(listener, vec![(0, 2), (2, 2)]);
    let uri = CString::new("s3://test-bucket/warehouse/dataset/object").unwrap();
    let releases = Arc::new(AtomicUsize::new(0));
    let mut allocation = Box::new(Allocation { bytes: b"abcd".to_vec(), releases: releases.clone() });
    let digest = Sha256::digest(&allocation.bytes);
    let payload = NativePayload {
        data: allocation.bytes.as_mut_ptr(), len: allocation.bytes.len(),
        owner: Box::into_raw(allocation).cast(), release: Some(release),
    };
    let mut receipt = PangrovaFsBuffer::empty();
    unsafe {
        assert_eq!(pangrova_fs_artifact_put_versioned(storage, uri.as_ptr(),
            digest.as_ptr(), payload, &mut receipt), 0);
    }
    assert_eq!(releases.load(Ordering::Acquire), 1);
    let version = CString::new(unsafe { slice::from_raw_parts(receipt.data, receipt.len) }).unwrap();
    assert_eq!(version.to_bytes(), b"ack-version");
    unsafe { pangrova_fs_buffer_free(receipt); }
    // The immutable reader owns the original provider session/runtime after
    // the write owner closes. Read two exact ranges into the same caller buffer.
    let reader = unsafe { pangrova_fs_artifact_version_reader_open(storage, uri.as_ptr(),
        version.as_ptr(), 4) };
    assert!(!reader.is_null());
    unsafe { pangrova_fs_s3_close(storage); }
    let mut scratch = [0u8; 2];
    unsafe {
        assert_eq!(pangrova_fs_version_reader_read(reader, 0, scratch.as_mut_ptr(), scratch.len(), 3000), 0);
        assert_eq!(&scratch, b"ab");
        assert_eq!(pangrova_fs_version_reader_read(reader, 2, scratch.as_mut_ptr(), scratch.len(), 3000), 0);
        assert_eq!(&scratch, b"cd");
        pangrova_fs_version_reader_close(reader);
    }
    server.join().unwrap();
}

#[test]
fn modern_scoped_s3_ordinary_auxiliary_range_uses_existing_owner() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    use pangrova_native_filesystem::ffi::*;
    let wire = fixture_binding(&listener);
    let server = thread::spawn(move || {
        let mut first = accept(&listener);
        let (header, _) = request(&mut first);
        assert!(header.starts_with("HEAD /test-bucket/warehouse/dataset/auxiliary HTTP/1.1"));
        write!(first, "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"etag\"\r\nConnection: close\r\n\r\n").unwrap();
        drop(first);
        let mut second = accept(&listener);
        let (header, _) = request(&mut second);
        assert!(header.starts_with("GET /test-bucket/warehouse/dataset/auxiliary HTTP/1.1"));
        assert!(header.to_ascii_lowercase().contains("range: bytes=1-2"));
        assert!(header.to_ascii_lowercase().contains("if-match: \"etag\""));
        write!(second, "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 1-2/4\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"etag\"\r\nConnection: close\r\n\r\nbc").unwrap();
        drop(second);
        let mut stale = accept(&listener);
        let (header, _) = request(&mut stale);
        assert!(header.to_ascii_lowercase().contains("if-match: \"etag\""));
        write!(stale, "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 1-2/4\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"new\"\r\nConnection: close\r\n\r\nxx").unwrap();
    });
    let uri = CString::new("s3://test-bucket/warehouse/dataset/auxiliary").unwrap();
    unsafe {
        let reader = pangrova_fs_ordinary_reader_open(wire.as_ptr(), wire.len(), uri.as_ptr(), 5000);
        assert!(!reader.is_null());
        let mut range = [0u8; 2];
        let mut read = || pangrova_fs_ordinary_reader_read(reader, 1, range.as_mut_ptr(), range.len(), 5000);
        assert_eq!(read(), 0);
        assert_eq!(read(), -1);
        assert_eq!(&range, b"bc");
        pangrova_fs_ordinary_reader_close(reader);
    }
    server.join().unwrap();
}
