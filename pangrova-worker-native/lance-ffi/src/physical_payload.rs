//! The common filesystem owns actual Native payloads until all consumers join.
pub(crate) use pangrova_native_filesystem::payload::{NativePayload, OwnedPayload};

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    // A real allocated buffer owner at the C contract boundary, not an allocator
    // reservation. Production owners are actual C++ task-pool allocations.
    struct BufferOwner { bytes: Vec<u8>, releases: Arc<AtomicUsize> }

    unsafe extern "C" fn release(owner: *mut c_void) {
        let owner = Box::from_raw(owner.cast::<BufferOwner>());
        owner.releases.fetch_add(1, Ordering::AcqRel);
        drop(owner);
    }

    fn payload() -> (NativePayload, Arc<AtomicUsize>) {
        let releases = Arc::new(AtomicUsize::new(0));
        let mut owner = Box::new(BufferOwner { bytes: vec![1, 2, 3, 4], releases: releases.clone() });
        let data = owner.bytes.as_mut_ptr();
        let len = owner.bytes.len();
        (NativePayload { data, len, owner: Box::into_raw(owner).cast(), release: Some(release) }, releases)
    }

    #[test]
    fn actual_buffer_is_shared_until_the_last_cross_thread_body_clone_is_dropped() {
        let (payload, releases) = payload();
        let pointer = payload.data;
        let mut owned = unsafe { OwnedPayload::take(payload) }.unwrap();
        owned.as_mut_slice()[1] = 9;
        let bytes = owned.into_bytes();
        assert_eq!(bytes.as_ptr(), pointer.cast_const());
        assert_eq!(bytes.as_ref(), &[1, 9, 3, 4]);
        let clone = bytes.clone();
        drop(bytes);
        assert_eq!(releases.load(Ordering::Acquire), 0);
        std::thread::spawn(move || {
            assert_eq!(clone.as_ref(), &[1, 9, 3, 4]);
            drop(clone);
        }).join().unwrap();
        assert_eq!(releases.load(Ordering::Acquire), 1);
    }

    #[test]
    fn invalid_data_or_length_with_a_valid_owner_releases_exactly_once() {
        for invalid_length in [0, usize::MAX] {
            let (mut payload, releases) = payload();
            payload.len = invalid_length;
            assert!(unsafe { OwnedPayload::take(payload) }.is_err());
            assert_eq!(releases.load(Ordering::Acquire), 1);
        }
        let (mut payload, releases) = payload();
        payload.data = std::ptr::null_mut();
        assert!(unsafe { OwnedPayload::take(payload) }.is_err());
        assert_eq!(releases.load(Ordering::Acquire), 1);
    }

    #[test]
    fn unpublished_owned_payload_releases_its_actual_buffer() {
        let (payload, releases) = payload();
        let owned = unsafe { OwnedPayload::take(payload) }.unwrap();
        assert_eq!(releases.load(Ordering::Acquire), 0);
        drop(owned);
        assert_eq!(releases.load(Ordering::Acquire), 1);
    }
}
