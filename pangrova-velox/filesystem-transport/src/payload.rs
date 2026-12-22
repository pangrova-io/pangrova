//! Transfers the actual Native pool allocation, not a reservation for an unrelated Rust Vec.
use std::ffi::c_void;
use std::ptr::NonNull;

/// The owner must remain valid until release is called, possibly on a Tokio thread.
/// release must be noexcept, free the exact allocation, and destroy the retained pool owner.
#[repr(C)]
pub struct NativePayload {
    pub data: *mut u8,
    pub len: usize,
    pub owner: *mut c_void,
    pub release: Option<unsafe extern "C" fn(*mut c_void)>,
}

pub struct OwnedPayload {
    data: NonNull<u8>,
    len: usize,
    owner: NonNull<c_void>,
    release: unsafe extern "C" fn(*mut c_void),
}

// The C++ allocation/pool owner is explicitly cross-thread; no other code may mutate it after
// transfer. Bytes pins this owner and calls AsRef once before exposing immutable clones.
unsafe impl Send for OwnedPayload {}

impl OwnedPayload {
    /// Ownership transfers on entry when the release/owner pair is valid, including validation
    /// errors. Malformed owner/release pairs cannot be safely recovered and remain the caller's.
    pub unsafe fn take(value: NativePayload) -> Result<Self, String> {
        let release = value.release.ok_or("Physical payload requires a Native allocation release callback")?;
        let owner = NonNull::new(value.owner).ok_or("Physical payload requires its Native pool owner")?;
        let data = match NonNull::new(value.data) {
            Some(data) if value.len > 0 && value.len <= isize::MAX as usize => data,
            _ => {
                release(owner.as_ptr());
                return Err("Physical payload requires a nonempty bounded Native allocation".into());
            }
        };
        Ok(Self { data, len: value.len, owner, release })
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // Exclusively held before transfer to Bytes; C++ relinquishes all access on entry.
        unsafe { std::slice::from_raw_parts_mut(self.data.as_ptr(), self.len) }
    }

    pub fn into_bytes(self) -> bytes::Bytes { bytes::Bytes::from_owner(self) }

        pub fn into_tracked_bytes(self) -> (bytes::Bytes, std::sync::Arc<std::sync::atomic::AtomicBool>) {
        use std::sync::{Arc, atomic::AtomicBool};
        let released = Arc::new(AtomicBool::new(false));
        let bytes = bytes::Bytes::from_owner(TrackedPayload { inner: Some(self), released: released.clone() });
        (bytes, released)
    }
}

struct TrackedPayload {
    inner: Option<OwnedPayload>,
    released: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl AsRef<[u8]> for TrackedPayload {
    fn as_ref(&self) -> &[u8] { self.inner.as_ref().expect("live Native payload").as_ref() }
}

impl Drop for TrackedPayload {
    fn drop(&mut self) {
        // Observe the original allocation release, not merely the last Rust
        // request future or a presumed provider-body lifetime.
        drop(self.inner.take());
        self.released.store(true, std::sync::atomic::Ordering::Release);
    }
}

impl AsRef<[u8]> for OwnedPayload {
    fn as_ref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.data.as_ptr(), self.len) }
    }
}

impl Drop for OwnedPayload {
    fn drop(&mut self) { unsafe { (self.release)(self.owner.as_ptr()); } }
}
