//! Shared C ABI panic containment and original diagnostic format.
macro_rules! ffi_guard {
    ($operation:literal, $failure_value:expr, $body:block) => {{
        match ::std::panic::catch_unwind(::std::panic::AssertUnwindSafe(|| $body)) {
            Ok(value) => value,
            Err(payload) => {
                $crate::ffi::set_last_error(&$crate::ffi::guard::panic_message($operation, payload));
                $failure_value
            }
        }
    }};
}

pub(crate) fn panic_message(operation: &str, payload: Box<dyn std::any::Any + Send>) -> String {
    let detail = if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_owned()
    };
    format!("Lance C FFI {operation} panicked: {detail}")
}
