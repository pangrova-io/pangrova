//! Bounded, secret-free structured JSON lifecycle events on stderr.
use std::io::{self, Write};

pub fn emit(event: &str, mode: &str, group_hex: &str, result: &str, error_class: Option<&str>, applied_index: Option<u64>) {
    let mut record = serde_json::json!({
        "event": event,
        "component": "meta-server",
        "version": env!("CARGO_PKG_VERSION"),
        "mode": mode,
        "group_id_hex": group_hex,
        "result": result,
    });
    if let Some(class) = error_class {
        record["error_class"] = serde_json::json!(class);
    }
    if let Some(index) = applied_index {
        record["applied_index"] = serde_json::json!(index);
    }
    // Never panic during shutdown if a supervisor closes the stderr pipe.
    let _ = writeln!(io::stderr(), "{record}");
}

pub fn error_class(error: &io::Error) -> &'static str {
    match error.kind() {
        io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => "invalid_input",
        io::ErrorKind::PermissionDenied => "permission_denied",
        io::ErrorKind::TimedOut => "deadline_exceeded",
        io::ErrorKind::WouldBlock => "unavailable",
        io::ErrorKind::AddrInUse | io::ErrorKind::AddrNotAvailable => "network_bind",
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => "capacity_exhausted",
        _ => "runtime_error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_classes_map_canonical_io_kinds_without_secrets() {
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::InvalidInput, "bad")), "invalid_input");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::PermissionDenied, "denied")), "permission_denied");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::TimedOut, "timeout")), "deadline_exceeded");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::StorageFull, "full")), "capacity_exhausted");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::QuotaExceeded, "quota")), "capacity_exhausted");
        assert_eq!(error_class(&io::Error::other("other")), "runtime_error");
    }
}
