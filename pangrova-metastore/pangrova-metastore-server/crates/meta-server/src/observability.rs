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
        _ => storage_os_error_class(error),
    }
}

/// RocksDB and typed storage owners report OS allocation/denial failures as
/// generic `io::Error::other` messages. Keep their real operator-visible
/// classification instead of collapsing genuine ENOSPC/quota/read-only
/// conditions into `runtime_error`.
fn storage_os_error_class(error: &io::Error) -> &'static str {
    let message = error.to_string();
    if message.contains("No space left on device")
        || message.contains("Disk quota exceeded")
        || message.contains("Quota exceeded")
        || message.contains("File too large")
        || message.contains("Disk is full")
        || message.contains("disk is full")
        || message.contains("snapshot artifact quota exhausted")
        || message.contains("capacity exhausted")
    {
        return "capacity_exhausted";
    }
    if message.contains("Read-only file system")
        || message.contains("Permission denied")
        || message.contains("Operation not permitted")
    {
        return "permission_denied";
    }
    "runtime_error"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_classes_map_canonical_io_and_rocksdb_storage_failures_without_secrets() {
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::InvalidInput, "bad")), "invalid_input");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::PermissionDenied, "denied")), "permission_denied");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::TimedOut, "timeout")), "deadline_exceeded");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::StorageFull, "full")), "capacity_exhausted");
        assert_eq!(error_class(&io::Error::new(io::ErrorKind::QuotaExceeded, "quota")), "capacity_exhausted");
        assert_eq!(error_class(&io::Error::other("other")), "runtime_error");
        // Exact production error shape observed from real bounded-filesystem
        // fresh-root startup and RocksDB WAL append failures.
        let enospc = io::Error::other(
            "RocksDB I/O outcome uncertain: IO error: No space left on device: \
             While appending to file: /tmp/node-0/group-root/000000.dbtmp: No space left on device",
        );
        assert_eq!(error_class(&enospc), "capacity_exhausted");
        assert_eq!(
            error_class(&io::Error::other("IO error: File too large: /tmp/node-0/000003.log")),
            "capacity_exhausted"
        );
        assert_eq!(
            error_class(&io::Error::other("IO error: Disk quota exceeded: /tmp/node-0/000003.log")),
            "capacity_exhausted"
        );
        let read_only = io::Error::other(
            "RocksDB I/O outcome uncertain: IO error: While open a file for appending: \
             /tmp/node-0/group-root/000003.log: Read-only file system",
        );
        assert_eq!(error_class(&read_only), "permission_denied");
        assert_eq!(
            error_class(&io::Error::other("IO error: While appending: Permission denied")),
            "permission_denied"
        );
    }
}
