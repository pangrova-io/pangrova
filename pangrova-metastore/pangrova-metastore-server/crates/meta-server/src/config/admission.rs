//! One bounded user-listener transport admission, before TLS/HTTP2 decode.
//! Original service-level admission is separate and never grants authority.
use meta_service::transport::{payload_charge, LARGE_WIRE_BYTES};
use serde::Deserialize;
use std::io;
use tokio::sync::Semaphore;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UserAdmissionLimits {
    pub(crate) max_connections: usize,
    pub(crate) worker_list_sessions: usize,
    pub(crate) worker_scan_bytes: usize,
    pub(crate) catalog_sessions: usize,
    pub(crate) catalog_capture_records: u64,
    pub(crate) catalog_capture_bytes: u64,
    pub(crate) catalog_total_bytes: u64,
    pub(crate) catalog_workflow_millis: u64,
    pub(crate) source_requests: usize,
    pub(crate) source_bootstrap_requests: usize,
    pub(crate) group_provision_requests: usize,
    pub(crate) query_journal_requests: usize,
    pub(crate) task_window_requests: usize,
}
impl UserAdmissionLimits {
    pub(crate) fn charged_bytes(
        &self,
        requests: usize,
        admin_requests: usize,
        provider_requests: usize,
        per_connection: usize,
    ) -> io::Result<usize> {
        let n = [
            requests,
            admin_requests,
            provider_requests,
            per_connection,
            self.max_connections,
            self.worker_list_sessions,
            self.catalog_sessions,
            self.source_requests,
            self.source_bootstrap_requests,
            self.group_provision_requests,
            self.query_journal_requests,
            self.task_window_requests,
        ];
        if n.into_iter().any(|v| v == 0 || v > Semaphore::MAX_PERMITS)
            || per_connection > requests
            || per_connection > u32::MAX as usize
            || self.worker_list_sessions > 1024
            || self.worker_scan_bytes == 0
            || self.catalog_capture_records == 0
            || self.catalog_capture_bytes == 0
            || self.catalog_total_bytes == 0
            || !(1..=60_000).contains(&self.catalog_workflow_millis)
            || self.source_requests > 64
            || self.source_bootstrap_requests > 16
            || self.group_provision_requests > 16
            || self.query_journal_requests > 64
            || self.task_window_requests > 64
        {
            return Err(invalid("invalid finite user service admission"));
        }
        let catalog_total = usize::try_from(self.catalog_total_bytes)
            .map_err(|_| invalid("catalog memory bound overflow"))?;
        if (self.catalog_sessions as u64)
            .checked_mul(self.catalog_capture_bytes)
            .is_none_or(|n| n > self.catalog_total_bytes)
        {
            return Err(invalid("catalog session memory bound"));
        }
        // Each admitted TCP connection permits at most per_connection concurrent
        // streams. Charge the largest bounded original request AND response even
        // for a stream eventually rejected by its handler. This is a payload
        // reservation, not a process RSS or RocksDB cache estimate.
        let wire = payload_charge(self.max_connections, per_connection, LARGE_WIRE_BYTES)?;
        let lists = self
            .worker_list_sessions
            .checked_mul(self.worker_scan_bytes)
            .ok_or_else(|| invalid("worker list capacity overflow"))?;
        wire.checked_add(lists)
            .and_then(|n| n.checked_add(catalog_total))
            .ok_or_else(|| invalid("user aggregate payload quota overflow"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> UserAdmissionLimits {
        UserAdmissionLimits {
            max_connections: 2,
            worker_list_sessions: 2,
            worker_scan_bytes: 1024,
            catalog_sessions: 2,
            catalog_capture_records: 128,
            catalog_capture_bytes: 4096,
            catalog_total_bytes: 8192,
            catalog_workflow_millis: 60_000,
            source_requests: 2,
            source_bootstrap_requests: 1,
            group_provision_requests: 1,
            query_journal_requests: 2,
            task_window_requests: 2,
        }
    }
    #[test]
    fn charged_actual_predecode_and_retained_sessions() {
        let limit = limits();
        assert_eq!(
            limit.charged_bytes(4, 2, 2, 2).unwrap(),
            4 * 2 * LARGE_WIRE_BYTES
                + 2 * meta_service::transport::CONNECTION_OVERHEAD
                + 2 * 1024
                + 8192
        );
        let mut bad = limit.clone();
        bad.max_connections = 0;
        assert!(bad.charged_bytes(4, 2, 2, 2).is_err());
        let mut bad = limit.clone();
        bad.catalog_total_bytes -= 1;
        assert!(bad.charged_bytes(4, 2, 2, 2).is_err());
        let mut bad = limit.clone();
        bad.catalog_workflow_millis = 60_001;
        assert!(bad.charged_bytes(4, 2, 2, 2).is_err());
        let mut bad = limit.clone();
        bad.query_journal_requests = 0;
        assert!(bad.charged_bytes(4, 2, 2, 2).is_err());
        let mut bad = limit.clone();
        bad.query_journal_requests = 65;
        assert!(bad.charged_bytes(4, 2, 2, 2).is_err());
        let mut bad = limit.clone();
        bad.task_window_requests = 0;
        assert!(bad.charged_bytes(4, 2, 2, 2).is_err());
        let mut bad = limit.clone();
        bad.task_window_requests = 65;
        assert!(bad.charged_bytes(4, 2, 2, 2).is_err());
        assert!(limit.charged_bytes(1, 2, 2, 2).is_err());
    }

    #[test]
    fn user_listener_requires_explicit_limits_and_rejects_unknown_keys() {
        let selected = limits();
        let configured = serde_json::json!({
            "max_connections": selected.max_connections,
            "worker_list_sessions": selected.worker_list_sessions,
            "worker_scan_bytes": selected.worker_scan_bytes,
            "catalog_sessions": selected.catalog_sessions,
            "catalog_capture_records": selected.catalog_capture_records,
            "catalog_capture_bytes": selected.catalog_capture_bytes,
            "catalog_total_bytes": selected.catalog_total_bytes,
            "catalog_workflow_millis": selected.catalog_workflow_millis,
            "source_requests": selected.source_requests,
            "source_bootstrap_requests": selected.source_bootstrap_requests,
            "group_provision_requests": selected.group_provision_requests,
            "query_journal_requests": selected.query_journal_requests,
            "task_window_requests": selected.task_window_requests
        });
        let accepted: UserAdmissionLimits = serde_json::from_value(configured.clone()).unwrap();
        assert_eq!(
            accepted.charged_bytes(4, 2, 2, 2).unwrap(),
            selected.charged_bytes(4, 2, 2, 2).unwrap()
        );
        for key in configured.as_object().unwrap().keys() {
            let mut incomplete = configured.clone();
            incomplete.as_object_mut().unwrap().remove(key);
            let error = serde_json::from_value::<UserAdmissionLimits>(incomplete).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("missing field `{key}`")),
                "{error}"
            );
        }
        // A Value map cannot represent repeated keys; check the actual JSON byte input.
        let encoded = serde_json::to_string(&configured).unwrap();
        let duplicate = format!(
            r#"{},"max_connections":3}}"#,
            encoded.strip_suffix('}').unwrap()
        );
        let error =
            serde_json::from_slice::<UserAdmissionLimits>(duplicate.as_bytes()).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("duplicate field `max_connections`"),
            "{error}"
        );
        let mut unrecognized = configured;
        unrecognized["worker_scan_size"] = serde_json::json!(1024);
        let error = serde_json::from_value::<UserAdmissionLimits>(unrecognized).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unknown field `worker_scan_size`"),
            "{error}"
        );
    }
}
