use super::*;

pub(super) fn config(
    root: &Path,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_cert: [u8; 32],
) -> OperatorConfig {
    let mut j = crate::config_fixture::fixture();
    let work = root.join("node-root");
    j["storage_root"] = serde_json::json!(work);
    j["cluster_incarnation_hex"] = serde_json::json!(hex(CLUSTER));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({
        "ca_pem": root.join("ca.pem"),
        "certificate_pem": root.join("peer-0.pem"),
        "private_key_pem": root.join("peer-0.key")
    });
    j["authority"]["user_listener"]["bind"] = serde_json::json!(user.to_string());
    j["authority"]["user_listener"]["tls"] = serde_json::json!({
        "ca_pem": root.join("ca.pem"),
        "certificate_pem": root.join("user-0.pem"),
        "private_key_pem": root.join("user-0.key")
    });
    j["authority"]["user_listener"]["requests"] = serde_json::json!(32);
    j["authority"]["user_listener"]["per_connection"] = serde_json::json!(16);
    j["authority"]["user_listener"]["admin_requests"] = serde_json::json!(16);
    j["authority"]["user_listener"]["provider_control_requests"] = serde_json::json!(2);
    j["authority"]["user_listener"]["admission"] = serde_json::json!({
        "max_connections": 16,
        "worker_list_sessions": 4,
        "worker_scan_bytes": 8 * 1024 * 1024,
        "catalog_sessions": 2,
        "catalog_capture_records": 512,
        "catalog_capture_bytes": 8 * 1024 * 1024,
        "catalog_total_bytes": 100663296u64,
        "catalog_workflow_millis": 60000,
        "source_requests": 8,
        "source_bootstrap_requests": 2,
        "group_provision_requests": 2,
        "query_journal_requests": 4,
        "task_window_requests": 4
    });
    j["authority"]["backup_provider"] = serde_json::json!({
        "https_uri": format!("https://{provider}"),
        "dns_name": "127.0.0.1",
        "certificate_sha256_hex": hex(&provider_cert),
        "ca_pem": root.join("ca.pem"),
        "admin_certificate_pem": root.join("admin.pem"),
        "admin_private_key_pem": root.join("admin.key"),
        "max_captured_witness_bytes": 269485865u64,
        "captured_witness_spool_bytes": 1094851748u64,
        "captured_witness_scope_bytes": 1094851748u64
    });
    j["groups"][0]["group_id_hex"] = serde_json::json!(hex(GROUP));
    j["groups"][0]["node_id"] = serde_json::json!(0);
    j["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["max_append_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["api_batch_capacity"] = serde_json::json!(1);
    j["groups"][0]["raft"]["heartbeat_ms"] = serde_json::json!(5);
    j["groups"][0]["raft"]["heartbeat_min_ms"] = serde_json::json!(1);
    j["host"]["max_groups"] = serde_json::json!(2);
    j["host"]["blocking_workers"] = serde_json::json!(8);
    j["host"]["peer_requests"] = serde_json::json!(16);
    j["host"]["max_per_connection"] = serde_json::json!(8);
    j["host"]["max_raft_queue_slots"] = serde_json::json!(256);
    j["host"]["max_buffered_payload_bytes"] = serde_json::json!(8u64 * 1024 * 1024 * 1024);
    j["host"]["recovery_operation_ms"] = serde_json::json!(140000);
    j["host"]["ack_persistence_ms"] = serde_json::json!(5000);
    let st = &mut j["groups"][0]["storage"];
    st["supported_features"] = serde_json::json!(FEATURES);
    st["batch_entries"] = serde_json::json!(4096);
    st["batch_key_bytes"] = serde_json::json!(32768);
    st["batch_value_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["batch_total_bytes"] = serde_json::json!(512u64 * 1024 * 1024);
    st["log_entries"] = serde_json::json!(512);
    st["log_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    st["log_page_entries"] = serde_json::json!(4);
    st["log_page_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["max_entry_payload_bytes"] = serde_json::json!(4_750_000u64);
    st["max_command_bytes"] = serde_json::json!(4_700_000u64);
    st["max_live_index"] = serde_json::json!(8192);
    st["apply"]["max_anchors"] = serde_json::json!(16);
    st["apply"]["max_receipt_bytes"] = serde_json::json!(262144);
    st["apply"]["scan_records"] = serde_json::json!(512);
    st["apply"]["scan_bytes"] = serde_json::json!(8u64 * 1024 * 1024);
    st["snapshot"]["max_manifest_bytes"] = serde_json::json!(131072);
    st["snapshot"]["max_records"] = serde_json::json!(2048);
    st["snapshot"]["max_stream_bytes"] = serde_json::json!(64u64 * 1024 * 1024);
    st["snapshot"]["max_key_bytes"] = serde_json::json!(16384);
    st["snapshot"]["max_value_bytes"] = serde_json::json!(5u64 * 1024 * 1024);
    st["artifact"]["stage_records"] = serde_json::json!(64);
    st["artifact"]["stage_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["artifact"]["artifact_files"] = serde_json::json!(64);
    st["artifact"]["artifact_bytes"] = serde_json::json!(256u64 * 1024 * 1024);
    st["artifact"]["max_inactive_records"] = serde_json::json!(2048);
    st["artifact"]["max_inactive_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    st["artifact"]["gc_records"] = serde_json::json!(64);
    st["artifact"]["gc_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["artifact"]["uniqueness_records"] = serde_json::json!(2048);
    st["artifact"]["uniqueness_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}

pub(super) fn wire_soft_sample(
    sequence: u64,
    available_memory_bytes: i64,
) -> wire::WorkerSoftTelemetry {
    wire::WorkerSoftTelemetry {
        memory_pressure: wire::WorkerMemoryPressure::Low as i32,
        cpu_utilization: 0.25,
        in_flight_task_count: 2,
        available_memory_bytes,
        cached_file_paths: vec!["/cache/a".into()],
        tenant_usage: vec![wire::WorkerTenantUsage {
            tenant_id: "tenant-a".into(),
            memory_bytes: 128,
            active_queries: 1,
        }],
        sample_sequence: sequence,
    }
}
pub(super) async fn worker_report_soft(
    client: &mut WorkerClient,
    route: &meta_protocol::command::MetaScopeRoute,
    expected: &WorkerFence,
    sample: wire::WorkerSoftTelemetry,
    absolute_deadline: InstantValue,
) -> wire::ReportWorkerSoftTelemetryResponse {
    client
        .report_worker_soft_telemetry(wire::ReportWorkerSoftTelemetryRequest {
            route: Some(wire_route(route)),
            expected: Some(wire_worker_fence(expected)),
            absolute_deadline: Some(wire_time(absolute_deadline)),
            sample: Some(sample),
        })
        .await
        .unwrap()
        .into_inner()
}
pub(super) fn report_accepted(response: &wire::ReportWorkerSoftTelemetryResponse) -> bool {
    matches!(
        response.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Accepted(_))
    )
}
pub(super) fn report_reason(response: &wire::ReportWorkerSoftTelemetryResponse) -> i32 {
    match &response.result {
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(u)) => u.reason,
        other => panic!("expected Worker telemetry unavailable: {other:?}"),
    }
}
pub(super) async fn worker_read_soft(
    client: &mut WorkerClient,
    route: &meta_protocol::command::MetaScopeRoute,
    worker_id: &str,
    absolute_deadline: InstantValue,
) -> wire::ReadWorkerSoftTelemetryResponse {
    client
        .read_worker_soft_telemetry(wire::ReadWorkerSoftTelemetryRequest {
            route: Some(wire_route(route)),
            worker_id: worker_id.into(),
            absolute_deadline: Some(wire_time(absolute_deadline)),
        })
        .await
        .unwrap()
        .into_inner()
}
