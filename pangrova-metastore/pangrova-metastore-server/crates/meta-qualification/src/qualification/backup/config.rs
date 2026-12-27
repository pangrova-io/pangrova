use super::*;

pub(super) fn root_config_node(
    dir: &Path,
    node: u64,
    storage_name: &str,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
) -> OperatorConfig {
    let mut j = crate::config_fixture::fixture();
    j["storage_root"] = serde_json::json!(dir.join(storage_name));
    j["cluster_incarnation_hex"] = serde_json::json!(hex(CLUSTER));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({
        "ca_pem": dir.join("ca.pem"),
        "certificate_pem": dir.join(format!("peer-{node}.pem")),
        "private_key_pem": dir.join(format!("peer-{node}.key"))
    });
    j["authority"]["user_listener"]["bind"] = serde_json::json!(user.to_string());
    j["authority"]["user_listener"]["tls"] = serde_json::json!({
        "ca_pem": dir.join("ca.pem"),
        "certificate_pem": dir.join(format!("user-{node}.pem")),
        "private_key_pem": dir.join(format!("user-{node}.key"))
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
        "certificate_sha256_hex": hex(&provider_leaf),
        "ca_pem": dir.join("ca.pem"),
        "admin_certificate_pem": dir.join("admin.pem"),
        "admin_private_key_pem": dir.join("admin.key"),
        "max_captured_witness_bytes": 269485865u64,
        "captured_witness_spool_bytes": 1094851748u64,
        "captured_witness_scope_bytes": 1094851748u64
    });
    j["groups"][0]["group_id_hex"] = serde_json::json!(hex(ROOT_GROUP));
    j["groups"][0]["node_id"] = serde_json::json!(node);
    j["host"]["max_groups"] = serde_json::json!(2);
    j["host"]["blocking_workers"] = serde_json::json!(8);
    j["host"]["peer_requests"] = serde_json::json!(16);
    j["host"]["max_per_connection"] = serde_json::json!(8);
    j["host"]["max_raft_queue_slots"] = serde_json::json!(1024);
    j["host"]["max_buffered_payload_bytes"] = serde_json::json!(8u64 * 1024 * 1024 * 1024);
    j["host"]["recovery_operation_ms"] = serde_json::json!(140000);
    j["host"]["ack_persistence_ms"] = serde_json::json!(5000);
    storage_limits(&mut j["groups"][0]["storage"], FEATURES);
    j["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["max_append_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["api_batch_capacity"] = serde_json::json!(1);
    j["groups"][0]["raft"]["heartbeat_ms"] = serde_json::json!(50);
    j["groups"][0]["raft"]["heartbeat_min_ms"] = serde_json::json!(10);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}

pub(super) fn root_config(
    dir: &Path,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
) -> OperatorConfig {
    root_config_node(dir, 0, "node-root", peer, user, provider, provider_leaf)
}
