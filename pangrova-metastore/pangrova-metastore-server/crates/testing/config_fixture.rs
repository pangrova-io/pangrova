//! Canonical operator configuration fixture shared by product and qualification tests.
pub(crate) fn fixture() -> serde_json::Value {
    let mut fixture = serde_json::json!({
        "cluster_incarnation_hex":"636c7573746572","storage_root":"/owned/runtime",
        "peer_bind":"127.0.0.1:9402","tls":{"ca_pem":"/owned/ca.pem","certificate_pem":"/owned/cert.pem","private_key_pem":"/owned/key.pem"},
        "host":{"max_groups":2,"blocking_workers":4,"peer_requests":4,"max_per_connection":2,
            "max_raft_queue_slots":128,"max_buffered_payload_bytes":1073741824,
            "connect_ms":1000,"peer_rpc_ms":2000,"startup_ms":60000,"shutdown_ms":60000,
            "peer_recovery_requests":2,"peer_role_requests":2,"root_directory_requests":4,"provider_io_workers":2,"recovery_operation_ms":120000,"ack_persistence_ms":5000},
        "groups":[{"group_id_hex":"67","node_id":0,"storage_generation":1,"directory_component":"group-zero",
            "storage":{"batch_entries":512,"batch_key_bytes":4096,"batch_value_bytes":3145728,"batch_total_bytes":33554432,
                "log_entries":128,"log_bytes":8388608,"log_page_entries":2,"log_page_bytes":3145728,"recovery_ms":60000,
                "max_live_index":1024,"max_live_term":1024,"max_entry_payload_bytes":2097408,"max_command_bytes":2097152,
                "supported_features":9,
                "membership":{"max_configs":4,"max_voters_per_config":16,"max_nodes":32,"max_endpoint_bytes":256,"max_payload_bytes":4096},
                "apply":{"max_anchors":16,"max_receipt_bytes":32768,"scan_records":17,"scan_bytes":1048576},
                "snapshot":{"max_manifest_bytes":65536,"max_records":128,"max_stream_bytes":2097152,"max_key_bytes":2048,"max_value_bytes":131072},
                "artifact":{"stage_records":16,"stage_bytes":2097152,"artifact_files":32,"artifact_bytes":33554432,
                    "max_inactive_records":512,"max_inactive_bytes":8388608,"gc_records":16,"gc_bytes":2097152,"uniqueness_records":128,"uniqueness_bytes":2097152}},
            "raft":{"election_min_ms":150,"election_max_ms":300,"heartbeat_ms":50,"heartbeat_min_ms":10,
                "install_snapshot_timeout_ms":10000,"max_payload_entries":2,"max_append_entries":2,"replication_lag_threshold":64,
                "snapshot_logs_since_last":64,"snapshot_max_chunk_size":65536,"max_in_snapshot_log_to_keep":16,"purge_batch_size":8,
                "api_channel_size":16,"api_batch_capacity":2,"api_batch_linger_ms":0,"notification_channel_size":16,"state_machine_channel_size":16}}]
    });
    fixture["authority"] = serde_json::json!({"kind":"root"});
    fixture["authority"]["user_listener"] = serde_json::json!({"bind":"127.0.0.1:9403","tls":{"ca_pem":"/owned/user-ca.pem",
            "certificate_pem":"/owned/user-cert.pem","private_key_pem":"/owned/user-key.pem"},"requests":4,"per_connection":2,"admin_requests":2,"provider_control_requests":2,
            "admission":{"max_connections":4,"worker_list_sessions":4,"worker_scan_bytes":8388608,"catalog_sessions":2,
              "catalog_capture_records":512,"catalog_capture_bytes":8388608,"catalog_total_bytes":100663296,"catalog_workflow_millis":60000,
              "source_requests":2,"source_bootstrap_requests":1,"group_provision_requests":1,"query_journal_requests":2,"task_window_requests":2}});
    fixture["authority"]["backup_provider"] = serde_json::json!({"https_uri":"https://localhost:9404","dns_name":"localhost","certificate_sha256_hex":"11".repeat(32),"ca_pem":"/owned/provider-ca.pem","admin_certificate_pem":"/owned/admin-cert.pem","admin_private_key_pem":"/owned/admin-key.pem","max_captured_witness_bytes":269485865,"captured_witness_spool_bytes":1094851748,"captured_witness_scope_bytes":1094851748});
    fixture
}
