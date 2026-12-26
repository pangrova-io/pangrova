//! Test-only host resources. Each scenario owns its files, time, signed
//! inputs and fault injection, including all provider state.
mod admission;
mod backup;
mod clock;
mod cluster;
mod coordinator;
mod recovery;
mod registry;
mod remote;
mod source;
mod window;
pub(super) mod wire;
mod worker;

use meta_protocol::command::InstantValue;
use meta_raft::state_machine::TrustedReadClock;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{SocketAddr, TcpListener as StdListener},
    path::{Path, PathBuf},
    sync::atomic::{AtomicI64, Ordering},
};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

pub(super) struct Fixture(pub(super) PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(super) fn private(path: &Path) {
    let mut b = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(path).unwrap();
}

pub(super) fn private_file(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).unwrap().write_all(bytes).unwrap();
}

pub(super) fn pem_leaf(path: &Path) -> [u8; 32] {
    let raw = fs::read(path).unwrap();
    let leaf = CertificateDer::pem_slice_iter(&raw)
        .next()
        .unwrap()
        .unwrap();
    Sha256::digest(leaf.as_ref()).into()
}

pub(super) fn hex(values: &[u8]) -> String {
    values.iter().map(|b| format!("{b:02x}")).collect()
}

pub(super) fn reserve_addrs(count: usize) -> Vec<SocketAddr> {
    let sockets: Vec<StdListener> = (0..count)
        .map(|_| StdListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addrs = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
    drop(sockets);
    addrs
}

pub(super) async fn mtls_channel(root: &Path, address: SocketAddr, cert_name: &str) -> Channel {
    let tls = ClientTlsConfig::new()
        .domain_name("127.0.0.1")
        .ca_certificate(Certificate::from_pem(
            fs::read(root.join("ca.pem")).unwrap(),
        ))
        .identity(Identity::from_pem(
            fs::read(root.join(format!("{cert_name}.pem"))).unwrap(),
            fs::read(root.join(format!("{cert_name}.key"))).unwrap(),
        ));
    Endpoint::from_shared(format!("https://{address}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
        .unwrap()
}

pub(super) fn storage_limits(st: &mut serde_json::Value, features: u64) {
    let value = meta_protocol::receipt::archive::backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state::max_state_value_bytes().unwrap())
        .max(5 * 1024 * 1024);
    let key = meta_protocol::state::max_state_key_bytes();
    let record = key.checked_add(value).unwrap();
    let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
    st["supported_features"] = serde_json::json!(features);
    st["batch_entries"] = serde_json::json!(4096);
    st["batch_key_bytes"] = serde_json::json!(32768);
    st["batch_value_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["batch_total_bytes"] = serde_json::json!(512u64 * 1024 * 1024);
    st["log_entries"] = serde_json::json!(512);
    st["log_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    st["log_page_entries"] = serde_json::json!(4);
    st["log_page_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["recovery_ms"] = serde_json::json!(60000);
    st["max_live_index"] = serde_json::json!(8192);
    st["max_live_term"] = serde_json::json!(1024);
    st["max_entry_payload_bytes"] = serde_json::json!(4_750_000u64);
    st["max_command_bytes"] = serde_json::json!(4_700_000u64);
    st["membership"] = serde_json::json!({
        "max_configs": 4, "max_voters_per_config": 16, "max_nodes": 32,
        "max_endpoint_bytes": 256, "max_payload_bytes": 4096
    });
    st["apply"] = serde_json::json!({
        "max_anchors": 16, "max_receipt_bytes": 262144,
        "scan_records": 512, "scan_bytes": record.max(8 * 1024 * 1024)
    });
    st["snapshot"] = serde_json::json!({
        "max_manifest_bytes": 131072, "max_records": 2048,
        "max_stream_bytes": 64u64 * 1024 * 1024,
        "max_key_bytes": 16384, "max_value_bytes": value
    });
    st["artifact"] = serde_json::json!({
        "stage_records": 64, "stage_bytes": mutation.max(16usize * 1024 * 1024),
        "artifact_files": 64, "artifact_bytes": 256u64 * 1024 * 1024,
        "max_inactive_records": 2048, "max_inactive_bytes": 128u64 * 1024 * 1024,
        "gc_records": 64, "gc_bytes": mutation.max(16usize * 1024 * 1024),
        "uniqueness_records": 2048, "uniqueness_bytes": 128u64 * 1024 * 1024
    });
}

pub(super) fn shift(t: InstantValue, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: t.epoch_second.checked_add(seconds).unwrap(),
        nano: t.nano,
    }
}

pub(super) struct AdvancingClock {
    base: InstantValue,
    offset: AtomicI64,
}
impl AdvancingClock {
    pub(super) fn new(base: InstantValue) -> Self {
        Self {
            base,
            offset: AtomicI64::new(0),
        }
    }
    pub(super) fn offset(&self) -> i64 {
        self.offset.load(Ordering::Acquire)
    }

    pub(super) fn set_offset(&self, seconds: i64) {
        self.offset.store(seconds, Ordering::Release);
    }

    pub(super) fn current(&self) -> InstantValue {
        InstantValue {
            epoch_second: self.base.epoch_second + self.offset(),
            nano: self.base.nano,
        }
    }
}
impl TrustedReadClock for AdvancingClock {
    fn now(&self) -> std::io::Result<InstantValue> {
        Ok(self.current())
    }
}

pub(super) fn run_qualification<F, Fut>(name: &'static str, run: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    std::thread::Builder::new()
        .name(name.into())
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .thread_stack_size(64 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap()
                .block_on(run());
        })
        .unwrap()
        .join()
        .unwrap();
}
