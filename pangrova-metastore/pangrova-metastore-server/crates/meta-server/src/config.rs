//! Bounded operator-local configuration, never an RPC authority or a source
//! of peer/worker/client grants. Every group must be separately authorized
//! by the actual original placement owner before storage is opened.
use meta_protocol::{entry_model::EntryLimits,snapshot_model::SnapshotLimits,state_model::GroupPlacementIdentity,storage_model::MembershipLimits};
use meta_raft::{live_horizon::LiveHorizon,node::GroupStorageConfig,
    peer::PeerFrameGuard,state_machine::{ApplyLimits,SnapshotRuntimeLimits},
    store_adapter::{CanonicalLogCodec,StoreLimits}};
use meta_storage::{BatchLimits,GroupDirectory};
use openraft::{Config,SnapshotPolicy};
use std::{collections::BTreeSet,ffi::OsStr,io,net::SocketAddr,path::Path,sync::Arc,time::Duration};
use tokio::sync::Semaphore;

use crate::config_model::{StorageConfig,RaftConfig,CONFIG_MAX,TLS_FILE_MAX,invalid,hex,read_local};
pub use crate::config_model::OperatorConfig;
fn other(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn finite(ms:u64)->io::Result<Duration>{
    let d=Duration::from_millis(ms);
    if d.is_zero()||std::time::Instant::now().checked_add(d).is_none(){return Err(invalid("invalid finite configured duration"))}
    Ok(d)
}
fn nonzero(v:usize)->io::Result<usize>{if v==0{return Err(invalid("zero host/group quota"))}Ok(v)}
pub struct ValidatedHost{
    user_listener:Option<crate::runtime::UserListenerConfig>,
    pub(crate) backup_provider:crate::root_provider_assembly::ProviderConfig,
    pub(crate) peer_bind:SocketAddr,pub(crate) tls:PeerTlsMaterial,
    pub(crate) groups:Vec<ValidatedGroup>,pub(crate) max_groups:usize,
    pub(crate) blocking_workers:usize,pub(crate) peer_requests:usize,pub(crate) max_per_connection:usize,
    pub(crate) connect:Duration,pub(crate) peer_rpc:Duration,pub(crate) startup:Duration,pub(crate) shutdown:Duration,
    pub(crate) recovery_operation:Duration,pub(crate) ack_persistence:Duration,pub(crate) peer_recovery_requests:usize,pub(crate) peer_role_requests:usize,pub(crate) provider_io_workers:usize,
}
impl ValidatedHost{
    pub fn startup_timeout(&self)->Duration{self.startup}
    pub fn shutdown_timeout(&self)->Duration{self.shutdown}
    pub fn recovery_timeout(&self)->Duration{self.recovery_operation}
    pub fn take_user_listener(&mut self)->io::Result<crate::runtime::UserListenerConfig>{
        self.user_listener.take().ok_or_else(||invalid("operator user listener already consumed"))
    }
}
pub(crate) struct PeerTlsMaterial{pub ca:Vec<u8>,pub certificate:Vec<u8>,pub key:Vec<u8>}
pub(crate) struct ValidatedGroup{pub placement:GroupPlacementIdentity,pub directory:GroupDirectory,pub storage:GroupStorageConfig,pub raft:Arc<Config>}

impl OperatorConfig{
    pub fn decode_identity_hex(text:&str)->io::Result<Vec<u8>>{hex(text)}
    pub fn load(path:&Path)->io::Result<Self>{Self::parse(&read_local(path,CONFIG_MAX,false)?)}
    pub fn validate(self)->io::Result<ValidatedHost>{
        let cluster=hex(&self.cluster_incarnation_hex)?;
        let host=&self.host;
        if self.groups.is_empty()||self.groups.len()>nonzero(host.max_groups)?||self.peer_bind.port()==0{
            return Err(invalid("empty/oversized local group roster or zero peer endpoint"))
        }
        for permits in [host.blocking_workers,host.peer_requests,host.max_per_connection,host.peer_recovery_requests,host.peer_role_requests,host.provider_io_workers]{
            if nonzero(permits)?>Semaphore::MAX_PERMITS{return Err(invalid("host quota exceeds actual semaphore limit"))}
        }
        if host.max_per_connection>host.peer_requests{return Err(invalid("per-connection quota exceeds host peer quota"))}
        let mut ids=BTreeSet::new();let mut paths=BTreeSet::new();
        let mut groups=Vec::with_capacity(self.groups.len());
        let mut queue_slots=0usize;let mut buffered=0usize;
        for group in self.groups{
            let group_id=hex(&group.group_id_hex)?;
            let placement=GroupPlacementIdentity{cluster_incarnation:cluster.clone(),group_id,node_id:group.node_id,storage_generation:group.storage_generation};
            placement.encode().map_err(other)?;
            if !ids.insert(placement.group_id.clone())||!paths.insert(group.directory_component.clone()){
                return Err(invalid("duplicate local group or storage directory"))
            }
            if group.directory_component.len()>128{return Err(invalid("storage directory component bound"))}
            let directory=GroupDirectory::new(&self.storage_root,OsStr::new(&group.directory_component)).map_err(other)?;
            let storage=group.storage.convert()?;
            let raft=group.raft.convert(&placement,storage.log)?;
            // The actual group owner has stricter state/physical checks at
            // open; peer ingress/egress limits are already derivable here.
            PeerFrameGuard::new(storage.horizon,CanonicalLogCodec::new(storage.entry),storage.log,&raft)?;
            let slots=[group.raft.api_channel_size,group.raft.notification_channel_size,
                group.raft.state_machine_channel_size,group.raft.api_batch_capacity].into_iter()
                .try_fold(0usize,|n,v|n.checked_add(usize::try_from(v).ok()?)).ok_or_else(||invalid("Raft queue slots overflow"))?;
            queue_slots=queue_slots.checked_add(slots).ok_or_else(||invalid("host queue slots overflow"))?;
            buffered=buffered.checked_add(slots.checked_mul(storage.entry.max_encoded_entry_bytes().map_err(other)?)
                .ok_or_else(||invalid("group queue byte bound overflow"))?).ok_or_else(||invalid("host queue byte bound overflow"))?;
            groups.push(ValidatedGroup{placement,directory,storage,raft:Arc::new(raft)});
        }
        // Host configured admission is conservative charged payload, not a
        // promise about exact process RSS/allocator or RocksDB cache memory.
        // Use the actual hard canonical frame cap, including snapshot/header.
        let peer_bytes=host.peer_requests.checked_add(host.peer_recovery_requests).and_then(|n|n.checked_mul(meta_protocol::rpc::canonical_codec::MAX_WIRE_BYTES))
            .and_then(|n|n.checked_add(host.peer_role_requests.checked_mul(16*1024)?)).and_then(|n|n.checked_add(host.provider_io_workers.checked_mul(3*1024*1024+64*1024)?))
            .ok_or_else(||invalid("host peer buffered payload bound overflow"))?;
        buffered=buffered.checked_add(peer_bytes).ok_or_else(||invalid("host buffered payload bound overflow"))?;
        let user=&self.user_listener;
        if user.bind.port()==0||user.bind.port()==self.peer_bind.port()||user.requests==0||
            user.requests>Semaphore::MAX_PERMITS||user.admin_requests==0||user.admin_requests>Semaphore::MAX_PERMITS||user.provider_control_requests==0||user.provider_control_requests>Semaphore::MAX_PERMITS||user.per_connection==0||user.per_connection>user.requests||
            user.tls.certificate_pem==self.tls.certificate_pem||user.tls.private_key_pem==self.tls.private_key_pem{
            return Err(invalid("distinct bounded user/peer listener required"))
        }
        let user_bytes=user.requests.checked_add(user.admin_requests).and_then(|n|n.checked_add(user.provider_control_requests)).and_then(|n|n.checked_mul(16*1024)).ok_or_else(||invalid("user buffer quota overflow"))?;
        buffered=buffered.checked_add(user_bytes).ok_or_else(||invalid("host combined buffered payload quota overflow"))?;
        if queue_slots>host.max_raft_queue_slots||buffered>host.max_buffered_payload_bytes{
            return Err(invalid("aggregate group/peer resource reservation exceeds host budget"))
        }
        let tls=PeerTlsMaterial{ca:read_local(&self.tls.ca_pem,TLS_FILE_MAX,false)?,
            certificate:read_local(&self.tls.certificate_pem,TLS_FILE_MAX,false)?,key:read_local(&self.tls.private_key_pem,TLS_FILE_MAX,true)?};
        let user_tls=PeerTlsMaterial{ca:read_local(&user.tls.ca_pem,TLS_FILE_MAX,false)?,
            certificate:read_local(&user.tls.certificate_pem,TLS_FILE_MAX,false)?,
            key:read_local(&user.tls.private_key_pem,TLS_FILE_MAX,true)?};
        if user_tls.certificate==tls.certificate||user_tls.key==tls.key{return Err(invalid("separate actual user/peer TLS identity required"))}
        let user_listener=crate::runtime::UserListenerConfig{bind:user.bind,tls:user_tls,max_groups:host.max_groups,
            requests:user.requests,admin_requests:user.admin_requests,provider_control_requests:user.provider_control_requests,per_connection:user.per_connection,max_message_bytes_total:user_bytes,startup:finite(host.startup_ms)?};
        let p=self.backup_provider;
        let cert:[u8;32]=hex(&p.certificate_sha256_hex)?.try_into().map_err(|_|invalid("exact provider SHA-256"))?;
        if cert==[0;32]||p.https_uri.len()>512||p.dns_name.is_empty()||p.dns_name.len()>253{return Err(invalid("invalid fixed original provider endpoint"))}
        let endpoint=tonic::transport::Endpoint::from_shared(p.https_uri.clone()).map_err(|_|invalid("invalid fixed original provider endpoint"))?;
        if endpoint.uri().scheme_str()!=Some("https")||endpoint.uri().host()!=Some(p.dns_name.as_str())||endpoint.uri().path()!="/"||
            endpoint.uri().query().is_some()||endpoint.uri().authority().is_none_or(|v|v.as_str().contains('@')){return Err(invalid("invalid fixed original provider HTTPS authority"))}
        let provider_tls=PeerTlsMaterial{ca:read_local(&p.ca_pem,TLS_FILE_MAX,false)?,certificate:read_local(&p.admin_certificate_pem,TLS_FILE_MAX,false)?,
             key:read_local(&p.admin_private_key_pem,TLS_FILE_MAX,true)?};
        if provider_tls.certificate==tls.certificate||provider_tls.key==tls.key||provider_tls.certificate==user_listener.tls.certificate||provider_tls.key==user_listener.tls.key{
            return Err(invalid("separate actual original backup admin TLS credential required"))
        }
        let backup_provider=crate::root_provider_assembly::ProviderConfig{https:p.https_uri,dns:p.dns_name,certificate:cert,admin:provider_tls};
        let recovery_operation=finite(host.recovery_operation_ms)?;let ack_persistence=finite(host.ack_persistence_ms)?;
        if recovery_operation<=finite(host.peer_rpc_ms)?||ack_persistence>recovery_operation{return Err(invalid("invalid recovery/ACK duration relative to ordinary peer bound"))}
        Ok(ValidatedHost{user_listener:Some(user_listener),backup_provider,recovery_operation,ack_persistence,peer_recovery_requests:host.peer_recovery_requests,peer_role_requests:host.peer_role_requests,provider_io_workers:host.provider_io_workers,peer_bind:self.peer_bind,tls,groups,max_groups:host.max_groups,
            blocking_workers:host.blocking_workers,peer_requests:host.peer_requests,max_per_connection:host.max_per_connection,
            connect:finite(host.connect_ms)?,peer_rpc:finite(host.peer_rpc_ms)?,startup:finite(host.startup_ms)?,shutdown:finite(host.shutdown_ms)?})
    }
}
impl StorageConfig{
    fn convert(self)->io::Result<GroupStorageConfig>{
        let membership=MembershipLimits{max_configs:self.membership.max_configs,max_voters_per_config:self.membership.max_voters_per_config,
            max_nodes:self.membership.max_nodes,max_endpoint_bytes:self.membership.max_endpoint_bytes,max_payload_bytes:self.membership.max_payload_bytes};
        let entry=EntryLimits{membership,max_entry_payload_bytes:self.max_entry_payload_bytes,max_command_bytes:self.max_command_bytes,supported_features:self.supported_features};
        let batch=BatchLimits::new(self.batch_entries,self.batch_key_bytes,self.batch_value_bytes,self.batch_total_bytes).map_err(other)?;
        let log=StoreLimits{batch,max_entries:self.log_entries,max_bytes:self.log_bytes,page_entries:self.log_page_entries,page_bytes:self.log_page_bytes,recovery_timeout:finite(self.recovery_ms)?};
        let horizon=LiveHorizon::new(self.max_live_index,self.max_live_term)?;
        let apply=ApplyLimits{max_anchors:self.apply.max_anchors,max_receipt_bytes:self.apply.max_receipt_bytes,scan_records:self.apply.scan_records,scan_bytes:self.apply.scan_bytes};
        let snapshot=SnapshotLimits{membership,supported_features:entry.supported_features,max_manifest_bytes:self.snapshot.max_manifest_bytes,max_records:self.snapshot.max_records,max_stream_bytes:self.snapshot.max_stream_bytes,max_key_bytes:self.snapshot.max_key_bytes,max_value_bytes:self.snapshot.max_value_bytes};
        let a=self.artifact;
        let runtime=SnapshotRuntimeLimits{stage_records:a.stage_records,stage_bytes:a.stage_bytes,artifact_files:a.artifact_files,artifact_bytes:a.artifact_bytes,
            max_inactive_records:a.max_inactive_records,max_inactive_bytes:a.max_inactive_bytes,gc_records:a.gc_records,gc_bytes:a.gc_bytes,
            uniqueness_records:a.uniqueness_records,uniqueness_bytes:a.uniqueness_bytes};
        Ok(GroupStorageConfig{entry,apply,snapshot,runtime,log,horizon})
    }
}
impl RaftConfig{
    fn convert(&self,placement:&GroupPlacementIdentity,log:StoreLimits)->io::Result<Config>{
        let count=usize::try_from(self.max_append_entries).map_err(other)?;
        if count==0||count>log.max_entries||self.api_batch_capacity>self.max_append_entries||self.api_batch_capacity==0||
            [self.api_channel_size,self.notification_channel_size,self.state_machine_channel_size].into_iter().any(|v|v==0||v>Semaphore::MAX_PERMITS as u64)||
            self.snapshot_logs_since_last==0||self.snapshot_max_chunk_size==0||self.purge_batch_size==0{return Err(invalid("bounded Raft configuration invalid"))}
        for time in [self.election_min_ms,self.election_max_ms,self.heartbeat_ms,self.heartbeat_min_ms,self.install_snapshot_timeout_ms]{finite(time)?;}
        let cluster_name=placement.group_id.iter().map(|b|format!("{b:02x}")).collect();
        Config{cluster_name,election_timeout_min:self.election_min_ms,election_timeout_max:self.election_max_ms,heartbeat_interval:self.heartbeat_ms,
            heartbeat_min_interval:Some(self.heartbeat_min_ms),install_snapshot_timeout:self.install_snapshot_timeout_ms,
            max_payload_entries:self.max_payload_entries,max_append_entries:Some(self.max_append_entries),replication_lag_threshold:self.replication_lag_threshold,
            snapshot_policy:SnapshotPolicy::LogsSinceLast(self.snapshot_logs_since_last),snapshot_max_chunk_size:self.snapshot_max_chunk_size,
            max_in_snapshot_log_to_keep:self.max_in_snapshot_log_to_keep,purge_batch_size:self.purge_batch_size,
            api_channel_size:Some(self.api_channel_size),api_batch_capacity:Some(self.api_batch_capacity),api_batch_linger_ms:Some(self.api_batch_linger_ms),
            notification_channel_size:Some(self.notification_channel_size),state_machine_channel_size:Some(self.state_machine_channel_size),
            enable_unbounded_state_machine_buffer:Some(false),enable_local_lease_read:Some(false),enable_relaxed_read:Some(false),
            allow_log_reversion:Some(false),enable_tick:true,enable_heartbeat:true,enable_elect:true,..Config::default()}.validate().map_err(other)
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn actual_host_config_validates_group_roster_limits_without_creating_storage(){
        use std::{fs,io::Write};
        let root=std::env::temp_dir().join(format!("pangrova-meta-host-config-{}",std::process::id()));
        let mut dir=fs::DirBuilder::new();
        #[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;dir.mode(0o700);}
        dir.create(&root).unwrap();let root=fs::canonicalize(root).unwrap();
        let mut fixture=crate::config_model::tests::fixture();
        fixture["storage_root"]=serde_json::json!(root);
        for (field,name) in [("ca_pem","ca.pem"),("certificate_pem","cert.pem"),("private_key_pem","key.pem")]{
            let path=root.join(name);let mut options=fs::OpenOptions::new();options.write(true).create_new(true);
            #[cfg(unix)]{use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
            options.open(&path).unwrap().write_all(b"local config bytes only").unwrap();
            fixture["tls"][field]=serde_json::json!(path);
        }
        for (section,field,name) in [
            ("user_listener","ca_pem","user-ca.pem"),("user_listener","certificate_pem","user-cert.pem"),("user_listener","private_key_pem","user-key.pem"),
            ("backup_provider","ca_pem","provider-ca.pem"),("backup_provider","admin_certificate_pem","backup-admin-cert.pem"),("backup_provider","admin_private_key_pem","backup-admin-key.pem")]{
            let path=root.join(name);let mut options=fs::OpenOptions::new();options.write(true).create_new(true);
            #[cfg(unix)]{use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
            options.open(&path).unwrap().write_all(name.as_bytes()).unwrap();
            if section=="user_listener"{fixture[section]["tls"][field]=serde_json::json!(path)}else{fixture[section][field]=serde_json::json!(path)}
        }
        let validate=|value:&serde_json::Value|OperatorConfig::parse(&serde_json::to_vec(value).unwrap()).unwrap().validate();
        let valid=validate(&fixture).unwrap();
        assert_eq!(valid.groups.len(),1);assert_eq!(valid.groups[0].placement.node_id,0);
        assert!(!root.join("group-zero").exists()); // never create on config validation
        let mut duplicate=fixture.clone();duplicate["groups"].as_array_mut().unwrap().push(fixture["groups"][0].clone());
        assert!(validate(&duplicate).is_err());
        let mut low=fixture.clone();low["host"]["max_buffered_payload_bytes"]=serde_json::json!(1);
        assert!(validate(&low).is_err());
        let mut large=fixture.clone();large["groups"][0]["raft"]["max_payload_entries"]=serde_json::json!(100);
        assert!(validate(&large).is_err());
        for name in ["ca.pem","cert.pem","key.pem","user-ca.pem","user-cert.pem","user-key.pem","provider-ca.pem","backup-admin-cert.pem","backup-admin-key.pem"]{fs::remove_file(root.join(name)).unwrap();}
        fs::remove_dir(root).unwrap();
    }
}
