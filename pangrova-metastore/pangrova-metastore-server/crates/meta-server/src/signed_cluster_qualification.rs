//! Actual three durable root replicas, signed initial enrollment and real
//! pinned mTLS peer listeners. No provider enrollment/backup is fabricated:
//! the test stops at Ready, restarts every node without signed input, proves
//! a new root quorum and confirms the unreleased floor remains unavailable.
use super::{config::OperatorConfig,current_root_authority::CurrentRootAuthority,runtime::{self,RootStart,RunningHost},system_clock::SystemReadClock};
use meta_protocol::{bootstrap_model::{RootBootstrapManifest,VerifiedRootBootstrap},command_model::InstantValue,immutable_root_ref::ObjectProvider,
 receipt_archive_model::transfer::ArchiveNamespace,root_directory_model::{DirectoryBudget,GroupDescriptor,ReplicaNode,RootActorEnrollment,RootActorRole,ROOT_DIRECTORY_SCOPE},
 root_genesis::{RootGenesisBody,RootGenesisCommand},state_model::{GroupPlacementIdentity,ReceiptBudget},storage_model::PersistedLogId};
use meta_raft::state_machine::{TrustedReadClock,RootBackupRecoveryStatus,read_deadline::ReadDeadline};
use rustls::pki_types::{CertificateDer,pem::PemObject};
use sha2::{Digest,Sha256};
use std::{fs,net::{TcpListener,SocketAddr},path::{Path,PathBuf},process::Command,sync::{Arc,atomic::{AtomicI64,Ordering}},time::Duration};
struct Fixture(PathBuf);impl Drop for Fixture{fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
fn private(path:&Path){let mut b=fs::DirBuilder::new();#[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;b.mode(0o700);}b.create(path).unwrap();}
fn private_file(path:&Path,bytes:&[u8]){use std::io::Write;let mut options=fs::OpenOptions::new();options.write(true).create_new(true);
 #[cfg(unix)]{use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}options.open(path).unwrap().write_all(bytes).unwrap();}
fn openssl(root:&Path,args:&[&str]){let result=Command::new("openssl").current_dir(root).args(args).output().unwrap();
 assert!(result.status.success(),"test-only openssl: {}",String::from_utf8_lossy(&result.stderr));}
fn pem_leaf(path:&Path)->[u8;32]{let raw=fs::read(path).unwrap();let leaf=CertificateDer::pem_slice_iter(&raw).next().unwrap().unwrap();Sha256::digest(leaf.as_ref()).into()}
fn cert(root:&Path,name:&str)->[u8;32]{
 let key=format!("{name}.key");let csr=format!("{name}.csr");let pem=format!("{name}.pem");
 openssl(root,&["req","-new","-newkey","ec","-pkeyopt","ec_paramgen_curve:P-256","-nodes","-subj","/CN=127.0.0.1","-keyout",&key,"-out",&csr]);
 openssl(root,&["x509","-req","-in",&csr,"-CA","ca.pem","-CAkey","ca.key","-CAcreateserial","-days","1","-extfile","leaf.ext","-out",&pem]);
 #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;fs::set_permissions(root.join(&key),fs::Permissions::from_mode(0o600)).unwrap()}
 pem_leaf(&root.join(pem))
}
// Explicit directed host-clock fixture, never production. It delegates
// to actual UTC and advances once, monotonically, after every owner stopped.
#[derive(Default)]struct AdvancingClock{base:SystemReadClock,offset:AtomicI64}
impl TrustedReadClock for AdvancingClock{
 fn now(&self)->std::io::Result<InstantValue>{let t=self.base.now()?;Ok(InstantValue{epoch_second:t.epoch_second.checked_add(self.offset.load(Ordering::Acquire)).ok_or_else(||std::io::Error::other("qualification clock overflow"))?,nano:t.nano})}
}
fn shift(t:InstantValue,seconds:i64)->InstantValue{InstantValue{epoch_second:t.epoch_second+seconds,nano:t.nano}}
fn port()->TcpListener{TcpListener::bind("127.0.0.1:0").unwrap()}
fn hex(v:&[u8])->String{v.iter().map(|b|format!("{b:02x}")).collect()}
fn config(root:&Path,node:u64,peer:SocketAddr,user:SocketAddr,provider:SocketAddr,provider_cert:[u8;32])->OperatorConfig{
 let mut j=super::config_model::tests::fixture();
 let work=root.join(format!("node-{node}"));j["storage_root"]=serde_json::json!(work);
 j["cluster_incarnation_hex"]=serde_json::json!(hex(b"actual-signed-root"));j["peer_bind"]=serde_json::json!(peer.to_string());
 j["tls"]=serde_json::json!({"ca_pem":root.join("ca.pem"),"certificate_pem":root.join(format!("peer-{node}.pem")),"private_key_pem":root.join(format!("peer-{node}.key"))});
 j["authority"]["user_listener"]["bind"]=serde_json::json!(user.to_string());
 j["authority"]["user_listener"]["tls"]=serde_json::json!({"ca_pem":root.join("ca.pem"),"certificate_pem":root.join(format!("user-{node}.pem")),"private_key_pem":root.join(format!("user-{node}.key"))});
 j["authority"]["backup_provider"]=serde_json::json!({"https_uri":format!("https://{provider}"),"dns_name":"127.0.0.1","certificate_sha256_hex":hex(&provider_cert),
  "ca_pem":root.join("ca.pem"),"admin_certificate_pem":root.join("admin.pem"),"admin_private_key_pem":root.join("admin.key"),"max_captured_witness_bytes":269485865,"captured_witness_spool_bytes":1077943460,"captured_witness_scope_bytes":1077943460});
 j["groups"][0]["group_id_hex"]=serde_json::json!(hex(b"root"));j["groups"][0]["node_id"]=serde_json::json!(node);
 let st=&mut j["groups"][0]["storage"];
 // Canonical complete root backup/floor envelopes include the bounded
 // captured scope roster; the original 1 MiB local value cap is too small.
 let value=meta_protocol::receipt_archive_model::root_backup::max_encoded_bytes().unwrap()
  .max(meta_protocol::group_recovery_floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
  .max(meta_protocol::state_model::max_state_value_bytes().unwrap());
 assert!(value>1024*1024);
 let key=meta_protocol::state_model::max_state_key_bytes();
 let record=key.checked_add(value).unwrap();
 let mutation=key.checked_mul(2).unwrap().checked_add(value).unwrap();
 st["supported_features"]=serde_json::json!(201);st["batch_value_bytes"]=serde_json::json!(value.max(4*1024*1024));st["batch_total_bytes"]=serde_json::json!(64*1024*1024);
 st["snapshot"]["max_records"]=serde_json::json!(512);st["snapshot"]["max_stream_bytes"]=serde_json::json!(16*1024*1024);st["snapshot"]["max_value_bytes"]=serde_json::json!(value);
 st["apply"]["scan_bytes"]=serde_json::json!(record.max(2*1024*1024));st["artifact"]["stage_bytes"]=serde_json::json!(mutation.max(2*1024*1024));
 st["artifact"]["gc_bytes"]=serde_json::json!(mutation.max(2*1024*1024));st["artifact"]["artifact_bytes"]=serde_json::json!(64*1024*1024);
 st["artifact"]["max_inactive_records"]=serde_json::json!(1024);st["artifact"]["max_inactive_bytes"]=serde_json::json!(32*1024*1024);
 st["artifact"]["uniqueness_records"]=serde_json::json!(512);st["artifact"]["uniqueness_bytes"]=serde_json::json!(16*1024*1024);
 OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}
fn operator_key(root:&Path)->[u8;32]{
 openssl(root,&["genpkey","-algorithm","ED25519","-out","operator.key"]);
 openssl(root,&["pkey","-in","operator.key","-pubout","-outform","DER","-out","operator.der"]);
 let der=fs::read(root.join("operator.der")).unwrap();let prefix=[0x30,0x2a,0x30,0x05,0x06,0x03,0x2b,0x65,0x70,0x03,0x21,0x00];
 der.strip_prefix(&prefix).unwrap().try_into().unwrap()
}
fn signed(root:&Path,key:[u8;32],body:&[u8],provider:&rustls::crypto::CryptoProvider,now:InstantValue)->Arc<VerifiedRootBootstrap>{
 private_file(&root.join("body.bin"),body);
 openssl(root,&["pkeyutl","-sign","-rawin","-inkey","operator.key","-in","body.bin","-out","operator.sig"]);
 let mut signed=body.to_vec();signed.extend(fs::read(root.join("operator.sig")).unwrap());
 Arc::new(VerifiedRootBootstrap::verify(&signed,&key,Sha256::digest(key).into(),provider,now).unwrap())
}
async fn current_leader(hosts:&[RunningHost],clock:Arc<dyn TrustedReadClock>,admin:[u8;32])->Arc<meta_raft::node::RunningGroup>{
 tokio::time::timeout(Duration::from_secs(20),async{
  loop{for host in hosts{
    let group=host.group(b"root").unwrap();if group.is_local_leader().await{
      let now=clock.now().unwrap();let deadline=ReadDeadline::start(now,shift(now,1)).unwrap();
      if matches!(group.root_backup_recovery_status(admin,clock.clone(),deadline).await,Ok(RootBackupRecoveryStatus::Idle)){return group}
    }
   }
   tokio::time::sleep(Duration::from_millis(50)).await;
  }
 }).await.expect("actual root peer quorum leader")
}
#[tokio::test(flavor="multi_thread",worker_threads=8)]
async fn actual_signed_three_root_voters_ready_restart_before_release(){
 let path=std::env::temp_dir().join(format!("pangrova-signed-root-restart-{}",std::process::id()));private(&path);
 let root=Fixture(fs::canonicalize(path).unwrap());let dir=&root.0;
 openssl(dir,&["req","-x509","-newkey","ec","-pkeyopt","ec_paramgen_curve:P-256","-nodes","-subj","/CN=Pangrova Test Root","-keyout","ca.key","-out","ca.pem","-days","1"]);
 private_file(&dir.join("leaf.ext"),b"subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\nbasicConstraints=CA:FALSE\n");
 let sockets=(0..7).map(|_|port()).collect::<Vec<_>>();let addrs=sockets.iter().map(|s|s.local_addr().unwrap()).collect::<Vec<_>>();
 let admin_cert=cert(dir,"admin");let provider_cert=cert(dir,"provider");let mut nodes=Vec::new();
 for n in 0..3u64{
  private(&dir.join(format!("node-{n}")));let leaf=cert(dir,&format!("peer-{n}"));cert(dir,&format!("user-{n}"));
  nodes.push(ReplicaNode{placement:GroupPlacementIdentity{cluster_incarnation:b"actual-signed-root".to_vec(),group_id:b"root".to_vec(),node_id:n,storage_generation:1},
   voter:true,failure_domain:format!("zone-{n}"),peer_endpoint:format!("https://{}",addrs[n as usize]),peer_certificate_sha256:leaf,process_incarnation:format!("process-{n}").into_bytes()});
 }
 // The actual sole product Cargo feature selects AWS-LC, as the formal
 // lock/source qualification independently proves. No fallback provider.
 let crypto=Arc::new(rustls::crypto::aws_lc_rs::default_provider());
 let advancing=Arc::new(AdvancingClock::default());let clock:Arc<dyn TrustedReadClock>=advancing.clone();let now=clock.now().unwrap();
 let descriptor=GroupDescriptor{cluster_incarnation:b"actual-signed-root".to_vec(),group_id:b"root".to_vec(),replica_nodes:nodes,
  voter_configs:vec![vec![0,1,2]],membership_log_id:PersistedLogId{term:0,node_id:0,index:0},minimum_distinct_voter_domains:3,capability_set:201};
 let key=operator_key(dir);let body=RootGenesisBody{operator_signer_sha256:Sha256::digest(key).into(),group:descriptor.clone(),admin:RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:descriptor.cluster_incarnation.clone(),certificate_sha256:admin_cert,
  role:RootActorRole::Administrator,logical_id:"admin".into(),process_incarnation:"admin-inc".into(),worker_admission_domain_id:None,
  root_authority_epoch:1,registry_authority_epoch:1,active:true,allowed_scopes:vec![ROOT_DIRECTORY_SCOPE.to_vec()]},
  directory_budget:DirectoryBudget{max_groups:1,max_scopes:1,max_transfers:1,max_actors:3,max_bytes:128*1024,groups:0,scopes:0,transfers:0,actors:0,bytes:0,reserved_group_bytes:0},
  receipt_budget:ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:64*1024,used_count:0,used_bytes:0},
  max_group_records:512,max_group_bytes:16*1024*1024,unreleased_max_log_entries:128,unreleased_max_log_bytes:256*1024*1024,clock:now,
  archive_namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[7;32],key_prefix:"actual/root".into()},
  min_hot_replay_millis:1000,min_archive_protection_millis:60000,max_object_bytes:8*1024*1024,max_leaf_bytes:8192};
 // Archive receipts/index have the canonical 8 MiB object cap. The
 // independent sealed snapshot stream retains its original 16 MiB cap.
 let mut unsupported=body.clone();unsupported.max_object_bytes=16*1024*1024;
 assert_eq!(RootGenesisCommand::from_body(&unsupported),Err(meta_protocol::storage_model::CodecError::Bounds));
 let command=RootGenesisCommand::from_body(&body).unwrap();
 let manifest=RootBootstrapManifest{descriptor:descriptor.clone(),initializer_node_id:0,root_genesis_sha256:command.digest().unwrap(),
  unreleased_max_log_entries:body.unreleased_max_log_entries,unreleased_max_log_bytes:body.unreleased_max_log_bytes,
  not_before:shift(now,-1),expires_at:shift(now,180)};
 let verified=signed(dir,key,&manifest.canonical_bytes().unwrap(),crypto.as_ref(),now);
 // Keep provider port reserved and deliberately no provider service. Ready
 // requires actual three root peers, not a fabricated provider or floor.
 let mut sockets=sockets;let provider_socket=sockets.pop().unwrap();let provider=provider_socket.local_addr().unwrap();drop(sockets);
 // Preserve the formerly insufficient local physical limit as a genuine
 // negative through the same real signed root startup preflight. No group
 // directory may be created by this failed preflight.
 let mut insufficient=config(dir,0,addrs[0],addrs[3],provider,provider_cert).validate().unwrap();
 insufficient.groups[0].storage.snapshot.max_value_bytes=1024*1024;
 let denied=runtime::start_root(insufficient,RootStart::Fresh,verified.clone(),command.clone(),b"process-0",
  Arc::new(CurrentRootAuthority::new(clock.clone())),clock.clone(),crypto.clone()).await;
 match denied{Err(e)=>assert_eq!(e.to_string(),"local physical snapshot cannot cover original backup/floor authority"),Ok(_)=>panic!("undersized local root snapshot unexpectedly started")}
 assert!(!dir.join("node-0").join("group-zero").exists());
 let mut starts=tokio::task::JoinSet::new();
 for n in 0..3u64{let c=config(dir,n,addrs[n as usize],addrs[3+n as usize],provider,provider_cert).validate().unwrap();let v=verified.clone();let cmd=command.clone();let crypto=crypto.clone();let clock=clock.clone();
  starts.spawn(async move{runtime::start_root(c,RootStart::Fresh,v,cmd,format!("process-{n}").as_bytes(),Arc::new(CurrentRootAuthority::new(clock.clone())),clock,crypto).await});
 }
 let mut boots=Vec::new();while let Some(r)=starts.join_next().await{boots.push(r.unwrap().unwrap());}
 // Actual Genesis only, not Ready. Try only the explicit known
 // not-local-leader result; any submitted unknown is a real test failure.
 tokio::time::timeout(Duration::from_secs(20),async{
  loop{for bootstrap in &mut boots{
    match bootstrap.propose_genesis().await{
     Ok(meta_protocol::command_model::TypedResponse::ControlApplied{..})=>return,
     Ok(other)=>panic!("unexpected actual root Genesis result: {other:?}"),
     Err(e) if e.to_string()=="root peer listener inactive or not current local leader"=>(),
     Err(e)=>panic!("actual root Genesis outcome unavailable: {e}"),
    }
   }tokio::time::sleep(Duration::from_millis(50)).await;
  }
 }).await.expect("actual elected root Genesis proposal");
 tokio::time::timeout(Duration::from_secs(20),async{
  loop{let mut all=true;for b in &boots{all&=matches!(b.status().await.unwrap(),meta_raft::node::RootBootstrapStatus::Committed(_));assert!(!b.is_ready().await.unwrap());}
   if all{return}tokio::time::sleep(Duration::from_millis(50)).await;
  }
 }).await.expect("all actual original voters committed Genesis before Ready");
 let mut closing=tokio::task::JoinSet::new();for b in boots{closing.spawn(b.shutdown());}while let Some(r)=closing.join_next().await{r.unwrap().unwrap();}
 // Ordinary existing-root startup must not disguise actual pending Genesis
 // as Ready. Same original files are then reopened only by explicit signed
 // pending recovery using the still-current original enrollment.
 let denied=config(dir,0,addrs[0],addrs[3],provider,provider_cert).validate().unwrap();
 assert!(runtime::start_existing_root(denied,b"root",b"process-0",Arc::new(CurrentRootAuthority::new(clock.clone())),crypto.clone(),clock.clone()).await.is_err());
 let mut resumes=tokio::task::JoinSet::new();
 for n in 0..3u64{let c=config(dir,n,addrs[n as usize],addrs[3+n as usize],provider,provider_cert).validate().unwrap();let v=verified.clone();let cmd=command.clone();let crypto=crypto.clone();let clock=clock.clone();
  resumes.spawn(async move{runtime::start_root(c,RootStart::ResumePending,v,cmd,format!("process-{n}").as_bytes(),Arc::new(CurrentRootAuthority::new(clock.clone())),clock,crypto).await});
 }
 let mut boots=Vec::new();while let Some(r)=resumes.join_next().await{boots.push(r.unwrap().unwrap());}
 let mut ready=tokio::task::JoinSet::new();
 for mut b in boots{ready.spawn(async move{b.await_initial_ready(Duration::from_secs(45)).await.unwrap();b.into_committed().await});}
 let mut hosts=Vec::new();while let Some(r)=ready.join_next().await{hosts.push(r.unwrap().unwrap());}
 assert_eq!(hosts.len(),3);
 let leader=current_leader(&hosts,clock.clone(),admin_cert).await;
 let deadline=ReadDeadline::start_recovery(clock.now().unwrap(),shift(clock.now().unwrap(),10),Duration::from_secs(10)).unwrap();
 assert!(matches!(leader.root_backup_recovery_status(admin_cert,clock.clone(),deadline).await.unwrap(),RootBackupRecoveryStatus::Idle));
 assert!(!leader.hydrate_current_recovery_floor(deadline).await.unwrap());
 drop(leader);
 let mut closing=tokio::task::JoinSet::new();for h in hosts{closing.spawn(h.shutdown());}while let Some(r)=closing.join_next().await{r.unwrap().unwrap();}
 advancing.offset.store(181,Ordering::Release);
 assert!(verified.require_current(clock.now().unwrap()).is_err());
 // Actual Ready committed, signed bootstrap now expired, every process stopped, same original local
 // cert/process enrollment reopened WITHOUT signed input. No genesis replay.
 let mut reopened=tokio::task::JoinSet::new();
 for n in 0..3u64{let c=config(dir,n,addrs[n as usize],addrs[3+n as usize],provider,provider_cert).validate().unwrap();let clock=clock.clone();let crypto=crypto.clone();
  reopened.spawn(async move{runtime::start_existing_root(c,b"root",format!("process-{n}").as_bytes(),Arc::new(CurrentRootAuthority::new(clock.clone())),crypto,clock).await});
 }
 let mut hosts=Vec::new();while let Some(r)=reopened.join_next().await{hosts.push(r.unwrap().unwrap());}
 assert_eq!(hosts.len(),3);let leader=current_leader(&hosts,clock.clone(),admin_cert).await;
 let deadline=ReadDeadline::start_recovery(clock.now().unwrap(),shift(clock.now().unwrap(),10),Duration::from_secs(10)).unwrap();
 assert!(matches!(leader.root_backup_recovery_status(admin_cert,clock.clone(),deadline).await.unwrap(),RootBackupRecoveryStatus::Idle));
 assert_eq!(leader.local_root_peer_descriptor().await.unwrap(),descriptor);
 assert!(!leader.hydrate_current_recovery_floor(deadline).await.unwrap());
 drop(leader);let mut closing=tokio::task::JoinSet::new();for h in hosts{closing.spawn(h.shutdown());}while let Some(r)=closing.join_next().await{r.unwrap().unwrap();}
 drop(provider_socket);
}
