//! Actual OpenRaft 0.10.2 suite builder. The only injectable part is the
//! constructor for the real typed state-machine owner (no fake storage).
//! Each official test gets fresh actual physical storage. Multiple builds
//! inside the snapshot transfer case represent different replicas of the SAME
//! logical fixture group, not an unauthorized cross-group snapshot.
use super::{CanonicalLogCodec,StoreAdapter,StoreLimits};
use crate::codec::MetaConfig;
use meta_protocol::{command_model::TypedResponse,state_model::GroupPlacementIdentity};
use meta_storage::{GroupDb,GroupDirectory};
use openraft::{
    storage::RaftStateMachine,
    testing::log::{ApplicationStoreBuilder,ApplicationSuite,StoreBuilder,Suite},
    type_config::{alias::EntryOf,TypeConfigExt},
    StorageError,
};
use std::{
    ffi::OsStr,fmt::Debug,fs,future::Future,io,
    marker::PhantomData,path::PathBuf,
    sync::{atomic::{AtomicU64,Ordering},Arc},time::{SystemTime,UNIX_EPOCH},
};
use tokio::sync::Semaphore;

type LogStore=StoreAdapter<MetaConfig,CanonicalLogCodec>;
fn ioerr(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn storage_error(e:io::Error)->StorageError<MetaConfig>{StorageError::read(MetaConfig::err_from_error(&e))}
fn private_directory(path:&PathBuf)->io::Result<()>{
    let mut d=fs::DirBuilder::new();
    #[cfg(unix)] {use std::os::unix::fs::DirBuilderExt;d.mode(0o700);}
    d.create(path)
}

/// Only a trusted test-owned fresh root; never a user or actual production path.
pub struct SuiteDirectory(PathBuf);
impl SuiteDirectory {
    fn fresh()->io::Result<Self>{
        let root=fs::canonicalize(std::env::temp_dir())?.join(format!("pangrova-official-storage-{}-{}",
            std::process::id(),SystemTime::now().duration_since(UNIX_EPOCH).map_err(ioerr)?.as_nanos()));
        private_directory(&root)?;
        Ok(Self(root))
    }
    fn child(&self,index:u64)->io::Result<Self>{
        let path=self.0.join(format!("fixture-{index}"));
        private_directory(&path)?;
        Ok(Self(path))
    }
}
impl Drop for SuiteDirectory {
    fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}
}

/// Exact fixture group resources for the actual typed state-machine
/// constructor/verified snapshot setup. No raw mutation RPC or test-only
/// production mode is provided.
pub struct FreshGroup {
    pub directory:GroupDirectory,
    pub placement:GroupPlacementIdentity,
}

pub struct NativeSuiteBuilder<SM,F,Fut> {
    root:SuiteDirectory, next:AtomicU64, codec:CanonicalLogCodec,limits:StoreLimits,
    cluster_incarnation:Vec<u8>,group_id:Vec<u8>,
    permits:Arc<Semaphore>,state_factory:F,_state:PhantomData<fn()->(SM,Fut)>,
}
impl<SM,F,Fut> NativeSuiteBuilder<SM,F,Fut>
where SM:RaftStateMachine<MetaConfig>, F:Fn(FreshGroup)->Fut+Send+Sync,
      Fut:Future<Output=io::Result<(GroupDb,SM)>>+Send {
    pub fn new(codec:CanonicalLogCodec,limits:StoreLimits,permits:Arc<Semaphore>,state_factory:F)->io::Result<Self>{
        let root=SuiteDirectory::fresh()?;
        let cluster_incarnation=root.0.file_name().ok_or_else(||io::Error::other("missing fixture root component"))?
            .to_str().ok_or_else(||io::Error::other("invalid fixture identity"))?.as_bytes().to_vec();
        Ok(Self{root,next:AtomicU64::new(0),codec,limits,cluster_incarnation,
            group_id:b"official-suite-fixture-group".to_vec(),permits,state_factory,_state:PhantomData})
    }
    pub fn fixture_scope(&self)->(&[u8],&[u8]){(&self.cluster_incarnation,&self.group_id)}
    /// Invoke the **unmodified upstream** suite against the real owners.
    /// If its intentionally sparse recovery fixtures conflict with strict
    /// V17 apply semantics, retain the actual failure; no skip or retry.
    pub async fn run_official(self)->Result<(),StorageError<MetaConfig>>{
        Suite::test_all(self).await
    }
    async fn build_fresh(&self)->io::Result<(SuiteDirectory,LogStore,SM)>{
        let next=self.next.fetch_update(Ordering::AcqRel,Ordering::Acquire,|n|n.checked_add(1))
            .map_err(|_|io::Error::other("suite fixture identity exhausted"))?;
        let root=self.root.child(next)?;
        let directory=GroupDirectory::new(&root.0,OsStr::new("data")).map_err(ioerr)?;
        let placement=GroupPlacementIdentity{cluster_incarnation:self.cluster_incarnation.clone(),
            group_id:self.group_id.clone(),node_id:next,storage_generation:1};
        // Real StateMachine::create_new is the ONLY provisioning path in
        // the factory. No independently created or raw-seeded group DB.
        let identity=crate::state_machine::physical_identity(&placement)?;
        let (db,state)=(self.state_factory)(FreshGroup{directory,placement}).await?;
        db.require_identity(&identity).map_err(ioerr)?;
        let logs=StoreAdapter::<MetaConfig,_>::open(db,self.codec,self.limits,self.permits.clone()).await?;
        Ok((root,logs,state))
    }
}
impl<SM,F,Fut> StoreBuilder<MetaConfig,LogStore,SM,SuiteDirectory> for NativeSuiteBuilder<SM,F,Fut>
where SM:RaftStateMachine<MetaConfig>, F:Fn(FreshGroup)->Fut+Send+Sync,
      Fut:Future<Output=io::Result<(GroupDb,SM)>>+Send {
    async fn build(&self)->Result<(SuiteDirectory,LogStore,SM),StorageError<MetaConfig>>{
        self.build_fresh().await.map_err(storage_error)
    }
}

/// One concrete application workload supplies independent logical expected
/// responses/state and reads the actual selected state-machine state. It does
/// not replace storage or apply. The normal fixture constructor may install
/// a verified test-only initial snapshot under the real owner.
pub trait ApplicationCase<SM>:Send+Sync {
    type State:Debug+Eq+Send;
    fn entries(&self)->Vec<EntryOf<MetaConfig>>;
    fn expected_responses(&self)->Vec<TypedResponse>;
    fn expected_state(&self)->Self::State;
    fn read_state(&self,state:&mut SM)->impl Future<Output=io::Result<Self::State>>+Send;
}
pub struct NativeApplicationBuilder<SM,F,Fut,A>{
    storage:NativeSuiteBuilder<SM,F,Fut>,case:A,
}
impl<SM,F,Fut,A> NativeApplicationBuilder<SM,F,Fut,A>
where SM:RaftStateMachine<MetaConfig>, F:Fn(FreshGroup)->Fut+Send+Sync,
      Fut:Future<Output=io::Result<(GroupDb,SM)>>+Send,A:ApplicationCase<SM> {
    pub fn new(storage:NativeSuiteBuilder<SM,F,Fut>,case:A)->Self{Self{storage,case}}
    /// Actual upstream compares one batch, individual entries and uneven
    /// grouping, including responses, complete expected state and applied/membership.
    pub async fn run_official(&self)->io::Result<()>{ApplicationSuite::test_all(self).await}
}
impl<SM,F,Fut,A> StoreBuilder<MetaConfig,LogStore,SM,SuiteDirectory> for NativeApplicationBuilder<SM,F,Fut,A>
where SM:RaftStateMachine<MetaConfig>, F:Fn(FreshGroup)->Fut+Send+Sync,
      Fut:Future<Output=io::Result<(GroupDb,SM)>>+Send,A:ApplicationCase<SM> {
    async fn build(&self)->Result<(SuiteDirectory,LogStore,SM),StorageError<MetaConfig>>{
        self.storage.build().await
    }
}
impl<SM,F,Fut,A> ApplicationStoreBuilder<MetaConfig,LogStore,SM,SuiteDirectory> for NativeApplicationBuilder<SM,F,Fut,A>
where SM:RaftStateMachine<MetaConfig>, F:Fn(FreshGroup)->Fut+Send+Sync,
      Fut:Future<Output=io::Result<(GroupDb,SM)>>+Send,A:ApplicationCase<SM> {
    type State=A::State;
    fn entries(&self)->Vec<EntryOf<MetaConfig>>{self.case.entries()}
    fn expected_responses(&self)->Vec<TypedResponse>{self.case.expected_responses()}
    fn expected_state(&self)->Self::State{self.case.expected_state()}
    async fn read_state(&self,state_machine:&mut SM)->io::Result<Self::State>{self.case.read_state(state_machine).await}
}

mod concrete {
    use super::*;
    use super::super::renewal_case::{LogicalState,RenewalCase};
    use crate::state_machine::{ApplyLimits,SnapshotRuntimeLimits,StateMachine};
    use meta_protocol::{command_model::FEATURE_RENEW_OWNED,entry_model::EntryLimits,snapshot_model::SnapshotLimits,storage_model::MembershipLimits};
    use meta_storage::BatchLimits;
    use openraft::{impls::leader_id_adv::LeaderId,LogId};
    use std::time::Duration;

    #[derive(Clone,Copy)]
    pub(super) struct Config { pub(super) log:StoreLimits,pub(super) entry:EntryLimits,apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits }
    pub(super) fn config()->Config {
        let membership=MembershipLimits{max_configs:4,max_voters_per_config:16,max_nodes:32,max_endpoint_bytes:256,max_payload_bytes:4096};
        Config {
            log:StoreLimits{batch:BatchLimits::new(512,4096,262144,16*1024*1024).unwrap(),
                max_entries:128,max_bytes:1024*1024,page_entries:16,page_bytes:131072,recovery_timeout:Duration::from_secs(60)},
            entry:EntryLimits{max_entry_payload_bytes:65536,max_command_bytes:32768,membership,supported_features:FEATURE_RENEW_OWNED},
            apply:ApplyLimits{max_anchors:16,max_receipt_bytes:32768,scan_records:17,scan_bytes:1024*1024},
            snapshot:SnapshotLimits{membership,supported_features:FEATURE_RENEW_OWNED,max_manifest_bytes:65536,
                max_records:128,max_stream_bytes:2*1024*1024,max_key_bytes:2048,max_value_bytes:131072},
            runtime:SnapshotRuntimeLimits{stage_records:16,stage_bytes:2*1024*1024,artifact_files:32,artifact_bytes:32*1024*1024,
                max_inactive_records:512,max_inactive_bytes:8*1024*1024,gc_records:16,gc_bytes:2*1024*1024,
                uniqueness_records:128,uniqueness_bytes:2*1024*1024},
        }
    }
    pub(super) async fn create(fresh:FreshGroup,c:Config,permits:Arc<Semaphore>)->io::Result<(GroupDb,StateMachine)>{
        StateMachine::create_new(&fresh.directory,&fresh.placement,c.log.batch,c.entry,c.apply,c.snapshot,c.runtime,permits).await
    }
    #[tokio::test(flavor="multi_thread",worker_threads=2)]
    async fn actual_unmodified_official_openraft_storage_suite() {
        let c=config();let permits=Arc::new(Semaphore::new(2));let factory_permits=permits.clone();
        let builder=NativeSuiteBuilder::new(CanonicalLogCodec::new(c.entry),c.log,permits,
            move|fresh|create(fresh,c,factory_permits.clone())).unwrap();
        // Intentionally unmodified: record actual upstream fixture mismatch
        // if strict initial-zero/contiguous application rejects sparse setup.
        builder.run_official().await.unwrap();
    }

    impl ApplicationCase<StateMachine> for RenewalCase {
        type State=LogicalState;
        fn entries(&self)->Vec<EntryOf<MetaConfig>>{RenewalCase::entries(self)}
        fn expected_responses(&self)->Vec<TypedResponse>{RenewalCase::expected_responses(self)}
        fn expected_state(&self)->Self::State{RenewalCase::expected_state(self).unwrap()}
        async fn read_state(&self,state:&mut StateMachine)->io::Result<Self::State>{state.qualification_records().await}
    }
    #[tokio::test(flavor="multi_thread",worker_threads=2)]
    async fn actual_official_openraft_application_suite() {
        let c=config();let permits=Arc::new(Semaphore::new(2));let factory_permits=permits.clone();
        let builder=NativeSuiteBuilder::new(CanonicalLogCodec::new(c.entry),c.log,permits,move|fresh|{
            let permits=factory_permits.clone();
            async move {
                // Seed only through actual original canonical SnapshotData
                // and ordinary selected StateMachine snapshot installation.
                let case=RenewalCase::new(&fresh.placement.cluster_incarnation,&fresh.placement.group_id);
                let (db,mut state)=create(fresh,c,permits).await?;
                let seed=state.fixture_snapshot(Some(LogId::new(LeaderId{term:0,node_id:0},0)),
                    Default::default(),case.seed_records()?).await?;
                state.install_snapshot(&seed.meta,seed.snapshot).await?;
                Ok((db,state))
            }
        }).unwrap();
        let (cluster,group)=builder.fixture_scope();
        let case=RenewalCase::new(cluster,group);
        NativeApplicationBuilder::new(builder,case).run_official().await.unwrap();
    }
}

#[path="official_fixture.rs"]
mod official_fixture;
