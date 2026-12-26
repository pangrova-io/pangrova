//! Sole actual Meta server process. Explicit signed fresh/resume or ordinary
//! Ready-existing root startup; no fallback creation or old service runtime.
mod shutdown_signal;
use std::{io,path::Path,sync::Arc,time::Duration};
use meta_server::{config::OperatorConfig,bootstrap_input::VerifiedBootstrapInput,current_root_authority::CurrentRootAuthority,
 runtime::{self,RootStart,TargetStart},system_clock::SystemReadClock};
use meta_raft::state_machine::{TrustedReadClock,read_deadline::ReadDeadline};
use meta_protocol::{command_model::InstantValue,storage_model::PersistedLogId};
use tokio::time::Instant;
fn invalid()->io::Error{io::Error::new(io::ErrorKind::InvalidInput,
 "usage: meta-server <serve|root-recover|fresh-root|resume-root|fresh-target|resume-target|prepare-genesis|probe-ready|probe-remote-ready|submit-root-emergency|resolve-root-emergency> ...")}
fn end(cap:Duration)->io::Result<Instant>{Instant::now().checked_add(cap).ok_or_else(invalid)}
fn deadline(clock:&dyn TrustedReadClock,cap:Duration)->io::Result<ReadDeadline>{
 let t=clock.now()?;let n=u64::from(t.nano)+u64::from(cap.subsec_nanos());
 let sec=cap.as_secs().checked_add(n/1_000_000_000).and_then(|v|i64::try_from(v).ok()).ok_or_else(invalid)?;
 let absolute=InstantValue{epoch_second:t.epoch_second.checked_add(sec).ok_or_else(invalid)?,nano:(n%1_000_000_000) as u32};
 ReadDeadline::start_recovery(t,absolute,cap).map_err(|_|invalid())
}
fn decimal_u64(text:&str)->io::Result<u64>{
 if text.is_empty()||text.len()>20||!text.bytes().all(|b|b.is_ascii_digit()){return Err(invalid())}
 text.parse().map_err(|_|invalid())
}
/// Fixed worker stack for the sole product runtime. The mounted mTLS peer,
/// user and provider services plus Raft replication produce deep poll frames
/// for multi-voter requests; the 2 MiB Tokio default aborts the process with
/// a stack overflow in unoptimized builds and leaves no margin for larger
/// production frames. Virtual reservation is per worker thread; pages are
/// committed only when used.
const WORKER_STACK_BYTES:usize=8*1024*1024;
fn main()->io::Result<()>{
 tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(WORKER_STACK_BYTES).build()?.block_on(serve())
}
async fn serve()->io::Result<()>{
 let args=std::env::args().skip(1).collect::<Vec<_>>();
 if args.as_slice()==["--version"]{println!("meta-server {}",env!("CARGO_PKG_VERSION"));return Ok(())}
 if args.first().is_some_and(|v|v=="prepare-genesis"){
  let digest=meta_server::genesis_bundle::run(&args)?;
  for byte in digest{print!("{byte:02x}")}
  println!();return Ok(())
 }
 if args.first().is_some_and(|v|v=="probe-ready"){
  rustls::crypto::aws_lc_rs::default_provider().install_default().map_err(|_|io::Error::other("actual TLS crypto provider already installed"))?;
  let proof=meta_server::readiness_probe::run(&args).await?;
  println!("{}",proof.to_json());return Ok(())
 }
 if args.first().is_some_and(|v|v=="probe-remote-ready"){
  rustls::crypto::aws_lc_rs::default_provider().install_default().map_err(|_|io::Error::other("actual TLS crypto provider already installed"))?;
  let proof=meta_server::readiness_probe::run_remote(&args).await?;
  println!("{}",proof.to_json());return Ok(())
 }
 if args.first().is_some_and(|v|matches!(v.as_str(),"submit-root-emergency"|"resolve-root-emergency")){
  rustls::crypto::aws_lc_rs::default_provider().install_default().map_err(|_|io::Error::other("actual TLS crypto provider already installed"))?;
  let receipt=meta_server::root_emergency_operator::run(&args).await?;
  for byte in receipt{print!("{byte:02x}")}
  println!();return Ok(())
 }
 if ![4,8].contains(&args.len())||args.iter().any(|a|a.len()>4096){return Err(invalid())}
 let mode_arg=args[0].clone();
 let mode=mode_arg.as_str();
 if !matches!(mode,"serve"|"root-recover"|"fresh-root"|"resume-root"|"fresh-target"|"resume-target")||
  (matches!(mode,"fresh-root"|"resume-root"|"fresh-target"|"resume-target")!=(args.len()==8)){return Err(invalid())}
 meta_server::observability::emit("startup_begin",mode,&args[2],"starting",None,None);
 let event_mode=mode_arg.clone();
 let event_group=args[2].clone();
 let ready_flag=Arc::new(std::sync::atomic::AtomicBool::new(false));
 let ready_probe=ready_flag.clone();
 let startup:io::Result<()>=async move{
 let mode=mode_arg.as_str();
 let mut signals=shutdown_signal::ShutdownSignals::install()?;
 // Exactly the qualified one product provider; no alternative crypto
 // fallback. Also used by tonic standard handshake and signed bootstrap.
 let provider=rustls::crypto::aws_lc_rs::default_provider();
 provider.clone().install_default().map_err(|_|io::Error::other("actual TLS crypto provider already installed"))?;
 let provider=Arc::new(provider);
 let clock:Arc<dyn TrustedReadClock>=Arc::new(SystemReadClock::default());
 let current=Arc::new(CurrentRootAuthority::new(clock.clone()));
 let mut config=OperatorConfig::load(Path::new(&args[1]))?.validate()?;
 let root_id=OperatorConfig::decode_identity_hex(&args[2])?;
 let process=OperatorConfig::decode_identity_hex(&args[3])?;
 let startup=config.startup_timeout();let shutdown=config.shutdown_timeout();let recovery=config.recovery_timeout();
 if config.is_remote_only(){
  if !matches!(mode,"serve"|"fresh-target"|"resume-target"){return Err(invalid())}
  let result=if mode=="serve"{
   let host=runtime::start_remote_host(config,&process,clock.clone(),provider).await?;
   ready_probe.store(true,std::sync::atomic::Ordering::Release);
   meta_server::observability::emit("listener_ready",mode,&args[2],"ok",None,None);
   signals.wait().await?;
   meta_server::observability::emit("shutdown_begin",mode,&args[2],"draining",None,None);
   let stop=end(shutdown)?;
   let outcome=signals.drain(host.shutdown(),stop).await;
   match &outcome{
    Ok(())=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"ok",None,None),
    Err(e)=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"error",Some(meta_server::observability::error_class(e)),None),
   }
   outcome
  }else{
   let root_created=PersistedLogId{term:decimal_u64(&args[5])?,node_id:decimal_u64(&args[6])?,index:decimal_u64(&args[7])?};
   if root_created.index==0{return Err(invalid())}
   let target=runtime::start_pending_target(config,&root_id,&process,Path::new(&args[4]),root_created,
    if mode=="fresh-target"{TargetStart::Fresh}else{TargetStart::ResumePending},clock.clone(),provider).await?;
   meta_server::observability::emit("bootstrap_ready",mode,&args[2],"ok",None,None);
   let activated={
    let activation=target.await_activated(startup);tokio::pin!(activation);
    tokio::select!{
     result=&mut activation=>Some(result),
     signal=signals.wait()=>{signal?;None}
    }
   };
   let applied=match activated{
    Some(Ok(placement))=>Some(placement.root_applied.index),
    Some(Err(error))=>{
     let stop=end(shutdown)?;let _=signals.drain(target.shutdown(),stop).await;
     return Err(error)
    }
    None=>{
     meta_server::observability::emit("shutdown_begin",mode,&args[2],"draining",None,None);
     let stop=end(shutdown)?;
     let outcome=signals.drain(target.shutdown(),stop).await;
     match &outcome{
      Ok(())=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"ok",None,None),
      Err(e)=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"error",Some(meta_server::observability::error_class(e)),None),
     }
     return outcome
    }
   };
   ready_probe.store(true,std::sync::atomic::Ordering::Release);
   meta_server::observability::emit("listener_ready",mode,&args[2],"ok",None,applied);
   signals.wait().await?;
   meta_server::observability::emit("shutdown_begin",mode,&args[2],"draining",None,None);
   let stop=end(shutdown)?;
   let outcome=signals.drain(target.shutdown(),stop).await;
   match &outcome{
    Ok(())=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"ok",None,None),
    Err(e)=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"error",Some(meta_server::observability::error_class(e)),None),
   }
   outcome
  };
  return result;
  }
 let user=config.take_user_listener()?;
 let (host,genesis_index)=if matches!(mode,"fresh-root"|"resume-root"){
  let pin:[u8;32]=OperatorConfig::decode_identity_hex(&args[7])?.try_into().map_err(|_|invalid())?;
  let input=VerifiedBootstrapInput::load(Path::new(&args[4]),Path::new(&args[5]),Path::new(&args[6]),pin,provider.as_ref(),
   clock.now()?,meta_protocol::bootstrap_model::MAX_SIGNED_ROOT_BOOTSTRAP_BYTES)?;
  if input.verified.manifest().descriptor.group_id!=root_id{return Err(invalid())}
  let mut boot=runtime::start_root(config,if mode=="fresh-root"{RootStart::Fresh}else{RootStart::ResumePending},
   input.verified,input.command,&process,current,clock.clone(),provider.clone()).await?;
  tokio::select!{
   result=boot.await_initial_ready(startup)=>{if let Err(e)=result{let _=boot.shutdown().await;return Err(e)}},
   signal=signals.wait()=>{signal?;return signals.drain(boot.shutdown(),end(shutdown)?).await}
  }
  let index=match boot.status().await?{meta_raft::node::RootBootstrapStatus::Committed(id)=>Some(id.index),_=>None};
  (boot.into_committed().await?,index)
 }else{
  (runtime::start_existing_root(config,&root_id,&process,current,provider.clone(),clock.clone()).await?,None)
 };
 let mut host=host.start_user_listener(&root_id,user,clock.clone(),provider).await?;
 ready_probe.store(true,std::sync::atomic::Ordering::Release);
 meta_server::observability::emit("listener_ready",mode,&args[2],"ok",None,genesis_index);
 if mode=="root-recover"{
  let result=tokio::select!{
   result=host.run_root_recovery(deadline(clock.as_ref(),recovery)?)=>Some(result),
   signal=signals.wait()=>{signal?;None}
  };
  if let Some(result)=result{
   match result{
    Ok(out)=>{eprintln!("root recovery release committed at {}",out.released_at.index);
        if let Err(error)=out.floor_hydration{let stop=end(shutdown)?;let _=signals.drain(host.shutdown_at(stop),stop).await;return Err(error);}
    },
    Err(error)=>{let stop=end(shutdown)?;let _=signals.drain(host.shutdown_at(stop),stop).await;return Err(error);}
   }
  }else{let stop=end(shutdown)?;return signals.drain(host.shutdown_at(stop),stop).await}
 }
 host.start_floor_maintenance()?;
 signals.wait().await?;
 meta_server::observability::emit("shutdown_begin",mode,&args[2],"draining",None,None);
 let stop=end(shutdown)?;
 let outcome=signals.drain(host.shutdown_at(stop),stop).await;
 match &outcome{
  Ok(())=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"ok",None,None),
  Err(e)=>meta_server::observability::emit("shutdown_complete",mode,&args[2],"error",Some(meta_server::observability::error_class(e)),None),
 }
 outcome
}.await;
if let Err(error)=&startup{
 if !ready_flag.load(std::sync::atomic::Ordering::Acquire){
  meta_server::observability::emit("startup_failed",&event_mode,&event_group,"error",Some(meta_server::observability::error_class(error)),None);
 }
}
startup
}
