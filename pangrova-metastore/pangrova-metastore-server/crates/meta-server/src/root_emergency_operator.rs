//! Offline operator transport for the original signed emergency intent.
//! Does not open local Raft/storage or mint an administrator identity.
use std::{io,path::Path,sync::Arc,time::Duration};
use meta_protocol::{command_model::InstantValue,root_emergency::{RootEmergencyIntent,RootEmergencyReceipt,MAX_EMERGENCY_BODY_BYTES},rpc as wire};
use meta_raft::state_machine::TrustedReadClock;
use tonic::transport::{ClientTlsConfig,Endpoint,Identity};
use rustls::{RootCertStore,pki_types::{CertificateDer,pem::PemObject}};
use meta_service::peer_tls::PinnedPeerVerifier;
use crate::{config_model::{invalid,hex,read_local,TLS_FILE_MAX},system_clock::SystemReadClock};

pub const USAGE:&str="meta-server <submit-root-emergency|resolve-root-emergency> <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <new-admin.pem> <new-admin.key> <canonical-intent.bin> <raw-operator-public-key> <detached-signature> <timeout-ms>";
fn ioerr(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn parse_timeout(text:&str)->io::Result<Duration>{
    let millis=text.parse::<u64>().map_err(ioerr)?;
    if !(1..=5000).contains(&millis){return Err(invalid("operator RPC timeout must be 1..5000 ms"))}
    Ok(Duration::from_millis(millis))
}
fn wall_deadline(now:InstantValue,cap:Duration)->io::Result<InstantValue>{
    let n=u64::from(now.nano)+u64::from(cap.subsec_nanos());
    let s=cap.as_secs().checked_add(n/1_000_000_000).and_then(|v|i64::try_from(v).ok()).ok_or_else(||invalid("operator deadline overflow"))?;
    Ok(InstantValue{epoch_second:now.epoch_second.checked_add(s).ok_or_else(||invalid("operator deadline overflow"))?,nano:(n%1_000_000_000) as u32})
}
pub(crate) fn receipt_result(intent:&RootEmergencyIntent,result:wire::RootEmergencyRecoveryResponse)->io::Result<Vec<u8>>{
    use wire::root_emergency_recovery_response::Result;
    let Some(Result::Receipt(value))=result.result else{
        return Err(io::Error::new(io::ErrorKind::WouldBlock,"original emergency receipt unavailable; no new intent or automatic retry"));
    };
    let r=RootEmergencyReceipt::decode(&value.canonical_receipt,RootEmergencyReceipt::MAX_PAYLOAD_BYTES).map_err(ioerr)?;
    let cut=value.observed_applied.ok_or_else(||invalid("missing actual committed receipt cut"))?;
    let expected_version=match &intent.old_anchor{
        None=>1,
        Some(old)=>old.version.checked_add(1).ok_or_else(||invalid("original anchor version overflow"))?,
    };
    let a=&r.anchor;
    if a.owner_id!=intent.new_administrator.logical_id||a.owner_incarnation!=intent.new_administrator.process_incarnation
        ||a.fencing_token<=intent.old_anchor.as_ref().map_or(0,|v|v.token)||r.anchor_version!=expected_version
        ||a.acquired_at<intent.not_before||a.acquired_at>=intent.absolute_deadline
        ||a.expires_at!=meta_protocol::state_model::plus_millis(a.acquired_at,intent.lease_millis).map_err(ioerr)?{
        return Err(invalid("receipt anchor differs from exact original signed transition"));
    }
    if cut.term.is_none()||cut.node_id.is_none()||cut.index.is_none_or(|v|v<r.applied_revision)
        ||r.operation_id!=intent.operation_id||r.intent_sha256!=intent.digest().map_err(ioerr)?
        ||r.absolute_deadline!=intent.absolute_deadline||r.previous_certificate!=intent.old_certificate
        ||r.previous_enrollment_revision!=intent.old_enrollment_revision||r.new_certificate!=intent.new_administrator.certificate_sha256{
        return Err(invalid("receipt differs from exact original signed emergency"));
    }
    Ok(value.canonical_receipt)
}
pub async fn run(args:&[String])->io::Result<Vec<u8>>{run_with_clock(args,&SystemReadClock::default()).await}
pub(crate) async fn run_with_clock(args:&[String],clock:&dyn TrustedReadClock)->io::Result<Vec<u8>>{
    if args.len()!=11||args.iter().any(|v|v.len()>4096)||!matches!(args[0].as_str(),"submit-root-emergency"|"resolve-root-emergency"){return Err(invalid(USAGE))}
    let cap=parse_timeout(&args[10])?;
    let original=wire::SignedRootEmergencyIntent{
        canonical_body:read_local(Path::new(&args[7]),MAX_EMERGENCY_BODY_BYTES,false)?,
        operator_public_key:read_local(Path::new(&args[8]),32,false)?,
        detached_signature:read_local(Path::new(&args[9]),64,false)?,
    };
    if original.operator_public_key.len()!=32||original.detached_signature.len()!=64{return Err(invalid("invalid exact signed emergency dimensions"))}
    let intent=RootEmergencyIntent::decode(&original.canonical_body).map_err(ioerr)?;
    let endpoint=Endpoint::from_shared(args[1].clone()).map_err(ioerr)?;
    if endpoint.uri().scheme_str()!=Some("https")||endpoint.uri().authority().is_none()||endpoint.uri().path_and_query().is_some_and(|v|v.as_str()!="/")||args[2].is_empty(){return Err(invalid("explicit private HTTPS endpoint and TLS server name required"))}
    let expected_leaf:[u8;32]=hex(&args[3])?.try_into().map_err(|_|invalid("exact server leaf pin required"))?;
    if expected_leaf==[0;32]{return Err(invalid("nonzero exact server leaf pin required"))}
    let ca=read_local(Path::new(&args[4]),TLS_FILE_MAX,false)?;
    let mut roots=RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&ca){roots.add(cert.map_err(ioerr)?).map_err(ioerr)?;}
    let pin=PinnedPeerVerifier::new(Arc::new(roots),expected_leaf,Arc::new(rustls::crypto::aws_lc_rs::default_provider()))?;
    let tls=ClientTlsConfig::new().domain_name(&args[2])
        .identity(Identity::from_pem(read_local(Path::new(&args[5]),TLS_FILE_MAX,false)?,read_local(Path::new(&args[6]),TLS_FILE_MAX,true)?));
    let now=clock.now()?;
    let deadline=wall_deadline(now,cap)?;
    let request=async{
        let channel=endpoint.tls_config_with_verifier(tls,pin).map_err(ioerr)?.connect_timeout(cap).timeout(cap).connect().await.map_err(ioerr)?;
        let mut client=wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(channel);
        let result=if args[0]=="submit-root-emergency"{
            client.recover_root_administrator(wire::RecoverRootAdministratorRequest{original:Some(original)}).await.map_err(ioerr)?.into_inner()
        }else{
            client.resolve_root_administrator_recovery(wire::ResolveRootAdministratorRecoveryRequest{original:Some(original),absolute_deadline:Some(wire::AnchorInstant{epoch_second:Some(deadline.epoch_second),nano:Some(deadline.nano)})}).await.map_err(ioerr)?.into_inner()
        };
        receipt_result(&intent,result)
    };
    tokio::time::timeout(cap,request).await.map_err(|_|io::Error::new(io::ErrorKind::TimedOut,"original emergency outcome unknown; resolve exact original intent, never reissue automatically"))?
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn exact_operator_timeout_bound(){
        for bad in ["0","5001","-1","no"]{assert!(parse_timeout(bad).is_err())}
        assert_eq!(parse_timeout("1").unwrap(),Duration::from_millis(1));
        assert_eq!(parse_timeout("5000").unwrap(),Duration::from_secs(5));
        assert_eq!(wall_deadline(InstantValue{epoch_second:9,nano:999_000_000},Duration::from_millis(1)).unwrap(),InstantValue{epoch_second:10,nano:0});
        assert!(wall_deadline(InstantValue{epoch_second:i64::MAX,nano:999_000_000},Duration::from_millis(1)).is_err());
    }
}
