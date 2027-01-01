//! Actual Tonic TLS transport qualification only; returns explicit unavailable,
//! never invents a real Meta read or consensus barrier.
mod canonical_codec;
include!("generated/pangrova.protocol.meta.v1.rs");
#[cfg(test)]
mod tests{
 use super::*;
 const ANCHOR_METHOD_MAX:usize=16_384;
 use prost::Message;
 use std::{sync::{Arc,atomic::{AtomicUsize,Ordering}},time::Duration};
 use tonic::{Request,Response,Status,transport::{Certificate,ClientTlsConfig,Endpoint,Identity,Server,ServerTlsConfig}};
 use tokio::net::TcpListener;use tokio_stream::wrappers::TcpListenerStream;
 #[derive(Clone)]struct Service{calls:Arc<AtomicUsize>,expected:ReadCurrentExecutionAnchorRequest}
 #[tonic::async_trait]impl execution_owner_service_server::ExecutionOwnerService for Service{
   async fn read_current_execution_anchor(&self,request:Request<ReadCurrentExecutionAnchorRequest>)->Result<Response<ReadCurrentExecutionAnchorResponse>,Status>{
      self.calls.fetch_add(1,Ordering::SeqCst);
      if request.get_ref()!=&self.expected{return Err(Status::invalid_argument("fixture request binding"))}
      Ok(Response::new(ReadCurrentExecutionAnchorResponse{result:Some(read_current_execution_anchor_response::Result::Unavailable(CurrentAnchorUnavailable{reason:current_anchor_unavailable::Reason::Unavailable as i32}))}))
   }
   async fn read_worker_execution_authority(&self,_:Request<ReadWorkerExecutionAuthorityRequest>)->Result<Response<ReadWorkerExecutionAuthorityResponse>,Status>{Err(Status::unimplemented("original anchor transport probe only"))}
   async fn read_execution_ownership(&self,_:Request<ReadExecutionOwnershipRequest>)->Result<Response<ReadExecutionOwnershipResponse>,Status>{Err(Status::unimplemented("original anchor transport probe only"))}
   async fn mutate_execution_owner(&self,_:Request<ExecutionOwnerMutationRequest>)->Result<Response<ExecutionOwnerMutationResponse>,Status>{Err(Status::unimplemented("original anchor transport probe only"))}
   async fn resolve_execution_owner(&self,_:Request<ResolveExecutionOwnerRequest>)->Result<Response<ResolveExecutionOwnerResponse>,Status>{Err(Status::unimplemented("original anchor transport probe only"))}
 }
 fn fixture()->ReadCurrentExecutionAnchorRequest{ReadCurrentExecutionAnchorRequest{route:Some(ReadRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:b"scope".to_vec(),owner_epoch:Some(3),directory_revision:Some(5),authority_epoch:Some(7)}),execution_id:"exec-执行-𝄞".into(),absolute_deadline:Some(AnchorInstant{epoch_second:Some(1798110000),nano:Some(123456789)}),minimum_applied_revision:Some((1u64<<63)+3)}}
 #[tokio::test(flavor="current_thread")]
 async fn actual_mtls_canonical_raw_ingress_before_handler(){
   let path=std::path::PathBuf::from(std::env::var_os("PANGROVA_R0_CERT_DIR").expect("ephemeral fixture cert dir"));let read=|name|std::fs::read(path.join(name)).unwrap();
   let ca=Certificate::from_pem(read("ca.pem"));let cli=Identity::from_pem(read("client.pem"),read("client.key"));let srv=Identity::from_pem(read("server.pem"),read("server.key"));
   let tls=ServerTlsConfig::new().identity(srv).client_ca_root(ca.clone());
   let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let addr=listener.local_addr().unwrap();let(tx,rx)=tokio::sync::oneshot::channel::<()>();
   let expected=fixture();let calls=Arc::new(AtomicUsize::new(0));let service=Service{calls:calls.clone(),expected:expected.clone()};
   let task=tokio::spawn(async move{Server::builder().tls_config(tls).unwrap().add_service(execution_owner_service_server::ExecutionOwnerServiceServer::new(service).max_decoding_message_size(ANCHOR_METHOD_MAX).max_encoding_message_size(ANCHOR_METHOD_MAX)).serve_with_incoming_shutdown(TcpListenerStream::new(listener),async{let _=rx.await;}).await});
   let ep=Endpoint::from_shared(format!("https://{addr}")).unwrap().connect_timeout(Duration::from_secs(5)).timeout(Duration::from_secs(5));
   let channel=ep.clone().tls_config(ClientTlsConfig::new().domain_name("localhost").ca_certificate(ca.clone()).identity(cli.clone())).unwrap().connect().await.unwrap();
   let mut typed=execution_owner_service_client::ExecutionOwnerServiceClient::new(channel.clone()).max_decoding_message_size(ANCHOR_METHOD_MAX).max_encoding_message_size(ANCHOR_METHOD_MAX);
   let got=typed.read_current_execution_anchor(expected.clone()).await.unwrap().into_inner();assert!(matches!(got.result,Some(read_current_execution_anchor_response::Result::Unavailable(_))));assert_eq!(calls.load(Ordering::SeqCst),1);drop(typed);
   let canonical=expected.encode_to_vec();
   let mut unknown=canonical.clone();unknown.extend([0x98,0x06,1]);
   let mut duplicate=canonical.clone();duplicate.extend([0x12,0x01,b'x']);
   let mut duplicate_same=canonical.clone();duplicate_same.push(0x12);duplicate_same.push(expected.execution_id.len() as u8);duplicate_same.extend(expected.execution_id.as_bytes());
   // nested route: add unknown field within first length-delimited field
   assert_eq!(canonical[0],0x0a);let n=usize::from(canonical[1]);assert!(n<120);let mut duplicate_route=canonical.clone();duplicate_route.extend_from_slice(&canonical[..2+n]);
   let mut nested=canonical.clone();nested[1]+=3;nested.splice(2+n..2+n,[0x98,0x06,1]);
   // canonical field1 key 0x0a represented in a nonminimal varint
   let mut nonminimal=vec![0x8a,0];nonminimal.extend_from_slice(&canonical[1..]);
   let mut reordered=canonical[2+n..].to_vec();reordered.extend_from_slice(&canonical[..2+n]);
   let mut truncated=canonical.clone();truncated.pop();
   let mut raw=tonic::client::Grpc::new(channel);
   let path=tonic::codegen::http::uri::PathAndQuery::from_static("/pangrova.protocol.meta.v1.ExecutionOwnerService/ReadCurrentExecutionAnchor");
   for b in [unknown,duplicate,duplicate_same,duplicate_route,nested,nonminimal,reordered,truncated]{raw.ready().await.unwrap();let err=raw.unary(Request::new(b),path.clone(),canonical_codec::RawClientCodec::<ReadCurrentExecutionAnchorResponse>::default()).await.unwrap_err();assert_eq!(err.code(),tonic::Code::InvalidArgument);assert_eq!(calls.load(Ordering::SeqCst),1);}
   raw.ready().await.unwrap();let err=raw.unary(Request::new(vec![0x00;ANCHOR_METHOD_MAX+1]),path,canonical_codec::RawClientCodec::<ReadCurrentExecutionAnchorResponse>::default()).await.unwrap_err();assert!(matches!(err.code(),tonic::Code::ResourceExhausted|tonic::Code::OutOfRange));assert_eq!(calls.load(Ordering::SeqCst),1);
   raw.ready().await.unwrap();let got=raw.unary(Request::new(canonical),tonic::codegen::http::uri::PathAndQuery::from_static("/pangrova.protocol.meta.v1.ExecutionOwnerService/ReadCurrentExecutionAnchor"),canonical_codec::RawClientCodec::<ReadCurrentExecutionAnchorResponse>::default()).await.unwrap().into_inner();assert!(matches!(got.result,Some(read_current_execution_anchor_response::Result::Unavailable(_))));assert_eq!(calls.load(Ordering::SeqCst),2);drop(raw);
   for denied in [ClientTlsConfig::new().domain_name("localhost").ca_certificate(ca.clone()),ClientTlsConfig::new().domain_name("wrong.invalid").ca_certificate(ca).identity(cli)]{if let Ok(ch)=ep.clone().tls_config(denied).unwrap().connect().await{let mut c=execution_owner_service_client::ExecutionOwnerServiceClient::new(ch);assert!(c.read_current_execution_anchor(expected.clone()).await.is_err());}}
   assert_eq!(calls.load(Ordering::SeqCst),2);tx.send(()).unwrap();tokio::time::timeout(Duration::from_secs(5),task).await.unwrap().unwrap().unwrap();
 }
}
