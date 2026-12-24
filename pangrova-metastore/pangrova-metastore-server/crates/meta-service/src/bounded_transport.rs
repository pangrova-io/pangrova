//! One bounded physical transport admission across the two distinct Meta listeners.
use std::{io,pin::Pin,sync::Arc,task::{Context,Poll}};
use tokio::{io::{AsyncRead,AsyncWrite,ReadBuf},net::{TcpListener,TcpStream},sync::{Semaphore,OwnedSemaphorePermit,mpsc}};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::{Connected,TcpConnectInfo};
fn invalid(message:&'static str)->io::Error{io::Error::new(io::ErrorKind::InvalidInput,message)}
pub const CONNECTION_OVERHEAD:usize=64*1024;
/// Aggregate the exact predecode maximum including outbound payload. Each
/// distinct handler admission is separate from this socket/stream bound.
pub fn payload_charge(connections:usize,streams_per_connection:usize,max_frame:usize)->io::Result<usize>{
 if connections==0||connections>Semaphore::MAX_PERMITS||streams_per_connection==0||streams_per_connection>u32::MAX as usize||max_frame==0{return Err(invalid("invalid Meta stream capacity"))}
 connections.checked_mul(streams_per_connection).and_then(|n|n.checked_mul(max_frame.checked_mul(2)?)).and_then(|n|n.checked_add(connections.checked_mul(CONNECTION_OVERHEAD)?)).ok_or_else(||invalid("Meta predecode capacity overflow"))
}
/// One permit accompanies one actual physical socket through TLS and HTTP/2,
/// including a socket queued for the server. Closing it releases the permit.
pub struct BoundedMetaConnection{socket:TcpStream,_permit:OwnedSemaphorePermit}
impl Connected for BoundedMetaConnection{
 type ConnectInfo=TcpConnectInfo;
 fn connect_info(&self)->Self::ConnectInfo{self.socket.connect_info()}
}
impl AsyncRead for BoundedMetaConnection{
 fn poll_read(mut self:Pin<&mut Self>,cx:&mut Context<'_>,buf:&mut ReadBuf<'_>)->Poll<io::Result<()>>{Pin::new(&mut self.socket).poll_read(cx,buf)}
}
impl AsyncWrite for BoundedMetaConnection{
 fn poll_write(mut self:Pin<&mut Self>,cx:&mut Context<'_>,buf:&[u8])->Poll<io::Result<usize>>{Pin::new(&mut self.socket).poll_write(cx,buf)}
 fn poll_flush(mut self:Pin<&mut Self>,cx:&mut Context<'_>)->Poll<io::Result<()>>{Pin::new(&mut self.socket).poll_flush(cx)}
 fn poll_shutdown(mut self:Pin<&mut Self>,cx:&mut Context<'_>)->Poll<io::Result<()>>{Pin::new(&mut self.socket).poll_shutdown(cx)}
}
pub fn bounded_incoming(listener:TcpListener,max_connections:usize)->io::Result<ReceiverStream<io::Result<BoundedMetaConnection>>>{
 if max_connections==0||max_connections>Semaphore::MAX_PERMITS{return Err(invalid("invalid Meta connection limit"))}
 let permits=Arc::new(Semaphore::new(max_connections));let (send,recv)=mpsc::channel(1);
 tokio::spawn(async move{loop{
  let permit=tokio::select!{_ = send.closed()=>break,p=permits.clone().acquire_owned()=>match p{Ok(p)=>p,Err(_)=>break}};
  let socket=tokio::select!{_ = send.closed()=>break,s=listener.accept()=>s};
  match socket{
   Ok((socket,_))=>if send.send(Ok(BoundedMetaConnection{socket,_permit:permit})).await.is_err(){break},
   Err(e)=>{let _=send.send(Err(e)).await;break}
  }
 }});
 Ok(ReceiverStream::new(recv))
}

#[cfg(test)]
mod tests{
 use super::*;use tokio_stream::StreamExt;
 #[tokio::test]async fn actual_socket_capacity_before_tls_decode(){
  let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();
  let mut incoming=bounded_incoming(listener,1).unwrap();
  let first_client=TcpStream::connect(address).await.unwrap();let first=incoming.next().await.unwrap().unwrap();
  let second_client=TcpStream::connect(address).await.unwrap();
  assert!(tokio::time::timeout(std::time::Duration::from_millis(30),incoming.next()).await.is_err());
  drop(first);let second=tokio::time::timeout(std::time::Duration::from_secs(2),incoming.next()).await.unwrap().unwrap().unwrap();
  drop(second);drop(first_client);drop(second_client);drop(incoming);
 }
}
