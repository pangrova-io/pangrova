//! Single-owner transfer with bounded blocking reads and cancellation.
use super::*;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::sync::mpsc::Receiver;
use tokio_stream::Stream;

// Validate at dequeue, after disk I/O and HTTP/2 backpressure. Closing the
// receiver wakes the bounded producer. Expiry also retires the same session
// used to validate the response, even if an early ACK races the last frame.
pub(super) struct Frames {
    pub(super) receiver: Receiver<wire::PeerSnapshotFrame>,
    pub(super) session: channel::Session,
    pub(super) end: Instant,
}
impl Stream for Frames {
    type Item = wire::PeerSnapshotFrame;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let frame = self.receiver.poll_recv(cx);
        if matches!(frame, Poll::Ready(Some(_)))
            && (remaining(self.end).is_err() || !self.session.current())
        {
            self.receiver.close();
            return Poll::Ready(None);
        }
        frame
    }
}

// A canceled/timed-out RPC drops this guard, aborting the async producer.
// An already submitted blocking chunk read may finish under its owned permit;
// no further chunks can start, and no successful response is fabricated.
struct AbortProducer(tokio::task::AbortHandle);
impl Drop for AbortProducer {
    fn drop(&mut self) {
        self.0.abort();
    }
}
impl<R: PeerEndpointResolver> PeerConnection<R> {
    pub(super) async fn snapshot_rpc(
        &mut self,
        leader: VoteOf<MetaConfig>,
        snapshot: SnapshotOf<MetaConfig, SnapshotData>,
        end: Instant,
    ) -> Result<SnapshotResponse<MetaConfig>, StreamingError<MetaConfig>> {
        let (endpoint, transport) = self.client().await.map_err(stream_error)?;
        let mut client = transport.client;
        let limits = self.settings.limits;
        let permit = self
            .settings
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(stream_error)?;
        let meta = snapshot.meta;
        let mut source = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            snapshot
                .snapshot
                .prepare_transfer(limits.snapshot.max_stream_bytes, limits.max_chunk_bytes)
        })
        .await
        .map_err(stream_error)?
        .map_err(stream_error)?;
        let header = wire::PeerSnapshotHeader {
            route: Some(wire_route(&endpoint)),
            vote: Some(encode_vote(leader)),
            last_log_id: meta.last_log_id.map(encode_id),
            canonical_stored_membership: stored_from_library(&meta.last_membership)
                .encode(limits.snapshot.membership)
                .map_err(stream_error)?,
            canonical_snapshot_manifest: source.manifest().to_vec(),
            artifact_bytes: Some(source.artifact_bytes()),
            artifact_sha256: source.artifact_sha256().to_vec(),
        };
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let permits = self.settings.permits.clone();
        let producer = tokio::spawn(async move {
            use wire::peer_snapshot_frame::Value;
            // Recheck the exact physical floor immediately before the
            // header leaves the original owner, not only before hashing.
            let permit = permits
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| unavailable())?;
            source = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                source.require_current()?;
                Ok::<_, io::Error>(source)
            })
            .await
            .map_err(|_| unavailable())??;
            tx.send(wire::PeerSnapshotFrame {
                value: Some(Value::Header(header)),
            })
            .await
            .map_err(|_| unavailable())?;
            loop {
                let permit = permits
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| unavailable())?;
                if tx.is_closed() {
                    return Err(unavailable());
                }
                let (returned, chunk) = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let chunk = source.next_chunk()?;
                    Ok::<_, io::Error>((source, chunk))
                })
                .await
                .map_err(|_| unavailable())??;
                source = returned;
                let Some((offset, data)) = chunk else {
                    return Ok::<_, io::Error>(());
                };
                tx.send(wire::PeerSnapshotFrame {
                    value: Some(Value::Chunk(wire::PeerSnapshotChunk {
                        offset: Some(offset),
                        data,
                    })),
                })
                .await
                .map_err(|_| unavailable())?;
            }
        });
        let _abort = AbortProducer(producer.abort_handle());
        let mut req = Request::new(Frames {
            receiver: rx,
            session: transport.session,
            end,
        });
        req.set_timeout(remaining(end).map_err(stream_error)?);
        let reply = client
            .install_snapshot(req)
            .await
            .map_err(stream_error)?
            .into_inner();
        // The frame receiver is dropped on completion/error; producer cannot
        // continue reading indefinitely, and join preserves actual outcome.
        let sent = producer.await.map_err(stream_error)?;
        sent.map_err(stream_error)?;
        let response = SnapshotResponse {
            vote: vote(required(reply.vote).map_err(stream_error)?).map_err(stream_error)?,
        };
        self.settings
            .guard
            .validate_snapshot_response(&response)
            .map_err(stream_error)?;
        self.require_current(&endpoint)
            .await
            .map_err(stream_error)?;
        remaining(end).map_err(stream_error)?;
        Ok(response)
    }
}
