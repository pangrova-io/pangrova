//! Bounded snapshot ingress and the sender-provided hard deadline.
use super::*;
fn snapshot_peer_error(e: io::Error) -> Status {
    if e.kind() == io::ErrorKind::TimedOut {
        Status::deadline_exceeded("snapshot ingress deadline")
    } else {
        peer_error(e)
    }
}
// gRPC timeout is an untrusted upper bound, never authority. Canonical
// sender sets it once from its actual hard RPC budget; absence is rejected.
fn stream_ttl<T>(request: &Request<T>) -> Result<Duration, Status> {
    let raw = request
        .metadata()
        .get("grpc-timeout")
        .ok_or_else(|| invalid("snapshot sender timeout required"))?
        .to_str()
        .map_err(|_| invalid("snapshot sender timeout"))?;
    let (digits, unit) = raw.split_at(
        raw.len()
            .checked_sub(1)
            .ok_or_else(|| invalid("snapshot sender timeout"))?,
    );
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("snapshot sender timeout"));
    }
    let n: u64 = digits
        .parse()
        .map_err(|_| invalid("snapshot sender timeout"))?;
    let nanos = match unit {
        "H" => n.checked_mul(3_600_000_000_000),
        "M" => n.checked_mul(60_000_000_000),
        "S" => n.checked_mul(1_000_000_000),
        "m" => n.checked_mul(1_000_000),
        "u" => n.checked_mul(1_000),
        "n" => Some(n),
        _ => None,
    }
    .ok_or_else(|| invalid("snapshot sender timeout"))?;
    if nanos == 0 {
        return Err(Status::deadline_exceeded("snapshot sender timeout"));
    }
    Ok(Duration::from_nanos(nanos))
}
fn wall_upper(
    start: meta_protocol::command_model::InstantValue,
    cap: Duration,
) -> Result<meta_protocol::command_model::InstantValue, Status> {
    let nano = u64::from(start.nano) + u64::from(cap.subsec_nanos());
    let seconds = cap
        .as_secs()
        .checked_add(nano / 1_000_000_000)
        .and_then(|v| i64::try_from(v).ok())
        .ok_or_else(|| invalid("snapshot deadline overflow"))?;
    Ok(meta_protocol::command_model::InstantValue {
        epoch_second: start
            .epoch_second
            .checked_add(seconds)
            .ok_or_else(|| invalid("snapshot deadline overflow"))?,
        nano: (nano % 1_000_000_000) as u32,
    })
}
impl<R: CommittedPeerResolver> PeerService<R> {
    pub(super) async fn snapshot_request(
        &self,
        request: Request<Streaming<wire::PeerSnapshotFrame>>,
    ) -> Result<wire::PeerSnapshotResponse, Status> {
        let leaf = certificate(&request)?;
        let started = tokio::time::Instant::now();
        let sender = stream_ttl(&request)?;
        let mut stream = request.into_inner();
        use wire::peer_snapshot_frame::Value;
        let first = stream
            .message()
            .await?
            .ok_or_else(|| invalid("peer snapshot header required"))?;
        let Some(Value::Header(header)) = first.value else {
            return Err(invalid("first peer snapshot frame must be header"));
        };
        let left = sender
            .checked_sub(started.elapsed())
            .filter(|v| !v.is_zero())
            .ok_or_else(|| Status::deadline_exceeded("snapshot sender timeout"))?
            .min(self.recovery_timeout);
        let now = self.clock.now().map_err(peer_error)?;
        let deadline = meta_raft::state_machine::read_deadline::ReadDeadline::start_recovery(
            now,
            wall_upper(now, left)?,
            left,
        )
        .map_err(|_| Status::deadline_exceeded("snapshot ingress deadline"))?;
        let context = TlsPeerContext {
            leaf,
            claim: ClaimedRoute::decode(required(header.route, "peer route presence")?)?,
        };
        let slot = self.group(&context.claim)?;
        let limits = slot.limits.snapshot;
        let manifest_bytes =
            meta_protocol::storage_model::max_encoded_envelope_bytes(limits.max_manifest_bytes)
                .map_err(|_| Status::internal("manifest bound overflow"))?;
        let member_bytes = meta_protocol::storage_model::max_encoded_envelope_bytes(
            limits.membership.max_payload_bytes,
        )
        .map_err(|_| Status::internal("stored membership bound overflow"))?;
        if header.canonical_snapshot_manifest.len() > manifest_bytes
            || header.canonical_stored_membership.len() > member_bytes
        {
            return Err(invalid("peer snapshot header byte bound"));
        }
        let membership =
            decode_stored_membership(&header.canonical_stored_membership, limits.membership)
                .map_err(|_| invalid("invalid canonical stored membership"))?;
        let meta = SnapshotMetaOf::<MetaConfig> {
            last_log_id: optional_id(header.last_log_id)?,
            last_membership: membership,
        };
        let sha: [u8; 32] = header
            .artifact_sha256
            .try_into()
            .map_err(|_| invalid("raw artifact SHA-256 length"))?;
        let mut receive = slot
            .ingress
            .begin_snapshot(
                &context,
                vote(required(header.vote, "vote presence")?)?,
                meta,
                header.canonical_snapshot_manifest,
                required(header.artifact_bytes, "artifact byte count presence")?,
                sha,
                deadline,
                self.clock.clone(),
            )
            .await
            .map_err(snapshot_peer_error)?;
        while let Some(frame) = tokio::time::timeout_at(deadline.monotonic_end(), stream.message())
            .await
            .map_err(|_| Status::deadline_exceeded("snapshot ingress deadline"))??
        {
            let Some(Value::Chunk(chunk)) = frame.value else {
                return Err(invalid(
                    "unexpected second peer snapshot header or absent chunk",
                ));
            };
            if chunk.data.is_empty() || chunk.data.len() > slot.limits.max_chunk_bytes {
                return Err(invalid("peer snapshot chunk size"));
            }
            receive = receive
                .write_chunk(
                    required(chunk.offset, "snapshot chunk offset presence")?,
                    chunk.data,
                )
                .await
                .map_err(snapshot_peer_error)?;
        }
        let SnapshotResponse { vote } = slot
            .ingress
            .finish_snapshot(&context, receive)
            .await
            .map_err(snapshot_peer_error)?;
        Ok(wire::PeerSnapshotResponse {
            vote: Some(encode_vote(vote)),
        })
    }
}
