//! The reopened root is Ready but has no released floor. Exercise actual
//! stream admission, a bounded partial write and rejection before EOF.
//! Never offer a replacement artifact or expect a successful installation.
use super::{wire, Client, Code, Cut, PersistedLogId, LIMIT};
use meta_protocol::{
    root_directory_model::{
        group_key, validate_directory_relative_record, GroupDescriptor, FEATURE_ROOT_DIRECTORY,
    },
    snapshot_model::{SnapshotFamily, SnapshotLimits, SnapshotManifest, SnapshotWriter},
    state_model::generation_prefix,
};
use meta_raft::codec::log_from_library;
use sha2::{Digest, Sha256};
use wire::peer_snapshot_frame::Value;

pub(super) struct Partial {
    header: wire::PeerSnapshotHeader,
    chunk: wire::PeerSnapshotChunk,
}

pub(super) fn header(
    descriptor: &GroupDescriptor,
    genesis: PersistedLogId,
    cut: &Cut,
    limits: SnapshotLimits,
    route: wire::PeerRoute,
    vote: wire::RaftVote,
    last_log_id: wire::RaftLogId,
) -> Partial {
    // Encode only the original directory record, with the local prefix
    // removed as on transfer. The stream deliberately stops mid-record.
    let mut writer = SnapshotWriter::new(Vec::new(), limits);
    let key = group_key(1, &descriptor.group_id).unwrap();
    let prefix = generation_prefix(1).unwrap();
    writer
        .push(
            SnapshotFamily::State,
            key.strip_prefix(prefix.as_slice()).unwrap(),
            &descriptor.encode(genesis.index).unwrap(),
            &mut |family, key, value| {
                let record = validate_directory_relative_record(
                    family == SnapshotFamily::Auxiliary,
                    key,
                    value,
                )?;
                assert_eq!(record.revision, genesis.index);
                Ok(FEATURE_ROOT_DIRECTORY)
            },
        )
        .unwrap();
    let (bytes, content) = writer.finish().unwrap();
    let manifest = SnapshotManifest {
        cluster_incarnation: descriptor.cluster_incarnation.clone(),
        group_id: descriptor.group_id.clone(),
        last_applied: Some(log_from_library(&cut.last)),
        membership: cut.membership.clone(),
        content,
    };
    let header = wire::PeerSnapshotHeader {
        route: Some(route),
        vote: Some(vote),
        last_log_id: Some(last_log_id),
        canonical_stored_membership: cut.membership.encode(limits.membership).unwrap(),
        canonical_snapshot_manifest: manifest.encode(limits).unwrap(),
        artifact_bytes: Some(bytes.len() as u64),
        artifact_sha256: Sha256::digest(&bytes).to_vec(),
    };
    Partial {
        header,
        chunk: wire::PeerSnapshotChunk {
            offset: Some(0),
            data: bytes[..bytes.len() / 2].to_vec(),
        },
    }
}

async fn transfer(client: &mut Client, partial: &Partial) -> tonic::Status {
    let header = wire::PeerSnapshotFrame {
        value: Some(Value::Header(partial.header.clone())),
    };
    let chunk = wire::PeerSnapshotFrame {
        value: Some(Value::Chunk(partial.chunk.clone())),
    };
    let mut request = tonic::Request::new(tokio_stream::iter([header.clone(), chunk, header]));
    request.set_timeout(LIMIT);
    client.install_snapshot(request).await.unwrap_err()
}

pub(super) async fn denied_and_interrupted(
    other: &mut Client,
    sender: &mut Client,
    partial: Partial,
) {
    let denied = transfer(other, &partial).await;
    assert_eq!(denied.code(), Code::PermissionDenied);
    // The second header can only be rejected here after the exact sender
    // has entered begin_snapshot and staged the first partial chunk.
    let interrupted = transfer(sender, &partial).await;
    assert_eq!(interrupted.code(), Code::InvalidArgument);
    assert_eq!(
        interrupted.message(),
        "unexpected second peer snapshot header or absent chunk"
    );
}
