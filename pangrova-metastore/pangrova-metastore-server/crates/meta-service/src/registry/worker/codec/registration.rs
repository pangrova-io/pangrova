//! Wire conversion for the immutable part of a Worker registration.
//! Generated field presence is retained until the canonical Worker model is checked.
use super::{ident, identity, invalid, require_sha256_bytes, required};
use meta_protocol::{
    rpc as wire,
    worker_model::{StageMode, StagePreparation, WorkerRegistration, WorkerShuffle},
};
use tonic::Status;

fn port(v: Option<u32>) -> Result<u16, Status> {
    u16::try_from(required(v, "port or version presence")?)
        .map_err(|_| invalid("port or version bounds"))
}

pub(super) fn decode_registration(
    w: wire::WorkerRegistration,
) -> Result<WorkerRegistration, Status> {
    use wire::worker_shuffle_deployment::Mode as S;
    use wire::worker_stage_preparation::Mode as M;

    let shuffle = match w.shuffle {
        None => None,
        Some(s) => Some(match (S::try_from(s.mode).ok(), s.provider) {
            (Some(S::Native), None) => WorkerShuffle::Native,
            (Some(S::Local), None) => WorkerShuffle::Local,
            (Some(S::Remote), Some(p)) => WorkerShuffle::Remote(p),
            _ => return Err(invalid("worker shuffle mode/provider")),
        }),
    };
    let stage = match w.stage {
        None => None,
        Some(s) => Some(StagePreparation {
            mode: match M::try_from(s.mode).ok() {
                Some(M::ExactVersioned) => StageMode::ExactVersioned,
                Some(M::GovernedContent) => StageMode::GovernedContent,
                _ => return Err(invalid("worker stage mode")),
            },
            backend_scope: require_sha256_bytes(s.backend_scope_sha256)?,
            max_source_bytes: required(s.max_source_bytes, "stage max source")?,
            allowed_mime_types: s.allowed_mime_types,
        }),
    };
    Ok(WorkerRegistration {
        identity: identity(required(w.identity, "worker identity")?),
        host: w.host,
        http_port: port(w.http_port)?,
        transport_port: port(w.transport_port)?,
        result_port: port(w.result_port)?,
        copy_tls_port: port(w.copy_tls_port)?,
        protocol_version: port(w.protocol_version)?,
        rack_id: w.rack_id,
        data_locality: w.data_locality,
        capability_inventory: w.capability_inventory,
        shuffle,
        cdc_ingest_supported: required(w.cdc_ingest_supported, "CDC presence")?,
        stage,
    })
}

pub(super) fn encode_registration(v: WorkerRegistration) -> wire::WorkerRegistration {
    use wire::worker_shuffle_deployment::Mode as S;
    use wire::worker_stage_preparation::Mode as M;

    let shuffle = v.shuffle.map(|s| {
        let (mode, provider) = match s {
            WorkerShuffle::Native => (S::Native, None),
            WorkerShuffle::Local => (S::Local, None),
            WorkerShuffle::Remote(p) => (S::Remote, Some(p)),
        };
        wire::WorkerShuffleDeployment {
            mode: mode as i32,
            provider,
        }
    });
    let stage = v.stage.map(|s| wire::WorkerStagePreparation {
        mode: match s.mode {
            StageMode::ExactVersioned => M::ExactVersioned,
            StageMode::GovernedContent => M::GovernedContent,
        } as i32,
        backend_scope_sha256: s.backend_scope.to_vec(),
        max_source_bytes: Some(s.max_source_bytes),
        allowed_mime_types: s.allowed_mime_types,
    });
    wire::WorkerRegistration {
        identity: Some(ident(v.identity)),
        host: v.host,
        http_port: Some(v.http_port.into()),
        transport_port: Some(v.transport_port.into()),
        result_port: Some(v.result_port.into()),
        copy_tls_port: Some(v.copy_tls_port.into()),
        protocol_version: Some(v.protocol_version.into()),
        rack_id: v.rack_id,
        data_locality: v.data_locality,
        capability_inventory: v.capability_inventory,
        shuffle,
        cdc_ingest_supported: Some(v.cdc_ingest_supported),
        stage,
    }
}
