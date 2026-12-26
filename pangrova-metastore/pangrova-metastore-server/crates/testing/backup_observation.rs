//! Field presence required by both the live host and process-level backup fixtures.
use meta_protocol::rpc::MetaBackupAuthorityObservation;
use tonic::Status;

pub(crate) fn require_observation(
    observation: MetaBackupAuthorityObservation,
) -> Result<MetaBackupAuthorityObservation, Status> {
    if observation.observed_applied.is_none() || observation.expires_at.is_none() {
        return Err(Status::internal("authority observation missing fields"));
    }
    Ok(observation)
}
