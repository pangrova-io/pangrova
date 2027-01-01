//! Mutations are proposed once. Even a successful submission resolves by
//! exact operation and digest at a fresh authorized read cut.
use super::RunningGroup;
use crate::replica::{
    shuffle::{self, Cut, Observation, Query},
    ReadDeadline, ReadFailure, TrustedReadClock,
};
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    shuffle::registration::{Authority, Digest, Intent, ShuffleCommand},
};
use std::sync::Arc;

impl RunningGroup {
    pub async fn read_shuffle(
        &self,
        auth: Authority,
        cert: Digest,
        query: Query,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Cut, ReadFailure> {
        let deadline = ReadDeadline::for_request(clock.as_ref(), auth.deadline)?;
        shuffle::read(&self.raft, auth, cert, query, deadline, clock).await
    }
    pub async fn apply_shuffle(
        &self,
        intent: Intent,
        cert: Digest,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Cut, ReadFailure> {
        let digest = intent.digest().map_err(|_| ReadFailure::PermissionDenied)?;
        let auth = &intent.authority;
        let owner = match &intent.action {
            meta_protocol::shuffle::registration::Action::Proof(change) => {
                Some(change.proof.owner.clone())
            }
            _ => None,
        };
        let mut selection = self
            .read_shuffle(auth.clone(), cert, Query::Prepare(owner), clock.clone())
            .await?;
        let Ok(Observation::Activation(version)) = selection.observation else {
            return Ok(selection);
        };
        let deadline = selection.publication.proposal_deadline(auth.deadline)?;
        let command = ShuffleCommand {
            canonical_intent: intent
                .canonical()
                .map_err(|_| ReadFailure::PermissionDenied)?,
            certificate: cert,
            intent_sha256: digest,
            activation_version: version,
            observed_at: selection.observed,
        };
        let reply = self
            .submit_root_control_command(TypedCommand::Shuffle(command), deadline, clock.clone())
            .await?;
        match reply {
            TypedResponse::Shuffle(r) if r.require_original(&intent.operation, &digest).is_ok() => {
                let bounded = selection.publication.continuation(clock.as_ref())?;
                shuffle::read(
                    &self.raft,
                    auth.clone(),
                    cert,
                    Query::Original(intent.operation, digest),
                    bounded,
                    clock,
                )
                .await
            }
            TypedResponse::ShuffleRejected(reason) => {
                selection.observation = Err(reason);
                Ok(selection)
            }
            _ => Err(ReadFailure::Unavailable),
        }
    }
}
