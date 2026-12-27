//! The provider finishes before the final ReadIndex. Carry the first selection
//! across that last gap, even if the operation has become hot or the archive
//! is now empty. A supplied proof alone says nothing about this caller.
use crate::replica::{
    archive::admission::{require_cold_continuation, transport_actor_cut},
    ReadFailure,
};
use meta_protocol::{
    receipt::admission::{ReceiptAdmissionActorCut, ReceiptAdmissionPurpose},
    source::publication::SourceAuthorityCommand,
};

pub(crate) struct SourceCaller {
    pub(in crate::replica::source) certificate: [u8; 32],
    previous: Option<(ReceiptAdmissionActorCut, u64)>,
}

impl SourceCaller {
    pub(crate) fn initial(certificate: [u8; 32]) -> Self {
        Self {
            certificate,
            previous: None,
        }
    }

    pub(crate) fn resume(
        certificate: [u8; 32],
        actor: ReceiptAdmissionActorCut,
        activation_version: u64,
    ) -> Self {
        Self {
            certificate,
            previous: Some((actor, activation_version)),
        }
    }

    pub(super) fn require_command(
        &self,
        purpose: ReceiptAdmissionPurpose,
        command: &SourceAuthorityCommand,
    ) -> Result<(), ReadFailure> {
        if self.previous.is_none() {
            return Ok(());
        }
        self.require_current(
            purpose,
            &transport_actor_cut(&command.transport_actor, command.route.clone()),
            command.activation_version,
        )
    }

    pub(in crate::replica::source) fn require_current(
        &self,
        purpose: ReceiptAdmissionPurpose,
        actor: &ReceiptAdmissionActorCut,
        activation_version: u64,
    ) -> Result<(), ReadFailure> {
        let Some((expected, activation)) = &self.previous else {
            return Ok(());
        };
        require_cold_continuation(purpose, actor, activation_version, expected, *activation)
    }
}
