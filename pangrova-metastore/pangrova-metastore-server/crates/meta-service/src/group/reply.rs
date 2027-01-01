//! Bind operation results to the original input. Group state is a separate read.
use super::hash;
use crate::codec::{log, time};
use meta_protocol::{
    command::InstantValue,
    group::provision::{
        ExpectedGroupReceipt, GroupProvisionWitness, QualifiedGroupProvision, RootGroupOutcome,
        RootGroupReceipt,
    },
    rpc as wire,
    storage::PersistedLogId,
};
use std::io;

pub struct GroupStatus {
    pub group_id: Vec<u8>,
    pub applied: PersistedLogId,
    pub state: State,
}

pub enum State {
    Absent,
    Pending {
        created: PersistedLogId,
        manifest: [u8; 32],
        authorization: [u8; 32],
        expires_at: InstantValue,
    },
    Qualified {
        created: PersistedLogId,
        manifest: [u8; 32],
    },
}

pub(super) fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid or mismatched root group response",
    )
}

fn position(value: Option<wire::RaftLogId>) -> io::Result<PersistedLogId> {
    log(value.ok_or_else(invalid)?).map_err(|_| invalid())
}
fn digest(value: Vec<u8>) -> io::Result<[u8; 32]> {
    hash(value).map_err(|_| invalid())
}
fn instant(value: Option<wire::AnchorInstant>) -> io::Result<InstantValue> {
    time(value.ok_or_else(invalid)?).map_err(|_| invalid())
}
fn applied(value: Option<wire::RaftLogId>) -> io::Result<PersistedLogId> {
    let at = position(value)?;
    if at.index == 0 {
        return Err(invalid());
    }
    Ok(at)
}

/// Expectations are derived once, before moving the request into tonic.
pub(super) struct Expected {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub group_id: Vec<u8>,
    pub expected_receipt: ExpectedGroupReceipt,
}

impl Expected {
    pub(super) fn receipt(self, r: wire::RootGroupMutationReceipt) -> io::Result<Vec<u8>> {
        use wire::root_group_mutation_receipt::Outcome;
        let created = position(r.created)?;
        let outcome = match Outcome::try_from(r.outcome) {
            Ok(Outcome::Provisioned) => RootGroupOutcome::Provisioned,
            Ok(Outcome::Refreshed) => RootGroupOutcome::Refreshed,
            _ => return Err(invalid()),
        };
        if r.operation_id != self.operation_id
            || r.intent_sha256 != self.intent_sha256
            || instant(r.original_deadline)? != self.absolute_deadline
            || r.group_id != self.group_id
        {
            return Err(invalid());
        }
        // The domain codec checks log ordering, including same-index aliases.
        let receipt = RootGroupReceipt {
            operation_id: self.operation_id,
            intent_sha256: self.intent_sha256,
            absolute_deadline: self.absolute_deadline,
            group_id: self.group_id,
            created,
            changed: position(r.changed)?,
            commitment_sha256: digest(r.commitment_sha256)?,
            outcome,
        };
        self.expected_receipt
            .require(&receipt)
            .map_err(|_| invalid())?;
        receipt.encode(512).map_err(|_| invalid())
    }

    pub(super) fn missing(&self, r: wire::RootRecoveryOperationMissing) -> io::Error {
        if r.operation_id != self.operation_id
            || r.intent_sha256 != self.intent_sha256
            || applied(r.applied).is_err()
        {
            return invalid();
        }
        io::Error::new(
            io::ErrorKind::NotFound,
            "original root group operation not observed at the applied cut, never reissue automatically",
        )
    }
}

pub(super) fn observation(
    group_id: Vec<u8>,
    r: wire::RootGroupObservation,
    deadline: InstantValue,
) -> io::Result<GroupStatus> {
    use wire::root_group_observation::State as S;
    let observed = instant(r.observed_at)?;
    if group_id != r.group_id || observed.validate_micros().is_err() || observed >= deadline {
        return Err(invalid());
    }
    let applied = applied(r.applied)?;
    let state = match r.state.ok_or_else(invalid)? {
        S::Absent(_) => State::Absent,
        S::Pending(p) => {
            let created = position(p.created)?;
            let changed = position(p.changed)?;
            let manifest = digest(p.manifest_sha256)?;
            let authorization = digest(p.authorization_sha256)?;
            // An expired authorization still leaves a pending group.
            let expires_at = instant(p.expires_at)?;
            if created.index == 0
                || !created.at_or_before(changed)
                || !changed.at_or_before(applied)
                || (created == changed && authorization != manifest)
            {
                return Err(invalid());
            }
            State::Pending {
                created,
                manifest,
                authorization,
                expires_at,
            }
        }
        S::Qualified(v) => {
            let created = position(v.created)?;
            let activated = position(v.activated)?;
            let manifest = digest(v.manifest_sha256)?;
            if !activated.at_or_before(applied) {
                return Err(invalid());
            }
            // Root and target log IDs have distinct ordering domains.
            GroupProvisionWitness::Qualified(QualifiedGroupProvision {
                group_id: group_id.clone(),
                created,
                activated,
                initial_membership: position(v.initial_membership)?,
                bootstrap_committed: position(v.bootstrap_committed)?,
                manifest_sha256: manifest,
                body_sha256: digest(v.body_sha256)?,
                descriptor_sha256: digest(v.descriptor_sha256)?,
                proof_sha256: digest(v.proof_sha256)?,
            })
            .encode()
            .map_err(|_| invalid())?;
            State::Qualified { created, manifest }
        }
    };
    Ok(GroupStatus {
        group_id,
        applied,
        state,
    })
}
