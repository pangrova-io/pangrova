// SPDX-License-Identifier: Apache-2.0
//! Shared chronology of actual durable transfer phases, not an authorization.
use crate::{
    index::Hash,
    object::ImmutableObjectRef,
    root::directory::{RootActorEnrollment, RootActorProcess, RootActorRole},
    storage::{CodecError, Cursor, PersistedLogId},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalProof {
    pub start_sha256: Hash,
    pub revision: ImmutableObjectRef,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OriginalAction {
    Reserve,
    Start,
    Ack(OriginalProof),
    Verify(OriginalProof),
    Commit(OriginalProof),
}

impl OriginalAction {
    pub fn number(&self) -> u8 {
        match self {
            Self::Reserve => 1,
            Self::Start => 2,
            Self::Ack(_) => 3,
            Self::Verify(_) => 4,
            Self::Commit(_) => 5,
        }
    }
    pub fn proof(&self) -> Option<&OriginalProof> {
        match self {
            Self::Ack(p) | Self::Verify(p) | Self::Commit(p) => Some(p),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OriginalTransferPhase {
    Reserved,
    Started,
    Acknowledged,
    Verified,
}

/// Borrow the domain's existing phase cuts; do not persist an additional ledger.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OriginalTransferCuts {
    start: Option<PersistedLogId>,
    ack: Option<PersistedLogId>,
    verify: Option<PersistedLogId>,
}

impl OriginalTransferCuts {
    pub fn new(
        phase: OriginalTransferPhase,
        start: Option<PersistedLogId>,
        ack: Option<PersistedLogId>,
        verify: Option<PersistedLogId>,
    ) -> Result<Self, CodecError> {
        let shape = match phase {
            OriginalTransferPhase::Reserved => (false, false, false),
            OriginalTransferPhase::Started => (true, false, false),
            OriginalTransferPhase::Acknowledged => (true, true, false),
            OriginalTransferPhase::Verified => (true, true, true),
        };
        if shape != (start.is_some(), ack.is_some(), verify.is_some()) {
            return Err(CodecError::Inconsistent);
        }
        let mut previous = None;
        for cut in [start, ack, verify].into_iter().flatten() {
            if cut.index == 0
                || previous
                    .is_some_and(|p: PersistedLogId| p.index >= cut.index || !p.at_or_before(cut))
            {
                return Err(CodecError::Inconsistent);
            }
            previous = Some(cut);
        }
        Ok(Self { start, ack, verify })
    }
    pub fn reserved() -> Self {
        Self {
            start: None,
            ack: None,
            verify: None,
        }
    }
    pub fn started(self, cut: PersistedLogId) -> Result<Self, CodecError> {
        if self != Self::reserved() {
            return Err(CodecError::Inconsistent);
        }
        Self::new(OriginalTransferPhase::Started, Some(cut), None, None)
    }
    pub fn acknowledged(self, cut: PersistedLogId) -> Result<Self, CodecError> {
        Self::new(
            OriginalTransferPhase::Started,
            self.start,
            self.ack,
            self.verify,
        )?;
        Self::new(
            OriginalTransferPhase::Acknowledged,
            self.start,
            Some(cut),
            None,
        )
    }
    pub fn verified(self, cut: PersistedLogId) -> Result<Self, CodecError> {
        Self::new(
            OriginalTransferPhase::Acknowledged,
            self.start,
            self.ack,
            self.verify,
        )?;
        Self::new(
            OriginalTransferPhase::Verified,
            self.start,
            self.ack,
            Some(cut),
        )
    }
    pub fn start_cut(self) -> Option<PersistedLogId> {
        self.start
    }
    pub fn ack_cut(self) -> Option<PersistedLogId> {
        self.ack
    }
    pub fn verified_cut(self) -> Option<PersistedLogId> {
        self.verify
    }

    // The original domain phase controls cardinality; no second phase tag.
    pub(crate) fn append(
        self,
        phase: OriginalTransferPhase,
        p: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        Self::new(phase, self.start, self.ack, self.verify)?;
        for cut in [self.start, self.ack, self.verify].into_iter().flatten() {
            cut.append_payload(p)
        }
        Ok(())
    }
    pub(crate) fn read(
        phase: OriginalTransferPhase,
        r: &mut Cursor<'_>,
    ) -> Result<Self, CodecError> {
        let start = if phase != OriginalTransferPhase::Reserved {
            Some(PersistedLogId::read_payload(r)?)
        } else {
            None
        };
        let ack = if matches!(
            phase,
            OriginalTransferPhase::Acknowledged | OriginalTransferPhase::Verified
        ) {
            Some(PersistedLogId::read_payload(r)?)
        } else {
            None
        };
        let verify = if phase == OriginalTransferPhase::Verified {
            Some(PersistedLogId::read_payload(r)?)
        } else {
            None
        };
        Self::new(phase, start, ack, verify)
    }
    pub fn require_at(self, boundary: PersistedLogId) -> Result<(), CodecError> {
        if [self.start, self.ack, self.verify]
            .into_iter()
            .flatten()
            .any(|id| !id.at_or_before(boundary))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// The exact original reservation was produced by the selected prior
    /// admission, before any physical START. No missing/synthetic creation.
    pub fn require_reservation(
        self,
        reserved: PersistedLogId,
        boundary: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.require_at(boundary)?;
        if reserved.index == 0
            || !reserved.at_or_before(boundary)
            || self
                .start
                .is_some_and(|start| reserved.index >= start.index || !reserved.at_or_before(start))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// A domain-specific provider admission is strictly after START and strictly
    /// before ACK, where a durable ACK exists. It is not another START.
    pub fn require_admission(
        self,
        admitted: PersistedLogId,
        boundary: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.require_at(boundary)?;
        let start = self.start.ok_or(CodecError::Inconsistent)?;
        if start.index >= admitted.index
            || !start.at_or_before(admitted)
            || !admitted.at_or_before(boundary)
            || self
                .ack
                .is_some_and(|ack| admitted.index >= ack.index || !admitted.at_or_before(ack))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

/// Historical custody only. Exact selected enrollment and permanent process row
/// must already have been read from their canonical keys under the same view.
/// A current revocation does not erase evidence that predates it, and this
/// predicate never grants a new operation.
pub fn require_historical_actor(
    cut: PersistedLogId,
    boundary: PersistedLogId,
    original_revision: u64,
    expected_role: RootActorRole,
    expected_certificate: [u8; 32],
    enrollment_revision: u64,
    enrollment: &RootActorEnrollment,
    process_revision: u64,
    process: &RootActorProcess,
) -> Result<(), CodecError> {
    if cut.index == 0
        || !cut.at_or_before(boundary)
        || original_revision == 0
        || original_revision != process_revision
        || original_revision > cut.index
        || enrollment_revision > boundary.index
        || enrollment_revision < original_revision
        || enrollment.role != expected_role
        || enrollment.certificate_sha256 != expected_certificate
        || *process != RootActorProcess::for_actor(enrollment)?
        || if enrollment.active {
            enrollment_revision != original_revision
        } else {
            enrollment_revision <= cut.index
        }
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn id(term: u64, node_id: u64, index: u64) -> PersistedLogId {
        PersistedLogId {
            term,
            node_id,
            index,
        }
    }
    #[test]
    fn each_phase_has_exact_cuts_and_strict_actual_order() {
        use OriginalTransferPhase::*;
        let s = id(1, 2, 5);
        let a = id(2, 3, 8);
        let v = id(3, 4, 10);
        assert!(OriginalTransferCuts::new(Reserved, None, None, None).is_ok());
        assert!(OriginalTransferCuts::new(Started, None, None, None).is_err());
        assert!(OriginalTransferCuts::new(Acknowledged, Some(s), None, None).is_err());
        assert!(OriginalTransferCuts::new(Verified, Some(s), Some(s), Some(v)).is_err());
        assert!(OriginalTransferCuts::new(Verified, Some(a), Some(id(1, 2, 9)), Some(v)).is_err());
        let c = OriginalTransferCuts::new(Verified, Some(s), Some(a), Some(v)).unwrap();
        assert!(c.require_reservation(id(1, 2, 4), v).is_ok());
        assert!(c.require_reservation(s, v).is_err());
        assert!(c.require_reservation(id(2, 3, 4), v).is_err());
        assert!(c.require_at(v).is_ok());
        assert!(c.require_at(id(3, 5, 10)).is_err());
        assert!(c.require_at(a).is_err());
        assert!(c.require_admission(id(1, 2, 6), v).is_ok());
        assert!(c.require_admission(a, v).is_err());
    }
    #[test]
    fn later_revocation_preserves_only_historical_evidence() {
        let mut a = RootActorEnrollment {
            cluster_incarnation: b"cluster".to_vec(),
            certificate_sha256: [1; 32],
            role: RootActorRole::CatalogConfigProvider,
            logical_id: "provider".into(),
            process_incarnation: "instance".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()],
            qualified_worker_pool_id: None,
        };
        let p = RootActorProcess::for_actor(&a).unwrap();
        let check = |actor: &RootActorEnrollment, rev, pr, cut| {
            require_historical_actor(
                cut,
                id(2, 1, 10),
                3,
                RootActorRole::CatalogConfigProvider,
                [1; 32],
                rev,
                actor,
                pr,
                &p,
            )
        };
        assert!(check(&a, 3, 3, id(1, 1, 5)).is_ok());
        assert!(check(&a, 4, 3, id(1, 1, 5)).is_err());
        a.active = false;
        assert!(check(&a, 6, 3, id(1, 1, 5)).is_ok());
        assert!(check(&a, 5, 3, id(1, 1, 5)).is_err());
        assert!(check(&a, 6, 4, id(1, 1, 5)).is_err());
    }
}
