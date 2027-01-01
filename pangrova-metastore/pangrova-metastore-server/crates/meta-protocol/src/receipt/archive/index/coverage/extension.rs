//! Same bounded original coverage cursor: one exact pending page and receipt
//! retention-only operation at a time. No object content PUT or bucket-wide
//! WORM operation. START/admission and outcome never inferred from a retry.
use super::*;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoverageExtensionKind {
    Page,
    Receipt,
}
impl CoverageExtensionKind {
    pub(crate) fn append(self, p: &mut Vec<u8>) {
        p.push(match self {
            Self::Page => 1,
            Self::Receipt => 2,
        });
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Page),
            2 => Ok(Self::Receipt),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExtensionObservation {
    OriginalAckReadback,
    ReconciledReadOnly,
}
impl ExtensionObservation {
    pub(crate) fn append(self, p: &mut Vec<u8>) {
        p.push(match self {
            Self::OriginalAckReadback => 1,
            Self::ReconciledReadOnly => 2,
        });
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::OriginalAckReadback),
            2 => Ok(Self::ReconciledReadOnly),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExtensionAdmission {
    pub started: PersistedLogId,
    pub admitted: PersistedLogId,
    pub deadline: InstantValue,
    pub provider: ProviderIdentity,
    pub prior_progress_sha256: Hash,
    pub claim: Hash,
}
impl ExtensionAdmission {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.deadline.validate()?;
        if self.started.index == 0
            || self.admitted.index <= self.started.index
            || !self.started.at_or_before(self.admitted)
            || [self.claim, self.prior_progress_sha256].contains(&[0; 32])
            || self.deadline.nano % 1000 != 0
            || self.provider.enrollment_revision > self.admitted.index
        {
            return Err(CodecError::Inconsistent);
        }
        self.started.append_payload(p);
        self.admitted.append_payload(p);
        self.deadline.append(p);
        self.provider.append(p)?;
        p.extend(self.prior_progress_sha256);
        p.extend(self.claim);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            started: PersistedLogId::read_payload(r)?,
            admitted: PersistedLogId::read_payload(r)?,
            deadline: InstantValue::read(r)?,
            provider: ProviderIdentity::read(r)?,
            prior_progress_sha256: hash(r)?,
            claim: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExtensionPhase {
    Sufficient,
    Reserved,
    Started {
        at: PersistedLogId,
        deadline: InstantValue,
    },
    Admitted(ExtensionAdmission),
    Observed {
        admission: ExtensionAdmission,
        at: PersistedLogId,
        observer: ArchiveAuthority,
        provider: ProviderIdentity,
        kind: ExtensionObservation,
        evidence: FixedRetentionEvidence,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExtensionSlot {
    pub original: ImmutableObjectRef,
    pub before: FixedRetentionEvidence,
    pub phase: ExtensionPhase,
}
impl ExtensionSlot {
    fn append(&self, p: &mut Vec<u8>, required: InstantValue) -> Result<(), CodecError> {
        const HARD: u64 = 8 * 1024 * 1024;
        self.original.append(p, HARD)?;
        self.before.require(
            &self.original,
            self.before.required_through,
            self.before.observed_at,
            HARD,
        )?;
        self.before.append(p)?;
        let sufficient = self.before.retained_through >= required;
        if sufficient != matches!(self.phase, ExtensionPhase::Sufficient) {
            return Err(CodecError::Inconsistent);
        }
        match &self.phase {
            ExtensionPhase::Sufficient => p.push(1),
            ExtensionPhase::Reserved => p.push(2),
            ExtensionPhase::Started { at, deadline } => {
                if at.index == 0
                    || deadline.nano % 1000 != 0
                    || *deadline <= self.before.observed_at
                    || *deadline > required
                    || *deadline > self.before.retained_through
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                at.append_payload(p);
                deadline.append(p);
            }
            ExtensionPhase::Admitted(v) => {
                if v.deadline <= self.before.observed_at
                    || v.deadline > required
                    || v.deadline > self.before.retained_through
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(4);
                v.append(p)?;
            }
            ExtensionPhase::Observed {
                admission,
                at,
                observer,
                provider,
                kind,
                evidence,
            } => {
                if admission.deadline <= self.before.observed_at
                    || admission.deadline > required
                    || admission.deadline > self.before.retained_through
                    || !admission.admitted.at_or_before(*at)
                    || admission.admitted.index >= at.index
                    || provider.enrollment_revision > at.index
                    || evidence.observed_at < self.before.observed_at
                    || evidence.retained_through < self.before.retained_through
                    || (*kind == ExtensionObservation::OriginalAckReadback
                        && (provider != &admission.provider
                            || evidence.observed_at >= admission.deadline))
                {
                    return Err(CodecError::Inconsistent);
                }
                evidence.require(&self.original, required, evidence.observed_at, HARD)?;
                p.push(5);
                admission.append(p)?;
                at.append_payload(p);
                observer.append(p)?;
                provider.append(p)?;
                kind.append(p);
                evidence.append(p)?;
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, required: InstantValue) -> Result<Self, CodecError> {
        let original = ImmutableObjectRef::read(r, 8 * 1024 * 1024)?;
        let before = FixedRetentionEvidence::read(r)?;
        let phase = match r.u8()? {
            1 => ExtensionPhase::Sufficient,
            2 => ExtensionPhase::Reserved,
            3 => ExtensionPhase::Started {
                at: PersistedLogId::read_payload(r)?,
                deadline: InstantValue::read(r)?,
            },
            4 => ExtensionPhase::Admitted(ExtensionAdmission::read(r)?),
            5 => ExtensionPhase::Observed {
                admission: ExtensionAdmission::read(r)?,
                at: PersistedLogId::read_payload(r)?,
                observer: ArchiveAuthority::read(r)?,
                provider: ProviderIdentity::read(r)?,
                kind: ExtensionObservation::read(r)?,
                evidence: FixedRetentionEvidence::read(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            original,
            before,
            phase,
        };
        v.append(&mut Vec::new(), required)?;
        Ok(v)
    }
    fn qualified(&self) -> Option<&FixedRetentionEvidence> {
        match &self.phase {
            ExtensionPhase::Sufficient => Some(&self.before),
            ExtensionPhase::Observed { evidence, .. } => Some(evidence),
            _ => None,
        }
    }
    fn cancellable_at(&self, now: InstantValue) -> bool {
        matches!(
            self.phase,
            ExtensionPhase::Sufficient | ExtensionPhase::Reserved | ExtensionPhase::Observed { .. }
        ) || matches!(self.phase,ExtensionPhase::Started{deadline,..} if now>=deadline)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverageExtension {
    pub prepared: PersistedLogId,
    pub page_sha256: Hash,
    pub receipt_sha256: Hash,
    pub page: ExtensionSlot,
    pub receipt: ExtensionSlot,
}
impl CoverageExtension {
    pub(super) fn append(&self, p: &mut Vec<u8>, required: InstantValue) -> Result<(), CodecError> {
        if self.prepared.index == 0
            || self.page.original.content_sha256 != self.page_sha256
            || self.receipt.original.content_sha256 != self.receipt_sha256
            || self.page.original == self.receipt.original
            || matches!(self.page.phase, ExtensionPhase::Sufficient)
                && matches!(self.receipt.phase, ExtensionPhase::Sufficient)
        {
            return Err(CodecError::Inconsistent);
        }
        self.prepared.append_payload(p);
        p.extend(self.page_sha256);
        p.extend(self.receipt_sha256);
        self.page.append(p, required)?;
        self.receipt.append(p, required)
    }
    pub(super) fn read(r: &mut Cursor<'_>, required: InstantValue) -> Result<Self, CodecError> {
        let v = Self {
            prepared: PersistedLogId::read_payload(r)?,
            page_sha256: hash(r)?,
            receipt_sha256: hash(r)?,
            page: ExtensionSlot::read(r, required)?,
            receipt: ExtensionSlot::read(r, required)?,
        };
        v.append(&mut Vec::new(), required)?;
        Ok(v)
    }
    fn claim_for(
        route: &MetaScopeRoute,
        required: InstantValue,
        kind: CoverageExtensionKind,
        original: &ImmutableObjectRef,
        preimage: Hash,
        start: PersistedLogId,
        deadline: InstantValue,
        provider: &ProviderIdentity,
    ) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-DURABLE-COVERAGE-EXTENSION-ADMIT-V1\0".to_vec();
        p.extend(preimage);
        route.append(&mut p)?;
        kind.append(&mut p);
        original.append(&mut p, 8 * 1024 * 1024)?;
        start.append_payload(&mut p);
        deadline.append(&mut p);
        required.append(&mut p);
        provider.append(&mut p)?;
        Ok(sha(&p))
    }
    pub(super) fn require_claims(
        &self,
        route: &MetaScopeRoute,
        required: InstantValue,
        original_actor: &ArchiveAuthority,
    ) -> Result<(), CodecError> {
        for kind in [CoverageExtensionKind::Page, CoverageExtensionKind::Receipt] {
            let slot = self.slot(kind);
            let a = match &slot.phase {
                ExtensionPhase::Admitted(v) => Some(v),
                ExtensionPhase::Observed {
                    admission,
                    observer,
                    kind,
                    ..
                } => {
                    if *kind == ExtensionObservation::OriginalAckReadback
                        && observer != original_actor
                    {
                        return Err(CodecError::Inconsistent);
                    }
                    Some(admission)
                }
                _ => None,
            };
            if let Some(a) = a {
                if Self::claim_for(
                    route,
                    required,
                    kind,
                    &slot.original,
                    a.prior_progress_sha256,
                    a.started,
                    a.deadline,
                    &a.provider,
                )? != a.claim
                {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
    pub fn slot(&self, kind: CoverageExtensionKind) -> &ExtensionSlot {
        match kind {
            CoverageExtensionKind::Page => &self.page,
            CoverageExtensionKind::Receipt => &self.receipt,
        }
    }
    fn slot_mut(&mut self, kind: CoverageExtensionKind) -> &mut ExtensionSlot {
        match kind {
            CoverageExtensionKind::Page => &mut self.page,
            CoverageExtensionKind::Receipt => &mut self.receipt,
        }
    }
    pub fn cancellable_at(&self, now: InstantValue) -> bool {
        self.page.cancellable_at(now) && self.receipt.cancellable_at(now)
    }
    pub(super) fn require_applied(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        if !self.prepared.at_or_before(applied) {
            return Err(CodecError::Inconsistent);
        }
        for slot in [&self.page, &self.receipt] {
            let times = match &slot.phase {
                ExtensionPhase::Started { at, .. } => [Some(*at), None, None],
                ExtensionPhase::Admitted(a) => [Some(a.started), Some(a.admitted), None],
                ExtensionPhase::Observed { admission, at, .. } => {
                    [Some(admission.started), Some(admission.admitted), Some(*at)]
                }
                _ => [None, None, None],
            };
            if times.into_iter().flatten().any(|id| {
                !self.prepared.at_or_before(id)
                    || id.index <= self.prepared.index
                    || !id.at_or_before(applied)
            }) {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    pub(super) fn require_evidence(
        &self,
        e: &CoveragePageEvidence,
        required: InstantValue,
        now: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<(), CodecError> {
        if sha(&e.page) != self.page_sha256 || sha(&e.receipt) != self.receipt_sha256 {
            return Err(CodecError::Checksum);
        }
        for (slot, observed) in [
            (&self.page, &e.page_retention),
            (&self.receipt, &e.receipt_retention),
        ] {
            let old = slot.qualified().ok_or(CodecError::Inconsistent)?;
            observed.require(&slot.original, required, now, limits.max_object_bytes)?;
            if observed.observed_at < old.observed_at
                || observed.retained_through < old.retained_through
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}
impl CoverageProgress {
    fn extension_mutation(
        &self,
        expected: Hash,
        prior: PersistedLogId,
        applied: PersistedLogId,
        now: InstantValue,
        tag: u8,
        next: CoverageExtension,
    ) -> Result<Self, CodecError> {
        if expected != self.commitment()?
            || !self.advanced_at.at_or_before(prior)
            || prior.index >= applied.index
            || !prior.at_or_before(applied)
            || now.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        next.require_applied(applied)?;
        let mut p = b"PANGROVA-DURABLE-COVERAGE-EXTENSION-V1\0".to_vec();
        p.push(tag);
        p.extend(expected);
        applied.append_payload(&mut p);
        now.append(&mut p);
        next.append(&mut p, self.identity.required)?;
        let mut out = self.clone();
        out.advanced_at = applied;
        out.transcript = sha(&p);
        out.extension = Some(next);
        out.append(&mut Vec::new())?;
        Ok(out)
    }
    pub fn prepare_extension(
        &self,
        expected: Hash,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        actor: &ArchiveAuthority,
        provider: &ProviderIdentity,
        prior: PersistedLogId,
        applied: PersistedLogId,
        now: InstantValue,
        evidence: &CoveragePageEvidence,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        self.identity.require_cut(
            route, root, transfer, policy, actor, provider, prior, now, limits,
        )?;
        if self.extension.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let cursor = self.require_selected(root, transfer, prior, limits)?;
        let pending = cursor.pending.last().ok_or(CodecError::Inconsistent)?;
        let page = physical::verify_subtree_bytes(
            &ArchiveDomain {
                scope: &root.scope_id,
                limits,
                transfer: Some(transfer),
            },
            &pending.node,
            Some(pending.prefix),
            &evidence.page,
            MAX_PAGE_BYTES as u64,
        )?;
        let leaf = ArchiveLeaf::decode(page.body().ok_or(CodecError::Inconsistent)?, limits)?;
        if leaf.offset != 0
            || leaf.length != leaf.object.size_bytes as u64
            || sha(&evidence.receipt) != leaf.object.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        leaf.verify_receipt_bytes(&evidence.receipt, limits)?;
        let slot = |original: ImmutableObjectRef,
                    before: &FixedRetentionEvidence|
         -> Result<ExtensionSlot, CodecError> {
            before.require(
                &original,
                before.required_through,
                now,
                limits.max_object_bytes,
            )?;
            if before.observed_at < self.identity.started || before.retained_through <= now {
                return Err(CodecError::Inconsistent);
            }
            Ok(ExtensionSlot {
                original,
                before: before.clone(),
                phase: if before.retained_through >= self.identity.required {
                    ExtensionPhase::Sufficient
                } else {
                    ExtensionPhase::Reserved
                },
            })
        };
        let next = CoverageExtension {
            prepared: applied,
            page_sha256: sha(&evidence.page),
            receipt_sha256: sha(&evidence.receipt),
            page: slot(pending.node.object.clone(), &evidence.page_retention)?,
            receipt: slot(leaf.object, &evidence.receipt_retention)?,
        };
        self.extension_mutation(expected, prior, applied, now, 22, next)
    }
    pub fn start_extension(
        &self,
        expected: Hash,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        actor: &ArchiveAuthority,
        provider: &ProviderIdentity,
        prior: PersistedLogId,
        applied: PersistedLogId,
        now: InstantValue,
        kind: CoverageExtensionKind,
        deadline: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        self.identity.require_cut(
            route, root, transfer, policy, actor, provider, prior, now, limits,
        )?;
        self.require_selected(root, transfer, prior, limits)?;
        if deadline.nano % 1000 != 0 || deadline <= now || deadline > self.identity.required {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.extension.clone().ok_or(CodecError::Inconsistent)?;
        let slot = next.slot_mut(kind);
        if slot.phase != ExtensionPhase::Reserved
            || now >= slot.before.retained_through
            || deadline > slot.before.retained_through
        {
            return Err(CodecError::Inconsistent);
        }
        slot.phase = ExtensionPhase::Started {
            at: applied,
            deadline,
        };
        self.extension_mutation(expected, prior, applied, now, 23, next)
    }
    /// One deterministic original provider dispatch claim from the exact
    /// selected durable START. A random caller digest cannot authorize I/O.
    pub fn extension_claim(
        &self,
        kind: CoverageExtensionKind,
        provider: &ProviderIdentity,
    ) -> Result<Hash, CodecError> {
        if provider != &self.identity.provider {
            return Err(CodecError::Inconsistent);
        }
        let ext = self.extension.as_ref().ok_or(CodecError::Inconsistent)?;
        let slot = ext.slot(kind);
        let ExtensionPhase::Started { at, deadline } = slot.phase else {
            return Err(CodecError::Inconsistent);
        };
        CoverageExtension::claim_for(
            &self.identity.route,
            self.identity.required,
            kind,
            &slot.original,
            self.commitment()?,
            at,
            deadline,
            provider,
        )
    }
    pub fn admit_extension(
        &self,
        expected: Hash,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        actor: &ArchiveAuthority,
        provider: &ProviderIdentity,
        prior: PersistedLogId,
        applied: PersistedLogId,
        now: InstantValue,
        kind: CoverageExtensionKind,
        start: PersistedLogId,
        claim: Hash,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        self.identity.require_cut(
            route, root, transfer, policy, actor, provider, prior, now, limits,
        )?;
        self.require_selected(root, transfer, prior, limits)?;
        let mut next = self.extension.clone().ok_or(CodecError::Inconsistent)?;
        let slot = next.slot_mut(kind);
        let ExtensionPhase::Started { at, deadline } = slot.phase else {
            return Err(CodecError::Inconsistent);
        };
        if at != start
            || claim != self.extension_claim(kind, provider)?
            || now >= deadline
            || now >= slot.before.retained_through
        {
            return Err(CodecError::Inconsistent);
        }
        slot.phase = ExtensionPhase::Admitted(ExtensionAdmission {
            started: at,
            admitted: applied,
            deadline,
            provider: provider.clone(),
            prior_progress_sha256: expected,
            claim,
        });
        self.extension_mutation(expected, prior, applied, now, 24, next)
    }
    /// Only positive exact same immutable version/content fixed retention may
    /// reconcile unknown outcome. New current root/provider may observe but
    /// cannot re-admit the historical mutation. Ingress authenticates observer.
    pub fn observe_extension(
        &self,
        expected: Hash,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        observer: &ArchiveAuthority,
        provider: &ProviderIdentity,
        prior: PersistedLogId,
        applied: PersistedLogId,
        now: InstantValue,
        kind: CoverageExtensionKind,
        claim: Hash,
        observation: ExtensionObservation,
        observed: super::super::super::transfer::RecoveryVerifiedEvidence,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        if &self.identity.route != route
            || self.identity.root != root.commitment(limits)?
            || self.identity.transfer
                != coverage_transfer(root, transfer, limits, transfer.active.receipt().is_some())?
            || self.identity.policy != policy
            || now < self.identity.started
        {
            return Err(CodecError::Inconsistent);
        }
        self.require_selected(root, transfer, prior, limits)?;
        let mut next = self.extension.clone().ok_or(CodecError::Inconsistent)?;
        let slot = next.slot_mut(kind);
        let ExtensionPhase::Admitted(admission) = &slot.phase else {
            return Err(CodecError::Inconsistent);
        };
        if observed.original != slot.original
            || observed.observed_sha256 != slot.original.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let evidence = observed.retention;
        if admission.claim != claim
            || (observation == ExtensionObservation::OriginalAckReadback
                && (&admission.provider != provider
                    || observer != &self.identity.actor
                    || now >= admission.deadline))
            || evidence.observed_at < slot.before.observed_at
            || evidence.retained_through < slot.before.retained_through
        {
            return Err(CodecError::Inconsistent);
        }
        evidence.require(
            &slot.original,
            self.identity.required,
            now,
            limits.max_object_bytes,
        )?;
        slot.phase = ExtensionPhase::Observed {
            admission: admission.clone(),
            at: applied,
            observer: observer.clone(),
            provider: provider.clone(),
            kind: observation,
            evidence,
        };
        self.extension_mutation(expected, prior, applied, now, 25, next)
    }
    pub fn can_cancel_at(&self, now: InstantValue) -> bool {
        self.extension
            .as_ref()
            .is_none_or(|v| v.cancellable_at(now))
    }
}
