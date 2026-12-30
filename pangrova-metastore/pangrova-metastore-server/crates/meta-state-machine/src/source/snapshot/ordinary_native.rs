// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{
    journal::{
        acceptance::{QueryJournalRecord, query_acceptance_key},
        provider::MAX_JOURNAL_EVENT_BYTES,
    },
    managed::{
        format::{ManagedFormatJournal, OrdinaryNativeAdmission},
        policy::{SignedNativeProofPolicy, native_proof_policy_key},
    },
    source::{
        query::{OriginalQueryAdmission, admission_key},
        subject::{SourceSubjectAttestation, source_subject_key},
    },
};
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_pending_native(
        &mut self,
        a: &OrdinaryNativeAdmission,
        j: &ManagedFormatJournal,
        revision: u64,
    ) -> io::Result<()> {
        a.require_journal(j).map_err(err)?;
        if revision != j.created.index
            || !j.created.at_or_before(self.applied_log)
            || !j.current_applied().at_or_before(self.applied_log)
            || !matches!(
                j.phase,
                ManagedFormatJournalPhase::PendingNeverDispatched
                    | ManagedFormatJournalPhase::Staging { .. }
            )
        {
            return Err(err("unexpected original native pending owner phase"));
        }
        let g = self.generation;
        let w = &j.write;
        let execution = &w.owner.execution_id;
        let (r, policy) =
            SignedNativeProofPolicy::decode(&self.raw(&native_proof_policy_key(g).map_err(err)?)?)
                .map_err(err)?;
        let SourceCell::NativeFreshOrigin(f) =
            self.source(source::native_fresh_origin_key(g).map_err(err)?)?
        else {
            return Err(err("missing physical original provider scope"));
        };
        if r >= revision
            || !f
                .witness
                .sources
                .owners
                .iter()
                .any(|owner| owner.permits(w))
            || policy
                .body
                .namespace(policy.original.clone())
                .map_err(err)?
                != w.proof_namespace
            || policy.body.writer.certificate_sha256 != w.owner.coordinator_certificate_sha256
            || policy.body.writer.enrollment_revision != w.owner.coordinator_enrollment_revision
        {
            return Err(err("native original pending scope/writer differs"));
        }
        let (ar, admission) = OriginalQueryAdmission::decode(
            &self.raw(&admission_key(g, execution.as_bytes()).map_err(err)?)?,
        )
        .map_err(err)?;
        let (sr, subject) = SourceSubjectAttestation::decode(
            &self.raw(&source_subject_key(g, execution.as_bytes()).map_err(err)?)?,
        )
        .map_err(err)?;
        if ar >= revision
            || sr >= revision
            || admission.commitment().map_err(err)? != w.query_admission_sha256
            || subject.commitment().map_err(err)? != w.subject_attestation_sha256
            || subject.original_query_admission_sha256 != w.query_admission_sha256
            || subject.principal != w.principal
            || subject.tenant != w.identity.table.tenant
            || subject.statement_sha256 != a.request.owner.write.statement_sha256().map_err(err)?
        {
            return Err(err(
                "native pending journal differs from its actual SQL subject",
            ));
        }
        let (_, source) = QueryJournalRecord::decode(
            &self.raw(&query_acceptance_key(g, execution).map_err(err)?)?,
            MAX_JOURNAL_EVENT_BYTES,
        )
        .map_err(err)?;
        source.require_at(self.applied_log).map_err(err)?;
        source.require_original_admission(&admission).map_err(err)?;
        let QueryJournalRecord::Accepted { custody, .. } = source else {
            return Err(err("missing native REDO owner"));
        };
        let Some(redo) = custody.frames().first() else {
            return Err(err("native original REDO absent"));
        };
        let Some((object, transfer)) = redo.committed().map_err(err)? else {
            return Err(err("native REDO not committed"));
        };
        if redo.draft.owner != w.owner
            || redo.draft.acceptance_sha256 != a.request.owner.write.acceptance_sha256
            || redo.draft.commit_fingerprint != w.fingerprint
            || redo.draft.source_intent_sha256.is_some()
            || object != a.request.original_redo
            || transfer.committed_at.index != a.request.redo_committed_at
            || !transfer.committed_at.at_or_before(j.created)
        {
            return Err(err("native pending REDO original differs"));
        }
        Ok(())
    }
}

impl SourceSnapshotContext<'_, '_> {
    /// Reserved-only restoration must independently find all four original rows and the
    /// authentic external empty roots. It must never manufacture a provider START or ACK.
    pub(super) fn check_ordinary_reserved(
        &mut self,
        a: &OrdinaryNativeAdmission,
        j: &ManagedFormatJournal,
        c: &meta_protocol::managed::names::NativeNameCustody,
    ) -> io::Result<()> {
        use meta_protocol::managed::{
            format::ManagedFormatJournalPhase as Phase, iceberg::OrdinaryAppendObject,
            names::NativeNameRoot,
        };
        use sha2::{Digest, Sha256};
        let g = self.generation;
        let Phase::Staging {
            window,
            fold: None,
            changed_at,
        } = &j.phase
        else {
            return Err(err("original reservation is not staging"));
        };
        let [only] = window.active.as_slice() else {
            return Err(err("not the first immutable slot reservation"));
        };
        let f = c
            .active
            .as_ref()
            .ok_or_else(|| err("global name custody did not start"))?;
        if c.changed_at != *changed_at || c.published != NativeNameRoot::empty() {
            return Err(err("different global reservation cut"));
        }
        let uri = &f.claim.canonical_uri;
        let slot = OrdinaryAppendObject {
            owner: a.request.owner.clone(),
            id: Sha256::digest(uri.as_bytes())[..16]
                .try_into()
                .map_err(err)?,
            uri: uri.clone(),
            target: only.plan.target.clone(),
        };
        let SourceCell::OrdinaryIcebergAppendSlot(ordinary) =
            self.source(slot.key(g).map_err(err)?)?
        else {
            return Err(err("missing actual SDK name reservation"));
        };
        let SourceCell::OrdinaryIcebergAppendClaim(claim) =
            self.source(slot.claim_key(g).map_err(err)?)?
        else {
            return Err(err("missing original SDK target claim"));
        };
        if *claim != slot
            || ordinary.slot != slot
            || ordinary.reserved != *changed_at
            || !matches!(
                ordinary.phase,
                meta_protocol::source::input::FrameTransferPhase::Reserved
            )
        {
            return Err(err("unpaired or advanced SDK target"));
        }
        let (r, _) =
            SignedNativeProofPolicy::decode(&self.raw(&native_proof_policy_key(g).map_err(err)?)?)
                .map_err(err)?;
        let SourceCell::NativeOriginInspection(origin) =
            self.source(source::native_origin_inspection_key(g).map_err(err)?)?
        else {
            return Err(err("missing original physical namespace observation"));
        };
        // The admission is later than the policy. The exact original committed log id is
        // kept by the globally-owned enrollment history, not inferred from today's term.
        let (fr, fresh) = self
            .raw(&source::native_fresh_origin_key(g).map_err(err)?)
            .and_then(|b| SourceCell::decode(&b).map_err(err))?;
        let SourceCell::NativeFreshOrigin(fresh) = fresh else {
            return Err(err("missing fresh allocation"));
        };
        if fr != fresh.at.index
            || r >= j.created.index
            || origin.current_revision() >= r
            || fresh.at.index >= r
        {
            return Err(err("unverified original native policy order"));
        }
        f.require_selected(&c.domain, &c.published, &j.write, only)
            .map_err(err)?;
        if f.first_page.is_some()
            || f.first_verified_at.is_some()
            || f.first_verified_slot.is_some()
            || f.pending_page.is_some()
            || only.reserved_at != *changed_at
            || only.plan.ordinal != 1
            || only.plan.kind != meta_protocol::managed::slots::NativeSlotKind::IcebergOriginal
            || window.checkpoint != meta_protocol::managed::slots::NativeSlotCheckpoint::empty()
            || only.plan.reservation.sequence().map_err(err)?.is_none()
            || j.created.index >= changed_at.index
            || !j.created.at_or_before(*changed_at)
        {
            return Err(err(
                "ordinary slot restore is not original reserved-only state",
            ));
        }
        use meta_protocol::{
            index::pages::OriginalPath,
            managed::{
                names::{NativeNameClaim, NativeNameFold, NativeNameKeyKind},
                slots::{
                    MAX_ACTIVE_WINDOW_BYTES, MAX_ACTIVE_WINDOW_SLOTS, NativeSlotDomain,
                    NativeSlotWindow,
                },
            },
        };
        let base = NativeSlotWindow::new(
            MAX_ACTIVE_WINDOW_SLOTS as u16,
            MAX_ACTIVE_WINDOW_BYTES as u64,
        )
        .map_err(err)?;
        let d = NativeSlotDomain { write: &j.write };
        let primary =
            OriginalPath::empty_tree(&d, d.primary_identity(only.plan.reservation).map_err(err)?)
                .map_err(err)?;
        let target =
            OriginalPath::empty_tree(&d, d.target_identity(&slot.target.object_key).map_err(err)?)
                .map_err(err)?;
        let expected = base
            .reserve(&j.write, only.plan.clone(), &primary, &target, *changed_at)
            .map_err(err)?;
        let name = NativeNameClaim::from_slot(&j.write, only).map_err(err)?;
        let domain = &c.domain;
        let key = OriginalPath::empty_tree(
            domain,
            domain
                .identity(&name, NativeNameKeyKind::ScopeKey)
                .map_err(err)?,
        )
        .map_err(err)?;
        let uri = OriginalPath::empty_tree(
            domain,
            domain
                .identity(&name, NativeNameKeyKind::ProviderUri)
                .map_err(err)?,
        )
        .map_err(err)?;
        if expected != *window
            || NativeNameFold::begin(
                domain,
                &c.published,
                &j.write,
                only,
                &key,
                &uri,
                *changed_at,
            )
            .map_err(err)?
                != *f
        {
            return Err(err("different immutable first native name/slot"));
        }
        Ok(())
    }
}
