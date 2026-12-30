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
    pub(super) fn check_original_reservation(
        &mut self,
        ordinary_owner: Option<&OrdinaryNativeAdmission>,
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
        if c.active.is_none() {
            let seal = c
                .last_promotion
                .as_ref()
                .ok_or_else(|| err("positive native name root lacks its two original witnesses"))?;
            let promoted = c
                .published
                .last_promoted
                .ok_or_else(|| err("native name root never promoted"))?;
            if !promoted.at_or_before(*changed_at)
                || !only.current_applied().at_or_before(*changed_at)
                || only.plan != seal.original.plan
                || only.reserved_at != seal.original.reserved_at
                || only.plan.ordinal != 1
                || window.checkpoint != meta_protocol::managed::slots::NativeSlotCheckpoint::empty()
            {
                return Err(err("SDK target differs from the witnessed promotion"));
            }
            self.check_native_promotion(c)?;
            let (_, p) = SignedNativeProofPolicy::decode(
                &self.raw(&native_proof_policy_key(g).map_err(err)?)?,
            )
            .map_err(err)?;
            self.check_original_page_actor(&j.write, only, &p)?;
            if let Some(a) = ordinary_owner {
                use meta_protocol::{
                    managed::slots::NativeSlotPhase as Native,
                    source::input::FrameTransferPhase as Phase,
                };
                let claim = &seal.fold.claim;
                let obj = OrdinaryAppendObject {
                    owner: a.request.owner.clone(),
                    id: Sha256::digest(claim.canonical_uri.as_bytes())[..16]
                        .try_into()
                        .map_err(err)?,
                    uri: claim.canonical_uri.clone(),
                    target: only.plan.target.clone(),
                };
                let Some(record) = self.optional_record(obj.key(g).map_err(err)?)? else {
                    return Err(err("missing ordinary SDK immutable row"));
                };
                let SourceRelativeValue::Source(SourceCell::OrdinaryIcebergAppendSlot(row)) =
                    record.value
                else {
                    return Err(err("different ordinary SDK row"));
                };
                if row.slot != obj
                    || row.reserved != only.reserved_at
                    || row.last().index != record.revision
                {
                    return Err(err("different original SDK slot/cut"));
                }
                self.check_ordinary_append_slot(record.revision, &row)?;
                let ok = match (&only.phase, &row.phase) {
                    (Native::Reserved | Native::Started(_), Phase::Reserved) => true,
                    (Native::Admitted(a), Phase::Started { .. }) => {
                        row.cuts.start_cut() == Some(a.at)
                    }
                    (Native::Acknowledged(a), Phase::Acknowledged { revision, .. }) => {
                        row.cuts.start_cut() == Some(a.admission.at)
                            && row.cuts.ack_cut() == Some(a.at)
                            && revision == &a.original
                    }
                    (Native::Verified(v), Phase::Verified { revision, .. }) => {
                        row.cuts.start_cut() == Some(v.ack.admission.at)
                            && row.cuts.ack_cut() == Some(v.ack.at)
                            && row.cuts.verified_cut() == Some(v.at)
                            && revision == &v.ack.original
                    }
                    _ => false,
                };
                if !ok {
                    return Err(err("ordinary and native SDK physical chronology differs"));
                }
            }
            return Ok(());
        }
        let f = c
            .active
            .as_ref()
            .ok_or_else(|| err("global name custody did not start"))?;
        if c.changed_at != *changed_at || c.published != NativeNameRoot::empty() {
            return Err(err("different global reservation cut"));
        }
        if let Some(a) = ordinary_owner {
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
                || ordinary.reserved != only.reserved_at
                || !matches!(
                    ordinary.phase,
                    meta_protocol::source::input::FrameTransferPhase::Reserved
                )
            {
                return Err(err("unpaired or advanced SDK target"));
            }
        }
        let (r, policy) =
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
        if only.reserved_at != f.created
            || !only.reserved_at.at_or_before(*changed_at)
            || only.plan.ordinal != 1
            || only.plan.kind != meta_protocol::managed::slots::NativeSlotKind::IcebergOriginal
            || window.checkpoint != meta_protocol::managed::slots::NativeSlotCheckpoint::empty()
            || only.plan.reservation.sequence().map_err(err)?.is_none()
            || j.created.index >= only.reserved_at.index
            || !j.created.at_or_before(only.reserved_at)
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
        let target = OriginalPath::empty_tree(
            &d,
            d.target_identity(&only.plan.target.object_key)
                .map_err(err)?,
        )
        .map_err(err)?;
        let expected = base
            .reserve(
                &j.write,
                only.plan.clone(),
                &primary,
                &target,
                only.reserved_at,
            )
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
        if expected != *window {
            return Err(err("initial SDK reservation did not match its issued slot"));
        }
        let born = NativeNameFold::begin(
            domain,
            &c.published,
            &j.write,
            only,
            &key,
            &uri,
            only.reserved_at,
        )
        .map_err(err)?;
        let mut left = born.clone();
        // No remote read or new version discovery in restore. Recompute this very first
        // canonical scope page from the original empty allocation, and authenticate every
        // positive reference against the acknowledged version and independent observer.
        let first = if let Some(slot) = &f.first_verified_slot {
            Some(slot)
        } else {
            f.pending_page.as_ref()
        };
        let Some(first) = first else {
            return if &born == f {
                Ok(())
            } else {
                Err(err("initial global fold changed"))
            };
        };
        self.check_original_page_actor(&j.write, first, &policy)?;
        left = left
            .reserve_page(
                domain,
                &c.published,
                &j.write,
                only,
                first.plan.clone(),
                &key,
                first.reserved_at,
            )
            .map_err(err)?;
        left.pending_page = Some(first.clone());
        left.require_selected(domain, &c.published, &j.write, only)
            .map_err(err)?;
        let Some(confirmed) = f.first_verified_at else {
            return if &left == f {
                Ok(())
            } else {
                Err(err("first original name page differs"))
            };
        };
        let change = born
            .prepare_first(domain, &c.published, &key)
            .map_err(err)?;
        let bytes = change
            .bytes()
            .ok_or_else(|| err("expected canonical initial scope page"))?;
        left = left
            .confirm_first(domain, &c.published, &j.write, only, &key, bytes, confirmed)
            .map_err(err)?;
        if let Some(second) = &f.pending_page {
            use meta_protocol::{
                index::pages::{OriginalIndexReader, PathReadLimits, read_path},
                object::ImmutableObjectRef,
                storage::CodecError,
            };
            struct First<'a>(&'a ImmutableObjectRef, &'a [u8]);
            impl OriginalIndexReader for First<'_> {
                fn read_original(
                    &mut self,
                    object: &ImmutableObjectRef,
                ) -> Result<Vec<u8>, CodecError> {
                    if object != self.0 {
                        return Err(CodecError::Inconsistent);
                    }
                    Ok(self.1.to_vec())
                }
            }
            let v = first.require_verified(&j.write).map_err(err)?;
            let path = read_path(
                domain,
                left.first_page.as_ref(),
                &domain
                    .identity(&name, NativeNameKeyKind::ProviderUri)
                    .map_err(err)?,
                &mut First(&v.ack.original, bytes),
                PathReadLimits {
                    max_page_reads: 1,
                    max_total_bytes: bytes.len() as u64,
                },
            )
            .map_err(err)?;
            self.check_original_page_actor(&j.write, second, &policy)?;
            left = left
                .reserve_page(
                    domain,
                    &c.published,
                    &j.write,
                    only,
                    second.plan.clone(),
                    &path,
                    second.reserved_at,
                )
                .map_err(err)?;
            left.pending_page = Some(second.clone());
        }
        left.require_selected(domain, &c.published, &j.write, only)
            .map_err(err)?;
        if &left != f {
            return Err(err("original second name page differs"));
        }
        Ok(())
    }
    fn check_original_page_actor(
        &mut self,
        w: &meta_protocol::managed::format::ManagedFormatWrite,
        slot: &meta_protocol::managed::slots::NativeSlot,
        p: &SignedNativeProofPolicy,
    ) -> io::Result<()> {
        use meta_protocol::managed::slots::NativeSlotPhase as Phase;
        self.native_slot_actor_history(w, slot)?;
        let (writer, provider, observer) = match &slot.phase {
            Phase::Reserved => return Ok(()),
            Phase::Started(v) => (&v.actor, None, None),
            Phase::Admitted(v) => (&v.start.actor, Some(&v.provider), None),
            Phase::Acknowledged(v) => (&v.admission.start.actor, Some(&v.admission.provider), None),
            Phase::Verified(v) => (
                &v.ack.admission.start.actor,
                Some(&v.ack.admission.provider),
                Some(&v.observer),
            ),
        };
        if &p.body.writer != writer
            || provider.is_some_and(|a| a != &p.body.writer)
            || observer.is_some_and(|a| a != &p.body.observer)
        {
            return Err(err(
                "original page was not issued/witnessed by its separately enrolled policy actors",
            ));
        }
        Ok(())
    }
    pub(super) fn check_native_promotion(
        &mut self,
        c: &meta_protocol::managed::names::NativeNameCustody,
    ) -> io::Result<()> {
        use meta_protocol::managed::names::NativeNameRoot;
        let Some(last) = &c.last_promotion else {
            return if c.published == NativeNameRoot::empty() {
                Ok(())
            } else {
                Err(err("positive global root lacks original dual promotion"))
            };
        };
        let id = &last.fold.claim.execution_id;
        let SourceCell::ManagedFormatJournal(j) =
            self.source(source::original_journal_key(self.generation, id).map_err(err)?)?
        else {
            return Err(err("positive global root has no original journal"));
        };
        self.check_original_native_owner(&j, None)?;
        last.require(&c.domain, &c.published, &j.write)
            .map_err(err)?;
        let (_, p) = SignedNativeProofPolicy::decode(
            &self.raw(&native_proof_policy_key(self.generation).map_err(err)?)?,
        )
        .map_err(err)?;
        self.check_original_page_actor(
            &j.write,
            last.fold
                .first_verified_slot
                .as_ref()
                .ok_or_else(|| err("missing original scope-key receipt"))?,
            &p,
        )?;
        self.check_original_page_actor(
            &j.write,
            last.fold
                .pending_page
                .as_ref()
                .ok_or_else(|| err("missing original URI receipt"))?,
            &p,
        )?;
        Ok(())
    }
    pub(super) fn check_original_native_owner(
        &mut self,
        j: &ManagedFormatJournal,
        c: Option<&meta_protocol::managed::names::NativeNameCustody>,
    ) -> io::Result<()> {
        let g = self.generation;
        let id = &j.write.owner.execution_id;
        let ordinary =
            self.optional_record(source::ordinary_native_admission_key(g, id).map_err(err)?)?;
        let private = self
            .optional_record(source::materialization_native_admission_key(g, id).map_err(err)?)?;
        match (ordinary, private) {
            (Some(row), None) if row.revision == j.created.index => {
                let SourceRelativeValue::Source(SourceCell::OrdinaryNativeAdmission(a)) = row.value
                else {
                    return Err(err("foreign ordinary native authority"));
                };
                self.check_pending_native(&a, j, row.revision)?;
                if let Some(c) = c {
                    self.check_original_reservation(Some(&a), j, c)?;
                }
            }
            (None, Some(row)) if row.revision == j.created.index => {
                let SourceRelativeValue::Source(SourceCell::PrivateNativeAdmission(a)) = row.value
                else {
                    return Err(err("foreign private native authority"));
                };
                self.check_private_native(&a, j, row.revision)?;
                if let Some(c) = c {
                    self.check_original_reservation(None, j, c)?;
                }
            }
            _ => return Err(err("missing, ambiguous or stale original Native admission")),
        }
        Ok(())
    }
}
