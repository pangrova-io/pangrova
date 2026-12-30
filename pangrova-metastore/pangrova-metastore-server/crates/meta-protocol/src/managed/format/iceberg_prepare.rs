// SPDX-License-Identifier: Apache-2.0
//! One bounded SDK candidate for one already physically verified PIM1 stream.
//! The writer cannot attest the independent reopen. Neither vote swaps a catalog head.
use super::*;
use crate::managed::slots::{NativeSlotActor, NativeSlotKind};
use crate::storage::PersistedLogId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergSdkCandidate {
    pub snapshot: u64,
    pub sequence: u64,
    pub members: u64,
    pub membership: Hash,
    pub metadata: Hash,
    /// Canonical SDK closure of the actual parent and child, not a digest of arbitrary report bytes.
    pub closure: Hash,
}
impl IcebergSdkCandidate {
    pub(super) fn append(&self, b: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.snapshot == 0
            || self.snapshot > i64::MAX as u64
            || self.sequence == 0
            || self.sequence > i64::MAX as u64
            || self.members == 0
            || self.members > MAX_ICEBERG_MEMBERS
        {
            return Err(CodecError::Bounds);
        }
        for n in [self.snapshot, self.sequence, self.members] {
            b.extend(n.to_be_bytes());
        }
        for h in [self.membership, self.metadata, self.closure] {
            nonzero(&h)?;
            b.extend(h);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            snapshot: r.u64()?,
            sequence: r.u64()?,
            members: r.u64()?,
            membership: hash(r)?,
            metadata: hash(r)?,
            closure: hash(r)?,
        };
        v.append(&mut vec![])?;
        Ok(v)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergWriterVote {
    pub at: PersistedLogId,
    pub candidate: IcebergSdkCandidate,
}
impl IcebergWriterVote {
    // Version tag, LogId and fixed-width business selection only. Reserve this before external I/O.
    pub(super) const BYTES: u64 = 1 + 24 + 3 * 8 + 3 * 32;
    pub(super) fn append(
        &self,
        b: &mut Vec<u8>,
        a: &IcebergMembershipArchive,
    ) -> Result<(), CodecError> {
        let verified = a.slot.require_verified(&a.write)?;
        if !verified.at.at_or_before(self.at) || verified.at.index >= self.at.index {
            return Err(CodecError::Inconsistent);
        }
        b.push(1);
        self.at.append_payload(b);
        self.candidate.append(b)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        Ok(Self {
            at: PersistedLogId::read_payload(r)?,
            candidate: IcebergSdkCandidate::read(r)?,
        })
    }
    pub fn commitment(&self, a: &IcebergMembershipArchive) -> Result<Hash, CodecError> {
        let mut b = a.write.commitment()?.to_vec();
        b.extend(a.checkpoint.commitment(&a.write)?);
        b.extend(a.slot.commitment(&a.write)?);
        self.append(&mut b, a)?;
        Ok(digest(
            b"PANGROVA-META-ICEBERG-ORIGINAL-WRITER-VOTE-V17\0",
            &b,
        ))
    }
}
impl IcebergMembershipArchive {
    /// Select only the actual metadata file that ended the complete original SDK write.
    /// It must itself have been reserved, acknowledged, independently reopened and folded;
    /// an arbitrary same-table metadata object cannot replace that leaf.
    fn selected_candidate(
        &self,
        j: &ManagedFormatJournal,
        base: &IcebergHead,
        c: &IcebergSdkCandidate,
        writer: &NativeSlotActor,
        observer: &NativeSlotActor,
    ) -> Result<NativePreparedCandidate, CodecError> {
        c.append(&mut vec![])?;
        self.require_journal(j)?;
        let w = &j.write;
        w.require_head(&ManagedFormatHead::Iceberg(base.clone()))?;
        let exact = self.slot.require_verified(w)?;
        let cp = j
            .window_witness
            .as_ref()
            .and_then(|v| v.latest.as_ref())
            .ok_or(CodecError::Inconsistent)?;
        cp.require(w, &self.checkpoint)?;
        let [last] = cp.source.active.as_slice() else {
            return Err(CodecError::Inconsistent);
        };
        let meta = last.require_verified(w)?;
        if !(last.plan.target.object_key.ends_with(".metadata.json")
            || last.plan.target.object_key.ends_with(".metadata.json.gz"))
            || last.plan.kind != NativeSlotKind::IcebergOriginal
            || meta.ack.original.content_sha256 != c.metadata
            || last.plan.target.object_key == base.metadata.object_key
            || exact.observer != *observer
            || exact.ack.admission.start.actor != *writer
            || exact.ack.admission.provider != *writer
            || meta.observer != *observer
            || meta.ack.admission.start.actor != *writer
            || meta.ack.admission.provider != *writer
        {
            return Err(CodecError::Inconsistent);
        }
        let fmt = ManagedFormat::Iceberg;
        let accepted = IcebergAccepted {
            fingerprint: w.fingerprint,
            parent_fingerprint: base.accepted.as_ref().map(|v| v.fingerprint),
            snapshot_id: c.snapshot,
            sequence_number: c.sequence,
            declaration_sha256: w.declaration_sha256,
            membership: FormatMembership {
                root: ImmutableRootRef {
                    root_type: RootType::NativeFormatMembership,
                    owner: RootOwner::ManagedFormat {
                        scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                        format: fmt.tag(),
                        stable_table_sha256: w.identity.stable_identity(fmt)?,
                    },
                    writer_schema_version: 1,
                    format_version: 1,
                    semantic_root_sha256: c.membership,
                    object: exact.ack.original.clone(),
                    member_count: c.members,
                    required_features: MANAGED_SOURCE_FEATURES,
                    accepted_source_sha256: w.fingerprint,
                    ancestor_sha256: None,
                },
                proof_namespace: w.proof_namespace.clone(),
                original_sdk_closure_sha256: c.closure,
                original_verified_slots_sha256: self.checkpoint.commitment(w)?,
            },
        };
        let next = &meta.ack.original;
        // Verify parent fingerprint, next sequence, positive snapshot, distinct original locations
        // and exact source schema before a durable proposal can exist. This is a pure check.
        let _ = base.publish(
            w.base_head_sha256,
            &base.metadata,
            next.clone(),
            accepted.clone(),
        )?;
        Ok(NativePreparedCandidate::Iceberg {
            base: base.metadata.clone(),
            next: next.clone(),
            accepted,
        })
    }
    pub fn propose(
        &self,
        j: &ManagedFormatJournal,
        base: &IcebergHead,
        c: IcebergSdkCandidate,
        writer: &NativeSlotActor,
        observer: &NativeSlotActor,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if self.proposal.is_some() {
            return Err(CodecError::Inconsistent);
        }
        self.selected_candidate(j, base, &c, writer, observer)?;
        let vote = IcebergWriterVote { at, candidate: c };
        vote.commitment(self)?;
        Ok(Self {
            proposal: Some(vote),
            ..self.clone()
        })
    }
    pub fn attest(
        &self,
        j: &ManagedFormatJournal,
        base: &IcebergHead,
        witness: Hash,
        reopened: &IcebergSdkCandidate,
        writer: &NativeSlotActor,
        observer: &NativeSlotActor,
        at: PersistedLogId,
    ) -> Result<ManagedFormatJournal, CodecError> {
        let original = self.proposal.as_ref().ok_or(CodecError::Inconsistent)?;
        if original.commitment(self)? != witness
            || reopened != &original.candidate
            || !original.at.at_or_before(at)
            || original.at.index >= at.index
        {
            return Err(CodecError::Inconsistent);
        }
        let qualified = self.selected_candidate(j, base, reopened, writer, observer)?;
        let mut b = witness.to_vec();
        observer.append(&mut b)?;
        reopened.append(&mut b)?;
        let preparation = NativeFormatPreparation {
            original_write_sha256: self.write.commitment()?,
            prepared_at: at,
            producer: writer.clone(),
            observer: observer.clone(),
            original_sdk_preparation_sha256: witness,
            independent_observation_sha256: digest(
                b"PANGROVA-META-ICEBERG-ORIGINAL-SDK-OBSERVER-V17\0",
                &b,
            ),
            verified_slots: self.checkpoint.clone(),
            candidate: qualified,
        };
        self.require_preparation(&preparation)?;
        j.seal_original_preparation(preparation)
    }
}

impl IcebergMembershipArchive {
    pub(super) fn observe_sdk_selection(
        &self,
        j: &ManagedFormatJournal,
        base: &IcebergHead,
        writer: &NativeSlotActor,
        observer: &NativeSlotActor,
        observe: bool,
        private: bool,
        b: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        self.require_journal(j)?;
        let w = &self.write;
        w.require_head(&ManagedFormatHead::Iceberg(base.clone()))?;
        let prepared = match &j.phase {
            ManagedFormatJournalPhase::Staging { fold: None, .. } => false,
            ManagedFormatJournalPhase::Prepared(_) if !observe => true,
            _ => return Err(CodecError::Inconsistent),
        };
        let cp = j
            .window_witness
            .as_ref()
            .and_then(|v| v.latest.as_ref())
            .ok_or(CodecError::Inconsistent)?;
        cp.require(w, &self.checkpoint)?;
        let [last] = cp.source.active.as_slice() else {
            return Err(CodecError::Inconsistent);
        };
        let metadata = last.require_verified(w)?;
        let archive = self.slot.require_verified(w)?;
        if last.plan.kind != NativeSlotKind::IcebergOriginal
            || [metadata, archive].iter().any(|v| {
                v.observer != *observer
                    || v.ack.admission.start.actor != *writer
                    || v.ack.admission.provider != *writer
            })
            || observe && self.proposal.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        b.push(9);
        b.push(private as u8);
        b.push(prepared as u8);
        b.extend(w.identity.stable_identity(ManagedFormat::Iceberg)?);
        b.extend(self.checkpoint.commitment(w)?);
        b.extend(self.slot.commitment(w)?);
        base.metadata
            .append_native_slot(b, MAX_NATIVE_METADATA_BYTES)?;
        match &base.accepted {
            None => b.push(0),
            Some(v) => {
                // Only the selected original parent archive, not other generations or a projected current listing.
                if v.membership.proof_namespace != w.proof_namespace {
                    return Err(CodecError::Inconsistent);
                }
                b.push(1);
                b.extend(v.fingerprint);
                b.extend(v.snapshot_id.to_be_bytes());
                b.extend(v.sequence_number.to_be_bytes());
                b.extend(v.membership.root.member_count.to_be_bytes());
                b.extend(v.membership.root.semantic_root_sha256);
                v.membership
                    .root
                    .object
                    .append_native_slot(b, MAX_NATIVE_MEMBERSHIP_BYTES)?;
            }
        }
        metadata
            .ack
            .original
            .append_native_slot(b, MAX_NATIVE_METADATA_BYTES)?;
        archive
            .ack
            .original
            .append_native_slot(b, MAX_NATIVE_MEMBERSHIP_BYTES)?;
        match &self.proposal {
            Some(v) => {
                b.push(1);
                b.extend(v.commitment(self)?);
                v.candidate.append(b)?;
            }
            None => b.push(0),
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn check_two_votes(
    j: &ManagedFormatJournal,
    base: &IcebergHead,
    w: &NativeSlotActor,
    r: &NativeSlotActor,
    tick: u64,
) -> ManagedFormatJournal {
    use crate::command::InstantValue;
    use crate::managed::slots::NativeSlotPhase;
    use crate::object::ImmutableObjectTarget;
    use crate::source::publication::SourceCell;
    let write = &j.write;
    let ManagedFormatJournalPhase::Staging { window, .. } = &j.phase else {
        panic!()
    };
    let now = InstantValue {
        epoch_second: 10,
        nano: 0,
    };
    let end = InstantValue {
        epoch_second: 20,
        nano: 0,
    };
    let at = |n| PersistedLogId {
        index: tick + n,
        ..j.current_applied()
    };
    let checkpoint = window.checkpoint.commitment(write).unwrap();
    let target = ImmutableObjectTarget {
        provider: ObjectProvider::S3,
        scope_sha256: write.proof_namespace.provider_scope_sha256,
        object_key: write
            .proof_namespace
            .membership_key(&write.identity, write.format, write.fingerprint)
            .unwrap(),
        size_bytes: 16,
        content_sha256: [91; 32],
    };
    let mut a = IcebergMembershipArchive::reserve(
        j,
        checkpoint,
        window.checkpoint.issued_highwater + 1,
        target.clone(),
        at(0),
    )
    .unwrap();
    let s = a.slot.start(write, w.clone(), at(1), now, end).unwrap();
    a = a.advance(j, s).unwrap();
    let NativeSlotPhase::Started(start) = &a.slot.phase else {
        panic!()
    };
    let claim = start.claim(write, &a.slot.plan, w).unwrap();
    let s = a
        .slot
        .admit(write, start.at, w.clone(), claim, at(2), now)
        .unwrap();
    a = a.advance(j, s).unwrap();
    let o = ImmutableObjectRef {
        provider: target.provider,
        scope_sha256: target.scope_sha256,
        object_key: target.object_key,
        version_id: "pim1-origin".into(),
        size_bytes: target.size_bytes,
        content_sha256: target.content_sha256,
    };
    let NativeSlotPhase::Admitted(admitted) = &a.slot.phase else {
        panic!()
    };
    let s = a
        .slot
        .acknowledge(write, admitted, w, o.clone(), at(3))
        .unwrap();
    a = a.advance(j, s).unwrap();
    let NativeSlotPhase::Acknowledged(ack) = &a.slot.phase else {
        panic!()
    };
    let s = a
        .slot
        .verify(write, ack, &o, r.clone(), o.content_sha256, at(4))
        .unwrap();
    a = a.advance(j, s).unwrap();
    let last = &j
        .window_witness
        .as_ref()
        .unwrap()
        .latest
        .as_ref()
        .unwrap()
        .source
        .active[0];
    let c = IcebergSdkCandidate {
        snapshot: 100,
        sequence: 1,
        members: 3,
        membership: [31; 32],
        metadata: last.plan.target.content_sha256,
        closure: [22; 32],
    };
    assert!(a.propose(j, base, c.clone(), r, w, at(5)).is_err());
    assert!(a
        .propose(
            j,
            base,
            IcebergSdkCandidate {
                sequence: 2,
                ..c.clone()
            },
            w,
            r,
            at(5)
        )
        .is_err());
    let a = a.propose(j, base, c.clone(), w, r, at(5)).unwrap();
    let opaque = a.proposal.as_ref().unwrap().commitment(&a).unwrap();
    let bytes = SourceCell::IcebergMembershipArchive(Box::new(a.clone()))
        .encode(at(5).index)
        .unwrap();
    let SourceCell::IcebergMembershipArchive(a) = SourceCell::decode(&bytes).unwrap().1 else {
        panic!()
    };
    assert!(a
        .attest(
            j,
            base,
            opaque,
            &IcebergSdkCandidate {
                membership: [70; 32],
                ..c.clone()
            },
            w,
            r,
            at(6)
        )
        .is_err());
    assert!(a.attest(j, base, opaque, &c, r, w, at(6)).is_err());
    let prepared = a.attest(j, base, opaque, &c, w, r, at(6)).unwrap();
    a.require_journal(&prepared).unwrap();
    let cell = SourceCell::ManagedFormatJournal(Box::new(prepared));
    let bytes = cell.encode(at(6).index).unwrap();
    let restored=SourceCell::decode(&bytes).unwrap().1;
    assert_eq!(restored,cell);
    let SourceCell::ManagedFormatJournal(confirmed)=restored else { panic!() };
    let key=a.slot.plan.target.clone();
    super::native_probe::verify_prepared_archive(&confirmed,&a,w,r,&key);
    *confirmed
}
