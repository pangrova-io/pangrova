// SPDX-License-Identifier: Apache-2.0
//! Private input of one original materialization write. It is not the foreground
//! SELECT authority, and does not authorize a separate ordinary Worker scan.
use super::*;
use crate::{index::Hash, source::session::hash};
use sha2::{Digest, Sha256};
const MARKER: u8 = 0x78;
pub(super) const DEPENDENCY_READER: u8 = 26;
pub(super) const DEPENDENCY_READER_HOLD: u8 = 27;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DependencyWrite {
    pub downstream: LogicalDependency,
    pub definition_sha256: Hash,
    pub epoch: u64,
    pub original_subject_sha256: Hash,
}
impl DependencyWrite {
    fn append_subject(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.downstream.name.append(p)?;
        identifier(&self.downstream.catalog_incarnation)?;
        framed(p, self.downstream.catalog_incarnation.as_bytes())?;
        if self.downstream.incarnation == [0; 16] || self.epoch == 0 || self.epoch > i64::MAX as u64
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.downstream.incarnation);
        require_hash(&self.definition_sha256)?;
        p.extend(self.definition_sha256);
        p.extend(self.epoch.to_be_bytes());
        Ok(())
    }
    pub fn refresh_subject_sha256(&self, intent: &ReaderIntent) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-MATERIALIZATION-DEPENDENCY-WRITE-V17\0".to_vec();
        intent.append_original(&mut p)?;
        self.append_subject(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>, intent: &ReaderIntent) -> Result<(), CodecError> {
        if self.downstream.name.tenant != intent.subject.tenant
            || self.downstream.name == intent.logical
            || self.epoch == 1
                && self.downstream.incarnation
                    != refresh::execution_generation(&intent.owner.execution_id)
            || self.epoch > 1
                && self.refresh_subject_sha256(intent)? != self.original_subject_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(MARKER);
        self.append_subject(p)?;
        require_hash(&self.original_subject_sha256)?;
        p.extend(self.original_subject_sha256);
        Ok(())
    }
    pub(super) fn read_optional(r: &mut Cursor<'_>) -> Result<Option<Self>, CodecError> {
        if r.rest.first() != Some(&MARKER) {
            return Ok(None);
        }
        r.u8()?;
        Ok(Some(Self {
            downstream: LogicalDependency {
                name: TableIdentity::read(r)?,
                catalog_incarnation: string(r)?,
                incarnation: id(r)?,
            },
            definition_sha256: hash(r)?,
            epoch: r.u64()?,
            original_subject_sha256: hash(r)?,
        }))
    }
}

const SEED_MARKER: u8 = 0x77;
pub(super) const DEPENDENCY_SEED_PAYLOAD: u8 = 28;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DependencySeedBinding {
    pub reader_intent_sha256: Hash,
    pub original_subject_sha256: Hash,
}
pub(super) fn append_seed(
    p: &mut Vec<u8>,
    request: &Request,
    bootstrap: Option<Hash>,
    interval: Option<&Interval>,
    binding: Option<&DependencySeedBinding>,
) -> Result<(), CodecError> {
    let logical = request
        .identity
        .sources
        .iter()
        .any(|source| source.logical().is_some());
    if logical != binding.is_some() {
        return Err(CodecError::Inconsistent);
    }
    if let Some(binding) = binding {
        if interval.is_some()
            || request.identity.sources.len() != 1
            || request.identity.sources[0].logical().is_none()
            || bootstrap.is_some_and(|digest| digest != binding.original_subject_sha256)
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&binding.reader_intent_sha256)?;
        require_hash(&binding.original_subject_sha256)?;
        p.push(SEED_MARKER);
        p.extend(binding.reader_intent_sha256);
        p.extend(binding.original_subject_sha256);
    }
    Ok(())
}
pub(super) fn read_seed(
    r: &mut Cursor<'_>,
    request: &Request,
    bootstrap: Option<Hash>,
    interval: Option<&Interval>,
) -> Result<Option<DependencySeedBinding>, CodecError> {
    let binding = if r.rest.first() == Some(&SEED_MARKER) {
        r.u8()?;
        Some(DependencySeedBinding {
            reader_intent_sha256: hash(r)?,
            original_subject_sha256: hash(r)?,
        })
    } else {
        None
    };
    append_seed(
        &mut Vec::new(),
        request,
        bootstrap,
        interval,
        binding.as_ref(),
    )?;
    Ok(binding)
}

/// The explicit private writer purpose is signed with its whole source roster
/// and output reservation, not a normal MRD read approval.
#[derive(Clone,Debug)]
pub struct DependencyTaskSelection {
    /// An empty SDK roster can still reference a real positive snapshot.
    pub empty:bool,
    pub reader_intent_sha256:Hash,
    pub pin_revision:u64,
    pub publication_revision:u64,
    pub fields_sha256:Hash,
    /// Computed from the complete signature-verified bytes, never accepted from
    /// the caller's selection fields.
    pub signed_approval_sha256: Hash,
    pub signed_roster_sha256: Hash,
    pub writer_binding_sha256: Hash,
}

pub const EMPTY_DEPENDENCY_WINDOW_PREFIX:&[u8]=b"materialization-dep-empty/v2/";

/// Derived from the same signed plan roster as MaterializationTaskContract.
/// A zero snapshot or an absent source cannot stand in for this digest.
pub fn empty_dependency_roster()->Hash{
    let mut sha=Sha256::new();
    sha.update(b"PANGROVA-MATERIALIZATION-NATIVE-ROSTER-V17\0");
    sha.update(0_u32.to_be_bytes());
    sha.finalize().into()
}

pub const DEPENDENCY_WINDOW_PREFIX: &[u8] = b"materialization-dependency/v2/";

/// The exact original dependency window includes its reader and enrolled
/// Coordinator approval. These are binary commitments, not lossy labels.
pub fn dependency_writer_binding(empty:bool,reservation:Hash, output:Hash, authorization:Hash, pin:u64, cut:u64)->Result<Hash,CodecError>{
    for digest in [reservation,output,authorization] {require_hash(&digest)?;}
    if cut==0 || pin<=cut{return Err(CodecError::Inconsistent)}
    let mut sha=Sha256::new();
    if empty { sha.update(b"PANGROVA-META-DEPENDENCY-EMPTY-WRITER-BINDING-V17\0"); }
    else { sha.update(b"PANGROVA-META-DEPENDENCY-WRITER-BINDING-V17\0"); }
    sha.update(reservation);sha.update(output);sha.update(authorization);
    sha.update(pin.to_be_bytes());sha.update(cut.to_be_bytes());
    Ok(sha.finalize().into())
}
pub fn dependency_window_id(empty:bool,reader:Hash, binding:Hash, approval:Hash)->Result<Vec<u8>,CodecError>{
    require_hash(&reader)?;
    require_hash(&binding)?;
    require_hash(&approval)?;
    let mut id=(if empty {EMPTY_DEPENDENCY_WINDOW_PREFIX} else {DEPENDENCY_WINDOW_PREFIX}).to_vec();
    id.extend(reader);id.extend(binding);id.extend(approval);
    crate::command::opaque(&id)?;
    Ok(id)
}

/// Extract only a canonical dependency window. An unrelated task purpose
/// cannot be interpreted as a private source writer.
pub fn dependency_window_digests(id:&[u8])->Result<Option<(bool,Hash,Hash,Hash)>,CodecError>{
    let (empty,suffix)=if let Some(v)=id.strip_prefix(EMPTY_DEPENDENCY_WINDOW_PREFIX){(true,v)}
        else if let Some(v)=id.strip_prefix(DEPENDENCY_WINDOW_PREFIX){(false,v)}
        else{return Ok(None)};
    if suffix.len()!=96 {return Err(CodecError::Bounds)}
    let reader=suffix[..32].try_into().map_err(|_|CodecError::Bounds)?;
    let binding=suffix[32..64].try_into().map_err(|_|CodecError::Bounds)?;
    let approval=suffix[64..].try_into().map_err(|_|CodecError::Bounds)?;
    require_hash(&reader)?;require_hash(&binding)?;require_hash(&approval)?;
    Ok(Some((empty,reader,binding,approval)))
}

/// The private original roster stores the complete authenticated approval in
/// its immutable object. Both issuing Coordinator and verifying Meta derive
/// exactly this same bounded object from the actual task's original seal.
pub fn dependency_task_roster(seal:Hash, raw:&[u8])->Result<Vec<u8>,CodecError>{
    require_hash(&seal)?;
    if !raw.starts_with(b"\xffMDW") || raw.len()>3072 {return Err(CodecError::Bounds)}
    let mut body=b"MDW1".to_vec();
    body.extend(seal);
    framed(&mut body,raw)?;
    Ok(body)
}
/// Extract the one actual elected native SDK fragment from the complete
/// original TaskReport and its exact immutable provider reference. This is
/// called both at action validation and at the original dispatch's completion.
pub const MAX_DEPENDENCY_REPORT_BYTES: usize = 4096;
#[cfg(test)]
fn dependency_report(
    raw: &[u8],
    original: &crate::object::ImmutableObjectRef,
) -> Result<(meta_capability::original_v2::pangrova::protocol::v2::TaskAttemptId,Hash), CodecError> {
    original_materialization_report(raw,original,1)
}
pub fn original_materialization_report(raw:&[u8],original:&crate::object::ImmutableObjectRef,expected_sources:usize)
    ->Result<(meta_capability::original_v2::pangrova::protocol::v2::TaskAttemptId,Hash),CodecError>{
    original_native_report(raw,original,expected_sources)
}
/// Pure immutable TaskReport/coverage/SDK digest check. The caller must select its own typed purpose.
pub fn original_native_report(raw:&[u8],original:&crate::object::ImmutableObjectRef,expected_sources:usize)
    ->Result<(meta_capability::original_v2::pangrova::protocol::v2::TaskAttemptId,Hash),CodecError>{
    use meta_capability::original_v2::pangrova::protocol::v2::TaskReport;
    use prost::Message;
    if expected_sources>2{return Err(CodecError::Bounds)}
    original.validate(MAX_DEPENDENCY_REPORT_BYTES as u64)?;
    require_hash(&original.scope_sha256)?;require_hash(&original.content_sha256)?;
    if raw.is_empty() || raw.len()>MAX_DEPENDENCY_REPORT_BYTES
        || original.size_bytes!=raw.len() as i64
        || <Hash>::from(Sha256::digest(raw))!=original.content_sha256 {
        return Err(CodecError::Inconsistent)
    }
    let report=TaskReport::decode(raw).map_err(|_|CodecError::NonCanonical)?;
    let coverage=report.coverage.as_ref().ok_or(CodecError::Inconsistent)?;
    let attempt=report.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
    let manifest=report.output_manifest_checksum.as_ref().ok_or(CodecError::Inconsistent)?;
    if report.encode_to_vec()!=raw || report.state!=4 || report.report_origin!=1
        || report.execution_drain_state!=1 || report.native_task_stats.is_none() || report.error.is_some()
        || !report.winning_attempt_id.is_empty() || report.artifact_work.is_some()
        || report.cdc_event_time.is_some() || report.compaction_stage_receipt.is_some()
        || coverage.completion_state!=1 || coverage.expected_work_units==0
        || coverage.expected_work_units!=coverage.completed_work_units || coverage.coverage_ratio!=1.0
        || !coverage.failed_work_unit_ids.is_empty() || coverage.all_work_units_failed
        || !coverage.artifacts.is_empty() || !coverage.exact_fallbacks.is_empty()
        || coverage.source_snapshots.len()!=expected_sources
        || coverage.source_snapshots.iter().any(|s|s.source_id.is_empty()||s.snapshot_id.is_empty()||s.expected_work_units==0
            ||s.expected_work_units!=s.completed_work_units)
        || coverage.source_snapshots.iter().map(|s|&s.source_id).collect::<std::collections::BTreeSet<_>>().len()!=expected_sources
        || (expected_sources==0 && coverage.expected_work_units!=1)
        || (expected_sources>0 && coverage.source_snapshots.iter().try_fold(0u64,|sum,s|sum.checked_add(s.expected_work_units as u64))!=Some(coverage.expected_work_units as u64))
        || attempt.execution_owner.is_none() || attempt.worker_execution_identity.is_none()
        || manifest.algorithm!=1 {
        return Err(CodecError::Inconsistent)
    }
    let fragment=manifest.digest.as_slice().try_into().map_err(|_|CodecError::Bounds)?;
    require_hash(&fragment)?;
    Ok((attempt.clone(),fragment))
}

/// Independently resolve the exact terminal report to the original admitted
/// task, current persisted window owner and original dispatch participant.
pub fn dependency_completion_fragment(
    raw:&[u8], original:&crate::object::ImmutableObjectRef,
    root:&crate::task::window::TaskWindowRoot, task:&str, entry:Hash,
    dispatch:&crate::task::window::TaskWindowDispatch, attempt_id:[u8;16],
)->Result<Hash,CodecError>{
    let Some(expected_sources)=original_materialization_window(&root.identity.window_id)? else{return Err(CodecError::Inconsistent)};
    original_native_dispatch(raw,original,root,task,entry,dispatch,attempt_id,expected_sources)
}
/// Common persisted-worker/owner/attempt authentication, not a new read or write capability.
pub fn original_native_dispatch(
    raw:&[u8], original:&crate::object::ImmutableObjectRef,
    root:&crate::task::window::TaskWindowRoot, task:&str, entry:Hash,
    dispatch:&crate::task::window::TaskWindowDispatch, attempt_id:[u8;16], expected_sources:usize,
)->Result<Hash,CodecError>{
    use prost::Message;
    if dispatch.worker.is_none()
        || dispatch.plan_roster_sha256!=root.roster.plan_roster_sha256
        || dispatch.worker_incarnation_sha256!=root.roster.participant_set_sha256
        || dispatch.task_id!=task {
        return Err(CodecError::Inconsistent)
    }
    let (attempt,fragment)=original_materialization_report(raw,original,expected_sources)?;
    let owner=attempt.execution_owner.as_ref().ok_or(CodecError::Inconsistent)?;
    let worker=attempt.worker_execution_identity.as_ref().ok_or(CodecError::Inconsistent)?;
    if attempt.query_or_job_id!=root.identity.execution_id || attempt.task_id!=task
        || attempt.control_epoch!=root.quota.scope_fence.authority_epoch
        || attempt.stage_id<0 || attempt.partition_id<0 || expected_sources==2&&(attempt.stage_id!=0||attempt.partition_id!=0) || attempt.plan_epoch==0 || attempt.fencing_token==0
        || owner.owner_id!=root.owner_fence.owner_id || owner.owner_incarnation!=root.owner_fence.owner_incarnation
        || i64::try_from(owner.fencing_token).ok()!=Some(root.owner_fence.fencing_token)
        || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty()
        || crate::source::task::frames::worker_execution_sha256(worker)!=dispatch.worker_incarnation_sha256
        || <Hash>::from(Sha256::digest(attempt.encode_to_vec()))!=entry
        || entry[..16]!=attempt_id {
        return Err(CodecError::Inconsistent)
    }
    Ok(fragment)
}

/// Single elected SDK manifest uses the same original cohort fragment domain
/// as the canonical native write journal. It does not itself confer authority.
pub fn dependency_elected_fragments(fragment: Hash) -> Result<Hash,CodecError> {
    require_hash(&fragment)?;
    let mut sha=Sha256::new();
    sha.update(b"PANGROVA-META-ORIGINAL-ELECTED-FRAGMENTS-V17\0");
    sha.update(1u32.to_be_bytes());
    sha.update(fragment);
    Ok(sha.finalize().into())
}

pub fn dependency_native_evidence(row:&ReaderRow,selection:&DependencyTaskSelection,canonical_membership:&[u8],membership_sha256:Hash,source_root:&str)->Result<Vec<u8>,CodecError>{
    if row.intent.dependency.is_none()||row.intent.digest()?!=selection.reader_intent_sha256||row.intent.publication_revision!=selection.publication_revision
        ||selection.pin_revision<=selection.publication_revision||!matches!(&row.selection,ReaderSelection::Pinned(_)){
        return Err(CodecError::Inconsistent);
    }
    require_hash(&selection.fields_sha256)?;require_hash(&membership_sha256)?;
    require_hash(&selection.signed_approval_sha256)?;require_hash(&selection.signed_roster_sha256)?;require_hash(&selection.writer_binding_sha256)?;
    let mut body=b"MDI1".to_vec();let mut original=Vec::new();row.intent.append(&mut original)?;
    framed(&mut body,&original)?;framed(&mut body,&row.wire_bytes()?)?;
    body.extend(selection.pin_revision.to_be_bytes());body.extend(selection.publication_revision.to_be_bytes());body.extend(selection.fields_sha256);
    body.extend(membership_sha256);if canonical_membership.is_empty()||canonical_membership.len()>32*1024{return Err(CodecError::Bounds)};
    crate::managed::format::canonical_root(source_root)?;
    framed(&mut body,canonical_membership)?;
    framed(&mut body,source_root.as_bytes())?;
    if body.len()>64*1024{return Err(CodecError::Bounds)}Ok(body)
}


#[cfg(test)]
mod original_window_tests {
    use super::*;
    use crate::object::{ImmutableObjectRef,ObjectProvider};
    use meta_capability::original_v2::pangrova::protocol::v2::{
        Checksum,CoverageReport,ExecutionOwnerIdentity,NativeTaskStats,SourceSnapshotReport,
        TaskAttemptId,TaskReport,WorkerExecutionIdentity,
    };
    use prost::Message;

    fn report() -> TaskReport {
        TaskReport {
            attempt: Some(TaskAttemptId {
                query_or_job_id:"query-dependency".into(),task_id:"native-writer".into(),
                control_epoch:1,plan_epoch:1,fencing_token:11,
                execution_owner:Some(ExecutionOwnerIdentity{owner_id:"coordinator".into(),owner_incarnation:"process".into(),fencing_token:7}),
                worker_execution_identity:Some(WorkerExecutionIdentity{admission_domain_id:"worker".into(),incarnation_id:"native-process".into()}),
                ..Default::default()
            }),
            state:4,report_origin:1,execution_drain_state:1,
            native_task_stats:Some(NativeTaskStats::default()),
            coverage:Some(CoverageReport {
                completion_state:1,expected_work_units:2,completed_work_units:2,coverage_ratio:1.0,
                source_snapshots:vec![SourceSnapshotReport{source_id:"private_source".into(),snapshot_id:"100".into(),
                    expected_work_units:2,completed_work_units:2,..Default::default()}],
                ..Default::default()
            }),
            output_manifest_checksum:Some(Checksum{algorithm:1,digest:vec![9;32]}),
            ..Default::default()
        }
    }
    fn original(raw:&[u8])->ImmutableObjectRef{
        ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[6;32],object_key:"task-window/report/original".into(),
            version_id:"provider-original-1".into(),size_bytes:raw.len() as i64,content_sha256:Sha256::digest(raw).into()}
    }

    #[test]
    fn window_identity_binds_original_reader_writer_and_full_signed_bytes(){
        let binding=dependency_writer_binding(false,[1;32],[2;32],[3;32],8,7).unwrap();
        let raw=b"\xffMDWoriginal-signed-fixture";
        let approval=Sha256::digest(raw).into();
        let id=dependency_window_id(false,[4;32],binding,approval).unwrap();
        assert!(id.len()<=128);
        assert_eq!(dependency_window_digests(&id).unwrap(),Some((false,[4;32],binding,approval)));
        assert_ne!(binding,dependency_writer_binding(false,[1;32],[2;32],[3;32],9,7).unwrap());
        assert!(dependency_window_digests(&id[..id.len()-1]).is_err());
        assert!(dependency_writer_binding(false,[1;32],[2;32],[3;32],7,7).is_err());
        let roster=dependency_task_roster([8;32],raw).unwrap();
        assert_eq!(&roster[..4],b"MDW1");
        assert_eq!(&roster[4..36],&[8;32]);
        assert_eq!(&roster[38..],raw);
        assert_ne!(roster,dependency_task_roster([7;32],raw).unwrap());
        assert!(dependency_task_roster([8;32],b"\xffMNFwrong-purpose").is_err());
    }
    #[test]
    fn empty_dependency_binds_real_reader_and_requires_one_completed_work_unit() {
        let binding = dependency_writer_binding(true, [1;32], [2;32], [3;32], 8, 7).unwrap();
        assert_eq!(meta_common::hex::encode_lower(&empty_dependency_roster()),"cf913fd3f2c1a49367b0a5f6b62fc2a9d1c08aafa7d2c7e74dc20b7da7c002eb");
        assert_eq!(meta_common::hex::encode_lower(&binding),"e64e57a74f23469874240dbf615ce33474a58ab382ca26bae8cc34ab70c2ccb3");
        let nonempty = dependency_writer_binding(false, [1;32], [2;32], [3;32], 8, 7).unwrap();
        assert_ne!(binding,nonempty);
        let id = dependency_window_id(true, [4;32], binding, [5;32]).unwrap();
        crate::task::window::TaskWindowIdentity {
            execution_id: "query-dependency".into(), window_id: id.clone(), attempt_number: 1,
        }.validate().unwrap();
        let other = dependency_window_id(false, [4;32], nonempty, [5;32]).unwrap();
        assert_eq!(dependency_window_digests(&id).unwrap(), Some((true,[4;32],binding,[5;32])));
        assert_eq!(original_materialization_window(&id).unwrap(), Some(0));
        assert_eq!(original_materialization_window(&other).unwrap(), Some(1));
        assert!(dependency_window_digests(&id[..id.len()-1]).is_err());
        assert!(dependency_window_id(true, [0;32], binding, [5;32]).is_err());
        let mut task = report();
        let raw = task.encode_to_vec();
        assert!(original_materialization_report(&raw,&original(&raw),0).is_err());
        task.coverage.as_mut().unwrap().source_snapshots.clear();
        let raw = task.encode_to_vec();
        assert!(original_materialization_report(&raw,&original(&raw),0).is_err());
        let coverage = task.coverage.as_mut().unwrap();
        coverage.expected_work_units = 1;
        coverage.completed_work_units = 1;
        let raw = task.encode_to_vec();
        let exact = original(&raw);
        assert_eq!(original_materialization_report(&raw,&exact,0).unwrap().1,[9;32]);
        assert!(original_materialization_report(&raw,&exact,1).is_err());
        task.execution_drain_state=0;
        let pending=task.encode_to_vec();
        assert!(original_materialization_report(&pending,&original(&pending),0).is_err());
    }

    #[test]
    fn original_interval_completion_requires_both_distinct_complete_roles(){
        let mut actual=report();
        let coverage=actual.coverage.as_mut().unwrap();
        coverage.source_snapshots[0].expected_work_units=1;
        coverage.source_snapshots[0].completed_work_units=1;
        coverage.source_snapshots.push(SourceSnapshotReport{source_id:"ordinary_delta".into(),snapshot_id:"101".into(),
            expected_work_units:1,completed_work_units:1,..Default::default()});
        let raw=actual.encode_to_vec();let reference=original(&raw);
        assert_eq!(original_materialization_report(&raw,&reference,2).unwrap().1,[9;32]);
        assert!(dependency_report(&raw,&reference).is_err());
        for duplicate in [true,false]{
            let mut changed=actual.clone();let c=changed.coverage.as_mut().unwrap();
            if duplicate{c.source_snapshots[1].source_id=c.source_snapshots[0].source_id.clone();}
            else{c.source_snapshots[1].completed_work_units=0;}
            let bytes=changed.encode_to_vec();
            assert!(original_materialization_report(&bytes,&original(&bytes),2).is_err());
        }
    }
    #[test]
    fn native_fragment_is_from_exact_actual_report_and_complete_drain(){
        let actual=report();let raw=actual.encode_to_vec();let reference=original(&raw);
        let (attempt,fragment)=dependency_report(&raw,&reference).unwrap();
        assert_eq!(Some(attempt),actual.attempt);assert_eq!(fragment,[9;32]);
        assert_ne!(dependency_elected_fragments(fragment).unwrap(),dependency_elected_fragments([8;32]).unwrap());
        let mut changed=report();
        changed.output_manifest_checksum.as_mut().unwrap().digest=vec![7;32];
        let changed=changed.encode_to_vec();
        assert!(dependency_report(&changed,&reference).is_err());
        let mut incomplete=report();incomplete.execution_drain_state=0;
        let incomplete=incomplete.encode_to_vec();
        assert!(dependency_report(&incomplete,&original(&incomplete)).is_err());
        let mut borrowed=report();borrowed.report_origin=2;
        let borrowed=borrowed.encode_to_vec();
        assert!(dependency_report(&borrowed,&original(&borrowed)).is_err());
        let mut partial=report();partial.coverage.as_mut().unwrap().completed_work_units=1;
        let partial=partial.encode_to_vec();
        assert!(dependency_report(&partial,&original(&partial)).is_err());
    }
}
