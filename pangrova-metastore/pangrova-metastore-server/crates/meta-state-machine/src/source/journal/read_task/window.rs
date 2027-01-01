//! Admit only a single, still outstanding dispatch for this ordinary output.
//! The signed approval and the stored roster must name the same original seal.
use super::*;
use meta_protocol::task::window::{
    execution_roots_range, shuffle_roots_range, task_window_attempts_range, task_window_root_key,
    task_window_slot_key, task_window_slots_range, TaskWindowAttemptState, TaskWindowIdentity,
    TaskWindowRoot, TaskWindowSinkContract, TaskWindowSlot, TaskWindowState, SHUFFLE_WINDOW_PREFIX,
};

mod paimon_writers;

pub(super) enum Issued {
    NativeAnn(u64),
    NativeText(u64),
    Projected(u64),
    TableFree(u64),
    RemoteShuffle(u64, [u8; 8]),
    Embedding(u64),
    Iceberg(u64),
    PaimonRead(u64),
    PaimonRoster(u64),
    PaimonLogical(u64),
    ExternalLance(u64),
    ScalarLance(u64),
    ProtectedLance(u64),
    DatasetSnapshot(u64),
    DatasetFlight(u64),
    RealtimeEvent(u64),
    IcebergCdc(u64),
    LanceOrdinary(u64, [u8; 32]),
    Materialization(u64),
    MaterializationDependency(u64, bool, [u8;32], [u8;32], [u8;32], [u8;32]),
    MaterializationInterval(u64,[u8;32],[u8;32],[u8;32],[u8;32]),
    MaterializationEmpty(u64),
    MaterializationFull(u64,meta_protocol::source::materialization::FullTaskWindowSelection),
    MaterializationReader(u64),
    Insert(u64),
    PartitionedInsert(u64, [u8; 32]),
    Paimon(u64),
    PaimonMutation(u64,Option<meta_protocol::source::paimon::mutation::Binding>),
    PaimonWriters(u64, meta_protocol::source::paimon::PaimonWriterCohort, [u8;32]),
    Quality(u64, meta_protocol::task::window::QualityReadStage),
}
impl Issued {
    pub(super) fn new(revision: u64, approval: &ReadTaskApproval) -> Self {
        if approval.iceberg_cdc {
            return Self::IcebergCdc(revision);
        }
        if let Some((coordinates, _, _)) = approval.remote_shuffle {
            return Self::RemoteShuffle(revision, coordinates);
        }
        if approval.embedding.is_some() {
            return Self::Embedding(revision);
        }
        if let Some(t) = &approval.paimon {
            if let Some(reader)=t.mutation_read.as_deref(){
                return Self::PaimonMutation(revision,meta_protocol::source::paimon::mutation::Binding::signed(t,reader,
                    &approval.tenant,&approval.principal,approval.acceptance_sha256).ok());
            }
            if let Some(cohort) = t.cohort { return Self::PaimonWriters(revision,cohort,t.output_sha256); }
            return Self::Paimon(revision);
        }
        if approval.materialization_reader.is_some() {
            return Self::MaterializationReader(revision);
        }
        if let Some(full)=&approval.materialization_full {
            return Self::MaterializationFull(revision,full.clone());
        }
        if approval.materialization_empty.is_some() {
            return Self::MaterializationEmpty(revision);
        }
        if let Some(materialization) = &approval.materialization {
            if let Some(v)=&materialization.interval{return Self::MaterializationInterval(revision,v.preparation,v.writer_binding_sha256,
                v.signed_approval_sha256,v.signed_roster_sha256);}
            if let Some(d) = &materialization.dependency {
                return Self::MaterializationDependency(revision,d.empty,d.reader_intent_sha256,d.writer_binding_sha256,d.signed_approval_sha256,d.signed_roster_sha256);
            }
            return Self::Materialization(revision);
        }
        if let Some((_, partitions)) = approval.insert {
            return partitions.map_or(Self::Insert(revision), |hash| Self::PartitionedInsert(revision, hash));
        }
        if let Some(q) = &approval.quality {
            return Self::Quality(revision, q.stage);
        }
        if approval.projected.is_some(){return Self::Projected(revision)}
        if approval.native_ann.as_ref().is_some_and(|a|a.text.is_some()) {return Self::NativeText(revision);}
        if approval.native_ann.is_some() { return Self::NativeAnn(revision); }
        if let Some(read) = &approval.paimon_read {
            if read.logical_groups.is_some() { return Self::PaimonLogical(revision); }
            if read.members.len() > 1 { return Self::PaimonRoster(revision); }
            return Self::PaimonRead(revision);
        }
        if approval.dataset_snapshot.is_some(){return Self::DatasetSnapshot(revision);}
        if approval.dataset_flight.is_some() { return Self::DatasetFlight(revision); }
        if approval.ordinary_scalar.is_some(){return Self::ScalarLance(revision);}
        if approval.protected_lance.is_some() {return Self::ProtectedLance(revision);}
        if approval.external_lance.is_some() {
            return Self::ExternalLance(revision);
        }
        match &approval.iceberg {
            Some(_) => Self::Iceberg(revision),
            None => Self::TableFree(revision),
        }
    }
    fn binding(self) -> (u64, &'static [u8]) {
        match self {
            Self::RemoteShuffle(r, _) => (r, SHUFFLE_WINDOW_PREFIX),
            Self::Embedding(r) => (r, b"embedding-output/v1"),
            Self::TableFree(r) => (r, b"table-free-output/v1"),
            Self::LanceOrdinary(r, _) => (r, b"lance-ordinary/v1/"),
            Self::IcebergCdc(r) => (r, b"iceberg-cdc/v1/"),
            Self::RealtimeEvent(r) => (r, b"realtime-event/v1/"),
            Self::PaimonWriters(r, ..) => (r, b"paimon-insert-cohort/v2"),
            Self::Paimon(r) => (r, b"paimon-insert-output/v1"),
            Self::PaimonMutation(r,b) => (r,b.as_ref().map_or(meta_protocol::source::paimon::mutation::WINDOW,|v|v.window())),
            Self::Materialization(r) => (r, b"materialization-output/v1"),
            Self::MaterializationDependency(r, empty,..) => (r, if empty{meta_protocol::source::materialization::EMPTY_DEPENDENCY_WINDOW_PREFIX}
                else{meta_protocol::source::materialization::DEPENDENCY_WINDOW_PREFIX}),
            Self::MaterializationInterval(r,..)=>(r,meta_protocol::source::materialization::INTERVAL_WINDOW_PREFIX),
            Self::MaterializationEmpty(r)=>(r,b"materialization-empty-output/v1"),
            Self::MaterializationFull(r,full)=>(r,if full.empty{meta_protocol::source::materialization::EMPTY_FULL_WINDOW_PREFIX}
                else{meta_protocol::source::materialization::NATIVE_FULL_WINDOW_PREFIX}),
            Self::MaterializationReader(r) => (r, b"materialization-reader-output/v1"),
            Self::Insert(r) | Self::PartitionedInsert(r, _) => (r, b"iceberg-insert-output/v1"),
            Self::PaimonRead(r) => (r, b"paimon-read-output/v1"),
            Self::PaimonRoster(r) => (r, b"paimon-read-roster/v2"),
            Self::PaimonLogical(r) => (r, b"paimon-logical-read/v1"),
            Self::DatasetSnapshot(r)=>(r,meta_protocol::source::training::ordinary::scan::WINDOW),
            Self::DatasetFlight(r) => (r, meta_protocol::source::lance::dataset_flight::WINDOW),
            Self::ScalarLance(r)=>(r,b"ordinary-lance-scalar-output/v1"),
            Self::ProtectedLance(r) => (r,b"protected-lance-read-output/v1"),
            Self::ExternalLance(r) => (r, b"external-lance-read-output/v1"),
            Self::Projected(r) => (r,b"iceberg-projected-roster/v1"),
            Self::NativeText(r)=>(r,b"native-text-read-output/v1"),
            Self::NativeAnn(r) => (r, b"native-ann-read-output/v1"),
            Self::Iceberg(r) => (r, b"iceberg-read-output/v1"),
            Self::Quality(r, stage) => (r, stage.window()),
        }
    }
}

/// A point lookup would miss a competing window or a second slot. Look ahead
/// once and charge each selected physical record to the same read budget.
fn unique<'a>(
    selected: &'a mut Selected<'_, '_>,
    (lo, hi): (Vec<u8>, Vec<u8>),
    key: Vec<u8>,
) -> io::Result<Option<&'a Vec<u8>>> {
    if !selected.has_record_capacity() || selected.bytes >= selected.max_bytes {
        return Ok(None);
    }
    let page = selected
        .view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?
        .next_page(1, selected.max_bytes - selected.bytes)
        .map_err(err)?;
    let Some(row) = page.records.into_iter().next() else {
        return Ok(None);
    };
    if page.has_more || row.key != key {
        return Ok(None);
    }
    selected.cache_preimage((Family::State, row.key), Some(row.value))
}

pub(super) struct Dispatch {
    pub(super) revision: u64,
    pub(super) roster: meta_protocol::object::ImmutableObjectRef,
    pub(super) expiry: InstantValue,
}

pub(super) fn select(
    selected: &mut Selected<'_, '_>,
    anchor: &AnchorState,
    route: &MetaScopeRoute,
    intent: &WorkerExecutionProofIntent,
    participant: ([u8; 32], &meta_protocol::worker::WorkerEndpoint),
    issued: Issued,
    now: InstantValue,
) -> io::Result<Option<Dispatch>> {
    if let Issued::PaimonWriters(accepted,cohort,output) = &issued {
        return paimon_writers::select(selected, anchor, route, intent, participant,*accepted,*cohort,output,now);
    }
    let (worker_sha256, endpoint) = participant;
    let sink = if matches!(
        issued,
        Issued::RemoteShuffle(..)
            | Issued::IcebergCdc(_)
            | Issued::RealtimeEvent(_)
            | Issued::LanceOrdinary(..)
            | Issued::Insert(_)
            | Issued::PartitionedInsert(_, _)
            | Issued::Paimon(_)
            | Issued::PaimonMutation(..)
            | Issued::Materialization(_)
            | Issued::MaterializationDependency(..)
            | Issued::MaterializationInterval(..)
            | Issued::MaterializationEmpty(_)
            | Issued::MaterializationFull(..)
    ) {
        TaskWindowSinkContract::ExternalWrites
    } else {
        TaskWindowSinkContract::PureIdempotent
    };
    let suffix = match &issued {
        Issued::RealtimeEvent(_) | Issued::IcebergCdc(_) => Some(intent.seal_sha256),
        Issued::LanceOrdinary(_, commitment) => Some(*commitment),
        _ => None,
    };
    let coordinates = match &issued {
        Issued::RemoteShuffle(_, bytes) => Some(*bytes),
        _ => None,
    };
    let dependency = match &issued {
        Issued::MaterializationDependency(_, _, reader,binding,signed,roster) => Some((false,*reader,*binding,*signed,*roster)),
        Issued::MaterializationInterval(_,prep,binding,signed,roster)=>Some((true,*prep,*binding,*signed,*roster)),
        _ => None,
    };
    let full=match &issued{Issued::MaterializationFull(_,f)=>Some(f.clone()),_=>None};
    let mutation=match &issued{
        Issued::PaimonMutation(_,None)=>return Ok(None),
        Issued::PaimonMutation(_,Some(binding))=>Some(*binding),
        _=>None,
    };
    let insert_inventory = match &issued {
        Issued::PartitionedInsert(_, digest) if *digest != [0;32] && *digest != intent.seal_sha256 => Some(*digest),
        Issued::PartitionedInsert(_, _) => return Ok(None),
        _ => None,
    };
    let empty_dependency=matches!(&issued,Issued::MaterializationDependency(_,true,..));
    let (accepted_revision, prefix) = issued.binding();
    let mut window_id = if let Some((interval,original,binding,signed,_))=dependency {
        if interval{meta_protocol::source::materialization::interval_window_id(original,binding,signed).map_err(err)?}
        else{meta_protocol::source::materialization::dependency_window_id(empty_dependency,original,binding,signed).map_err(err)?}
    } else if let Some(f)=&full{
        meta_protocol::source::materialization::full_window_id(f.empty,f.source_sha256,f.writer_binding_sha256,f.signed_approval_sha256).map_err(err)?
    } else {prefix.to_vec()};
    let roster_sha256=insert_inventory.unwrap_or_else(|| full.as_ref().map_or_else(||
        dependency.map_or(intent.seal_sha256, |(_,_,_,_,roster)| roster),|f|f.signed_roster_sha256));
    if let Some(binding)=mutation{window_id.extend(binding.suffix());}
    if let Some(hash) = suffix {
        window_id.extend(hash);
    }
    if let Some(bytes) = coordinates {
        window_id.extend(bytes);
    }
    let identity = TaskWindowIdentity {
        execution_id: intent.execution.clone(),
        window_id,
        attempt_number: 1,
    };
    let g = selected.generation;
    let range = execution_roots_range(g, &identity.execution_id).map_err(err)?;
    let roots = if coordinates.is_some() {
        let (lo, hi) = shuffle_roots_range(g, &identity.execution_id).map_err(err)?;
        // Two bounded seeks reject a different purpose without scanning sibling partitions.
        for (start, end) in [(range.0, lo), (hi, range.1)] {
            if !selected.has_record_capacity() || selected.bytes >= selected.max_bytes {
                return Ok(None);
            }
            let page = selected
                .view
                .state_cursor(StateFamily::State, ScanStart::Inclusive(&start), Some(&end))
                .map_err(err)?
                .next_page(1, selected.max_bytes - selected.bytes)
                .map_err(err)?;
            if page.has_more || !page.records.is_empty() {
                return Ok(None);
            }
        }
        task_window_attempts_range(g, &identity).map_err(err)?
    } else {
        range
    };
    let Some(raw) = unique(
        selected,
        roots,
        task_window_root_key(g, &identity).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (revision, root) = TaskWindowRoot::decode(raw).map_err(err)?;
    prior(revision, selected.previous)?;
    if root.identity != identity
        || root.owner_fence.require_anchor(anchor).is_err()
        || root.quota.scope_fence.require_route(route).is_err()
        || root.opened_revision <= accepted_revision
        || root.opened_revision >= revision
        || root.expiry <= now
        || root.state != TaskWindowState::Open
        || root.quota.slot_count != 1
        || root.quota.reserved_credits != 1
        || root.roster.expected_slots != 1
        || root.slots_reserved != 1
        || root.credits_used != 1
        || root.roster.plan_roster_sha256 != roster_sha256
        || root.roster.manifest.content_sha256 != roster_sha256
        || root.roster.manifest.size_bytes > 64 * 1024
        || root.roster.participant_set_sha256 != worker_sha256
    {
        return Ok(None);
    }
    let Some(raw) = unique(
        selected,
        task_window_slots_range(g, &identity).map_err(err)?,
        task_window_slot_key(g, &identity, 0).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (slot_revision, slot) = TaskWindowSlot::decode(raw).map_err(err)?;
    // Every slot transition writes the root. With one slot the two cuts are identical.
    if slot_revision != revision || slot.identity != identity || slot.slot_index != 0 {
        return Err(err("read task window slot key or revision mismatch"));
    }
    root.validate_with_slots(std::slice::from_ref(&slot))
        .map_err(err)?;
    let [attempt] = slot.attempts.as_slice() else {
        return Ok(None);
    };
    let Some(dispatch) = &attempt.dispatch else {
        return Ok(None);
    };
    // The typed slot and root validators enforce attempt #1 with no terminal,
    // no released credit and matching dispatch task and plan-roster digests.
    if slot.sink != sink
        || slot.task_id != intent.task_id
        || slot.roster_entry_sha256 != intent.attempt_sha256
        || attempt.state != TaskWindowAttemptState::Dispatched
        || attempt.attempt_id != intent.attempt_sha256[..16]
        || dispatch.worker.as_ref() != Some(endpoint)
        || dispatch.worker_incarnation_sha256 != worker_sha256
        || dispatch.request_checksum != intent.request_sha256
    {
        return Ok(None);
    }
    Ok(Some(Dispatch {
        revision,
        expiry: root.expiry,
        roster: root.roster.manifest,
    }))
}
