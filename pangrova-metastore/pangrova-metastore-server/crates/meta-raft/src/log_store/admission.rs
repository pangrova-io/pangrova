//! Check pending control operations and retained capacity before admitting proposals.
use super::{err, ioerr, CanonicalLogCodec, LogCodec, LogStoreReader};
use meta_storage::{Family, ScanStart};
use openraft::entry::RaftEntry;
use std::{io, time::Instant};

impl LogStoreReader<crate::codec::MetaConfig, CanonicalLogCodec> {
    /// Recover an uncertain original bootstrap control proposal only from
    /// the real retained typed log and applied marker. A current leader
    /// may not submit a second Genesis/Ready while the original remains
    /// unresolved, even if a later collector has a different Ack roster.
    pub(crate) async fn require_no_unresolved_root_control(
        &self,
        command: &meta_protocol::command::TypedCommand,
    ) -> io::Result<()> {
        use meta_protocol::{command::TypedCommand, group::floor::advance::FloorAdvanceAction};
        // All-voter recovery control is one exact original phase. A new
        // leader may re-observe the selected pending/completed proof; it must
        // not append a replacement while an earlier submitted phase remains
        // in the unapplied retained suffix.
        #[derive(PartialEq, Eq)]
        enum RecoveryPhase {
            Begin,
            FloorTerminal(meta_protocol::storage::PersistedLogId),
            ScopeRelease(meta_protocol::storage::PersistedLogId),
            Role(
                meta_protocol::group::floor::advance::FloorAdvanceAttempt,
                Vec<u8>,
            ),
            Grant(
                meta_protocol::group::floor::advance::FloorAdvanceAttempt,
                Vec<u8>,
                u64,
            ),
            Anchor(Vec<u8>),
            Emergency(Vec<u8>),
        }
        fn phase(command: &TypedCommand) -> io::Result<Option<RecoveryPhase>> {
            use meta_protocol::snapshot::role::{GrantAction, RoleAction};
            Ok(match command {
                TypedCommand::FloorAdvance(c) => Some(match c.details().map_err(ioerr)?.1 {
                    FloorAdvanceAction::Begin { .. } => RecoveryPhase::Begin,
                    FloorAdvanceAction::Release(p) => {
                        RecoveryPhase::FloorTerminal(p.pending.created)
                    }
                    FloorAdvanceAction::Cancel { attempt, .. } => {
                        RecoveryPhase::FloorTerminal(attempt.created)
                    }
                }),
                TypedCommand::ScopeRecoveryRelease(c) => Some(RecoveryPhase::ScopeRelease(
                    c.proof().map_err(ioerr)?.pending.created,
                )),
                TypedCommand::SnapshotArchiveAdminRole(c) => {
                    let (i, _) = c.details().map_err(ioerr)?;
                    match i.action {
                        RoleAction::IssueFloorAdvance { attempt, .. } => {
                            Some(RecoveryPhase::Role(attempt, i.route.scope_id))
                        }
                        _ => None,
                    }
                }
                TypedCommand::SnapshotInstallGrant(c) => {
                    let (i, _) = c.details().map_err(ioerr)?;
                    match i.action {
                        GrantAction::IssueFloorAdvance { attempt, .. } => Some(
                            RecoveryPhase::Grant(attempt, i.route.scope_id, i.target.node_id),
                        ),
                        _ => None,
                    }
                }
                TypedCommand::RootRecoveryAnchor(c) => Some(RecoveryPhase::Anchor(
                    c.intent().map_err(ioerr)?.operation_id,
                )),
                TypedCommand::RootEmergency(c) => Some(RecoveryPhase::Emergency(
                    c.intent().map_err(ioerr)?.operation_id,
                )),
                _ => None,
            })
        }
        let recovery_kind = phase(command)?;
        if let Some(kind) = recovery_kind {
            return self.0.run(move|s,_|{
                use openraft::entry::EntryPayload;
                let view=s.db.read_view().map_err(ioerr)?;
                let raw=view.read(Family::HardState,meta_protocol::state::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("actual recovery command lacks applied boundary"))?;
                let applied=meta_protocol::storage::PersistedLogId::decode(&raw).map_err(ioerr)?;
                let start=applied.index.checked_add(1).ok_or_else(||err("recovery applied boundary exhausted"))?;let key=s.key(start);
                let mut cursor=view.log_cursor(ScanStart::Inclusive(&key),None).map_err(ioerr)?;let began=Instant::now();
                loop{
                    if began.elapsed()>=s.limits.recovery_timeout{return Err(err("unresolved group recovery lookup deadline"))}
                    let page=cursor.next_page(s.limits.page_entries,s.limits.page_bytes).map_err(ioerr)?;
                    for row in page.records{
                        let index=u64::from_be_bytes(row.key.as_slice().try_into().map_err(|_|err("recovery retained key malformed"))?);
                        let entry=s.decode_entry(&row.value,index)?;
                        let prior=match entry.payload{EntryPayload::Normal(command)=>phase(&command)?,_=>None};
                        if prior.as_ref()==Some(&kind){return Err(err("original group recovery phase retained with unresolved outcome; observe actual selected state"))}
                    }
                    if !page.has_more{return Ok(())}
                }
            }).await;
        }
        let phase = match command {
            TypedCommand::RootGenesis(_) => 0,
            TypedCommand::RootGenesisReady(_) => 1,
            TypedCommand::RootGenesisRetention(_) => 2,
            TypedCommand::RootGroup(
                meta_protocol::group::provision::RootGroupCommand::TargetBootstrap { .. },
            ) => 3,
            _ => return Ok(()),
        };
        self.0.run(move|s,_|{
            use openraft::entry::EntryPayload;
            let view=s.db.read_view().map_err(ioerr)?;
            if phase==3{
                use meta_protocol::group::provision::{GROUP_BOOTSTRAP_KEY,GroupBootstrapMarker};
                let raw=view.read(Family::HardState,GROUP_BOOTSTRAP_KEY).map_err(ioerr)?.ok_or_else(||err("original target bootstrap marker unavailable"))?;
                let marker=GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
                if marker.committed_at.is_some(){return Err(err("original target bootstrap already applied; inspect durable marker"))}
            }else{
                let Some(marker)=s.unreleased_root(&view)?else{return Err(err("root bootstrap original retention marker unavailable"))};
                if match phase{0=>marker.committed_at.is_some(),1=>marker.ready.is_some(),2=>marker.retention_released.is_some(),_=>true}{
                    return Err(err("original root bootstrap control already applied; inspect durable marker"))
                }
            }
            let m=s.meta(&view)?;s.root_count(&m)?;
            let applied=view.read(Family::HardState,meta_protocol::state::LAST_APPLIED_KEY).map_err(ioerr)?
                .map(|raw|meta_protocol::storage::PersistedLogId::decode(&raw).map_err(ioerr)).transpose()?;
            let mut cursor=view.log_cursor(ScanStart::Beginning,None).map_err(ioerr)?;let started=Instant::now();
            loop{
                if started.elapsed()>=s.limits.recovery_timeout{return Err(err("original root control lookup deadline"))}
                let page=cursor.next_page(s.limits.page_entries,s.limits.page_bytes).map_err(ioerr)?;
                for row in page.records{
                    let index=u64::from_be_bytes(row.key.as_slice().try_into().map_err(|_|err("root control retained key malformed"))?);
                    let entry=s.decode_entry(&row.value,index)?;
                    let entry_id=crate::codec::log_from_library(&entry.log_id());
                    let same=match entry.payload{
                        EntryPayload::Normal(TypedCommand::RootGenesis(_))=>phase==0,
                        EntryPayload::Normal(TypedCommand::RootGenesisReady(_))=>phase==1,
                        EntryPayload::Normal(TypedCommand::RootGenesisRetention(_))=>phase==2,
                        EntryPayload::Normal(TypedCommand::RootGroup(meta_protocol::group::provision::RootGroupCommand::TargetBootstrap{..}))=>phase==3,
                        _=>false,
                    };
                    if same{
                        // Stage14 has a deterministic typed rejection for a
                        // stale proof. Once actual full apply passed that exact
                        // entry and release marker is still absent, a newly
                        // qualified proof may be proposed. Unapplied entries
                        // remain unknown and cannot be resubmitted.
                        if phase==2&&applied.is_some_and(|id|entry_id.at_or_before(id)){continue}
                        return Err(err("original root bootstrap control retained with unresolved outcome; observe marker, do not reissue"))
                    }
                }
                if !page.has_more{return Ok(())}
            }
        }).await
    }
    pub(crate) async fn coverage_progress_active(&self) -> io::Result<bool> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                Ok(crate::log_store::retention::coverage::selected(
                    &view,
                    None,
                    s.codec.max_encoded_entry_bytes()?,
                )?
                .is_some())
            })
            .await
    }
    pub(crate) async fn coverage_intermediate_required(&self) -> io::Result<bool> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let meta = s.meta(&view)?;
                let Some(used) = s.root_capacity_cut(&view, &meta, false)? else {
                    return Ok(false);
                };
                let Some(reserve) = crate::log_store::retention::coverage::selected(
                    &view,
                    None,
                    s.codec.max_encoded_entry_bytes()?,
                )?
                else {
                    return Ok(false);
                };
                crate::log_store::retention::coverage::needs_intermediate(
                    &reserve,
                    used,
                    s.codec.max_encoded_entry_bytes()?,
                )
            })
            .await
    }
    /// Trigger maintenance before ordinary admission reaches the retained
    /// lower half. This is a scheduling hint only; the actual signed repair
    /// reserve and selected proof are rechecked under the proposal owner.
    pub(crate) async fn floor_log_pressure(&self) -> io::Result<bool> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let meta = s.meta(&view)?;
                let Some((count, bytes, max_entries, max_bytes)) =
                    s.root_capacity_cut(&view, &meta, false)?
                else {
                    return Ok(false);
                };
                if let Some(reserve) = crate::log_store::retention::coverage::selected(
                    &view,
                    None,
                    s.codec.max_encoded_entry_bytes()?,
                )? {
                    if crate::log_store::retention::coverage::needs_intermediate(
                        &reserve,
                        (count, bytes, max_entries, max_bytes),
                        s.codec.max_encoded_entry_bytes()?,
                    )? {
                        return Ok(true);
                    }
                }
                if count < max_entries / 4 && bytes < max_bytes / 4 {
                    return Ok(false);
                }
                let Some(last) = meta.last.as_ref() else {
                    return Ok(false);
                };
                let generation = meta_protocol::state::decode_active_generation(
                    &view
                        .read(
                            Family::HardState,
                            meta_protocol::state::ACTIVE_GENERATION_KEY,
                        )
                        .map_err(ioerr)?
                        .ok_or_else(|| err("actual floor pressure selector absent"))?,
                )
                .map_err(ioerr)?;
                let Some(raw) = view
                    .read(
                        Family::State,
                        &meta_protocol::group::floor::group_recovery_floor_key(generation)
                            .map_err(ioerr)?,
                    )
                    .map_err(ioerr)?
                else {
                    return Ok(false);
                };
                let floor =
                    meta_protocol::group::floor::GroupRecoveryFloor::decode(&raw).map_err(ioerr)?;
                if last.index() <= floor.floor().index {
                    return Ok(false);
                }
                let first = meta
                    .first
                    .as_ref()
                    .ok_or_else(|| err("actual retained floor pressure prefix absent"))?
                    .index()
                    .max(
                        floor
                            .floor()
                            .index
                            .checked_add(1)
                            .ok_or_else(|| err("floor log pressure index overflow"))?,
                    );
                if first > last.index() {
                    return Ok(false);
                }
                let unqualified = last
                    .index()
                    .checked_sub(first)
                    .and_then(|n| n.checked_add(1))
                    .ok_or_else(|| err("floor log pressure count overflow"))?;
                let unqualified_bytes = s.retained_range_bytes(&view, first, last.index())?;
                Ok(unqualified >= max_entries / 4 || unqualified_bytes >= max_bytes / 4)
            })
            .await
    }
    pub(crate) async fn root_control_capacity(
        &self,
        command: &meta_protocol::command::TypedCommand,
        receipt_credit: Option<crate::replica::archive::provider::ReceiptCapacityCredit>,
    ) -> io::Result<Option<crate::log_store::retention::source::RootProposalCapacity>> {
        let command = command.clone();
        let provision = matches!(command, meta_protocol::command::TypedCommand::RootScope(_));
        self.0.run(move|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;let meta=s.meta(&view)?;
            let Some(used)=s.root_capacity_cut(&view,&meta,provision)?else{
                if matches!(command,meta_protocol::command::TypedCommand::SourceBootstrap(_)){return Err(err("explicit source bootstrap requires current durable source pending"))}
                if let meta_protocol::command::TypedCommand::ArchiveControl(c)=&command{if c.is_coverage_control(s.codec.max_encoded_entry_bytes()?).map_err(ioerr)?{return Err(err("coverage control requires actual released signed physical owner"))}}
                return Ok(None)
            };
            let repair=crate::log_store::retention::source::repair_roster(&view,s.codec.membership_limits())?;
            let mut source=crate::log_store::retention::source::selected(&view,&command,s.codec.membership_limits(),repair,s.live_recovery.get().map(|v|v.crypto.as_ref()))?;
            if let crate::log_store::retention::source::SourceReservation::SourceImport(reserve)=&mut source{
                use openraft::entry::EntryPayload;
                use meta_protocol::{command::TypedCommand,root::anchor::RootRecoveryAnchorAction,state::{self,OperationReceipt,ReceiptBudget},root::directory::ROOT_DIRECTORY_SCOPE};
                use crate::log_store::retention::source::SourceRepairKind as K;
                let generation=state::decode_active_generation(&view.read(Family::HardState,state::ACTIVE_GENERATION_KEY).map_err(ioerr)?.ok_or_else(||err("source special reservation selector absent"))?).map_err(ioerr)?;
                let applied=meta_protocol::storage::PersistedLogId::decode(&view.read(Family::HardState,state::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("source special reservation applied absent"))?).map_err(ioerr)?;
                let original=s.read_entry(&view,reserve.created.index)?;
                if crate::codec::log_from_library(&original.log_id)!=reserve.created||!matches!(original.payload,EntryPayload::Normal(TypedCommand::RootScope(ref c)) if c.route==reserve.route&&c.intent().is_ok_and(|i|i.spec.policy.scope_id()==meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE)){return Err(err("source special reservation original creation log differs"))}
                let(_,budget)=ReceiptBudget::decode(&view.read(Family::State,&state::receipt_budget_key(generation,ROOT_DIRECTORY_SCOPE).map_err(ioerr)?).map_err(ioerr)?.ok_or_else(||err("source repair original root receipt budget absent"))?).map_err(ioerr)?;
                let marker=meta_protocol::root::genesis::RootGenesisCommitment::decode(&view.read(Family::HardState,meta_protocol::root::genesis::ROOT_GENESIS_KEY).map_err(ioerr)?.ok_or_else(||err("source repair original signer marker absent"))?).map_err(ioerr)?;
                let crypto=s.live_recovery.get().ok_or_else(||err("source repair exact current signature provider absent"))?;
                let mut renew=false;let mut emergency=false;let began=Instant::now();
                let start=reserve.created.index.checked_add(1).ok_or_else(||err("source special reservation index overflow"))?;
                let tail=meta.last.as_ref().ok_or_else(||err("source special reservation retained tail absent"))?.index();
                for index in start..=tail{
                    if began.elapsed()>=s.limits.recovery_timeout{return Err(err("source special control retained scan deadline"))}
                    let entry=s.read_entry(&view,index)?;
                    let control=match entry.payload{
                        EntryPayload::Normal(TypedCommand::RootRecoveryAnchor(c)) if c.route==reserve.route=>{let i=c.intent().map_err(ioerr)?;if matches!(i.action,RootRecoveryAnchorAction::Renew{..}){Some((K::Renew,i.operation_id.clone(),i.digest().map_err(ioerr)?))}else{None}},
                        EntryPayload::Normal(TypedCommand::RootEmergency(c))=>{let i=c.intent().map_err(ioerr)?;if i.route==reserve.route&&c.verify(&marker,crypto.crypto.as_ref()).is_ok(){Some((K::Emergency,i.operation_id.clone(),i.digest().map_err(ioerr)?))}else{None}},
                        _=>None,
                    };
                    let Some((kind,op,digest))=control else{continue};
                    if index>applied.index{return Err(err("original source repair control has unresolved retained outcome"))}
                    if let Some(raw)=view.read(Family::Auxiliary,&state::receipt_key(generation,ROOT_DIRECTORY_SCOPE,&op).map_err(ioerr)?).map_err(ioerr)?{
                        let receipt=state::decode_operation_receipt(&raw,budget.max_receipt_payload as usize,budget.max_roster_anchors as usize).map_err(ioerr)?;
                        // Exact known receipt proves that original effect,
                        // not authorization to submit another. A rejected
                        // physical control/conflicting op still consumed
                        // retained bytes; it cannot mint reserve credit.
                        let known=match (&receipt,kind){(OperationReceipt::RootRecoveryAnchor(r),K::Renew)=>r.intent_sha256==digest&&r.operation_id==op,
                            (OperationReceipt::RootEmergency(r),K::Emergency)=>r.intent_sha256==digest&&r.operation_id==op,_=>false};
                        let receipt_index=receipt.applied_revision().map_err(ioerr)?;if receipt_index>applied.index{return Err(err("source repair receipt beyond actual applied"))}
                        // Old exact replay was not a new source recovery
                        // phase. Its physical bytes remain charged, but
                        // never consume the dedicated post-create slot.
                        if known&&receipt_index<=reserve.created.index{continue}
                    }
                    match kind{K::Renew=>renew=true,K::Emergency=>emergency=true}
                }
                let remaining=u64::from(!renew)+u64::from(!emergency);
                reserve.remaining=reserve.remaining.checked_add(remaining).ok_or_else(||err("source repair reserved control count overflow"))?;
                if let Some(kind)=reserve.special{
                    if match kind{K::Renew=>renew,K::Emergency=>emergency}{return Err(err("original bounded source repair slot already consumed"))}
                    reserve.consumes_next=true;
                }
            }
            if matches!(&source,crate::log_store::retention::source::SourceReservation::Provision{..}|crate::log_store::retention::source::SourceReservation::SourceImport(crate::log_store::retention::source::SourceImportReserve{consumes_next:true,..})|crate::log_store::retention::source::SourceReservation::Pending{consumes_next:true,..}){
                // The progress/remaining reserve is based on actual applied
                // state, not a possibly acknowledged-but-unapplied retained
                // source page or scope creation. Resolve the original log
                // outcome before considering another reserved source step.
                use openraft::entry::EntryPayload;
                use meta_protocol::command::TypedCommand;
                let applied=view.read(Family::HardState,meta_protocol::state::LAST_APPLIED_KEY).map_err(ioerr)?
                    .map(|raw|meta_protocol::storage::PersistedLogId::decode(&raw).map_err(ioerr)).transpose()?
                    .ok_or_else(||err("actual source reservation lacks applied boundary"))?;
                if let Some(tail)=&meta.last{
                    let began=Instant::now();
                    let start=applied.index.checked_add(1).ok_or_else(||err("source applied boundary exhausted"))?;
                    for index in start..=tail.index(){
                        if began.elapsed()>s.limits.recovery_timeout{return Err(err("unresolved source log scan deadline"))}
                        let entry=s.read_entry(&view,index)?;
                        if matches!(&entry.payload,EntryPayload::Normal(TypedCommand::RootScope(_)|TypedCommand::SourceBootstrap(_)))||matches!(&entry.payload,EntryPayload::Normal(TypedCommand::SourceAuthority(c)) if matches!(&c.intent,meta_protocol::source::publication::SourceIntent::QualifyCatalogConfig(_))){
                            return Err(err("original source bootstrap proposal remains unresolved in actual retained log"))
                        }
                    }
                }
            }
            let coverage=crate::log_store::retention::coverage::selected(&view,Some(&command),s.codec.max_encoded_entry_bytes()?)?;
            if coverage.as_ref().is_some_and(|v|v.consumes){
                use openraft::entry::EntryPayload;
                use meta_protocol::command::TypedCommand;
                let applied=meta_protocol::storage::PersistedLogId::decode(&view.read(Family::HardState,meta_protocol::state::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("coverage original applied boundary absent"))?).map_err(ioerr)?;
                if let Some(tail)=&meta.last{
                    let start=applied.index.checked_add(1).ok_or_else(||err("coverage retained index overflow"))?;let began=Instant::now();
                    for index in start..=tail.index(){
                        if began.elapsed()>=s.limits.recovery_timeout{return Err(err("original unresolved coverage scan deadline"))}
                        let entry=s.read_entry(&view,index)?;
                        if let EntryPayload::Normal(TypedCommand::ArchiveControl(c))=&entry.payload{
                            if c.is_coverage_control(s.codec.max_encoded_entry_bytes()?).map_err(ioerr)?{return Err(err("original coverage proposal retained with unresolved outcome"))}
                        }
                    }
                }
            }

            let mut receipt=crate::log_store::retention::receipt::selected(&view,&command)?;
            if receipt.as_ref().is_some_and(|v|v.consumes){
                use openraft::entry::EntryPayload;
                use meta_protocol::command::TypedCommand;
                let applied=meta_protocol::storage::PersistedLogId::decode(&view.read(Family::HardState,meta_protocol::state::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("receipt original applied boundary absent"))?).map_err(ioerr)?;
                if let Some(tail)=&meta.last{
                    let start=applied.index.checked_add(1).ok_or_else(||err("receipt retained index overflow"))?;let began=Instant::now();
                    for index in start..=tail.index(){
                        if began.elapsed()>=s.limits.recovery_timeout{return Err(err("original unresolved receipt scan deadline"))}
                        let entry=s.read_entry(&view,index)?;
                        if matches!(&entry.payload,EntryPayload::Normal(TypedCommand::ArchiveControl(_))){
                            return Err(err("original archive proposal retained with unresolved outcome"))
                        }
                    }
                }
            }
            let mut receipt_fence=None;
            if let Some(r)=receipt.as_mut(){if r.consumes{
                r.consumes=match &receipt_credit{Some(credit)=>crate::log_store::retention::receipt::current_credit(&view,&command,s.codec.entry_limits().max_command_bytes,credit)?,None=>false};
                if r.consumes{if let Some(credit)=receipt_credit.as_ref(){
                    receipt_fence=Some((credit.vote,credit.applied));
                    // The existing signed repair roster contains exactly
                    // two election blanks and two membership transitions.
                    // Derive their actual retained charge since the original
                    // active receipt creation, never a second durable ledger.
                    // Any additional churn is ordinary consumed slack.
                    if let Some(origin)=r.origin.as_ref(){
                        use openraft::entry::EntryPayload;
                        use meta_protocol::{command::TypedCommand,receipt::archive::control::ArchiveAction};
                        let first=meta.first.as_ref().map(|id|id.index());
                        let after=origin.created.index.checked_add(1).ok_or_else(||err("receipt original creation index overflow"))?;
                        if first.is_some_and(|i|i<=origin.created.index){
                            let entry=s.read_entry(&view,origin.created.index)?;
                            if crate::codec::log_from_library(&entry.log_id)!=origin.created||!matches!(&entry.payload,EntryPayload::Normal(TypedCommand::ArchiveControl(c)) if c.route==origin.route&&c.decode_for_policy(origin.limits).is_ok_and(|(_,a)|matches!(a,ArchiveAction::Begin{operation_id,target} if operation_id==origin.operation&&target==origin.target))){return Err(err("receipt original retained Begin identity differs"))}
                        }else if !meta.purged.as_ref().is_some_and(|id|origin.created.at_or_before(crate::codec::log_from_library(id))){
                            return Err(err("receipt original Begin missing without genuine purged boundary"))
                        }
                        if let (Some(first),Some(tail))=(first,meta.last.as_ref()){
                            let start=after.max(first);let began=Instant::now();let mut blanks=0u64;let mut memberships=0u64;
                            for index in start..=tail.index(){
                                if began.elapsed()>=s.limits.recovery_timeout{return Err(err("receipt original consensus overhead scan deadline"))}
                                let entry=s.read_entry(&view,index)?;
                                let designated=match entry.payload{
                                    EntryPayload::Blank if blanks<2=>{blanks+=1;true},
                                    EntryPayload::Membership(_) if memberships<2=>{memberships+=1;true},
                                    _=>false,
                                };
                                if designated{
                                    let raw=view.read(Family::RaftLog,&s.key(index)).map_err(ioerr)?.ok_or_else(||err("receipt retained consensus entry absent"))?;
                                    let charge=u64::try_from(raw.len().checked_add(8).ok_or_else(||err("receipt consensus log byte overflow"))?).map_err(ioerr)?;
                                    r.consensus_overhead.0=r.consensus_overhead.0.checked_add(1).ok_or_else(||err("receipt consensus count overflow"))?;
                                    r.consensus_overhead.1=r.consensus_overhead.1.checked_add(charge).ok_or_else(||err("receipt consensus charge overflow"))?;
                                }
                            }
                        }
                    }
                }}
            }}
            Ok(Some(crate::log_store::retention::source::RootProposalCapacity{used,source,repair,coverage,receipt,receipt_fence}))
        }).await
    }
    #[cfg(test)]
    pub(crate) async fn observed_retention_capacity(
        &self,
    ) -> io::Result<Option<(u64, u64, u64, u64)>> {
        self.root_capacity_for_proposal(false).await
    }
    #[cfg(test)]
    async fn root_capacity_for_proposal(
        &self,
        provision: bool,
    ) -> io::Result<Option<(u64, u64, u64, u64)>> {
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let meta = s.meta(&view)?;
                s.root_capacity_cut(&view, &meta, provision)
            })
            .await
    }
}
