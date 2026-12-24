//! Source bootstrap admission only. Derive every reservation from the same
//! actual selected RocksDB cut used for the retained log count/bytes. No
//! independent durable counter or locally originated source authorization.
use std::io;
use meta_storage::{Family,ReadView};
use meta_protocol::{command_model::TypedCommand,root_directory_model::{self,DirectoryBudget,SECURITY_SOURCE_PUBLICATION_SCOPE},
    root_scope_model::{self,RegistryProvisionPolicy,ScopeRecoveryPending},
    source_scope_policy::{self,SourceScopePolicy},source_bootstrap_import::{self,SourceBootstrapAction,SourceBootstrapImportProgress},
    source_bootstrap_receipt::{self,SourceBootstrapReceipt},state_model,storage_model::{MembershipLimits,PersistedLogId,PersistedStoredMembership}};
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn need(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{view.read(family,key).map_err(err)?.ok_or_else(||err("exact source log reservation state absent"))}
fn denied()->io::Error{io::Error::new(io::ErrorKind::PermissionDenied,"exact original source bootstrap phase or current scope differs")}
pub(super) enum SourceReservation{
    None,
    Provision{pages:u32,scopes_after:u64,voters:u64},
    Pending{remaining:u64,consumes_next:bool,reserved_recovery:bool,root_recovery_control:bool},
}
pub(crate) struct RootProposalCapacity{pub(super) used:(u64,u64,u64,u64),pub(super) source:SourceReservation}
impl RootProposalCapacity{
    pub(crate) fn require(self,max_encoded:usize,reserved:bool)->io::Result<()>{
        use super::retention::{require_proposal,require_source_pending,require_source_provision};
        match self.source{
            SourceReservation::None=>require_proposal(self.used,max_encoded,reserved),
            SourceReservation::Provision{pages,scopes_after,voters}=>require_source_provision(self.used,max_encoded,pages,scopes_after,voters),
            SourceReservation::Pending{remaining,consumes_next,reserved_recovery,root_recovery_control}=>require_source_pending(self.used,max_encoded,remaining,consumes_next,reserved_recovery||(root_recovery_control&&reserved)),
        }
    }
}
pub(super) fn selected(view:&ReadView<'_>,command:&TypedCommand,membership_limits:MembershipLimits)->io::Result<SourceReservation>{
    let generation=state_model::decode_active_generation(&need(view,Family::HardState,state_model::ACTIVE_GENERATION_KEY)?).map_err(err)?;
    let pending=view.read(Family::State,&root_scope_model::scope_recovery_pending_key(generation).map_err(err)?).map_err(err)?
        .map(|raw|ScopeRecoveryPending::decode(&raw).map_err(err)).transpose()?;
    if let TypedCommand::RootScope(command)=command{
        let intent=command.intent().map_err(err)?;
        if let RegistryProvisionPolicy::SecuritySourcePublication(policy)=intent.spec.policy{
            if pending.is_some(){return Err(denied())}
            let(_,budget)=DirectoryBudget::decode(&need(view,Family::State,&root_directory_model::directory_budget_key(generation).map_err(err)?)?).map_err(err)?;
            let scopes_after=budget.scopes.checked_add(1).ok_or_else(||err("source scope roster overflow"))?;
            let membership=PersistedStoredMembership::decode(&need(view,Family::HardState,state_model::APPLIED_MEMBERSHIP_KEY)?,membership_limits).map_err(err)?;
            if membership.log_id.is_none()||membership.membership.configs.len()!=1{return Err(denied())}
            let voters=u64::try_from(membership.membership.configs[0].len()).map_err(err)?;
            return Ok(SourceReservation::Provision{pages:policy.initial_authority.pages,scopes_after,voters})
        }
    }
    let qualifier=matches!(command,TypedCommand::SourceAuthority(c) if matches!(&c.intent,meta_protocol::source_publication_model::SourceIntent::QualifyCatalogConfig(_)));
    let Some(pending)=pending else{
        if qualifier||matches!(command,TypedCommand::SourceBootstrap(_)){return Err(denied())}
        return Ok(SourceReservation::None)
    };
    // Only the exact current pending recovery roster or existing root
    // recovery anchor/original backup control may use reserved recovery capacity.
    // Root roles, enrollments and ordinary grants cannot inherit privilege.
    let root_recovery_control=matches!(command,TypedCommand::RootRecoveryAnchor(_)|TypedCommand::ArchiveControl(_));
    let reserved_recovery=exact_pending_recovery(view,generation,&pending,command,membership_limits)?;
    if pending.route.scope_id!=SECURITY_SOURCE_PUBLICATION_SCOPE{
        if qualifier||matches!(command,TypedCommand::SourceBootstrap(_)){return Err(denied())}
        return Ok(SourceReservation::Pending{remaining:0,consumes_next:false,reserved_recovery,root_recovery_control})
    }
    let applied=PersistedLogId::decode(&need(view,Family::HardState,state_model::LAST_APPLIED_KEY)?).map_err(err)?;
    if !pending.created.at_or_before(applied){return Err(err("source pending marker beyond actual applied state"))}
    let(policy_revision,policy)=SourceScopePolicy::decode(&need(view,Family::State,&source_scope_policy::source_scope_policy_key(generation).map_err(err)?)?).map_err(err)?;
    if policy_revision>applied.index{return Err(err("source policy beyond applied state"))}
    use meta_protocol::source_qualification_model::{catalog_config_qualification_key,InstallCatalogConfigQualification};
    let config=view.read(Family::State,&catalog_config_qualification_key(generation).map_err(err)?).map_err(err)?
        .map(|raw|InstallCatalogConfigQualification::decode(&raw).map_err(err)).transpose()?;
    if let Some((revision,qualified))=&config{
        if *revision>applied.index{return Err(err("source config qualification beyond applied state"))}
        qualified.require_policy(&policy).map_err(err)?;
    }
    let progress=view.read(Family::State,&source_bootstrap_import::source_bootstrap_import_progress_key(generation).map_err(err)?).map_err(err)?
        .map(|raw|SourceBootstrapImportProgress::decode(&raw).map_err(err)).transpose()?;
    if config.is_none()&&progress.is_some(){return Err(err("source progress without original catalog config qualification"))}
    let ordinal=if let Some((revision,progress))=&progress{
        if *revision>applied.index{return Err(err("source import progress beyond applied state"))}
        progress.require_current(&pending,&policy).map_err(err)?;progress.next_ordinal
    }else{0};
    let remaining_pages=policy.initial_authority.pages.checked_sub(ordinal).ok_or_else(||err("signed source page count exceeded"))?;
    let receipt=view.read(Family::State,&source_bootstrap_receipt::source_bootstrap_receipt_key(generation).map_err(err)?).map_err(err)?
        .map(|raw|SourceBootstrapReceipt::decode(&raw).map_err(err)).transpose()?;
    if let Some(receipt)=receipt{
        receipt.evidence.require_current(&pending,&policy,applied).map_err(err)?;
        if !receipt.admitted.at_or_before(applied)||remaining_pages!=0||!progress.as_ref().ok_or_else(||err("source qualification lacks complete import"))?.1.complete(&pending,&policy).map_err(err)?{
            return Err(err("source qualification exceeds exact validated progress"))
        }
        if qualifier||matches!(command,TypedCommand::SourceBootstrap(_)){return Err(denied())}
        return Ok(SourceReservation::Pending{remaining:0,consumes_next:false,reserved_recovery,root_recovery_control})
    }
    let remaining=u64::from(remaining_pages).checked_add(1+u64::from(config.is_none())).ok_or_else(||err("source remaining phase count overflow"))?;
    let consumes_next=match command{
        TypedCommand::SourceBootstrap(c)=>{
            if config.is_none(){return Err(denied())}
            let intent=c.intent().map_err(err)?;
            if intent.target_route!=pending.route{return Err(denied())}
            match intent.action{
                SourceBootstrapAction::ImportPage(page)=>{
                    if remaining_pages==0||page.ordinal!=ordinal{return Err(denied())}
                    page.require_current(&pending,&policy,applied).map_err(err)?;
                },
                SourceBootstrapAction::VerifyComplete(evidence)=>{
                    if remaining_pages!=0||!progress.as_ref().ok_or_else(denied)?.1.complete(&pending,&policy).map_err(err)?{return Err(denied())}
                    evidence.require_current(&pending,&policy,applied).map_err(err)?;
                }
            } true
        }
        TypedCommand::SourceAuthority(c) if qualifier=>{
            let meta_protocol::source_publication_model::SourceIntent::QualifyCatalogConfig(intent)=&c.intent else{unreachable!()};
            if config.is_some()||c.route!=pending.route{return Err(denied())}
            intent.require_policy(&policy).map_err(err)?;true
        },
        _=>false,
    };
    Ok(SourceReservation::Pending{remaining,consumes_next,reserved_recovery,root_recovery_control})
}

fn exact_pending_recovery(view:&ReadView<'_>,generation:u64,pending:&ScopeRecoveryPending,command:&TypedCommand,limits:MembershipLimits)->io::Result<bool>{
    use meta_protocol::{snapshot_admin_role::{RoleAction,GrantAction},scope_recovery_slots::RecoveryAttemptIdentity};
    let attempt=RecoveryAttemptIdentity{pending_scope_id:pending.route.scope_id.clone(),created:pending.created};
    let (route,target)=match command{
        TypedCommand::ScopeRecoveryRelease(c)=>{if c.proof().map_err(err)?.pending!=*pending{return Ok(false)}(pending.route.clone(),None)},
        TypedCommand::SnapshotArchiveAdminRole(c)=>{
            let (i,_)=c.details().map_err(err)?;
            if !matches!(i.action,RoleAction::IssueRecovery{attempt:a,..} if a==attempt){return Ok(false)}
            (i.route,None)
        },
        TypedCommand::SnapshotInstallGrant(c)=>{
            let(i,_)=c.details().map_err(err)?;
            if !matches!(i.action,GrantAction::IssueRecovery{attempt:a,..} if a==attempt){return Ok(false)}
            (i.route,Some(i.target))
        },
        _=>return Ok(false)
    };
    let applied=PersistedLogId::decode(&need(view,Family::HardState,state_model::LAST_APPLIED_KEY)?).map_err(err)?;
    let raw=need(view,Family::State,&root_directory_model::group_key(generation,&pending.route.group_id).map_err(err)?)?;
    let(_,group)=root_directory_model::GroupDescriptor::decode(&raw).map_err(err)?;
    let membership=PersistedStoredMembership::decode(&need(view,Family::HardState,state_model::APPLIED_MEMBERSHIP_KEY)?,limits).map_err(err)?;
    group.require_current_membership(&membership,applied).map_err(err)?;
    let dir=root_directory_model::ScopeRoute::decode(&need(view,Family::State,&root_directory_model::scope_key(generation,&pending.route.scope_id).map_err(err)?)?).map_err(err)?;
    pending.require_route(&dir,&group,&raw,applied).map_err(err)?;
    let selected=root_directory_model::ScopeRoute::decode(&need(view,Family::State,&root_directory_model::scope_key(generation,&route.scope_id).map_err(err)?)?).map_err(err)?;
    if selected.binding().map_err(err)?!=route||route.group_id!=pending.route.group_id||route.cluster_incarnation!=pending.route.cluster_incarnation{return Ok(false)}
    if selected.state!=root_directory_model::RouteState::Active&&route!=pending.route{return Ok(false)}
    Ok(target.is_none_or(|t|group.replica_nodes.iter().any(|n|n.voter&&n.placement==t)))
}
