//! Typed hard Worker membership transition for the selected Meta scope.
//! The service must authenticate the process and validate the actual canonical
//! capability inventory before proposing a command. This module grants no
//! credentials, makes no local clock reads, and contains no soft telemetry.
use crate::command_model::{InstantValue, MetaScopeRoute, opaque, text, framed, read_frame, read_text};
use crate::storage_model::{CodecError,Cursor,Kind,encode,decode};
use crate::state_model::{self,ReceiptBudget};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const INTENT_DOMAIN: &[u8] = b"PANGROVA-META-INTENT-V1\0WORKER_MEMBERSHIP\0";
const MAX_METADATA: usize = 1_048_576;
const MAX_INVENTORY: usize = 3_145_728;
/// Existing canonical Worker intent decoder ceiling, also the sealed cold intent cap.
pub const MAX_WORKER_INTENT_BYTES:usize=MAX_METADATA+MAX_INVENTORY+32_768;
pub const FEATURE_WORKER_REGISTRY:u64=2;
/// Legal maximum encoded rejection, including all 128 Unicode worker-id characters.
pub const MIN_WORKER_RECEIPT_PAYLOAD:usize=774;
/// Maximum complete successful receipt with the exact legal Worker and qualified pool identity.
pub const MAX_WORKER_MEMBER_RECEIPT_PAYLOAD:usize=2501;
/// Exact maximum physical key plus envelope of that same successful receipt.
pub const MAX_WORKER_MEMBER_RECEIPT_STORAGE:u64=2725;
/// Fresh Worker scope must be serviceable for every legal complete member receipt.
pub fn require_full_worker_receipt_policy(budget:&ReceiptBudget)->Result<(),CodecError>{
    budget.validate()?;
    if (budget.max_receipt_payload as usize)<MAX_WORKER_MEMBER_RECEIPT_PAYLOAD
        || budget.max_bytes<MAX_WORKER_MEMBER_RECEIPT_STORAGE{return Err(CodecError::Bounds)}
    Ok(())
}

/// One initial system registry owner per cluster. The trusted directory
/// must bind this scope to exactly one actual group; no arbitrary sharding.
pub const WORKER_REGISTRY_SCOPE:&[u8]=b"system/worker-registry/v1";
pub fn require_worker_registry_scope(scope:&[u8])->Result<(),CodecError>{
    if scope!=WORKER_REGISTRY_SCOPE{return Err(CodecError::Inconsistent)}Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerIdentity {
    pub worker_id: String,
    pub admission_domain_id: String,
    pub incarnation_id: String,
}
fn uuid(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i,b)| if [8,13,18,23].contains(&i) {
            b == b'-'
        } else { b.is_ascii_digit() || (b'a'..=b'f').contains(&b) })
}
fn validate_worker_id(worker_id:&str)->Result<(),CodecError>{
    text(worker_id)?;
    if worker_id.chars().count()>128||worker_id.contains('\0'){return Err(CodecError::Bounds)}Ok(())
}
impl WorkerIdentity {
    fn validate(&self) -> Result<(), CodecError> {
        validate_worker_id(&self.worker_id)?;
        if !uuid(&self.admission_domain_id) || !uuid(&self.incarnation_id) { return Err(CodecError::Bounds); }
        Ok(())
    }
    fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        for s in [&self.worker_id, &self.admission_domain_id, &self.incarnation_id] {
            framed(out, s.as_bytes())?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerShuffle { Native, Local, Remote(String) }
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum StageMode { ExactVersioned, GovernedContent }
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StagePreparation {
    pub mode: StageMode,
    pub backend_scope: [u8; 32],
    pub max_source_bytes: i64,
    pub allowed_mime_types: Vec<String>,
}
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerRegistration {
    pub identity: WorkerIdentity,
    pub host: String,
    pub http_port: u16,
    pub transport_port: u16,
    pub protocol_version: u16,
    pub rack_id: Option<String>,
    pub data_locality: Vec<String>,
    pub result_port: u16,
    // Exact canonical original inventory bytes, validated by the original
    // capability parser at trusted ingress; never a caller-attested digest.
    pub capability_inventory: Vec<u8>,
    pub copy_tls_port: u16,
    pub shuffle: Option<WorkerShuffle>,
    pub cdc_ingest_supported: bool,
    pub stage: Option<StagePreparation>,
}
fn opt_text(out: &mut Vec<u8>, s: &Option<String>) -> Result<(), CodecError> {
    match s { None => out.push(0), Some(s) => {
        out.push(1); long_text(out,s)?;
    }}
    Ok(())
}
fn valid_host(s: &str) -> bool {
    !s.is_empty() && s.len() <= 253 && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'.' || c == b'-')
}
fn add_len(total: &mut usize, n: usize) -> Result<(), CodecError> {
    *total=total.checked_add(n).ok_or(CodecError::Bounds)?;
    if *total>MAX_METADATA { return Err(CodecError::Bounds); } Ok(())
}
impl WorkerRegistration {
    fn append_metadata(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.validate()?;
        if !valid_host(&self.host) || self.protocol_version != 2 { return Err(CodecError::Bounds); }
        // Preflight all variable metadata bytes before building the canonical value.
        let mut total=256usize;
        for s in [&self.identity.worker_id,&self.identity.admission_domain_id,&self.identity.incarnation_id,&self.host] {
            add_len(&mut total,s.len()+2)?;
        }
        if let Some(s)=&self.rack_id { add_len(&mut total,s.len().checked_add(4).ok_or(CodecError::Bounds)?)?; }
        for s in &self.data_locality { add_len(&mut total,s.len().checked_add(4).ok_or(CodecError::Bounds)?)?; }
        if let Some(WorkerShuffle::Remote(p))=&self.shuffle {
            text(p)?;
            if !p.as_bytes()[0].is_ascii_lowercase() || !p.bytes().all(|b| b.is_ascii_lowercase()||b.is_ascii_digit()||b==b'-') {
                return Err(CodecError::Bounds);
            }
            add_len(&mut total,p.len()+2)?;
        }
        if let Some(s)=&self.stage {
            if self.copy_tls_port==0 || s.max_source_bytes<=0 || s.allowed_mime_types.is_empty()
                || s.allowed_mime_types.len()>128 || !s.allowed_mime_types.windows(2).all(|w|w[0]<w[1])
                || s.allowed_mime_types.iter().any(|m|m.is_empty()||m.len()>128||!m.bytes().all(|b|(33..=126).contains(&b))) {
                return Err(CodecError::Bounds);
            }
            for m in &s.allowed_mime_types { add_len(&mut total,m.len()+2)?; }
        }
        self.identity.append(out)?;
        framed(out,self.host.as_bytes())?;
        for port in [self.http_port,self.transport_port,self.protocol_version] { out.extend(port.to_be_bytes()); }
        opt_text(out,&self.rack_id)?;
        out.extend(u32::try_from(self.data_locality.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());
        for s in &self.data_locality { long_text(out,s)?; }
        out.extend(self.result_port.to_be_bytes());
        out.extend(self.copy_tls_port.to_be_bytes());
        match &self.shuffle {
            None=>out.push(0), Some(WorkerShuffle::Native)=>out.push(1), Some(WorkerShuffle::Local)=>out.push(2),
            Some(WorkerShuffle::Remote(p))=>{ out.push(3); framed(out,p.as_bytes())?; }
        }
        out.push(u8::from(self.cdc_ingest_supported));
        match &self.stage {
            None=>out.push(0), Some(s)=>{
                out.push(match s.mode {StageMode::ExactVersioned=>1,StageMode::GovernedContent=>2});
                out.extend(s.backend_scope);
                out.extend(s.max_source_bytes.to_be_bytes());
                out.extend((s.allowed_mime_types.len() as u16).to_be_bytes());
                for m in &s.allowed_mime_types { framed(out,m.as_bytes())?; }
            }
        }
        Ok(())
    }
    fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.capability_inventory.is_empty() || self.capability_inventory.len()>MAX_INVENTORY {
            return Err(CodecError::Bounds);
        }
        self.append_metadata(out)?;
        out.extend((self.capability_inventory.len() as u32).to_be_bytes());
        out.extend(&self.capability_inventory);
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerFence {
    pub identity: WorkerIdentity,
    pub generation: u64,
    pub token: i64,
}
impl WorkerFence {
    pub fn validate(&self)->Result<(),CodecError>{
        if self.generation==0||self.token<=0{return Err(CodecError::Bounds)}
        self.identity.validate()
    }
    fn append(&self,out:&mut Vec<u8>)->Result<(),CodecError>{
        self.validate()?;self.identity.append(out)?;
        out.extend(self.generation.to_be_bytes());
        out.extend(self.token.to_be_bytes());
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RegisterMode { Initial, Refresh, Replace }
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerAction {
    Register { mode: RegisterMode, expected: Option<WorkerFence>, registration: WorkerRegistration, lease_millis: i64 },
    Renew { expected: WorkerFence, lease_millis: i64 },
    /// The trusted role-scoped ingress independently verifies the original
    /// process/endpoint/canonical-inventory qualification before proposing.
    /// This hash is the exact current immutable static record, not a new
    /// self-attested credential or a physical-work receipt.
    MarkReady { expected: WorkerFence, registration_revision:u64, registration_record_sha256:[u8;32] },
    BeginDrain { expected: WorkerFence },
    Unregister { expected: WorkerFence },
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerIntent {
    pub scope_id: Vec<u8>,
    pub operation_id: Vec<u8>,
    pub identity: WorkerIdentity,
    pub action: WorkerAction,
    pub absolute_deadline: InstantValue,
}
impl WorkerIntent {
    pub fn canonical_bytes(&self)->Result<Vec<u8>,CodecError>{
        require_worker_registry_scope(&self.scope_id)?; opaque(&self.operation_id)?; self.absolute_deadline.validate()?;
        let mut out=INTENT_DOMAIN.to_vec();
        framed(&mut out,&self.scope_id)?; framed(&mut out,&self.operation_id)?;
        self.identity.append(&mut out)?;
        match &self.action {
            WorkerAction::Register{mode,expected,registration,lease_millis}=>{
                if registration.identity!=self.identity || *lease_millis<=0 {return Err(CodecError::Inconsistent)}
                out.push(1);
                out.push(match mode { RegisterMode::Initial=>1, RegisterMode::Refresh=>2, RegisterMode::Replace=>3 });
                if matches!(mode,RegisterMode::Initial)!=expected.is_none()
                    || matches!(mode,RegisterMode::Refresh) && expected.as_ref().is_some_and(|f|f.identity!=self.identity)
                    || matches!(mode,RegisterMode::Replace) && expected.as_ref().is_some_and(|f|f.identity==self.identity) {return Err(CodecError::Inconsistent)}
                match expected {
                    None=>out.push(0),Some(f)=>{
                        if f.identity.worker_id!=self.identity.worker_id {return Err(CodecError::Inconsistent)}
                        out.push(1); f.append(&mut out)?;
                    }
                }
                registration.append(&mut out)?;
                out.extend(lease_millis.to_be_bytes());
            },
            WorkerAction::Renew{expected,lease_millis}=>{
                if expected.identity!=self.identity || *lease_millis<=0 {return Err(CodecError::Inconsistent)}
                out.push(2); expected.append(&mut out)?; out.extend(lease_millis.to_be_bytes());
            },
            WorkerAction::MarkReady{expected,registration_revision,registration_record_sha256}=>{
                if expected.identity!=self.identity||*registration_revision==0{return Err(CodecError::Inconsistent)}
                out.push(3);expected.append(&mut out)?;out.extend(registration_revision.to_be_bytes());out.extend(registration_record_sha256);
            },
            WorkerAction::BeginDrain{expected}=>{
                if expected.identity!=self.identity{return Err(CodecError::Inconsistent)}
                out.push(4);expected.append(&mut out)?;
            },
            WorkerAction::Unregister{expected}=>{
                if expected.identity!=self.identity{return Err(CodecError::Inconsistent)}
                out.push(5);expected.append(&mut out)?;
            }
        }
        self.absolute_deadline.append(&mut out);
        Ok(out)
    }
    pub fn digest(&self)->Result<[u8;32],CodecError>{Ok(Sha256::digest(self.canonical_bytes()?).into())}
}
/// Server-accepted current root credential proof. This is not supplied by
/// the Registry RPC caller and is deliberately outside the stable intent
/// digest. The sole Apply path reopens the actual durable root records.
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct WorkerAdmissionAuthority {
    pub certificate_sha256:[u8;32],
    pub enrollment_revision:u64,
    pub enrollment_sha256:[u8;32],
    pub root_authority_epoch:u64,
    pub registry_authority_epoch:u64,
    pub permanent_process_sha256:[u8;32],
}
impl WorkerAdmissionAuthority {
    pub fn validate(&self)->Result<(),CodecError>{
        if self.certificate_sha256==[0;32]||self.enrollment_sha256==[0;32]||
            self.permanent_process_sha256==[0;32]||self.enrollment_revision==0||
            self.root_authority_epoch==0||self.registry_authority_epoch==0{return Err(CodecError::Bounds)}
        Ok(())
    }
    /// Exact current role and original permanent process, not a certificate
    /// claim from the command caller. Input records derive from one selected view.
    pub fn matches_current(&self,identity:&WorkerIdentity,root:&MetaScopeRoute,registry:&MetaScopeRoute,
        enrollment_revision:u64,actor:&crate::root_directory_model::RootActorEnrollment,
        process_revision:u64,process:&crate::root_directory_model::RootActorProcess)->Result<bool,CodecError>{
        use crate::root_directory_model::{RootActorProcess,RootActorRole,ROOT_DIRECTORY_SCOPE};
        self.validate()?;identity.validate()?;root.validate()?;registry.validate()?;
        require_worker_registry_scope(&registry.scope_id)?;
        let actor_hash:[u8;32]=Sha256::digest(actor.encode(enrollment_revision)?).into();
        let process_hash:[u8;32]=Sha256::digest(process.encode(process_revision)?).into();
        Ok(root.scope_id==ROOT_DIRECTORY_SCOPE&&root.cluster_incarnation==registry.cluster_incarnation&&
            root.group_id==registry.group_id&&self.root_authority_epoch==root.authority_epoch&&
            self.registry_authority_epoch==registry.authority_epoch&&self.enrollment_revision==enrollment_revision&&
            self.enrollment_sha256==actor_hash&&self.permanent_process_sha256==process_hash&&
            actor.active&&actor.role==RootActorRole::Worker&&actor.certificate_sha256==self.certificate_sha256&&
            actor.cluster_incarnation==root.cluster_incarnation&&actor.root_authority_epoch==root.authority_epoch&&
            actor.registry_authority_epoch==registry.authority_epoch&&actor.logical_id==identity.worker_id&&
            actor.worker_admission_domain_id.as_deref()==Some(identity.admission_domain_id.as_str())&&
            actor.process_incarnation==identity.incarnation_id&&actor.allowed_scopes.binary_search(&registry.scope_id).is_ok()&&
            *process==RootActorProcess::for_actor(actor)?)
    }
    fn append(&self,out:&mut Vec<u8>)->Result<(),CodecError>{
        self.validate()?;out.extend(self.certificate_sha256);out.extend(self.enrollment_revision.to_be_bytes());
        out.extend(self.enrollment_sha256);out.extend(self.root_authority_epoch.to_be_bytes());
        out.extend(self.registry_authority_epoch.to_be_bytes());out.extend(self.permanent_process_sha256);Ok(())
    }
    fn read(c:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{certificate_sha256:c.take(32)?.try_into().map_err(|_|CodecError::Truncated)?,
            enrollment_revision:c.u64()?,enrollment_sha256:c.take(32)?.try_into().map_err(|_|CodecError::Truncated)?,
            root_authority_epoch:c.u64()?,registry_authority_epoch:c.u64()?,
            permanent_process_sha256:c.take(32)?.try_into().map_err(|_|CodecError::Truncated)?};
        v.validate()?;Ok(v)
    }
}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct WorkerCommand {
    pub authority: WorkerAdmissionAuthority,
    pub archive_evidence:Option<crate::receipt_archive_model::retention::ArchiveAdmissionEvidence>,
    pub route: MetaScopeRoute,
    pub intent: WorkerIntent,
    pub intent_sha256: [u8;32],
    pub observed_at: InstantValue,
    pub activation_version:u64,
}
impl WorkerCommand {
    pub fn validate(&self)->Result<(),CodecError>{
        self.route.validate()?; self.observed_at.validate()?; self.authority.validate()?;
        if self.observed_at.nano%1000!=0 {return Err(CodecError::Bounds)}
        if self.route.scope_id!=self.intent.scope_id || self.intent.digest()?!=self.intent_sha256
            || self.authority.registry_authority_epoch!=self.route.authority_epoch
            || self.activation_version==0 || self.observed_at>=self.intent.absolute_deadline {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum WorkerLifecycle { Registered, Ready, Draining, Retired }
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct WorkerMember {
    pub registration: WorkerRegistration,
    pub qualified_worker_pool_id:Option<String>,
    pub fence: WorkerFence,
    pub lifecycle:WorkerLifecycle,
    pub registered_at: InstantValue,
    pub expires_at: InstantValue,
    pub revision:u64,
    pub registration_revision:u64,
}
#[derive(Clone,Copy,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum WorkerRejection { StaleRoute, Fenced, Absent, Conflict, Capacity, QualificationMismatch, InvalidTransition }
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum WorkerOutcome {
    NotAdmitted,
    Member { fence:WorkerFence, lifecycle:WorkerLifecycle, registered_at:InstantValue, expires_at:InstantValue, registration_payload_sha256:[u8;32], registration_revision:u64, registration_record_sha256:[u8;32], qualified_worker_pool_id:Option<String> },
    Rejected(WorkerRejection),
}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct WorkerReceipt {
    pub identity:WorkerIdentity,
    pub operation_id:Vec<u8>,
    pub intent_sha256:[u8;32],
    pub applied_revision:u64,
    pub absolute_deadline:InstantValue,
    pub outcome:WorkerOutcome,
}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct WorkerRetiredIdentity {pub fence:WorkerFence,pub retired_revision:u64}

pub struct WorkerPlan {
    pub changed:Option<WorkerMember>,
    pub retired:Option<WorkerRetiredIdentity>,
    pub registration_changed:bool,
    pub receipt:WorkerReceipt,
    // Only a newly applied accepted or deterministic rejection for this exact
    // route can store its receipt. Replay, conflict, stale route do not replace.
    pub persist_receipt:bool,
    pub new_clock_floor:Option<InstantValue>,
    pub new_receipt_budget:Option<ReceiptBudget>,
    pub new_worker_budget:Option<WorkerRegistryBudget>,
}
#[derive(Clone,Copy)]
pub struct WorkerInput<'a> {
    // Exact selected root enrollment, never submitted in the Worker intent.
    pub qualified_worker_pool_id:Option<&'a str>,
    pub route:&'a MetaScopeRoute,
    pub activation_version:u64,
    pub clock_floor:InstantValue,
    pub current:Option<&'a WorkerMember>,
    pub receipt:Option<&'a WorkerReceipt>,
    // Exact point-read by full incoming identity from the same authoritative view.
    pub prior_retired_identity:Option<&'a WorkerRetiredIdentity>,
    // Existing tombstone for a distinct current predecessor (if already retired).
    pub displaced_retired_identity:Option<&'a WorkerRetiredIdentity>,
    pub receipt_budget:&'a ReceiptBudget,
    pub worker_budget:&'a WorkerRegistryBudget,
}
fn deadline(t:InstantValue,millis:i64)->Result<InstantValue,CodecError>{
    let nano=u64::from(t.nano)+(millis%1000) as u64*1_000_000;
    let second=t.epoch_second.checked_add(millis/1000)
        .and_then(|s|s.checked_add((nano/1_000_000_000) as i64)).ok_or(CodecError::Bounds)?;
    let out=InstantValue{epoch_second:second,nano:(nano%1_000_000_000) as u32};
    out.validate()?; Ok(out)
}
fn member_outcome(m:&WorkerMember)->Result<WorkerOutcome,CodecError>{
    let mut bytes=Vec::new(); m.registration.append(&mut bytes)?;
    let (_,lease)=m.split_records()?;
    Ok(WorkerOutcome::Member{fence:m.fence.clone(),lifecycle:m.lifecycle.clone(),registered_at:m.registered_at,
       expires_at:m.expires_at,registration_payload_sha256:Sha256::digest(bytes).into(),
       registration_revision:m.registration_revision,registration_record_sha256:lease.registration_record_sha256,
       qualified_worker_pool_id:m.qualified_worker_pool_id.clone()})
}
/// One exact worker row and its operation receipt from the same pinned group
/// view. The caller commits the change, clock and receipt in one original
/// revision batch. Expired rows are retained as high-water fences. Historical
/// receipt replay does not make an expired member current.
pub fn plan_worker_mutation(input:WorkerInput<'_>,cmd:&WorkerCommand,revision:u64)
    ->Result<WorkerPlan,CodecError>{
    cmd.validate()?; input.route.validate()?; input.clock_floor.validate()?;
    crate::root_directory_model::validate_qualified_worker_pool_id(input.qualified_worker_pool_id)?;
    if input.clock_floor.nano%1000!=0{return Err(CodecError::Bounds)}
    input.worker_budget.validate()?;input.receipt_budget.validate()?;
    let max_receipt_bytes=input.receipt_budget.max_receipt_payload as usize;
    if revision==0||max_receipt_bytes<MIN_WORKER_RECEIPT_PAYLOAD {return Err(CodecError::Bounds)}
    let reject=|reason,persist| WorkerPlan{changed:None,retired:None,registration_changed:false,persist_receipt:persist,
      new_clock_floor:persist.then_some(cmd.observed_at),new_receipt_budget:None,new_worker_budget:None,
      receipt:WorkerReceipt{identity:cmd.intent.identity.clone(),operation_id:cmd.intent.operation_id.clone(),intent_sha256:cmd.intent_sha256,
       applied_revision:revision,absolute_deadline:cmd.intent.absolute_deadline,outcome:WorkerOutcome::Rejected(reason)}};
    if *input.route!=cmd.route || input.activation_version!=cmd.activation_version {
        return Ok(reject(WorkerRejection::StaleRoute,false));
    }
    if let Some(r)=input.receipt {
        r.canonical_bytes(max_receipt_bytes)?;
        if r.operation_id!=cmd.intent.operation_id||r.applied_revision>=revision {return Err(CodecError::Inconsistent)}
        if r.intent_sha256==cmd.intent_sha256 && r.absolute_deadline!=cmd.intent.absolute_deadline{return Err(CodecError::Inconsistent)}
        if r.intent_sha256==cmd.intent_sha256 && r.identity!=cmd.intent.identity{return Err(CodecError::Inconsistent)}
        if r.intent_sha256==cmd.intent_sha256{r.require_qualified_pool(input.qualified_worker_pool_id)?;}
        return Ok(if r.intent_sha256==cmd.intent_sha256 {WorkerPlan{changed:None,retired:None,registration_changed:false,receipt:r.clone(),persist_receipt:false,new_clock_floor:None,new_receipt_budget:None,new_worker_budget:None}}
            else {reject(WorkerRejection::Conflict,false)});
    }
    if cmd.observed_at<input.clock_floor {return Err(CodecError::Inconsistent)}
    let current=input.current;
    if let Some(previous)=input.prior_retired_identity {
        if input.worker_budget.used_retired_identities==0||input.worker_budget.used_bytes<retired_storage_bytes(&cmd.intent.scope_id,previous)?{return Err(CodecError::Inconsistent)}
        previous.canonical_bytes()?;
        if previous.fence.identity!=cmd.intent.identity||previous.retired_revision>=revision{return Err(CodecError::Inconsistent)}
        if current.is_some_and(|m|m.fence.identity==previous.fence.identity&&m.lifecycle!=WorkerLifecycle::Retired){return Err(CodecError::Inconsistent)}
        return admit_plan(input,cmd,reject(WorkerRejection::Fenced,true))
    }
    if let Some(m)=current {
        let mut check=Vec::new(); m.fence.append(&mut check)?;
        m.registration.append(&mut check)?;
        m.registered_at.validate()?; m.expires_at.validate()?;
        if m.registration.identity!=m.fence.identity || m.fence.identity.worker_id!=cmd.intent.identity.worker_id
            || m.registered_at>=m.expires_at || m.registered_at.nano%1000!=0||m.expires_at.nano%1000!=0 || m.revision==0 || m.revision>=revision || m.registration_revision==0 || m.registration_revision>m.revision {
            return Err(CodecError::Inconsistent)
        }
    }
    if current.is_some_and(|m|m.fence.identity==cmd.intent.identity
          && m.qualified_worker_pool_id.as_deref()!=input.qualified_worker_pool_id){
        // An enrolled process is immutable even for static refresh. The root
        // actor authority requires a new process to change pool qualification.
        return admit_plan(input,cmd,reject(WorkerRejection::QualificationMismatch,true));
    }
    if let Some(old)=input.displaced_retired_identity {
        if input.worker_budget.used_retired_identities==0||input.worker_budget.used_bytes<retired_storage_bytes(&cmd.intent.scope_id,old)?{return Err(CodecError::Inconsistent)}
        old.canonical_bytes()?;
        if old.retired_revision>=revision||!current.is_some_and(|m|m.fence==old.fence&&m.lifecycle==WorkerLifecycle::Retired)
            ||old.fence.identity==cmd.intent.identity{return Err(CodecError::Inconsistent)}
    }
    if current.is_some_and(|m|m.lifecycle==WorkerLifecycle::Retired)
        && input.displaced_retired_identity.is_none(){return Err(CodecError::Inconsistent)}
    let live=current.is_some_and(|m|cmd.observed_at<m.expires_at&&m.lifecycle!=WorkerLifecycle::Retired);
    let (registration,fence,registered,lease,lifecycle,retired)=match &cmd.intent.action {
        WorkerAction::Register{mode,expected,registration,lease_millis}=>{
            if current.map(|m|&m.fence)!=expected.as_ref() {
                return admit_plan(input,cmd,reject(if current.is_none(){WorkerRejection::Absent}else{WorkerRejection::Fenced},true))
            }
            match current {
                None=>(registration.clone(),WorkerFence{identity:cmd.intent.identity.clone(),generation:1,token:1},cmd.observed_at,*lease_millis,WorkerLifecycle::Registered,None),
                Some(old) if matches!(mode,RegisterMode::Refresh)=>{
                    if !live || old.fence.identity!=cmd.intent.identity || old.registration.stage!=registration.stage {
                        return admit_plan(input,cmd,reject(WorkerRejection::Fenced,true))
                    }
                    {
                        let next_lifecycle=if old.lifecycle==WorkerLifecycle::Ready && old.registration!=*registration {
                            WorkerLifecycle::Registered
                        } else {old.lifecycle.clone()};
                        (registration.clone(),old.fence.clone(),old.registered_at,*lease_millis,next_lifecycle,None)
                    }
                },
                Some(old)=>{
                    if !matches!(mode,RegisterMode::Replace)||old.fence.identity==cmd.intent.identity {
                        return admit_plan(input,cmd,reject(WorkerRejection::Fenced,true))
                    }
                    let (Some(generation),Some(token))=(old.fence.generation.checked_add(1),old.fence.token.checked_add(1)) else{
                        return admit_plan(input,cmd,reject(WorkerRejection::Capacity,true))
                    };
                    (registration.clone(),WorkerFence{identity:cmd.intent.identity.clone(),generation,token},cmd.observed_at,*lease_millis,WorkerLifecycle::Registered,if input.displaced_retired_identity.is_some(){None}else{Some(WorkerRetiredIdentity{fence:old.fence.clone(),retired_revision:revision})})
                }
            }
        },
        WorkerAction::Renew{expected,lease_millis}=>{
            let Some(old)=current else{return admit_plan(input,cmd,reject(WorkerRejection::Absent,true))};
            if !live||&old.fence!=expected {return admit_plan(input,cmd,reject(WorkerRejection::Fenced,true))}
            (old.registration.clone(),old.fence.clone(),old.registered_at,*lease_millis,old.lifecycle.clone(),None)
        },
        WorkerAction::MarkReady{expected,registration_revision,registration_record_sha256}=>{
            let Some(old)=current else{return admit_plan(input,cmd,reject(WorkerRejection::Absent,true))};
            if !live||&old.fence!=expected{return admit_plan(input,cmd,reject(WorkerRejection::Fenced,true))}
            if old.lifecycle==WorkerLifecycle::Draining{return admit_plan(input,cmd,reject(WorkerRejection::InvalidTransition,true))}
            let (_,lease)=old.split_records()?;
            if old.registration_revision!=*registration_revision || &lease.registration_record_sha256!=registration_record_sha256 {
                return admit_plan(input,cmd,reject(WorkerRejection::QualificationMismatch,true))
            }
            (old.registration.clone(),old.fence.clone(),old.registered_at,0,WorkerLifecycle::Ready,None)
        },
        WorkerAction::BeginDrain{expected}=>{
            let Some(old)=current else{return admit_plan(input,cmd,reject(WorkerRejection::Absent,true))};
            if &old.fence!=expected{return admit_plan(input,cmd,reject(WorkerRejection::Fenced,true))}
            // Exact self drain may close an already expired lease, never extend it.
            (old.registration.clone(),old.fence.clone(),old.registered_at,0,WorkerLifecycle::Draining,None)
        },
        WorkerAction::Unregister{expected}=>{
            let Some(old)=current else{return admit_plan(input,cmd,reject(WorkerRejection::Absent,true))};
            if &old.fence!=expected{return admit_plan(input,cmd,reject(WorkerRejection::Fenced,true))}
            // Administrative membership retirement only. Original task/resource
            // physical drain proof belongs to its exact task/owner lifecycle.
            (old.registration.clone(),old.fence.clone(),old.registered_at,0,WorkerLifecycle::Retired,
                Some(WorkerRetiredIdentity{fence:old.fence.clone(),retired_revision:revision}))
        }
    };
    if lease>input.worker_budget.max_lease_millis{return admit_plan(input,cmd,reject(WorkerRejection::Capacity,true))}
    let expires=if lease==0 {current.ok_or(CodecError::Inconsistent)?.expires_at}else{deadline(cmd.observed_at,lease)?};
    // Live refresh and renewal never shorten an already committed deadline.
    let expires_at=if live && current.is_some_and(|m|m.fence==fence) {expires.max(current.unwrap().expires_at)} else {expires};
    let registration_changed=current.is_none_or(|old|old.registration!=registration||old.fence!=fence);
    let registration_revision=if registration_changed {revision}else{current.unwrap().registration_revision};
    let member=WorkerMember{registration,fence,lifecycle,registered_at:registered,expires_at,revision,registration_revision,
        qualified_worker_pool_id:input.qualified_worker_pool_id.map(str::to_owned)};
    let outcome=member_outcome(&member)?;
    let receipt=WorkerReceipt{identity:cmd.intent.identity.clone(),operation_id:cmd.intent.operation_id.clone(),intent_sha256:cmd.intent_sha256,applied_revision:revision,absolute_deadline:cmd.intent.absolute_deadline,outcome};
    if let Err(CodecError::Bounds)=receipt.canonical_bytes(max_receipt_bytes){return admit_plan(input,cmd,reject(WorkerRejection::Capacity,true))}
    receipt.canonical_bytes(max_receipt_bytes)?;
    let Some(budget)=input.worker_budget.admit(&cmd.intent.scope_id,current,&member,retired.as_ref())? else{return admit_plan(input,cmd,reject(WorkerRejection::Capacity,true))};
    admit_plan(input,cmd,WorkerPlan{changed:Some(member),retired,registration_changed,persist_receipt:true,new_clock_floor:Some(cmd.observed_at),
        new_receipt_budget:None,new_worker_budget:(budget!=*input.worker_budget).then_some(budget),receipt})
}

fn read_identity(r:&mut Cursor<'_>)->Result<WorkerIdentity,CodecError>{
    let v=WorkerIdentity{worker_id:read_text(r)?,admission_domain_id:read_text(r)?,incarnation_id:read_text(r)?};v.validate()?;Ok(v)
}
fn read_fence(r:&mut Cursor<'_>)->Result<WorkerFence,CodecError>{
    let v=WorkerFence{identity:read_identity(r)?,generation:r.u64()?,token:r.u64()? as i64};
    v.append(&mut Vec::new())?;Ok(v)
}
fn read_optional_text(r:&mut Cursor<'_>)->Result<Option<String>,CodecError>{
    match r.u8()?{0=>Ok(None),1=>Ok(Some(read_long_text(r)?)),_=>Err(CodecError::NonCanonical)}
}
fn read_registration(r:&mut Cursor<'_>)->Result<WorkerRegistration,CodecError>{
    let identity=read_identity(r)?;
    let host=read_text(r)?;
    let http_port=r.u16()?;let transport_port=r.u16()?;let protocol_version=r.u16()?;
    let rack_id=read_optional_text(r)?;
    let count=r.u32()? as usize;
    // Minimum framed string is four bytes (empty values preserve presence). No unchecked capacity allocation.
    if count>MAX_METADATA/4 || count>r.rest.len()/4{return Err(CodecError::Bounds)}
    let mut data_locality=Vec::new();
    for _ in 0..count {data_locality.push(read_long_text(r)?);}
    let result_port=r.u16()?;let copy_tls_port=r.u16()?;
    let shuffle=match r.u8()?{0=>None,1=>Some(WorkerShuffle::Native),2=>Some(WorkerShuffle::Local),3=>Some(WorkerShuffle::Remote(read_text(r)?)),_=>return Err(CodecError::Kind)};
    let cdc_ingest_supported=match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::NonCanonical)};
    let stage=match r.u8()?{
        0=>None,tag @ (1|2)=>{
            let backend_scope=r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?;
            let max_source_bytes=r.u64()? as i64;let count=r.u16()? as usize;
            if count>128{return Err(CodecError::Bounds)}
            let mut allowed_mime_types=Vec::new();
            for _ in 0..count{allowed_mime_types.push(String::from_utf8(read_frame(r,128)?).map_err(|_|CodecError::Utf8)?);}
            Some(StagePreparation{mode:if tag==1{StageMode::ExactVersioned}else{StageMode::GovernedContent},backend_scope,max_source_bytes,allowed_mime_types})
        },_=>return Err(CodecError::Kind)
    };
    let len=r.u32()? as usize;
    if len>MAX_INVENTORY{return Err(CodecError::Bounds)}
    let capability_inventory=r.take(len)?.to_vec();
    let v=WorkerRegistration{identity,host,http_port,transport_port,protocol_version,rack_id,data_locality,result_port,
        capability_inventory,copy_tls_port,shuffle,cdc_ingest_supported,stage};
    v.append(&mut Vec::new())?;Ok(v)
}
impl WorkerIntent {
    pub fn decode_canonical(bytes:&[u8])->Result<Self,CodecError>{
        if bytes.len()>MAX_WORKER_INTENT_BYTES{return Err(CodecError::Bounds)}
        let bytes_in=bytes.strip_prefix(INTENT_DOMAIN).ok_or(CodecError::Kind)?;
        let mut r=Cursor::new(bytes_in);
        let scope_id=read_frame(&mut r,128)?;let operation_id=read_frame(&mut r,128)?;
        let identity=read_identity(&mut r)?;
        let action=match r.u8()?{
            1=>{
                let mode=match r.u8()?{1=>RegisterMode::Initial,2=>RegisterMode::Refresh,3=>RegisterMode::Replace,_=>return Err(CodecError::Kind)};
                let expected=match r.u8()?{0=>None,1=>Some(read_fence(&mut r)?),_=>return Err(CodecError::NonCanonical)};
                let registration=read_registration(&mut r)?;let lease_millis=r.u64()? as i64;
                WorkerAction::Register{mode,expected,registration,lease_millis}
            },2=>WorkerAction::Renew{expected:read_fence(&mut r)?,lease_millis:r.u64()? as i64},
            3=>WorkerAction::MarkReady{expected:read_fence(&mut r)?,registration_revision:r.u64()?,registration_record_sha256:r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?},
            4=>WorkerAction::BeginDrain{expected:read_fence(&mut r)?},
            5=>WorkerAction::Unregister{expected:read_fence(&mut r)?},
            _=>return Err(CodecError::Kind)
        };
        let absolute_deadline=InstantValue::read(&mut r)?;r.finish()?;
        let v=Self{scope_id,operation_id,identity,action,absolute_deadline};
        if v.canonical_bytes()?.as_slice()!=bytes{return Err(CodecError::NonCanonical)}Ok(v)
    }
}
impl WorkerReceipt {
    pub fn require_qualified_pool(&self,expected:Option<&str>)->Result<(),CodecError>{
        crate::root_directory_model::validate_qualified_worker_pool_id(expected)?;
        if let WorkerOutcome::Member{qualified_worker_pool_id,..}=&self.outcome{
            if qualified_worker_pool_id.as_deref()!=expected{return Err(CodecError::Inconsistent)}
        }
        Ok(())
    }

    pub fn canonical_bytes(&self,max_bytes:usize)->Result<Vec<u8>,CodecError>{
        opaque(&self.operation_id)?;
        if self.applied_revision==0{return Err(CodecError::Bounds)}
        self.absolute_deadline.validate()?;
        let mut out=Vec::new();
        framed(&mut out,&self.operation_id)?;self.identity.append(&mut out)?;out.extend(self.intent_sha256);out.extend(self.applied_revision.to_be_bytes());self.absolute_deadline.append(&mut out);
        match &self.outcome{
            WorkerOutcome::NotAdmitted=>return Err(CodecError::Inconsistent),
            WorkerOutcome::Rejected(r)=>{out.push(0);out.push(match r{
                WorkerRejection::StaleRoute=>return Err(CodecError::Inconsistent),
                WorkerRejection::Absent=>1,WorkerRejection::Fenced=>2,
                WorkerRejection::Capacity=>3,WorkerRejection::QualificationMismatch=>4,WorkerRejection::InvalidTransition=>5,WorkerRejection::Conflict=>return Err(CodecError::Inconsistent)})},
            WorkerOutcome::Member{fence,lifecycle,registered_at,expires_at,registration_payload_sha256,registration_revision,registration_record_sha256,qualified_worker_pool_id}=>{
                if fence.identity!=self.identity{return Err(CodecError::Inconsistent)}
                out.push(1);fence.append(&mut out)?;out.push(lifecycle.tag());
                registered_at.validate()?;expires_at.validate()?;
                if registered_at>=expires_at||registered_at.nano%1000!=0||expires_at.nano%1000!=0{return Err(CodecError::Bounds)}
                if *registration_revision==0||*registration_revision>self.applied_revision{return Err(CodecError::Inconsistent)}
                registered_at.append(&mut out);expires_at.append(&mut out);out.extend(registration_payload_sha256);
                out.extend(registration_revision.to_be_bytes());out.extend(registration_record_sha256);
                crate::root_directory_model::validate_qualified_worker_pool_id(qualified_worker_pool_id.as_deref())?;
                opt_text(&mut out,qualified_worker_pool_id)?;
            }
        };
        if out.len()>max_bytes{return Err(CodecError::Bounds)} Ok(out)
    }
    pub fn decode_canonical(bytes:&[u8],max_bytes:usize)->Result<Self,CodecError>{
        if bytes.len()>max_bytes{return Err(CodecError::Bounds)}
        let mut r=Cursor::new(bytes);
        let operation_id=read_frame(&mut r,128)?;
        let identity=read_identity(&mut r)?;
        let intent_sha256=r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?;
        let applied_revision=r.u64()?;let absolute_deadline=InstantValue::read(&mut r)?;
        let outcome=match r.u8()?{
            0=>WorkerOutcome::Rejected(match r.u8()?{1=>WorkerRejection::Absent,2=>WorkerRejection::Fenced,3=>WorkerRejection::Capacity,4=>WorkerRejection::QualificationMismatch,5=>WorkerRejection::InvalidTransition,_=>return Err(CodecError::Kind)}),
            1=>WorkerOutcome::Member{fence:read_fence(&mut r)?,lifecycle:WorkerLifecycle::read(&mut r)?,registered_at:InstantValue::read(&mut r)?,expires_at:InstantValue::read(&mut r)?,
                registration_payload_sha256:r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?,
                registration_revision:r.u64()?,registration_record_sha256:r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?,
                qualified_worker_pool_id:read_optional_text(&mut r)?},
            _=>return Err(CodecError::Kind)
        };
        r.finish()?;let v=Self{identity,operation_id,intent_sha256,applied_revision,absolute_deadline,outcome};
        if v.canonical_bytes(max_bytes)?.as_slice()!=bytes{return Err(CodecError::NonCanonical)}Ok(v)
    }
}

impl WorkerLifecycle {
    fn tag(&self)->u8{match self{Self::Registered=>1,Self::Ready=>2,Self::Draining=>3,Self::Retired=>4}}
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{match r.u8()?{1=>Ok(Self::Registered),2=>Ok(Self::Ready),3=>Ok(Self::Draining),4=>Ok(Self::Retired),_=>Err(CodecError::Kind)}}
}
impl WorkerRetiredIdentity {
    pub fn canonical_bytes(&self)->Result<Vec<u8>,CodecError>{
        if self.retired_revision==0{return Err(CodecError::Bounds)}
        let mut p=Vec::new();self.fence.append(&mut p)?;p.extend(self.retired_revision.to_be_bytes());Ok(p)
    }
    pub fn decode_canonical(bytes:&[u8])->Result<Self,CodecError>{
        let mut r=Cursor::new(bytes);let v=Self{fence:read_fence(&mut r)?,retired_revision:r.u64()?};r.finish()?;
        if v.canonical_bytes()?.as_slice()!=bytes{return Err(CodecError::NonCanonical)}Ok(v)
    }
}
impl WorkerCommand {
    pub fn encode_payload(&self,max:usize)->Result<Vec<u8>,CodecError>{
        self.validate()?;let mut p=Vec::new();self.route.append(&mut p)?;
        let intent=self.intent.canonical_bytes()?;
        p.extend(u32::try_from(intent.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(intent);
        p.extend(self.intent_sha256);self.observed_at.append(&mut p);self.authority.append(&mut p)?;
        crate::receipt_archive_model::retention::ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(),&mut p,max)?;
        if p.len()>max{return Err(CodecError::Bounds)}Ok(p)
    }
    pub fn decode_payload(bytes:&[u8],activation_version:u64,max:usize)->Result<Self,CodecError>{
        if bytes.len()>max{return Err(CodecError::Bounds)}
        let mut r=Cursor::new(bytes);
        let route=MetaScopeRoute::read(&mut r)?;let n=r.u32()? as usize;
        let intent=WorkerIntent::decode_canonical(r.take(n)?)?;
        let intent_sha256=r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?;
        let observed_at=InstantValue::read(&mut r)?;let authority=WorkerAdmissionAuthority::read(&mut r)?;let archive_evidence=crate::receipt_archive_model::retention::ArchiveAdmissionEvidence::read_optional(&mut r,max)?;r.finish()?;
        let v=Self{authority,route,intent,intent_sha256,observed_at,activation_version,archive_evidence};v.validate()?;Ok(v)
    }
}

fn long_text(out:&mut Vec<u8>,s:&str)->Result<(),CodecError>{
    if s.len()>MAX_METADATA{return Err(CodecError::Bounds)}
    out.extend(u32::try_from(s.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());out.extend(s.as_bytes());Ok(())
}
fn read_long_text(r:&mut Cursor<'_>)->Result<String,CodecError>{
    let n=r.u32()? as usize;if n>MAX_METADATA{return Err(CodecError::Bounds)}
    String::from_utf8(r.take(n)?.to_vec()).map_err(|_|CodecError::Utf8)
}

#[cfg(test)]
mod tests {
 use super::*;
 fn t(s:i64)->InstantValue{InstantValue{epoch_second:s,nano:0}}
 fn id(n:u8)->WorkerIdentity{WorkerIdentity{worker_id:"worker-A".into(),admission_domain_id:"00000000-0000-0000-0000-000000000001".into(),incarnation_id:format!("00000000-0000-0000-0000-0000000000{n:02}")}}
 fn reg(n:u8)->WorkerRegistration{WorkerRegistration{identity:id(n),host:"worker-a.example".into(),http_port:8090,transport_port:8091,protocol_version:2,
  rack_id:Some("".into()),data_locality:vec!["".into(),"zone-A".into()],result_port:0,capability_inventory:vec![8,2],copy_tls_port:0,
  shuffle:Some(WorkerShuffle::Native),cdc_ingest_supported:false,stage:None}}
 fn route()->MetaScopeRoute{MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:WORKER_REGISTRY_SCOPE.to_vec(),owner_epoch:1,directory_revision:2,authority_epoch:3}}
 fn command(n:u8,op:u8,at:i64,action:WorkerAction)->WorkerCommand{
   let route=route();let intent=WorkerIntent{scope_id:route.scope_id.clone(),operation_id:vec![op],identity:id(n),action,absolute_deadline:t(1000)};
   let intent_sha256=intent.digest().unwrap();WorkerCommand{authority:WorkerAdmissionAuthority{certificate_sha256:[1;32],enrollment_revision:1,enrollment_sha256:[2;32],root_authority_epoch:1,registry_authority_epoch:route.authority_epoch,permanent_process_sha256:[3;32]},route,intent,intent_sha256,observed_at:t(at),activation_version:1,archive_evidence:None}
 }
 fn initial()->WorkerCommand{command(1,1,10,WorkerAction::Register{mode:RegisterMode::Initial,expected:None,registration:reg(1),lease_millis:10_000})}
 fn receipt_budget()->ReceiptBudget{ReceiptBudget{max_roster_anchors:1,max_receipt_payload:8192,max_count:100,max_bytes:1000000,used_count:0,used_bytes:0,reserved_count:0,reserved_bytes:0}}
 fn worker_budget(current:Option<&WorkerMember>,retired:Option<&WorkerRetiredIdentity>)->WorkerRegistryBudget{let mut b=WorkerRegistryBudget{max_lease_millis:60000,max_members:100,max_retired_identities:100,max_bytes:1<<30,used_members:0,used_retired_identities:0,used_bytes:0};if let Some(m)=current{b.used_members=1;b.used_bytes=member_storage_bytes(&route().scope_id,m).unwrap();}if let Some(r)=retired{b.used_retired_identities=1;b.used_bytes+=retired_storage_bytes(&route().scope_id,r).unwrap();}b}
 fn run(c:&WorkerCommand,current:Option<&WorkerMember>,receipt:Option<&WorkerReceipt>,retired:Option<&WorkerRetiredIdentity>,revision:u64)->WorkerPlan{
  plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current,receipt,prior_retired_identity:retired,displaced_retired_identity:None,receipt_budget:&receipt_budget(),worker_budget:&worker_budget(current,retired)},c,revision).unwrap()
 }
 fn rejection(p:WorkerPlan,r:WorkerRejection){assert_eq!(p.receipt.outcome,WorkerOutcome::Rejected(r));assert!(p.changed.is_none());assert!(p.retired.is_none());}
 fn member()->WorkerMember{run(&initial(),None,None,None,1).changed.unwrap()}
 #[test] fn admin_qualified_pool_is_static_immutable_and_receipt_echo_not_worker_intent(){
   let c=initial();let route=route();let receipts=receipt_budget();let budget=worker_budget(None,None);
   let input=WorkerInput{qualified_worker_pool_id:Some("gpu:地"),route:&route,activation_version:1,
      clock_floor:t(1),current:None,receipt:None,prior_retired_identity:None,displaced_retired_identity:None,
      receipt_budget:&receipts,worker_budget:&budget};
   let qualified=plan_worker_mutation(input,&c,1).unwrap();let member=qualified.changed.unwrap();
   let none=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,..input},&c,1).unwrap().changed.unwrap();
   assert_eq!(member.registration,none.registration);assert_ne!(member.split_records().unwrap().1.registration_record_sha256,
       none.split_records().unwrap().1.registration_record_sha256);
   let WorkerOutcome::Member{qualified_worker_pool_id,..}=&qualified.receipt.outcome else{panic!("missing exact receipt")};
   assert_eq!(qualified_worker_pool_id.as_deref(),Some("gpu:地"));
   let stored=qualified.receipt.canonical_bytes(8192).unwrap();
   assert_eq!(WorkerReceipt::decode_canonical(&stored,8192).unwrap(),qualified.receipt);
   let(r,l)=member.split_records().unwrap();assert_eq!(WorkerMember::join_records(WorkerRegistrationRecord::decode(&r.encode().unwrap()).unwrap(),l).unwrap(),member);
   let next=command(1,2,11,WorkerAction::Renew{expected:member.fence.clone(),lease_millis:10000});let budget=worker_budget(Some(&member),None);
   let input=WorkerInput{worker_budget:&budget,current:Some(&member),..input};
   let accepted=plan_worker_mutation(input,&next,2).unwrap();assert_eq!(accepted.changed.unwrap().qualified_worker_pool_id,member.qualified_worker_pool_id);
   let changed=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:Some("other"),..input},&next,2).unwrap();
   rejection(changed,WorkerRejection::QualificationMismatch);
   let replay=plan_worker_mutation(WorkerInput{receipt:Some(&qualified.receipt),..input},&c,2).unwrap();
   assert_eq!(replay.receipt,qualified.receipt);assert!(replay.changed.is_none());
   assert!(plan_worker_mutation(WorkerInput{receipt:Some(&qualified.receipt),qualified_worker_pool_id:None,..input},&c,2).is_err());
   assert!(plan_worker_mutation(WorkerInput{qualified_worker_pool_id:Some(""),..input},&next,2).is_err());
 }

 #[test] fn maximum_worker_pool_receipt_exact_capacity_boundary(){
   let mut c=initial();c.intent.identity.worker_id="😀".repeat(128);c.intent.operation_id=vec![1;128];
   if let WorkerAction::Register{registration,..}=&mut c.intent.action{registration.identity=c.intent.identity.clone();}
   c.intent_sha256=c.intent.digest().unwrap();let pool="🟢".repeat(255);
   let route=route();let receipts=receipt_budget();let budget=worker_budget(None,None);
   let input=WorkerInput{qualified_worker_pool_id:Some(&pool),route:&route,activation_version:1,
      clock_floor:t(1),current:None,receipt:None,prior_retired_identity:None,displaced_retired_identity:None,
      receipt_budget:&receipts,worker_budget:&budget};
   let full=plan_worker_mutation(input,&c,1).unwrap();assert!(full.changed.is_some());
   let bytes=full.receipt.canonical_bytes(8192).unwrap();assert_eq!(bytes.len(),MAX_WORKER_MEMBER_RECEIPT_PAYLOAD);
   let stored=state_model::operation_receipt_storage_bytes(&route.scope_id,&state_model::OperationReceipt::Worker(full.receipt.clone()),8192).unwrap();
   assert_eq!(stored,MAX_WORKER_MEMBER_RECEIPT_STORAGE);
   println!("MAX_WORKER_MEMBER_RECEIPT_PAYLOAD={} STORAGE={}",bytes.len(),stored);
   let exact=ReceiptBudget{max_receipt_payload:bytes.len() as u32,..receipts};
   assert_eq!(plan_worker_mutation(WorkerInput{receipt_budget:&exact,..input},&c,1).unwrap().receipt,full.receipt);
   let too_small=ReceiptBudget{max_receipt_payload:exact.max_receipt_payload-1,..receipts};
   assert!(require_full_worker_receipt_policy(&exact).is_ok());assert!(require_full_worker_receipt_policy(&too_small).is_err());
   rejection(plan_worker_mutation(WorkerInput{receipt_budget:&too_small,..input},&c,1).unwrap(),WorkerRejection::Capacity);
   let no_room=ReceiptBudget{max_bytes:stored-1,..exact};assert!(require_full_worker_receipt_policy(&no_room).is_err());let denied=plan_worker_mutation(WorkerInput{receipt_budget:&no_room,..input},&c,1).unwrap();
   assert_eq!(denied.receipt.outcome,WorkerOutcome::NotAdmitted);assert!(!denied.persist_receipt&&denied.changed.is_none());
   let room=ReceiptBudget{max_bytes:stored,..exact};assert!(require_full_worker_receipt_policy(&room).is_ok());assert!(plan_worker_mutation(WorkerInput{receipt_budget:&room,..input},&c,1).unwrap().changed.is_some());
 }

 #[test] fn qualified_pool_reciprocal_static_digest_golden(){
   let identity=WorkerIdentity{worker_id:"a".into(),admission_domain_id:"00000000-0000-0000-0000-000000000001".into(),incarnation_id:"00000000-0000-0000-0000-000000000002".into()};
   let registration=WorkerRegistration{identity:identity.clone(),host:"worker.example".into(),http_port:8090,transport_port:8091,
    protocol_version:2,rack_id:None,data_locality:vec![],result_port:0,capability_inventory:vec![8,2],copy_tls_port:0,shuffle:None,cdc_ingest_supported:false,stage:None};
   let record=WorkerRegistrationRecord{qualified_worker_pool_id:Some("gpu/生产-🟢".into()),
     fence:WorkerFence{identity,generation:1,token:1},revision:1,registration,registered_at:t(1)};
   let raw=record.canonical_bytes().unwrap();let digest:[u8;32]=Sha256::digest(raw).into();
   let hex=digest.iter().map(|b|format!("{b:02x}")).collect::<String>();
   assert_eq!(hex,"2002a452c11eb746e0ad6ff32cfb27a7740fc1c068a63569f8bc27510b927759");
   println!("POOL_STATIC_SHA={hex}");
 }

 #[test] fn new_worker_scope_provision_rejects_unserviceable_complete_receipt_policy(){
   use crate::{root_scope_model::{RootScopeSpec,RootScopeIntent,RegistryProvisionPolicy},immutable_root_ref::ObjectProvider,receipt_archive_model::transfer::ArchiveNamespace,coordinator_model::CoordinatorRegistryBudget};
   let min=ReceiptBudget{max_roster_anchors:1,max_receipt_payload:MAX_WORKER_MEMBER_RECEIPT_PAYLOAD as u32,
      max_count:1,max_bytes:MAX_WORKER_MEMBER_RECEIPT_STORAGE,used_count:0,used_bytes:0,reserved_count:0,reserved_bytes:0};
   let mut spec=RootScopeSpec{policy:RegistryProvisionPolicy::Worker{budget:worker_budget(None,None),watch_events:8},
      receipt_budget:min,archive_namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[7;32],
      key_prefix:"fixture/worker".into()},min_hot_replay_millis:1000,min_archive_protection_millis:60000,
      max_object_bytes:1024*1024,max_leaf_bytes:8192};
   let digest=|spec:RootScopeSpec|RootScopeIntent{operation_id:b"p".to_vec(),administrator_certificate:[7;32],
      administrator_revision:1,absolute_deadline:t(1000),spec}.digest();
   assert!(digest(spec.clone()).is_ok());
   spec.receipt_budget.max_receipt_payload-=1;assert!(digest(spec.clone()).is_err());
   spec.receipt_budget=min;spec.receipt_budget.max_bytes-=1;assert!(digest(spec.clone()).is_err());
   spec.receipt_budget=ReceiptBudget{max_receipt_payload:774,max_bytes:1024,..min};
   spec.policy=RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget{max_lease_ms:60000,max_members:2,
      max_retired:2,max_credentials:4,max_bytes:65536,members:0,retired:0,credentials:0,bytes:0});
   assert!(digest(spec).is_ok());
 }

 #[test] fn initial_row_is_registered_not_ready_and_immutable_ack(){
   let p=run(&initial(),None,None,None,1);let m=p.changed.unwrap();
   assert_eq!(m.registration,reg(1));assert_eq!(m.fence.generation,1);assert_eq!(m.fence.token,1);
   assert_eq!(m.lifecycle,WorkerLifecycle::Registered);assert_eq!(m.registered_at,t(10));assert_eq!(m.expires_at,t(20));
   let (_,lease)=m.split_records().unwrap();
   let WorkerOutcome::Member{registration_payload_sha256,registration_record_sha256,registration_revision,..}=&p.receipt.outcome else{panic!("missing exact membership receipt")};
   assert_ne!(registration_payload_sha256,registration_record_sha256);
   assert_eq!(*registration_record_sha256,lease.registration_record_sha256);
   assert_eq!(*registration_revision,m.registration_revision);
   assert!(p.persist_receipt&&p.registration_changed);assert_eq!(p.new_clock_floor,Some(t(10)));
   let bytes=p.receipt.canonical_bytes(8192).unwrap();assert_eq!(WorkerReceipt::decode_canonical(&bytes,8192).unwrap(),p.receipt);
   let mut replay=initial();replay.observed_at=t(30);
   let again=run(&replay,Some(&m),Some(&p.receipt),None,2);assert_eq!(again.receipt,p.receipt);
   assert!(again.changed.is_none()&&!again.persist_receipt&&again.new_clock_floor.is_none());
 }
 #[test] fn exact_renewal_no_static_mutation_no_replay_extension_and_conflict(){
   let mut m=member();m.lifecycle=WorkerLifecycle::Ready;
   let c=command(1,2,11,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:30_000});
   let p=run(&c,Some(&m),None,None,2);let next=p.changed.unwrap();
   assert!(!p.registration_changed);assert_eq!(next.registration_revision,m.registration_revision);assert_eq!(next.fence,m.fence);assert_eq!(next.registration,m.registration);assert_eq!(next.lifecycle,m.lifecycle);assert_eq!(next.expires_at,t(41));
   let WorkerOutcome::Member{registration_revision,registration_record_sha256,..}=&p.receipt.outcome else{panic!("missing renewed membership")};
   assert_eq!(*registration_revision,m.registration_revision);
   assert_eq!(*registration_record_sha256,m.split_records().unwrap().1.registration_record_sha256);
   let mut retry=c.clone();retry.observed_at=t(12);
   let r=run(&retry,Some(&next),Some(&p.receipt),None,3);assert_eq!(r.receipt,p.receipt);assert!(!r.persist_receipt&&r.changed.is_none());
   let conflict=command(1,2,12,WorkerAction::Renew{expected:m.fence,lease_millis:40_000});
   let r=run(&conflict,Some(&next),Some(&p.receipt),None,3);assert!(!r.persist_receipt);rejection(r,WorkerRejection::Conflict);
 }
 #[test] fn replacement_live_exact_predecessor_retains_tombstone_prevents_reanimation(){
   let m=member();
   let replace=command(2,2,11,WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(m.fence.clone()),registration:reg(2),lease_millis:5000});
   let p=run(&replace,Some(&m),None,None,2);let new=p.changed.unwrap();let dead=p.retired.unwrap();
   assert_eq!(new.fence.generation,2);assert_eq!(new.fence.token,2);assert_eq!(new.lifecycle,WorkerLifecycle::Registered);
   assert_eq!(new.expires_at,t(16));assert_eq!(dead.fence,m.fence);assert_eq!(dead.retired_revision,2);
   let raw=dead.canonical_bytes().unwrap();assert_eq!(WorkerRetiredIdentity::decode_canonical(&raw).unwrap(),dead);
   let old=command(1,3,12,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:2000});
   rejection(run(&old,Some(&new),None,Some(&dead),3),WorkerRejection::Fenced);
   let recycle=command(1,4,12,WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(new.fence.clone()),registration:reg(1),lease_millis:2000});
   rejection(run(&recycle,Some(&new),None,Some(&dead),3),WorkerRejection::Fenced);
   let stale=command(3,5,12,WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(m.fence),registration:reg(3),lease_millis:2000});
   rejection(run(&stale,Some(&new),None,None,3),WorkerRejection::Fenced);
 }
 #[test] fn expired_and_retired_do_not_resume_but_fresh_exact_replace_can(){
   let mut m=member();
   let r=command(1,2,20,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:2000});
   rejection(run(&r,Some(&m),None,None,2),WorkerRejection::Fenced);
   let r=command(1,3,20,WorkerAction::Register{mode:RegisterMode::Refresh,expected:Some(m.fence.clone()),registration:reg(1),lease_millis:2000});
   rejection(run(&r,Some(&m),None,None,2),WorkerRejection::Fenced);
   let u=command(1,4,21,WorkerAction::Unregister{expected:m.fence.clone()});
   let p=run(&u,Some(&m),None,None,2);m=p.changed.unwrap();let dead=p.retired.unwrap();
   let r=command(1,5,22,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:2000});
   rejection(run(&r,Some(&m),None,Some(&dead),3),WorkerRejection::Fenced);
   let r=command(2,6,22,WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(m.fence.clone()),registration:reg(2),lease_millis:2000});
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(21),current:Some(&m),receipt:None,prior_retired_identity:None,displaced_retired_identity:Some(&dead),receipt_budget:&receipt_budget(),worker_budget:&worker_budget(Some(&m),Some(&dead))},&r,3).unwrap();
   assert_eq!(p.changed.unwrap().fence.generation,2);assert!(p.retired.is_none());
 }
 #[test] fn exact_refresh_allows_static_updates_preserves_fence_and_immutable_stage(){
   let mut first=reg(1);first.copy_tls_port=8093;first.stage=Some(StagePreparation{mode:StageMode::ExactVersioned,backend_scope:[5;32],max_source_bytes:123,allowed_mime_types:vec!["image/png".into()]});
   let c=command(1,1,10,WorkerAction::Register{mode:RegisterMode::Initial,expected:None,registration:first.clone(),lease_millis:10_000});
   let m=run(&c,None,None,None,1).changed.unwrap();
   let mut reg=first.clone();reg.host="worker-2.example".into();reg.rack_id=None;reg.cdc_ingest_supported=true;
   let c=command(1,2,11,WorkerAction::Register{mode:RegisterMode::Refresh,expected:Some(m.fence.clone()),registration:reg.clone(),lease_millis:1000});
   let n=run(&c,Some(&m),None,None,2).changed.unwrap();
   assert_eq!(n.registration_revision,2);assert_eq!(n.registration,reg);assert_eq!(n.fence,m.fence);assert_eq!(n.registered_at,m.registered_at);assert_eq!(n.expires_at,m.expires_at);
   reg.stage.as_mut().unwrap().max_source_bytes+=1;
   let c=command(1,3,12,WorkerAction::Register{mode:RegisterMode::Refresh,expected:Some(n.fence.clone()),registration:reg,lease_millis:1000});
   rejection(run(&c,Some(&n),None,None,3),WorkerRejection::Fenced);
 }
 #[test] fn absent_stale_route_floor_lease_capacity_and_fence_overflow(){
   let m=member();let c=command(1,2,11,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:70_000});
   let p=run(&c,None,None,None,2);assert_eq!(p.new_clock_floor,Some(t(11)));rejection(p,WorkerRejection::Absent);
   let p=run(&c,Some(&m),None,None,2);assert_eq!(p.new_clock_floor,Some(t(11)));rejection(p,WorkerRejection::Capacity);
   let mut foreign=route();foreign.authority_epoch+=1;
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&foreign,activation_version:1,clock_floor:t(1),current:Some(&m),receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&receipt_budget(),worker_budget:&worker_budget(Some(&m),None)},&c,2).unwrap();
   assert!(!p.persist_receipt);rejection(p,WorkerRejection::StaleRoute);
   assert!(plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(12),current:Some(&m),receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&receipt_budget(),worker_budget:&worker_budget(Some(&m),None)},&c,2).is_err());
   let mut exhausted=m;exhausted.fence.token=i64::MAX;
   let c=command(2,3,12,WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(exhausted.fence.clone()),registration:reg(2),lease_millis:1000});
   rejection(run(&c,Some(&exhausted),None,None,2),WorkerRejection::Capacity);
 }
 #[test] fn authority_exact_current_worker_role_identity_route_process_and_immutable_intent(){
   use crate::root_directory_model::{RootActorEnrollment,RootActorProcess,RootActorRole,ROOT_DIRECTORY_SCOPE};
   let mut c=initial();let mut root=c.route.clone();root.scope_id=ROOT_DIRECTORY_SCOPE.to_vec();root.authority_epoch=9;
   let identity=c.intent.identity.clone();
   let actor=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:c.route.cluster_incarnation.clone(),certificate_sha256:[7;32],
      role:RootActorRole::Worker,logical_id:identity.worker_id.clone(),process_incarnation:identity.incarnation_id.clone(),
      worker_admission_domain_id:Some(identity.admission_domain_id.clone()),root_authority_epoch:root.authority_epoch,
      registry_authority_epoch:c.route.authority_epoch,active:true,allowed_scopes:vec![c.route.scope_id.clone()]};
   let process=RootActorProcess::for_actor(&actor).unwrap();
   c.authority=WorkerAdmissionAuthority{certificate_sha256:actor.certificate_sha256,enrollment_revision:5,
      enrollment_sha256:Sha256::digest(actor.encode(5).unwrap()).into(),root_authority_epoch:root.authority_epoch,
      registry_authority_epoch:c.route.authority_epoch,permanent_process_sha256:Sha256::digest(process.encode(5).unwrap()).into()};
   let a=&c.authority;
   assert!(a.matches_current(&identity,&root,&c.route,5,&actor,5,&process).unwrap());
   assert_eq!(c.intent.digest().unwrap(),c.intent_sha256);
   let mut wrong=id(2);assert!(!a.matches_current(&wrong,&root,&c.route,5,&actor,5,&process).unwrap());
   wrong=identity.clone();wrong.admission_domain_id=id(2).incarnation_id;
   assert!(!a.matches_current(&wrong,&root,&c.route,5,&actor,5,&process).unwrap());
   let mut revoked=actor.clone();revoked.active=false;
   assert!(!a.matches_current(&identity,&root,&c.route,6,&revoked,5,&process).unwrap());
   let mut wrong_group=root.clone();wrong_group.group_id=b"other".to_vec();
   assert!(!a.matches_current(&identity,&wrong_group,&c.route,5,&actor,5,&process).unwrap());
   assert!(!a.matches_current(&identity,&root,&c.route,5,&actor,6,&process).unwrap());
   let mut foreign_cert=process.clone();foreign_cert.certificate_sha256=[8;32];
   assert!(!a.matches_current(&identity,&root,&c.route,5,&actor,5,&foreign_cert).unwrap());
   let mut wrong_role=actor.clone();wrong_role.role=RootActorRole::Coordinator;wrong_role.allowed_scopes=vec![crate::coordinator_model::COORDINATOR_REGISTRY_SCOPE.to_vec()];wrong_role.worker_admission_domain_id=None;
   let wrong_role_process=RootActorProcess::for_actor(&wrong_role).unwrap();
   assert!(!a.matches_current(&identity,&root,&c.route,5,&wrong_role,5,&wrong_role_process).unwrap());
   let mut altered=c.clone();altered.authority.enrollment_sha256[0]^=1;
   assert_eq!(altered.intent.digest().unwrap(),c.intent_sha256);
   assert!(!altered.authority.matches_current(&identity,&root,&c.route,5,&actor,5,&process).unwrap());
 }
 #[test] fn rejected_receipt_exact_identity_owned_even_without_member_fence(){
   let c=command(1,8,10,WorkerAction::Renew{expected:WorkerFence{identity:id(1),generation:1,token:1},lease_millis:1000});
   let receipt=run(&c,None,None,None,1).receipt;
   assert_eq!(receipt.identity,c.intent.identity);
   assert!(matches!(receipt.outcome,WorkerOutcome::Rejected(WorkerRejection::Absent)));
   assert_eq!(WorkerReceipt::decode(&receipt.encode(8192).unwrap(),8192).unwrap(),receipt);
   let mut foreign=receipt.clone();foreign.identity=id(2);
   let mut occupied=receipt_budget();occupied.used_count=1;occupied.used_bytes=state_model::operation_receipt_storage_bytes(&c.intent.scope_id,&state_model::OperationReceipt::Worker(foreign.clone()),8192).unwrap();
   assert!(plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&c.route,activation_version:1,clock_floor:t(10),current:None,receipt:Some(&foreign),prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&occupied,worker_budget:&worker_budget(None,None)},&c,2).is_err());
 }
 #[test] fn canonical_payload_strict_trailing_tamper_wrong_scope_and_microtime(){
   let c=initial();let raw=c.encode_payload(1<<20).unwrap();
   assert_eq!(WorkerCommand::decode_payload(&raw,1,1<<20).unwrap(),c);
   let mut extra=raw.clone();extra.push(0);assert!(WorkerCommand::decode_payload(&extra,1,1<<20).is_err());
   let mut bad=raw.clone();let end=bad.len();bad[end-121-13]^=1;assert!(WorkerCommand::decode_payload(&bad,1,1<<20).is_err());
   let mut wrong=c.clone();wrong.route.scope_id=b"other".to_vec();assert!(wrong.validate().is_err());
   wrong.intent.scope_id=b"other".to_vec();assert!(wrong.intent.digest().is_err());
   assert!(registration_key(1,b"other",&id(1)).is_err());assert!(lease_key(1,b"other",&id(1)).is_err());
   assert!(retired_identity_key(1,b"other",&id(1)).is_err());assert!(worker_budget_key(1,b"other").is_err());
   let mut wrong=c.clone();wrong.observed_at.nano=1;assert!(wrong.validate().is_err());
   assert!(WorkerCommand::decode_payload(&raw,0,1<<20).is_err());
   assert!(c.encode_payload(16).is_err());
   assert_eq!(WorkerIntent::decode_canonical(&c.intent.canonical_bytes().unwrap()).unwrap(),c.intent);
 }
 #[test] fn receipt_budget_and_registration_limits_before_mutation(){
   let mut c=initial();c.intent.identity.worker_id="😀".repeat(128);
   c.intent.operation_id=vec![1;128];
   if let WorkerAction::Register{registration,..}=&mut c.intent.action{registration.identity=c.intent.identity.clone();}
   c.intent_sha256=c.intent.digest().unwrap();
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:None,receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&ReceiptBudget{max_receipt_payload:MIN_WORKER_RECEIPT_PAYLOAD as u32,..receipt_budget()},worker_budget:&worker_budget(None,None)},&c,1).unwrap();
   assert_eq!(p.receipt.canonical_bytes(MIN_WORKER_RECEIPT_PAYLOAD).unwrap().len(),MIN_WORKER_RECEIPT_PAYLOAD);
   assert!(p.persist_receipt);rejection(p,WorkerRejection::Capacity);
   let mut b=reg(1);b.capability_inventory=vec![0;MAX_INVENTORY+1];assert!(b.append(&mut Vec::new()).is_err());
   let mut b=reg(1);b.data_locality=vec!["x".repeat(MAX_METADATA)];assert!(b.append(&mut Vec::new()).is_err());
   let mut b=reg(1);b.stage=Some(StagePreparation{mode:StageMode::ExactVersioned,backend_scope:[0;32],max_source_bytes:1,allowed_mime_types:vec!["image/png".into()]});
   assert!(b.append(&mut Vec::new()).is_err());
 }
 #[test] fn static_and_lease_records_exact_join_and_no_static_rewrite_on_heartbeat(){
   let m=member();
   let (static_old,lease_old)=m.split_records().unwrap();
   let s=WorkerRegistrationRecord::decode_canonical(&static_old.canonical_bytes().unwrap()).unwrap();
   let l=WorkerLeaseRecord::decode_canonical(&lease_old.canonical_bytes().unwrap()).unwrap();
   assert_eq!(WorkerMember::join_records(s,l).unwrap(),m);
   let c=command(1,2,11,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:20_000});
   let p=run(&c,Some(&m),None,None,2);assert!(!p.registration_changed);
   let n=p.changed.unwrap();let (s,l)=n.split_records().unwrap();
   assert_eq!(s,static_old);assert_eq!(l.registration_record_sha256,lease_old.registration_record_sha256);
   assert_eq!(WorkerMember::join_records(s.clone(),l.clone()).unwrap(),n);
   let mut stale=s.clone();stale.registration.host="different.example".into();
   assert!(WorkerMember::join_records(stale,l.clone()).is_err());
   let mut forged=l;forged.registration_revision+=1;
   assert!(WorkerMember::join_records(s,forged).is_err());
 }

 #[test] fn committed_scope_receipt_full_is_not_admitted_and_replay_still_exact(){
   let c=initial();
   let mut rb=receipt_budget();rb.max_count=1;
   let wb=worker_budget(None,None);
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:None,receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&rb,worker_budget:&wb},&c,1).unwrap();
   let next_rb=p.new_receipt_budget.unwrap();let next_wb=p.new_worker_budget.unwrap();let m=p.changed.unwrap();
   assert_eq!(next_rb.used_count,1);assert!(next_rb.used_bytes>0);
   assert_eq!(next_wb.used_members,1);assert_eq!(next_wb.used_bytes,member_storage_bytes(&route().scope_id,&m).unwrap());
   let replay=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(10),current:Some(&m),receipt:Some(&p.receipt),prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&next_rb,worker_budget:&next_wb},&c,2).unwrap();
   assert_eq!(replay.receipt,p.receipt);assert!(!replay.persist_receipt&&replay.changed.is_none());
   let renew=command(1,2,11,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:20000});
   let denied=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(10),current:Some(&m),receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&next_rb,worker_budget:&next_wb},&renew,2).unwrap();
   assert_eq!(denied.receipt.outcome,WorkerOutcome::NotAdmitted);assert!(denied.changed.is_none()&&!denied.persist_receipt&&denied.new_receipt_budget.is_none()&&denied.new_worker_budget.is_none());
   assert_eq!(denied.new_clock_floor,Some(t(11)));
 }
 #[test] fn committed_worker_member_and_tombstone_caps_and_preexisting_exact_tombstone(){
   let c=initial();let mut b=worker_budget(None,None);b.max_bytes=1;
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:None,receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&receipt_budget(),worker_budget:&b},&c,1).unwrap();
   assert!(p.new_worker_budget.is_none());rejection(p,WorkerRejection::Capacity);
   let mut old=member();old.lifecycle=WorkerLifecycle::Retired;
   let dead=WorkerRetiredIdentity{fence:old.fence.clone(),retired_revision:2};
   let mut b=worker_budget(Some(&old),Some(&dead));b.max_retired_identities=1;
   assert_eq!(WorkerRegistryBudget::decode_canonical(&b.canonical_bytes().unwrap()).unwrap(),b);
   let c=command(2,2,12,WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(old.fence.clone()),registration:reg(2),lease_millis:5000});
   assert!(plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:Some(&old),receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&receipt_budget(),worker_budget:&b},&c,3).is_err());
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:Some(&old),receipt:None,prior_retired_identity:None,displaced_retired_identity:Some(&dead),receipt_budget:&receipt_budget(),worker_budget:&b},&c,3).unwrap();
   let next=p.changed.unwrap();assert_eq!(next.fence.generation,2);assert!(p.retired.is_none());
   let updated=p.new_worker_budget.unwrap_or(b);assert_eq!(updated.used_retired_identities,1);assert_eq!(updated.used_members,1);
 }
 #[test] fn original_unicode_worker_id_128_chars_no_nul_and_receipt_deadline_exact(){
   let mut identity=id(1);identity.worker_id="界".repeat(128);assert!(identity.validate().is_ok());
   identity.worker_id.push('界');assert!(identity.validate().is_err());
   identity.worker_id="worker\0A".into();assert!(identity.validate().is_err());
   let c=initial();let p=run(&c,None,None,None,1);let m=p.changed.unwrap();
   let mut receipt=p.receipt;receipt.absolute_deadline=t(999);
   assert!(plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:Some(&m),receipt:Some(&receipt),prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&receipt_budget(),worker_budget:&worker_budget(Some(&m),None)},&c,2).is_err());
 }

 #[test] fn exact_typed_worker_envelopes_and_snapshot_relative_keys(){
   let c=initial();let p=run(&c,None,None,None,1);
   let m=p.changed.unwrap();let(s,l)=m.split_records().unwrap();
   let a=s.encode().unwrap();let b=l.encode().unwrap();
   assert_eq!(WorkerRegistrationRecord::decode(&a).unwrap(),s);assert_eq!(WorkerLeaseRecord::decode(&b).unwrap(),l);
   assert!(WorkerLeaseRecord::decode(&a).is_err());let mut corrupt=b.clone();corrupt[20]^=1;assert!(WorkerLeaseRecord::decode(&corrupt).is_err());
   let exact_s=registration_key(8,&route().scope_id,&m.fence.identity).unwrap();
   let exact_l=lease_key(8,&route().scope_id,&m.fence.identity).unwrap();
   let vr=validate_worker_relative_record(false,&exact_s[9..],&a).unwrap();assert_eq!(vr.storage_bytes,(exact_s.len()+a.len()) as u64);
   assert!(validate_worker_relative_record(true,&exact_s[9..],&a).is_err());
   assert!(validate_worker_relative_record(false,&exact_l[9..],&a).is_err());
   let mut wrong_scope=vec![7,1];framed(&mut wrong_scope,b"foreign").unwrap();framed(&mut wrong_scope,m.fence.identity.worker_id.as_bytes()).unwrap();
   assert!(validate_worker_relative_record(false,&wrong_scope,&a).is_err());
   let mut foreign=m.fence.identity.clone();foreign.worker_id="foreign".into();
   let bad=registration_key(8,&route().scope_id,&foreign).unwrap();assert!(validate_worker_relative_record(false,&bad[9..],&a).is_err());
   let rr=p.receipt.encode(8192).unwrap();assert_eq!(WorkerReceipt::decode(&rr,8192).unwrap(),p.receipt);
   let budget=p.new_worker_budget.unwrap();let raw=budget.encode(1).unwrap();assert_eq!(WorkerRegistryBudget::decode(&raw).unwrap(),(1,budget));
   assert!(budget.encode(0).is_err());let empty=worker_budget(None,None);assert_eq!(WorkerRegistryBudget::decode(&empty.encode(0).unwrap()).unwrap(),(0,empty));
   let key=worker_budget_key(8,&route().scope_id).unwrap();assert!(validate_worker_relative_record(false,&key[9..],&raw).is_ok());
   let retired=WorkerRetiredIdentity{fence:m.fence,retired_revision:2};let raw=retired.encode().unwrap();let key=retired_identity_key(8,&route().scope_id,&retired.fence.identity).unwrap();
   assert!(validate_worker_relative_record(true,&key[9..],&raw).is_ok());assert!(validate_worker_relative_record(false,&key[9..],&raw).is_err());
 }

 #[test] fn lifecycle_ready_exact_static_refresh_requalifies_and_drain_irreversible(){
   let m=member();let (_,lease)=m.split_records().unwrap();
   let wrong=command(1,2,11,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:m.registration_revision,registration_record_sha256:[9;32]});
   rejection(run(&wrong,Some(&m),None,None,2),WorkerRejection::QualificationMismatch);
   let wrong_revision=command(1,90,11,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:m.registration_revision+1,registration_record_sha256:lease.registration_record_sha256});
   rejection(run(&wrong_revision,Some(&m),None,None,2),WorkerRejection::QualificationMismatch);
   let ready=command(1,3,11,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:m.registration_revision,registration_record_sha256:lease.registration_record_sha256});
   let p=run(&ready,Some(&m),None,None,2);let ready_m=p.changed.unwrap();
   assert_eq!(ready_m.lifecycle,WorkerLifecycle::Ready);assert_eq!(ready_m.expires_at,m.expires_at);assert!(!p.registration_changed);assert!(p.retired.is_none());
   let mut refreshed=reg(1);refreshed.result_port=4810;
   let refresh=command(1,4,12,WorkerAction::Register{mode:RegisterMode::Refresh,expected:Some(m.fence.clone()),registration:refreshed,lease_millis:1000});
   let p=run(&refresh,Some(&ready_m),None,None,3);let changed=p.changed.unwrap();assert!(p.registration_changed);assert_eq!(changed.lifecycle,WorkerLifecycle::Registered);
   let stale_ready=command(1,5,13,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:m.registration_revision,registration_record_sha256:lease.registration_record_sha256});
   rejection(run(&stale_ready,Some(&changed),None,None,4),WorkerRejection::QualificationMismatch);
   let (_,static_now)=changed.split_records().unwrap();
   let ready=command(1,6,13,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:changed.registration_revision,registration_record_sha256:static_now.registration_record_sha256});
   let ready_m=run(&ready,Some(&changed),None,None,4).changed.unwrap();assert_eq!(ready_m.lifecycle,WorkerLifecycle::Ready);
   let drain=command(1,7,14,WorkerAction::BeginDrain{expected:m.fence.clone()});
   let p=run(&drain,Some(&ready_m),None,None,5);let drained=p.changed.unwrap();
   assert_eq!(drained.lifecycle,WorkerLifecycle::Draining);assert_eq!(drained.expires_at,ready_m.expires_at);assert!(!p.registration_changed);assert!(p.retired.is_none());
   let reopen=command(1,8,15,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:changed.registration_revision,registration_record_sha256:static_now.registration_record_sha256});
   rejection(run(&reopen,Some(&drained),None,None,6),WorkerRejection::InvalidTransition);
   let heartbeat=command(1,9,15,WorkerAction::Renew{expected:m.fence.clone(),lease_millis:20_000});
   let renewed=run(&heartbeat,Some(&drained),None,None,6).changed.unwrap();assert_eq!(renewed.lifecycle,WorkerLifecycle::Draining);
   let refresh=command(1,10,16,WorkerAction::Register{mode:RegisterMode::Refresh,expected:Some(m.fence),registration:reg(1),lease_millis:1000});
   assert_eq!(run(&refresh,Some(&renewed),None,None,7).changed.unwrap().lifecycle,WorkerLifecycle::Draining);
 }
 #[test] fn lifecycle_terminal_retains_fence_tombstone_and_exact_receipt_no_physical_claim(){
   let m=member();
   // Expired exact worker may report terminal membership, but no credential or
   // task ownership is created; the old lease deadline remains unchanged.
   let withdraw=command(1,2,21,WorkerAction::Unregister{expected:m.fence.clone()});
   let p=run(&withdraw,Some(&m),None,None,2);let terminal=p.changed.unwrap();let retired=p.retired.unwrap();
   assert_eq!(terminal.lifecycle,WorkerLifecycle::Retired);assert_eq!(terminal.fence,m.fence);assert_eq!(terminal.expires_at,m.expires_at);
   assert_eq!(retired.fence,m.fence);assert_eq!(retired.retired_revision,2);assert!(!p.registration_changed);
   let quota=p.new_worker_budget.unwrap();assert_eq!(quota.used_members,1);assert_eq!(quota.used_retired_identities,1);
   let replay=run(&withdraw,Some(&terminal),Some(&p.receipt),Some(&retired),3);assert_eq!(replay.receipt,p.receipt);assert!(replay.changed.is_none()&&!replay.persist_receipt);
   let stale=command(1,3,22,WorkerAction::BeginDrain{expected:m.fence.clone()});
   rejection(run(&stale,Some(&terminal),None,Some(&retired),3),WorkerRejection::Fenced);
   let absent=command(1,4,22,WorkerAction::Unregister{expected:m.fence});
   rejection(run(&absent,None,None,None,3),WorkerRejection::Absent);
 }
 #[test] fn lifecycle_command_roundtrip_stale_fence_full_quota_no_terminal_mutation(){
   use crate::command_model::TypedCommand;
   let m=member();let(_,lease)=m.split_records().unwrap();
   let actions=[WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:m.registration_revision,registration_record_sha256:lease.registration_record_sha256},
    WorkerAction::BeginDrain{expected:m.fence.clone()},WorkerAction::Unregister{expected:m.fence.clone()}];
   for (n,action) in actions.into_iter().enumerate(){
     let c=command(1,2+n as u8,11,action);let typed=TypedCommand::Worker(c);
     let bytes=typed.encode_payload(32768).unwrap();
     assert_eq!(TypedCommand::decode_payload(&bytes,FEATURE_WORKER_REGISTRY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::watch_model::FEATURE_WATCH_JOURNAL|crate::root_directory_model::FEATURE_ROOT_DIRECTORY,1,32768).unwrap(),typed);
   }
   let mut stale=m.fence.clone();stale.token+=1;
   let drain=command(1,5,11,WorkerAction::BeginDrain{expected:stale});
   rejection(run(&drain,Some(&m),None,None,2),WorkerRejection::Fenced);
   let expired=command(1,6,20,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision:m.registration_revision,registration_record_sha256:lease.registration_record_sha256});
   rejection(run(&expired,Some(&m),None,None,2),WorkerRejection::Fenced);
   let withdraw=command(1,7,11,WorkerAction::Unregister{expected:m.fence.clone()});
   let mut b=worker_budget(Some(&m),None);b.max_bytes=b.used_bytes;
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:Some(&m),receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&receipt_budget(),worker_budget:&b},&withdraw,2).unwrap();
   rejection(p,WorkerRejection::Capacity);
   let b=worker_budget(Some(&m),None);let mut rb=receipt_budget();rb.max_count=1;rb.used_count=1;rb.used_bytes=100;
   let p=plan_worker_mutation(WorkerInput{qualified_worker_pool_id:None,route:&route(),activation_version:1,clock_floor:t(1),current:Some(&m),receipt:None,prior_retired_identity:None,displaced_retired_identity:None,receipt_budget:&rb,worker_budget:&b},&withdraw,2).unwrap();
   assert_eq!(p.receipt.outcome,WorkerOutcome::NotAdmitted);assert!(!p.persist_receipt&&p.changed.is_none()&&p.retired.is_none());
 }

 #[test] fn read_registration_range_and_point_use_exact_same_canonical_key(){
   let scope=WORKER_REGISTRY_SCOPE;let id=id(1);let (start,end)=registration_range(9,scope).unwrap();
   let key=registration_key(9,scope,&id).unwrap();assert_eq!(registration_key_by_id(9,scope,&id.worker_id).unwrap(),key);
   assert!(start<key&&key<end);assert!(!(start<=lease_key(9,scope,&id).unwrap()&&lease_key(9,scope,&id).unwrap()<end));
   assert_eq!(lease_key_by_id(9,scope,&id.worker_id).unwrap(),lease_key(9,scope,&id).unwrap());
   assert!(registration_key_by_id(9,scope,"worker\0A").is_err());assert!(registration_range(9,b"other").is_err());
 }

}

impl std::fmt::Debug for WorkerRegistration {
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {
        f.debug_struct("WorkerRegistration").field("inventory_bytes",&self.capability_inventory.len()).finish_non_exhaustive()
    }
}
/// Static hard registration record, independently stored once per change.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct WorkerRegistrationRecord {
    pub qualified_worker_pool_id:Option<String>,
    pub fence:WorkerFence,
    pub revision:u64,
    pub registration:WorkerRegistration,
    pub registered_at:InstantValue,
}
impl WorkerRegistrationRecord {
    pub fn canonical_bytes(&self)->Result<Vec<u8>,CodecError>{
        if self.revision==0||self.registration.identity!=self.fence.identity||self.registered_at.nano%1000!=0{return Err(CodecError::Inconsistent)}
        self.registered_at.validate()?;
        let mut p=Vec::new();self.fence.append(&mut p)?;p.extend(self.revision.to_be_bytes());
        self.registered_at.append(&mut p);self.registration.append(&mut p)?;
        crate::root_directory_model::validate_qualified_worker_pool_id(self.qualified_worker_pool_id.as_deref())?;
        opt_text(&mut p,&self.qualified_worker_pool_id)?;Ok(p)
    }
    pub fn decode_canonical(bytes:&[u8])->Result<Self,CodecError>{
        if bytes.len()>MAX_WORKER_INTENT_BYTES{return Err(CodecError::Bounds)}
        let mut r=Cursor::new(bytes);let v=Self{fence:read_fence(&mut r)?,revision:r.u64()?,registered_at:InstantValue::read(&mut r)?,registration:read_registration(&mut r)?,qualified_worker_pool_id:read_optional_text(&mut r)?};
        r.finish()?;if v.canonical_bytes()?.as_slice()!=bytes{return Err(CodecError::NonCanonical)}Ok(v)
    }
}
/// Small renewed lease record. Its static registration exact digest and revision
/// prevent joining a lease to another membership snapshot during apply/restore.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct WorkerLeaseRecord{
    pub fence:WorkerFence,
    pub revision:u64,
    pub registration_revision:u64,
    pub registration_record_sha256:[u8;32],
    pub lifecycle:WorkerLifecycle,
    pub expires_at:InstantValue,
}
impl WorkerLeaseRecord{
    pub fn canonical_bytes(&self)->Result<Vec<u8>,CodecError>{
        if self.revision==0||self.registration_revision==0||self.registration_revision>self.revision||self.expires_at.nano%1000!=0{return Err(CodecError::Bounds)}
        self.expires_at.validate()?;
        let mut p=Vec::new();self.fence.append(&mut p)?;p.extend(self.revision.to_be_bytes());p.extend(self.registration_revision.to_be_bytes());
        p.extend(self.registration_record_sha256);p.push(self.lifecycle.tag());self.expires_at.append(&mut p);Ok(p)
    }
    pub fn decode_canonical(bytes:&[u8])->Result<Self,CodecError>{
        let mut r=Cursor::new(bytes);let v=Self{fence:read_fence(&mut r)?,revision:r.u64()?,registration_revision:r.u64()?,
            registration_record_sha256:r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?,lifecycle:WorkerLifecycle::read(&mut r)?,expires_at:InstantValue::read(&mut r)?};
        r.finish()?;if v.canonical_bytes()?.as_slice()!=bytes{return Err(CodecError::NonCanonical)}Ok(v)
    }
}
impl WorkerMember {
    pub fn split_records(&self)->Result<(WorkerRegistrationRecord,WorkerLeaseRecord),CodecError>{
        let registration=WorkerRegistrationRecord{qualified_worker_pool_id:self.qualified_worker_pool_id.clone(),fence:self.fence.clone(),revision:self.registration_revision,registration:self.registration.clone(),registered_at:self.registered_at};
        let lease=WorkerLeaseRecord{fence:self.fence.clone(),revision:self.revision,registration_revision:self.registration_revision,
            registration_record_sha256:Sha256::digest(registration.canonical_bytes()?).into(),lifecycle:self.lifecycle.clone(),expires_at:self.expires_at};
        lease.canonical_bytes()?;
        if self.registered_at>=self.expires_at{return Err(CodecError::Inconsistent)}Ok((registration,lease))
    }
    pub fn join_records(registration:WorkerRegistrationRecord,lease:WorkerLeaseRecord)->Result<Self,CodecError>{
        let actual:[u8;32]=Sha256::digest(registration.canonical_bytes()?).into();lease.canonical_bytes()?;
        if registration.fence!=lease.fence||registration.revision!=lease.registration_revision||actual!=lease.registration_record_sha256
            ||registration.registered_at>=lease.expires_at{return Err(CodecError::Inconsistent)}
        Ok(Self{qualified_worker_pool_id:registration.qualified_worker_pool_id,registration:registration.registration,fence:lease.fence,lifecycle:lease.lifecycle,registered_at:registration.registered_at,
            expires_at:lease.expires_at,revision:lease.revision,registration_revision:registration.revision})
    }
}

/// Exact committed worker-scope state policy and occupancy. Receipt count/bytes
/// belong solely to the existing shared ReceiptBudget, never this record.
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub struct WorkerRegistryBudget {
 pub max_lease_millis:i64,pub max_members:u64,pub max_retired_identities:u64,pub max_bytes:u64,
 pub used_members:u64,pub used_retired_identities:u64,pub used_bytes:u64,
}
impl WorkerRegistryBudget{
 pub fn validate(self)->Result<(),CodecError>{
  if self.max_lease_millis<=0||self.max_members==0||self.max_retired_identities==0||self.max_bytes==0
    ||self.used_members>self.max_members||self.used_retired_identities>self.max_retired_identities||self.used_bytes>self.max_bytes
    ||(self.used_members==0&&self.used_retired_identities==0)!=(self.used_bytes==0){return Err(CodecError::Bounds)}Ok(())
 }
 pub fn canonical_bytes(self)->Result<Vec<u8>,CodecError>{
  self.validate()?;let mut p=Vec::new();p.extend(self.max_lease_millis.to_be_bytes());
  for v in [self.max_members,self.max_retired_identities,self.max_bytes,self.used_members,self.used_retired_identities,self.used_bytes]{p.extend(v.to_be_bytes())}Ok(p)
 }
 pub fn decode_canonical(bytes:&[u8])->Result<Self,CodecError>{
  let mut r=Cursor::new(bytes);let v=Self{max_lease_millis:r.u64()? as i64,max_members:r.u64()?,max_retired_identities:r.u64()?,max_bytes:r.u64()?,used_members:r.u64()?,used_retired_identities:r.u64()?,used_bytes:r.u64()?};
  r.finish()?;v.validate()?;Ok(v)
 }
 fn admit(self,scope:&[u8],prior:Option<&WorkerMember>,next:&WorkerMember,retired:Option<&WorkerRetiredIdentity>)->Result<Option<Self>,CodecError>{
  self.validate()?;
  if prior.is_some()&&self.used_members==0{return Err(CodecError::Inconsistent)}
  let old=prior.map(|m|member_storage_bytes(scope,m)).transpose()?.unwrap_or(0);
  let mut total=self.used_bytes.checked_sub(old).ok_or(CodecError::Inconsistent)?;
  let mut count=self.used_members;let mut retired_count=self.used_retired_identities;
  if prior.is_none(){let Some(next)=count.checked_add(1)else{return Ok(None)};count=next}
  let Some(v)=total.checked_add(member_storage_bytes(scope,next)?)else{return Ok(None)};total=v;
  if let Some(r)=retired{
   let Some(n)=retired_count.checked_add(1)else{return Ok(None)};retired_count=n;
   let Some(n)=total.checked_add(retired_storage_bytes(scope,r)?)else{return Ok(None)};total=n;
  }
  if count>self.max_members||retired_count>self.max_retired_identities||total>self.max_bytes{return Ok(None)}
  Ok(Some(Self{used_members:count,used_retired_identities:retired_count,used_bytes:total,..self}))
 }
}
fn worker_key(g:u64,tag:u8,scope:&[u8],parts:&[&[u8]])->Result<Vec<u8>,CodecError>{
 require_worker_registry_scope(scope)?;let mut k=state_model::generation_prefix(g)?;k.extend([tag,1]);framed(&mut k,scope)?;
 for p in parts{framed(&mut k,p)?;}Ok(k)
}
pub fn registration_key(g:u64,scope:&[u8],identity:&WorkerIdentity)->Result<Vec<u8>,CodecError>{
 identity.validate()?;registration_key_by_id(g,scope,&identity.worker_id)
}
pub fn registration_key_by_id(g:u64,scope:&[u8],worker_id:&str)->Result<Vec<u8>,CodecError>{
 validate_worker_id(worker_id)?;worker_key(g,7,scope,&[worker_id.as_bytes()])
}
pub fn lease_key(g:u64,scope:&[u8],identity:&WorkerIdentity)->Result<Vec<u8>,CodecError>{
 identity.validate()?;lease_key_by_id(g,scope,&identity.worker_id)
}
pub fn lease_key_by_id(g:u64,scope:&[u8],worker_id:&str)->Result<Vec<u8>,CodecError>{
 validate_worker_id(worker_id)?;worker_key(g,8,scope,&[worker_id.as_bytes()])
}
/// Exact canonical registration key interval, not a separate logical index.
/// Ordering is the existing generation/scope/length-framed key bytes.
pub fn registration_range(g:u64,scope:&[u8])->Result<(Vec<u8>,Vec<u8>),CodecError>{
 let start=worker_key(g,7,scope,&[])?;
 let mut end=start.clone();let i=end.iter().rposition(|b|*b!=u8::MAX).ok_or(CodecError::Bounds)?;
 end[i]+=1;end.truncate(i+1);Ok((start,end))
}
pub fn retired_identity_key(g:u64,scope:&[u8],identity:&WorkerIdentity)->Result<Vec<u8>,CodecError>{
 identity.validate()?;worker_key(g,9,scope,&[identity.worker_id.as_bytes(),identity.admission_domain_id.as_bytes(),identity.incarnation_id.as_bytes()])
}
pub fn worker_budget_key(g:u64,scope:&[u8])->Result<Vec<u8>,CodecError>{worker_key(g,10,scope,&[])}
pub fn actual_record_bytes(key:&[u8],value:&[u8])->Result<u64,CodecError>{
 u64::try_from(key.len().checked_add(value.len()).ok_or(CodecError::Bounds)?).map_err(|_|CodecError::Bounds)
}
fn member_storage_bytes(scope:&[u8],m:&WorkerMember)->Result<u64,CodecError>{
 let (s,l)=m.split_records()?;
 let a=actual_record_bytes(&registration_key(1,scope,&m.fence.identity)?,&s.encode()?)?;
 let b=actual_record_bytes(&lease_key(1,scope,&m.fence.identity)?,&l.encode()?)?;
 a.checked_add(b).ok_or(CodecError::Bounds)
}
fn retired_storage_bytes(scope:&[u8],v:&WorkerRetiredIdentity)->Result<u64,CodecError>{
 actual_record_bytes(&retired_identity_key(1,scope,&v.fence.identity)?,&v.encode()?)
}
fn admit_plan(input:WorkerInput<'_>,cmd:&WorkerCommand,mut plan:WorkerPlan)->Result<WorkerPlan,CodecError>{
 let raw=plan.receipt.encode(input.receipt_budget.max_receipt_payload as usize)?;
 let bytes=actual_record_bytes(&state_model::receipt_key(1,&cmd.intent.scope_id,&plan.receipt.operation_id)?,&raw)?;
 match input.receipt_budget.admit_encoded_bytes(bytes)?{
  Some(budget)=>{plan.new_receipt_budget=Some(budget);Ok(plan)},
  None=>Ok(WorkerPlan{changed:None,retired:None,registration_changed:false,persist_receipt:false,new_clock_floor:Some(cmd.observed_at),
   new_receipt_budget:None,new_worker_budget:None,receipt:WorkerReceipt{outcome:WorkerOutcome::NotAdmitted,..plan.receipt}})
 }
}

pub const MAX_WORKER_STATIC_PAYLOAD:usize=MAX_METADATA+MAX_INVENTORY+32_768;
pub const MAX_WORKER_SMALL_PAYLOAD:usize=8192;
pub const fn max_worker_key_bytes()->usize{9+2+2+128+2+128*4+2+36+2+36}
fn decode_envelope(kind:Kind,bytes:&[u8],max:usize)->Result<(u64,&[u8]),CodecError>{
 let(rev,features,p)=decode(kind,bytes,FEATURE_WORKER_REGISTRY,max)?;
 if features!=FEATURE_WORKER_REGISTRY||rev==0{return Err(CodecError::Feature)}Ok((rev,p))
}
impl WorkerRegistrationRecord{
 pub fn encode(&self)->Result<Vec<u8>,CodecError>{
  encode(Kind::WorkerRegistration,self.revision,FEATURE_WORKER_REGISTRY,&self.canonical_bytes()?,MAX_WORKER_STATIC_PAYLOAD)
 }
 pub fn decode(bytes:&[u8])->Result<Self,CodecError>{
  let(rev,p)=decode_envelope(Kind::WorkerRegistration,bytes,MAX_WORKER_STATIC_PAYLOAD)?;
  let v=Self::decode_canonical(p)?;if v.revision!=rev{return Err(CodecError::Inconsistent)}Ok(v)
 }
}
impl WorkerLeaseRecord{
 pub fn encode(&self)->Result<Vec<u8>,CodecError>{
  encode(Kind::WorkerLease,self.revision,FEATURE_WORKER_REGISTRY,&self.canonical_bytes()?,MAX_WORKER_SMALL_PAYLOAD)
 }
 pub fn decode(bytes:&[u8])->Result<Self,CodecError>{
  let(rev,p)=decode_envelope(Kind::WorkerLease,bytes,MAX_WORKER_SMALL_PAYLOAD)?;
  let v=Self::decode_canonical(p)?;if v.revision!=rev{return Err(CodecError::Inconsistent)}Ok(v)
 }
}
impl WorkerRetiredIdentity{
 pub fn encode(&self)->Result<Vec<u8>,CodecError>{
  encode(Kind::WorkerRetiredIdentity,self.retired_revision,FEATURE_WORKER_REGISTRY,&self.canonical_bytes()?,MAX_WORKER_SMALL_PAYLOAD)
 }
 pub fn decode(bytes:&[u8])->Result<Self,CodecError>{
  let(rev,p)=decode_envelope(Kind::WorkerRetiredIdentity,bytes,MAX_WORKER_SMALL_PAYLOAD)?;
  let v=Self::decode_canonical(p)?;if v.retired_revision!=rev{return Err(CodecError::Inconsistent)}Ok(v)
 }
}
impl WorkerReceipt{
 pub fn stale_route(command:&WorkerCommand,revision:u64)->Result<Self,CodecError>{
  command.validate()?;
  if revision==0{return Err(CodecError::Bounds)}
  Ok(Self{identity:command.intent.identity.clone(),operation_id:command.intent.operation_id.clone(),intent_sha256:command.intent_sha256,
   absolute_deadline:command.intent.absolute_deadline,applied_revision:revision,outcome:WorkerOutcome::Rejected(WorkerRejection::StaleRoute)})
 }
 pub fn encode(&self,max:usize)->Result<Vec<u8>,CodecError>{
  encode(Kind::WorkerReceipt,self.applied_revision,FEATURE_WORKER_REGISTRY,&self.canonical_bytes(max)?,max)
 }
 pub fn decode(bytes:&[u8],max:usize)->Result<Self,CodecError>{
  let(rev,p)=decode_envelope(Kind::WorkerReceipt,bytes,max)?;
  let v=Self::decode_canonical(p,max)?;if v.applied_revision!=rev{return Err(CodecError::Inconsistent)}Ok(v)
 }
}
impl WorkerRegistryBudget{
 pub fn encode(&self,revision:u64)->Result<Vec<u8>,CodecError>{
  if revision==0&&(self.used_members!=0||self.used_retired_identities!=0||self.used_bytes!=0){return Err(CodecError::Bounds)}
  encode(Kind::WorkerRegistryBudget,revision,FEATURE_WORKER_REGISTRY,&self.canonical_bytes()?,56)
 }
 pub fn decode(bytes:&[u8])->Result<(u64,Self),CodecError>{
  let(rev,features,p)=decode(Kind::WorkerRegistryBudget,bytes,FEATURE_WORKER_REGISTRY,56)?;
  if features!=FEATURE_WORKER_REGISTRY{return Err(CodecError::Feature)}
  let v=Self::decode_canonical(p)?;
  if rev==0&&(v.used_members!=0||v.used_retired_identities!=0||v.used_bytes!=0){return Err(CodecError::Bounds)}
  Ok((rev,v))
 }
}

#[derive(Debug)]
pub enum WorkerRelativeValue {
 Registration(WorkerRegistrationRecord),
 Lease(WorkerLeaseRecord),
 Retired(WorkerRetiredIdentity),
 Budget(WorkerRegistryBudget),
}
#[derive(Debug)]
pub struct WorkerRelativeRecord {
 pub scope_id:Vec<u8>,pub revision:u64,pub value:WorkerRelativeValue,pub storage_bytes:u64,
}
/// Validate one canonical worker record from the selected generation-relative
/// snapshot. Family is part of its ownership: static/lease/policy in State,
/// retired identity in Auxiliary. Receipt remains the shared exact receipt key.
pub fn validate_worker_relative_record(auxiliary:bool,key:&[u8],value:&[u8])->Result<WorkerRelativeRecord,CodecError>{
 let mut c=Cursor::new(key);let kind=c.u8()?;if c.u8()?!=1{return Err(CodecError::NonCanonical)}
 let scope_id=read_frame(&mut c,128)?;require_worker_registry_scope(&scope_id)?;
 let (canonical,revision,value_type)=match (kind,auxiliary){
  (7,false)=>{let id=read_text(&mut c)?;let v=WorkerRegistrationRecord::decode(value)?;
      if id!=v.fence.identity.worker_id{return Err(CodecError::Inconsistent)}
      (registration_key(1,&scope_id,&v.fence.identity)?,v.revision,WorkerRelativeValue::Registration(v))},
  (8,false)=>{let id=read_text(&mut c)?;let v=WorkerLeaseRecord::decode(value)?;
      if id!=v.fence.identity.worker_id{return Err(CodecError::Inconsistent)}
      (lease_key(1,&scope_id,&v.fence.identity)?,v.revision,WorkerRelativeValue::Lease(v))},
  (9,true)=>{let id=read_identity(&mut c)?;let v=WorkerRetiredIdentity::decode(value)?;
      if id!=v.fence.identity{return Err(CodecError::Inconsistent)}
      (retired_identity_key(1,&scope_id,&id)?,v.retired_revision,WorkerRelativeValue::Retired(v))},
  (10,false)=>{let(rev,v)=WorkerRegistryBudget::decode(value)?;
      (worker_budget_key(1,&scope_id)?,rev,WorkerRelativeValue::Budget(v))},
  _=>return Err(CodecError::Kind)
 };
 c.finish()?;
 if canonical.strip_prefix(state_model::generation_prefix(1)?.as_slice()).ok_or(CodecError::Inconsistent)?!=key{return Err(CodecError::NonCanonical)}
 let storage_bytes=actual_record_bytes(&canonical,value)?;
 Ok(WorkerRelativeRecord{scope_id,revision,value:value_type,storage_bytes})
}
