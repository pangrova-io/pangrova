//! Exact active-generation original execution owner closure, no independent
//! state or cache. Invoked from the one snapshot/reopen selected scanner.
use std::io;
use meta_storage::{Family,ReadView,StateFamily,ScanStart};
use meta_protocol::{root_directory_model::EXECUTION_OWNER_SCOPE,execution_owner_model::{self as model,ExecutionRelativeValue,ExecutionOwnerBudget,ExecutionTokenHighwater,ExecutionProtection,ExecutionExpiryIndex,ExecutionReadWindow,ExecutionReadWindowIndex,WindowProof},state_model::{self,AnchorState,OwnerIndex,ValidatedRelativeRecord,RelativeValue},snapshot_model::SnapshotManifest,task_window_model::{task_window_root_key,task_window_slot_key,task_window_slots_range,TaskWindowRelativeValue,TaskWindowRoot,TaskWindowSlot,TaskWindowState}};
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn need(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{view.read(family,key).map_err(err)?.ok_or_else(||err("execution snapshot missing exact referenced primary/index"))}
fn prior(rev:u64,manifest:&SnapshotManifest)->io::Result<()>{if rev==0||manifest.last_applied.is_none_or(|a|rev>a.index){return Err(err("execution snapshot row outside exact selected applied progress"))}Ok(())}
fn primary(view:&ReadView<'_>,g:u64,manifest:&SnapshotManifest,id:&str)->io::Result<(u64,AnchorState)>{
 let(raw,)= (need(view,Family::State,&state_model::authoritative_anchor_key(g,id).map_err(err)?)?,);let(r,a)=AnchorState::decode(&raw).map_err(err)?;prior(r,manifest)?;if a.anchor.execution_id!=id{return Err(err("execution selected anchor identity mismatch"))}
 let key=state_model::authoritative_owner_index_key(g,&a.anchor.owner_id,&a.anchor.owner_incarnation,id).map_err(err)?;let(ir,index)=OwnerIndex::decode(&need(view,Family::Auxiliary,&key)?).map_err(err)?;prior(ir,manifest)?;
 if ir!=r||index.token!=a.anchor.fencing_token||index.version!=a.version{return Err(err("execution selected primary/reverse revision and owner fence mismatch"))}
 let(tr,token)=ExecutionTokenHighwater::decode(&need(view,Family::State,&model::token_key(g).map_err(err)?)?).map_err(err)?;prior(tr,manifest)?;token.require_issued(a.anchor.fencing_token).map_err(err)?;Ok((r,a))
}
fn protection(view:&ReadView<'_>,g:u64,manifest:&SnapshotManifest,id:&str)->io::Result<(u64,ExecutionProtection)>{let(r,p)=ExecutionProtection::decode(&need(view,Family::State,&model::protection_key(g,id).map_err(err)?)?).map_err(err)?;prior(r,manifest)?;if p.execution_id!=id{return Err(err("execution protection identity mismatch"))}Ok((r,p))}
fn window(view:&ReadView<'_>,g:u64,manifest:&SnapshotManifest,read_id:[u8;16])->io::Result<(u64,ExecutionReadWindow,ExecutionReadWindowIndex)>{
 let(r,w)=ExecutionReadWindow::decode(&need(view,Family::State,&model::read_window_key(g,read_id).map_err(err)?)?).map_err(err)?;prior(r,manifest)?;if w.read_id!=read_id{return Err(err("execution window selected primary identity mismatch"))}
 let(ir,i)=ExecutionReadWindowIndex::decode(&need(view,Family::Auxiliary,&model::window_index_key(g,&w.execution_id,read_id).map_err(err)?)?).map_err(err)?;if r!=ir{return Err(err("execution window selected primary/reverse revision mismatch"))}i.require(&w,r).map_err(err)?;Ok((r,w,i))
}
fn task_window_slots(view:&ReadView<'_>,g:u64,manifest:&SnapshotManifest,identity:&meta_protocol::task_window_model::TaskWindowIdentity,scan_records:usize,scan_bytes:usize)->io::Result<Vec<TaskWindowSlot>>{
 let(lo,hi)=task_window_slots_range(g,identity).map_err(err)?;let mut cursor=view.state_cursor(StateFamily::State,ScanStart::Inclusive(&lo),Some(&hi)).map_err(err)?;let mut slots=Vec::new();
 loop{let page=cursor.next_page(scan_records,scan_bytes).map_err(err)?;if page.records.is_empty()&&page.has_more{return Err(err("task window snapshot slot scan made no progress"))}
  for row in page.records{let(r,slot)=TaskWindowSlot::decode(&row.value).map_err(err)?;prior(r,manifest)?;if slot.identity!=*identity||task_window_slot_key(g,identity,slot.slot_index).map_err(err)?!=row.key{return Err(err("task window snapshot slot key/identity mismatch"))}slots.push(slot);}
  if !page.has_more{break}
 }
 slots.sort_by_key(|slot|slot.slot_index);if slots.windows(2).any(|w|w[0].slot_index>=w[1].slot_index){return Err(err("task window snapshot duplicate slot index"))}Ok(slots)
}
fn verify_protection(view:&ReadView<'_>,g:u64,manifest:&SnapshotManifest,p:&ExecutionProtection,budget:ExecutionOwnerBudget,scan_records:usize,scan_bytes:usize)->io::Result<()>{
 let(lo,hi)=model::window_index_range(g,&p.execution_id).map_err(err)?;let mut cursor=view.state_cursor(StateFamily::Auxiliary,ScanStart::Inclusive(&lo),Some(&hi)).map_err(err)?;let mut rows=Vec::new();
 loop{let page=cursor.next_page(scan_records,scan_bytes).map_err(err)?;if page.records.is_empty()&&page.has_more{return Err(err("execution protection closure cursor no progress"))}for row in page.records{
  if rows.len()>=budget.max_windows_per_execution as usize{return Err(err("execution protection closure exceeds committed window bound"))}
  let(r,i)=ExecutionReadWindowIndex::decode(&row.value).map_err(err)?;prior(r,manifest)?;if i.window.execution_id!=p.execution_id||model::window_index_key(g,&p.execution_id,i.window.read_id).map_err(err)?!=row.key{return Err(err("execution protection window reverse key mismatch"))}
  let exact=window(view,g,manifest,i.window.read_id)?;if exact.0!=r||exact.2!=i{return Err(err("execution protection reverse value mismatch"))}rows.push(exact);
 }if !page.has_more{break}}
 WindowProof::verify(&p.execution_id,Some(p),&rows,budget.max_windows_per_execution).map_err(err)?;Ok(())
}
#[derive(Default)]
pub(super) struct ExecutionAccounting{budget:Option<ExecutionOwnerBudget>,anchors:u64,owners:u64,protections:u64,windows:u64,window_indexes:u64,expiries:u64,expected_expiries:u64,task_windows:u64,task_window_slots:u64,task_window_credits:u64,task_window_rows:u64,bytes:u64}
impl ExecutionAccounting{
 pub(super) fn load(view:&ReadView<'_>,g:u64)->io::Result<Self>{let raw=view.read(Family::State,&model::budget_key(g).map_err(err)?).map_err(err)?;Ok(Self{budget:raw.map(|r|ExecutionOwnerBudget::decode(&r).map(|v|v.1)).transpose().map_err(err)?,..Self::default()})}
 #[allow(clippy::too_many_arguments)]
 pub(super) fn record(&mut self,view:&ReadView<'_>,g:u64,manifest:&SnapshotManifest,record:&ValidatedRelativeRecord,key_bytes:usize,value_bytes:usize,scan_records:usize,scan_bytes:usize)->io::Result<()>{
  if record.scope_id!=EXECUTION_OWNER_SCOPE{return Ok(())}
  let budget=self.budget.ok_or_else(||err("execution scope missing exact committed domain budget"))?;
  let count=match &record.value{
   RelativeValue::Anchor(a)=>{let(ar,actual)=primary(view,g,manifest,&a.anchor.execution_id)?;if ar!=record.revision||&actual!=a{return Err(err("execution snapshot anchor scan mismatch"))}
    let(pr,p)=protection(view,g,manifest,&a.anchor.execution_id)?;let expected=ExecutionExpiryIndex::for_selected(a,ar,&p,pr).map_err(err)?;
    let key=model::expiry_key(g,a.anchor.expires_at,&a.anchor.execution_id).map_err(err)?;let actual=view.read(Family::Auxiliary,&key).map_err(err)?;
    match(expected,actual){(None,None)=>(),(Some(index),Some(raw)) if index.encode().map_err(err)?==raw=>{self.expected_expiries=self.expected_expiries.checked_add(1).ok_or_else(||err("execution expiry count overflow"))?},_=>return Err(err("execution snapshot eligibility bijection missing or ineligible index"))}
    Some(&mut self.anchors)
   }
   RelativeValue::OwnerIndex{owner_id,owner_incarnation,execution_id,index}=>{let(ar,a)=primary(view,g,manifest,execution_id)?;if ar!=record.revision||&a.anchor.owner_id!=owner_id||&a.anchor.owner_incarnation!=owner_incarnation||index.token!=a.anchor.fencing_token||index.version!=a.version{return Err(err("execution snapshot owner reverse scan mismatch"))}Some(&mut self.owners)}
   RelativeValue::ExecutionOwner(row)=>match &row.value{
    ExecutionRelativeValue::Budget(v)=>{if v!=&budget{return Err(err("execution scan budget selected mismatch"))}None},
    ExecutionRelativeValue::Protection(p)=>{verify_protection(view,g,manifest,p,budget,scan_records,scan_bytes)?;Some(&mut self.protections)}
    ExecutionRelativeValue::Window(w)=>{let(r,actual,_)=window(view,g,manifest,w.read_id)?;if r!=record.revision||&actual!=w{return Err(err("execution snapshot window primary scan mismatch"))}protection(view,g,manifest,&w.execution_id)?;Some(&mut self.windows)}
    ExecutionRelativeValue::WindowIndex(i)=>{let(r,_,actual)=window(view,g,manifest,i.window.read_id)?;if r!=record.revision||&actual!=i{return Err(err("execution snapshot window reverse scan mismatch"))}Some(&mut self.window_indexes)}
    ExecutionRelativeValue::ExpiryIndex(i)=>{let(ar,a)=primary(view,g,manifest,&i.execution_id)?;let(pr,p)=protection(view,g,manifest,&i.execution_id)?;i.require(&a,ar,&p,pr).map_err(err)?;if i.revision()!=record.revision{return Err(err("execution expiry scan revision mismatch"))}Some(&mut self.expiries)}
    ExecutionRelativeValue::Token(_)=>return Err(err("execution token is sole root-scope global record")),
   },
   RelativeValue::TaskWindow(relative)=>match &relative.value{
    TaskWindowRelativeValue::Root(root)=>{
     let slots=task_window_slots(view,g,manifest,&root.identity,scan_records,scan_bytes)?;
     root.validate_with_slots(&slots).map_err(err)?;
     if root.opened_revision>record.revision{return Err(err("task window snapshot root opened revision exceeds envelope"))}
     if root.state!=TaskWindowState::Open&&root.confirmed_frontier!=root.roster.expected_slots&&root.state==TaskWindowState::Complete{return Err(err("task window snapshot complete frontier mismatch"))}
     if !root.released{
      self.task_windows=self.task_windows.checked_add(1).ok_or_else(||err("task window snapshot window count overflow"))?;
      self.task_window_slots=self.task_window_slots.checked_add(u64::from(root.quota.slot_count)).ok_or_else(||err("task window snapshot slot capacity overflow"))?;
      self.task_window_credits=self.task_window_credits.checked_add(root.quota.reserved_credits).ok_or_else(||err("task window snapshot credit capacity overflow"))?;
      if self.task_windows>budget.max_task_windows||self.task_window_slots>budget.max_task_window_slots||self.task_window_credits>budget.max_task_window_credits{return Err(err("task window snapshot exceeds committed execution budget"))}
     }
     Some(&mut self.task_window_rows)
    }
    TaskWindowRelativeValue::Slot{identity,slot_index,slot}=>{
     let raw=need(view,Family::State,&task_window_root_key(g,identity).map_err(err)?)?;
     let(root_revision,root)=TaskWindowRoot::decode(&raw).map_err(err)?;prior(root_revision,manifest)?;
     if root.identity!=*identity||slot.identity!=*identity||slot.slot_index!=*slot_index||*slot_index>=root.roster.expected_slots||root.validate_with_slots(&task_window_slots(view,g,manifest,identity,scan_records,scan_bytes)?).is_err(){return Err(err("task window snapshot slot/root closure mismatch"))}
     Some(&mut self.task_window_rows)
    }
   },
   RelativeValue::Receipt(state_model::OperationReceipt::ExecutionOwner(r))=>{let(_,token)=ExecutionTokenHighwater::decode(&need(view,Family::State,&model::token_key(g).map_err(err)?)?).map_err(err)?;r.require_issued(token).map_err(err)?;None},
   _=>None,
  };
  if let Some(count)=count{*count=count.checked_add(1).ok_or_else(||err("execution domain count overflow"))?;self.bytes=self.bytes.checked_add(u64::try_from(key_bytes.checked_add(value_bytes).ok_or_else(||err("execution domain row bytes overflow"))?).map_err(err)?).ok_or_else(||err("execution domain occupied bytes overflow"))?;if self.bytes>budget.max_bytes{return Err(err("execution domain exceeds committed bytes"))}}
  Ok(())
 }
 pub(super) fn finish(self)->io::Result<Option<ExecutionOwnerBudget>>{if let Some(b)=self.budget{if self.anchors!=b.anchors||self.owners!=b.anchors||self.protections!=b.protections||self.windows!=b.windows||self.window_indexes!=b.windows||self.expiries!=self.expected_expiries||self.task_windows!=b.task_windows||self.task_window_slots!=b.task_window_slots||self.task_window_credits!=b.task_window_credits||self.bytes!=b.bytes{return Err(err("execution domain exact committed occupancy or index bijection mismatch"))}}else if self.bytes!=0{return Err(err("unprovisioned execution occupancy"))}Ok(self.budget)}
}
