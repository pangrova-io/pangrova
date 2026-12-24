//! Independent application oracle for actual OpenRaft ApplicationSuite.
//! Exact initial typed fixture must be installed through ordinary verified
//! snapshot selection by the real state-machine owner. No raw DB seed.
use crate::codec::MetaConfig;
use meta_protocol::{
    command_model::{AnchorReceipt,InstantValue,RenewOwnedCommand,RenewOwnedIntent,MetaScopeRoute,TypedCommand,TypedResponse,RenewalRejection},
    state_model::{self,AnchorState,OwnerIndex,PersistedRenewalReceipt,ReceiptBudget},
    snapshot_model::{SnapshotFamily,SnapshotLimits,SnapshotManifest,SnapshotWriter},
    storage_model::{CodecError,PersistedLogId,PersistedMembership,PersistedStoredMembership},
};
use openraft::{entry::RaftEntry,impls::{leader_id_adv::LeaderId,BasicNode,Membership},type_config::alias::EntryOf,LogId};
use std::{collections::{BTreeMap,BTreeSet},io};

pub type LogicalRecord=(SnapshotFamily,Vec<u8>,Vec<u8>);
pub type LogicalState=Vec<LogicalRecord>;
const GENERATION:u64=1; // only to form the canonical generation-relative test keys
const LEASE:i64=5_000;
const RECEIPT_LIMIT:usize=32_768;
fn t(s:i64)->InstantValue{InstantValue{epoch_second:s,nano:0}}
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn relative(key:Vec<u8>)->io::Result<Vec<u8>>{
    let prefix=state_model::generation_prefix(GENERATION).map_err(err)?;
    Ok(key.strip_prefix(prefix.as_slice()).ok_or_else(||err("unexpected physical generation key"))?.to_vec())
}
fn record(f:SnapshotFamily,k:Result<Vec<u8>,CodecError>,v:Result<Vec<u8>,CodecError>)->io::Result<LogicalRecord>{
    Ok((f,relative(k.map_err(err)?)?,v.map_err(err)?))
}
fn id(index:u64)->LogId<LeaderId<u64,u64>>{LogId::new(LeaderId{term:1,node_id:1},index)}

pub struct RenewalCase { route:MetaScopeRoute, initial:AnchorState, first:RenewOwnedCommand, conflict:RenewOwnedCommand,second:RenewOwnedCommand, over_budget:RenewOwnedCommand }
impl RenewalCase {
    pub fn new(cluster:&[u8],group:&[u8])->Self {
        let route=MetaScopeRoute{cluster_incarnation:cluster.to_vec(),group_id:group.to_vec(),scope_id:b"owner-atomic-scope".to_vec(),owner_epoch:7,directory_revision:9,authority_epoch:11};
        let initial=AnchorState {anchor:AnchorReceipt{
            execution_id:"execution-a".into(),owner_id:"coordinator-a".into(),owner_incarnation:"incarnation-a".into(),fencing_token:42,acquired_at:t(1000),expires_at:t(1011)
        },version:1,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None};
        let command=|operation:&[u8],lease,observed| {
            let intent=RenewOwnedIntent{scope_id:route.scope_id.clone(),operation_id:operation.to_vec(),
                owner_id:initial.anchor.owner_id.clone(),owner_incarnation:initial.anchor.owner_incarnation.clone(),
                lease_millis:lease,absolute_deadline:t(2000)};
            RenewOwnedCommand{archive_evidence:Some(crate::state_machine::archive_fixture::evidence(&route,t(1000),&ReceiptBudget{max_roster_anchors:16,max_receipt_payload:RECEIPT_LIMIT as u32,max_count:2,max_bytes:1024*1024,used_count:0,used_bytes:0})),intent_sha256:intent.digest().unwrap(),route:route.clone(),intent,observed_at:t(observed),activation_version:1}
        };
        let first=command(b"op-a",LEASE,1010);
        let conflict=command(b"op-a",LEASE+1000,1011);
        let second=command(b"op-b",LEASE,1012);
        let over_budget=command(b"op-c",LEASE,1013);
        Self{route,initial,first,conflict,second,over_budget}
    }
    pub fn entries(&self)->Vec<EntryOf<MetaConfig>>{
        let membership=Membership::new(vec![BTreeSet::from([1,2,3])],
            BTreeMap::from([(1,BasicNode{addr:"node1:8000".into()}),(2,BasicNode{addr:"node2:8000".into()}),(3,BasicNode{addr:"node3:8000".into()})])).unwrap();
        let entry=|i,c|EntryOf::<MetaConfig>::new_normal(id(i),TypedCommand::RenewOwned(c));
        vec![EntryOf::<MetaConfig>::new_membership(id(1),membership),
            entry(2,self.first.clone()),entry(3,self.first.clone()),
            entry(4,self.conflict.clone()),entry(5,self.second.clone()),entry(6,self.over_budget.clone())]
    }
    fn expected_anchor(&self,version:i64,expires:i64)->AnchorState{
        let mut result=self.initial.clone();result.version=version;result.anchor.expires_at=t(expires);result
    }
    fn response(&self,cmd:&RenewOwnedCommand,revision:u64,anchor:AnchorReceipt)->TypedResponse{
        TypedResponse::RenewOwned{operation_id:cmd.intent.operation_id.clone(),intent_sha256:cmd.intent_sha256,
            applied_revision:revision,anchors:vec![anchor]}
    }
    pub fn expected_responses(&self)->Vec<TypedResponse>{
        // Independent exact arithmetic and expected state; do not invoke
        // plan_renew_owned or derive expected fields from actual apply.
        let r1=self.response(&self.first,2,self.expected_anchor(2,1015).anchor);
        let r2=self.response(&self.second,5,self.expected_anchor(3,1017).anchor);
        vec![TypedResponse::ControlApplied{applied_revision:1},r1.clone(),r1,
            TypedResponse::Rejected{operation_id:self.conflict.intent.operation_id.clone(),intent_sha256:self.conflict.intent_sha256,
                applied_revision:4,reason:RenewalRejection::Conflict},r2,
            TypedResponse::NotAdmitted{operation_id:self.over_budget.intent.operation_id.clone(),
                intent_sha256:self.over_budget.intent_sha256,applied_revision:6}]
    }
    fn budget(&self)->ReceiptBudget {
        ReceiptBudget{max_roster_anchors:16,max_receipt_payload:RECEIPT_LIMIT as u32,
            max_count:2,max_bytes:1024*1024,used_count:0,used_bytes:0}
    }
    fn records(&self,anchor:&AnchorState,anchor_revision:u64,clock:InstantValue,clock_revision:u64,
        budget:ReceiptBudget,budget_revision:u64,receipts:&[(Vec<u8>,PersistedRenewalReceipt)])->io::Result<LogicalState>{
        let s=&self.route.scope_id;let a=&anchor.anchor;
        let mut cells=vec![
            record(SnapshotFamily::State,state_model::route_key(GENERATION,s),state_model::encode_route(&self.route,1,0))?,
            record(SnapshotFamily::State,state_model::anchor_key(GENERATION,s,&a.execution_id),anchor.encode(anchor_revision))?,
            record(SnapshotFamily::Auxiliary,state_model::owner_index_key(GENERATION,s,&a.owner_id,&a.owner_incarnation,&a.execution_id),
                OwnerIndex{token:a.fencing_token,version:anchor.version}.encode(anchor_revision))?,
            record(SnapshotFamily::State,state_model::clock_key(GENERATION,s),state_model::encode_clock(clock,clock_revision))?,
            record(SnapshotFamily::State,state_model::receipt_budget_key(GENERATION,s),budget.encode(budget_revision))?,
        ];
        for(f,key,value) in crate::state_machine::archive_fixture::records(&self.route,t(1000),&self.budget(),0){cells.push((f,relative(key)?,value));}
        for (op,receipt) in receipts {
            cells.push(record(SnapshotFamily::Auxiliary,state_model::receipt_key(GENERATION,s,op),state_model::encode_receipt(receipt,RECEIPT_LIMIT))?);
        }
        cells.sort_by(|a,b|(a.0,&a.1).cmp(&(b.0,&b.1)));
        Ok(cells)
    }
    pub fn expected_state(&self)->io::Result<LogicalState>{
        let responses=self.expected_responses();
        let a=PersistedRenewalReceipt{response:responses[1].clone(),absolute_deadline:self.first.intent.absolute_deadline};
        let b=PersistedRenewalReceipt{response:responses[4].clone(),absolute_deadline:self.second.intent.absolute_deadline};
        // Independent count and sum of the exact canonical retained key/value
        // bytes: do not call ReceiptBudget::admit or the renewal planner.
        let bytes=state_model::receipt_storage_bytes(&self.route.scope_id,&a,RECEIPT_LIMIT).map_err(err)?
            .checked_add(state_model::receipt_storage_bytes(&self.route.scope_id,&b,RECEIPT_LIMIT).map_err(err)?)
            .ok_or_else(||err("expected receipt occupancy overflow"))?;
        let budget=ReceiptBudget{used_count:2,used_bytes:bytes,..self.budget()};
        // NotAdmitted has no accepted state/receipt/budget effect, but the
        // sole deterministic time floor advances as specified by the model.
        self.records(&self.expected_anchor(3,1017),5,t(1013),6,budget,5,
            &[(b"op-a".to_vec(),a),(b"op-b".to_vec(),b)])
    }
    pub fn seed_records(&self)->io::Result<LogicalState>{self.records(&self.initial,0,t(1000),0,self.budget(),0,&[])}
    /// Real canonical snapshot stream with complete typed starting state,
    /// last-applied v0 and default membership. This is test-only fixture
    /// input; actual installation uses ordinary state-machine install_snapshot.
    pub fn seed_snapshot(&self,limits:SnapshotLimits)->io::Result<(SnapshotManifest,Vec<u8>)>{
        let records=self.seed_records()?;
        let mut writer=SnapshotWriter::new(Vec::new(),limits);
        let mut validate=|family,key:&[u8],value:&[u8]|{
            state_model::validate_relative_record(family==SnapshotFamily::Auxiliary,key,value,RECEIPT_LIMIT,16).map(|r|r.required_features)
        };
        for (family,key,value) in records {writer.push(family,&key,&value,&mut validate)?;}
        let (bytes,content)=writer.finish()?;
        let manifest=SnapshotManifest{cluster_incarnation:self.route.cluster_incarnation.clone(),group_id:self.route.group_id.clone(),
            last_applied:Some(PersistedLogId{term:0,node_id:0,index:0}),
            membership:PersistedStoredMembership{log_id:None,membership:PersistedMembership{configs:vec![],nodes:vec![]}},content};
        manifest.encode(limits).map_err(err)?;
        Ok((manifest,bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{storage_model::MembershipLimits,command_model::FEATURE_RENEW_OWNED};
    #[test]
    fn actual_canonical_seed_and_independent_application_workload_oracle() {
        let case=RenewalCase::new(b"fixture-cluster",b"fixture-group");
        let limits=SnapshotLimits{membership:MembershipLimits{max_configs:4,max_voters_per_config:8,max_nodes:8,max_endpoint_bytes:256,max_payload_bytes:4096},
            supported_features:FEATURE_RENEW_OWNED|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE|meta_protocol::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT,max_manifest_bytes:65536,max_records:32,max_stream_bytes:1024*1024,max_key_bytes:2048,max_value_bytes:131072};
        let (manifest,bytes)=case.seed_snapshot(limits).unwrap();
        assert_eq!(manifest.content.records,9);
        let mut restored=Vec::new();
        meta_protocol::snapshot_model::read_snapshot(bytes.as_slice(),&manifest,b"fixture-cluster",b"fixture-group",limits,
            |family,key,value| state_model::validate_relative_record(family==SnapshotFamily::Auxiliary,key,value,RECEIPT_LIMIT,16).map(|r|r.required_features),
            |family,key,value| {restored.push((family,key.to_vec(),value.to_vec()));Ok(())}).unwrap();
        assert_eq!(restored,case.seed_records().unwrap());

        // Confirm the independently specified expected workload agrees with
        // the actual deterministic pure model before passing it to the
        // real ApplicationSuite; this is not a durable apply/runtime test.
        let expected=case.expected_responses();
        let mut anchor=case.initial.clone();let mut clock=t(1000);
        let mut receipts=BTreeMap::<Vec<u8>,PersistedRenewalReceipt>::new();
        let mut revision=0;let mut clock_revision=0;let mut budget_revision=0;let mut budget=case.budget();
        for (i,cmd) in [case.first.clone(),case.first.clone(),case.conflict.clone(),case.second.clone(),case.over_budget.clone()].into_iter().enumerate() {
            let index=(i+2) as u64;
            let roster=[(anchor.clone(),OwnerIndex{token:anchor.anchor.fencing_token,version:anchor.version})];
            let plan=state_model::plan_renew_owned(state_model::RenewalInput{route:&case.route,activation_version:1,
                clock_floor:clock,roster:&roster,existing_receipt:receipts.get(&cmd.intent.operation_id),receipt_budget:&budget},&cmd,index).unwrap();
            assert_eq!(plan.response,expected[i+1]);
            if let Some(a)=plan.changes.into_iter().next(){anchor=a;revision=index;}
            if let Some(receipt)=plan.receipt_to_write{receipts.insert(cmd.intent.operation_id,receipt);}
            if let Some(b)=plan.new_receipt_budget{budget=b;budget_revision=index;}
            if let Some(t)=plan.new_clock_floor{clock=t;clock_revision=index;}
        }
        assert_eq!(case.records(&anchor,revision,clock,clock_revision,budget,budget_revision,&receipts.into_iter().collect::<Vec<_>>()).unwrap(),case.expected_state().unwrap());
        assert_eq!(case.entries().len(),6);
    }
}
