//! Test-only explicit canonical archive genesis using the actual domain
//! builder. Same installed snapshot path as original native qualification.
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue},immutable_root_ref::ObjectProvider,
 receipt_archive_model::{retention::{ArchiveAdmissionEvidence,ArchiveGenesis},transfer::ArchiveNamespace},snapshot_model::SnapshotFamily,state_model::{self,ReceiptBudget}};
pub(crate) fn genesis(route:&MetaScopeRoute,clock:InstantValue)->ArchiveGenesis{
 ArchiveGenesis::new(route.cluster_incarnation.clone(),route.scope_id.clone(),ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[7;32],key_prefix:"fixture/archive".into()},clock,1000,60000,1024*1024,8192).unwrap()
}
pub(crate) fn records(route:&MetaScopeRoute,clock:InstantValue,budget:&ReceiptBudget,revision:u64)->Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>{
 let a=genesis(route,clock);let scope=&route.scope_id;let lim=a.retention.limits(budget).unwrap();vec![
 (SnapshotFamily::State,state_model::archive_root_key(1,scope).unwrap(),a.root.encode(revision,lim).unwrap()),
 (SnapshotFamily::State,state_model::archive_retention_key(1,scope).unwrap(),a.retention.encode(revision).unwrap()),
 (SnapshotFamily::State,state_model::archive_transfer_key(1,scope).unwrap(),a.transfer.encode(revision,lim.max_object_bytes).unwrap()),
 (SnapshotFamily::State,state_model::archive_safety_key(1,scope).unwrap(),a.barrier.encode(revision,lim.max_object_bytes).unwrap())]
}
pub(crate) fn evidence(route:&MetaScopeRoute,clock:InstantValue,budget:&ReceiptBudget)->ArchiveAdmissionEvidence{genesis(route,clock).empty_evidence(budget).unwrap()}
