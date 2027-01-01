//! Original actual typed qualification commands through the same state-machine
//! responder. No local synthetic root/admin state seed.
use crate::codec::MetaConfig;
use crate::replica::RaftReplica;
use meta_protocol::command::{InstantValue, TypedCommand, TypedResponse};
use openraft::{
    entry::EntryPayload,
    impls::leader_id_adv::LeaderId,
    type_config::alias::{EntryOf, LogIdOf},
};
pub fn t(s: i64) -> InstantValue {
    InstantValue {
        epoch_second: s,
        nano: 0,
    }
}
pub fn id(index: u64) -> LogIdOf<MetaConfig> {
    openraft::LogId::new(
        LeaderId {
            term: 1,
            node_id: 1,
        },
        index,
    )
}
pub async fn apply(sm: &RaftReplica, index: u64, command: TypedCommand) -> TypedResponse {
    sm.current_read_core()
        .qualification_apply_one(EntryOf::<MetaConfig> {
            log_id: id(index),
            payload: EntryPayload::Normal(command),
        })
        .await
        .unwrap()
}
