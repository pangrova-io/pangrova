//! Provision or refresh a group, resolve its original receipt or inspect current state.
use super::transport::{endpoint, parse_timeout};
use crate::{
    config_model::{invalid, read_local},
    system_clock::SystemReadClock,
};
use meta_common::hex::encode_lower;
use meta_protocol::group_provision_model::MAX_ROOT_GROUP_RPC_BYTES;
use meta_service::group::{GroupCommand, GroupOperation, GroupReply, GroupState, GroupStatus};
use serde_json::{Value, json};
use std::{io, path::Path};
const USAGE: &str = "meta-server <submit-root-group|resolve-root-group|read-root-group> <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>";

pub enum Output {
    Receipt(Vec<u8>),
    Observation(Value),
}

fn observation(status: GroupStatus) -> Value {
    let mut value =
        json!({"group_id":encode_lower(&status.group_id),"applied_index":status.applied.index});
    let (name, created, manifest) = match status.state {
        GroupState::Absent => {
            value["state"] = json!("absent");
            return value;
        }
        GroupState::Pending {
            created,
            manifest,
            authorization,
            expires_at,
        } => {
            value["authorization_sha256"] = json!(encode_lower(&authorization));
            value["expires_at_epoch_second"] = json!(expires_at.epoch_second);
            value["expires_at_nano"] = json!(expires_at.nano);
            ("pending", created, manifest)
        }
        GroupState::Qualified { created, manifest } => ("qualified", created, manifest),
    };
    value["state"] = json!(name);
    value["created_term"] = json!(created.term);
    value["created_node"] = json!(created.node_id);
    value["created_index"] = json!(created.index);
    value["manifest_sha256"] = json!(encode_lower(&manifest));
    value
}

pub async fn run(args: &[String]) -> io::Result<Output> {
    if args.len() != 9 || args.iter().any(|a| a.len() > 4096) {
        return Err(invalid(USAGE));
    }
    let operation = match args[0].as_str() {
        "submit-root-group" => GroupOperation::Submit,
        "resolve-root-group" => GroupOperation::Resolve,
        "read-root-group" => GroupOperation::Read,
        _ => return Err(invalid(USAGE)),
    };
    let cap = parse_timeout(&args[8])?;
    let original = read_local(Path::new(&args[7]), MAX_ROOT_GROUP_RPC_BYTES, false)?;
    let request = GroupCommand::prepare(operation, &original)?;
    let endpoint = endpoint(&args[1..7])?;
    let reply = request
        .execute(endpoint, &SystemReadClock::default(), cap)
        .await?;
    Ok(match reply {
        GroupReply::Receipt(raw) => Output::Receipt(raw),
        GroupReply::Status(status) => Output::Observation(observation(status)),
    })
}
