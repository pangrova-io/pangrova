//! Actual original ApplicationSuite workload. The complete signed bootstrap
//! and authorized scope setup is replayed by the unchanged upstream suite.
//! Only setup responses are observed from an independent fresh replay;
//! renewal responses and every final changed row are specified independently.
use crate::{codec::MetaConfig, replica::execution::tests::QualifiedExecutionFixture};
use meta_protocol::{
    command::{InstantValue, TypedCommand, TypedResponse},
    execution::owner::{
        ExecutionAction, ExecutionExpiryIndex, ExecutionOwnerOutcome, ExecutionOwnerReceipt,
        ExecutionOwnerRejection, ExecutionProtection,
    },
    root::directory::EXECUTION_OWNER_SCOPE,
    snapshot::SnapshotFamily,
    state::{self, AnchorState, OperationReceipt, OwnerIndex, ReceiptBudget},
};
use openraft::{entry::RaftEntry, type_config::alias::EntryOf};
use std::{collections::BTreeMap, io};
pub type LogicalRecord = (SnapshotFamily, Vec<u8>, Vec<u8>);
pub type LogicalState = Vec<LogicalRecord>;
type Rows = BTreeMap<(SnapshotFamily, Vec<u8>), Vec<u8>>;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn relative(key: Vec<u8>) -> Vec<u8> {
    state::split_generation_key(&key).unwrap().1.to_vec()
}
fn t(base: InstantValue, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: base.epoch_second + seconds,
        nano: base.nano,
    }
}
fn id(index: u64) -> openraft::type_config::alias::LogIdOf<MetaConfig> {
    crate::codec::log_to_library(meta_protocol::storage::PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    })
}
fn receipt(
    command: &TypedCommand,
    revision: u64,
    anchor: meta_protocol::command::AnchorReceipt,
) -> ExecutionOwnerReceipt {
    let TypedCommand::ExecutionOwner(command) = command else {
        panic!("actual execution owner command")
    };
    let intent = command.intent().unwrap();
    ExecutionOwnerReceipt {
        operation_id: intent.operation_id,
        intent_sha256: command.intent_sha256,
        absolute_deadline: intent.absolute_deadline,
        owner: intent.owner,
        applied_revision: revision,
        outcome: ExecutionOwnerOutcome::RenewedOwned {
            anchors: vec![anchor],
        },
    }
}
pub struct RenewalCase {
    entries: Vec<EntryOf<MetaConfig>>,
    responses: Vec<TypedResponse>,
    state: LogicalState,
}
impl RenewalCase {
    pub(crate) fn after_qualified(
        db: &meta_storage::GroupDb,
        f: &QualifiedExecutionFixture,
        initial: LogicalState,
        mut entries: Vec<EntryOf<MetaConfig>>,
        mut responses: Vec<TypedResponse>,
    ) -> io::Result<Self> {
        assert_eq!(entries.len(), responses.len());
        let next = f.root.next_index;
        assert_eq!(entries.last().unwrap().log_id.index + 1, next);
        let mut rows: Rows = initial
            .into_iter()
            .map(|(family, key, value)| ((family, key), value))
            .collect();
        let scope = EXECUTION_OWNER_SCOPE;
        let pkey = relative(
            meta_protocol::execution::owner::protection_key(1, "execution-a").map_err(err)?,
        );
        let (pr, protection) = ExecutionProtection::decode(
            rows.get(&(SnapshotFamily::State, pkey))
                .ok_or_else(|| err("original protection absent"))?,
        )
        .map_err(err)?;
        let key = relative(state::authoritative_anchor_key(1, "execution-a").map_err(err)?);
        let (ar, anchor) = AnchorState::decode(
            rows.get(&(SnapshotFamily::State, key.clone()))
                .ok_or_else(|| err("original anchor absent"))?,
        )
        .map_err(err)?;
        assert_eq!(anchor.anchor.acquired_at, t(f.root.base, 4));
        assert_eq!(anchor.anchor.expires_at, t(f.root.base, 11));
        let first = f.command(
            db,
            b"op-a",
            "",
            ExecutionAction::RenewOwned { lease_millis: 5000 },
            10,
            50,
        );
        let conflict = f.command(
            db,
            b"op-a",
            "",
            ExecutionAction::RenewOwned { lease_millis: 6000 },
            11,
            50,
        );
        let second = f.command(
            db,
            b"op-b",
            "",
            ExecutionAction::RenewOwned { lease_millis: 5000 },
            12,
            50,
        );
        let over = f.command(
            db,
            b"op-c",
            "",
            ExecutionAction::RenewOwned { lease_millis: 5000 },
            13,
            50,
        );
        let mut a1 = anchor.anchor.clone();
        a1.expires_at = t(f.root.base, 15);
        let r1 = receipt(&first, next, a1);
        let mut final_anchor = anchor.clone();
        final_anchor.version += 2;
        final_anchor.anchor.expires_at = t(f.root.base, 17);
        let r2 = receipt(&second, next + 3, final_anchor.anchor.clone());
        let TypedCommand::ExecutionOwner(conflict_body) = &conflict else {
            unreachable!()
        };
        let TypedCommand::ExecutionOwner(over_body) = &over else {
            unreachable!()
        };
        responses.extend([
            TypedResponse::ExecutionOwner(r1.clone()),
            TypedResponse::ExecutionOwner(r1.clone()),
            TypedResponse::ExecutionOwnerRejected {
                operation_id: b"op-a".to_vec(),
                intent_sha256: conflict_body.intent_sha256,
                applied_revision: next + 2,
                reason: ExecutionOwnerRejection::Conflict,
            },
            TypedResponse::ExecutionOwner(r2.clone()),
            TypedResponse::NotAdmitted {
                operation_id: b"op-c".to_vec(),
                intent_sha256: over_body.intent_sha256,
                applied_revision: next + 4,
            },
        ]);
        for (i, c) in [first.clone(), first, conflict, second, over]
            .into_iter()
            .enumerate()
        {
            entries.push(EntryOf::<MetaConfig>::new_normal(id(next + i as u64), c))
        }
        // Only the actual business output changes; preserve all original root,
        // source, registry, floor/retention and other setup rows verbatim.
        let old_expiry = ExecutionExpiryIndex::for_selected(&anchor, ar, &protection, pr)
            .map_err(err)?
            .ok_or_else(|| err("initial expiration index absent"))?;
        assert_eq!(
            rows.remove(&(
                SnapshotFamily::Auxiliary,
                relative(old_expiry.key(1).map_err(err)?)
            )),
            Some(old_expiry.encode().map_err(err)?)
        );
        let new_expiry =
            ExecutionExpiryIndex::for_selected(&final_anchor, next + 3, &protection, pr)
                .map_err(err)?
                .unwrap();
        assert!(rows
            .insert(
                (
                    SnapshotFamily::Auxiliary,
                    relative(new_expiry.key(1).map_err(err)?)
                ),
                new_expiry.encode().map_err(err)?
            )
            .is_none());
        rows.insert(
            (SnapshotFamily::State, key),
            final_anchor.encode(next + 3).map_err(err)?,
        );
        let who = &final_anchor.anchor;
        let owner_key = relative(
            state::authoritative_owner_index_key(
                1,
                &who.owner_id,
                &who.owner_incarnation,
                &who.execution_id,
            )
            .map_err(err)?,
        );
        rows.insert(
            (SnapshotFamily::Auxiliary, owner_key),
            OwnerIndex {
                token: who.fencing_token,
                version: final_anchor.version,
            }
            .encode(next + 3)
            .map_err(err)?,
        );
        let budget_key = relative(state::receipt_budget_key(1, scope).map_err(err)?);
        let (_, mut budget) = ReceiptBudget::decode(
            rows.get(&(SnapshotFamily::State, budget_key.clone()))
                .ok_or_else(|| err("original receipt budget absent"))?,
        )
        .map_err(err)?;
        assert_eq!(
            budget.max_count - budget.used_count - budget.reserved_count,
            2
        );
        for r in [r1, r2] {
            let op = r.operation_id.clone();
            let record = OperationReceipt::ExecutionOwner(r);
            let raw = record
                .encode(budget.max_receipt_payload as usize)
                .map_err(err)?;
            let exact = state::operation_receipt_storage_bytes(
                scope,
                &record,
                budget.max_receipt_payload as usize,
            )
            .map_err(err)?;
            budget.used_count += 1;
            budget.used_bytes = budget
                .used_bytes
                .checked_add(exact)
                .ok_or_else(|| err("receipt bytes overflow"))?;
            assert!(rows
                .insert(
                    (
                        SnapshotFamily::Auxiliary,
                        relative(state::receipt_key(1, scope, &op).map_err(err)?)
                    ),
                    raw
                )
                .is_none());
        }
        assert_eq!(budget.used_count + budget.reserved_count, budget.max_count);
        rows.insert(
            (SnapshotFamily::State, budget_key),
            budget.encode(next + 3).map_err(err)?,
        );
        // Exact replay and conflict don't advance clock; a fresh over-capacity
        // operation has no receipt or business mutation but advances the clock.
        rows.insert(
            (
                SnapshotFamily::State,
                relative(state::clock_key(1, scope).map_err(err)?),
            ),
            state::encode_clock(t(f.root.base, 13), next + 4).map_err(err)?,
        );
        Ok(Self {
            entries,
            responses,
            state: rows
                .into_iter()
                .map(|((family, key), value)| (family, key, value))
                .collect(),
        })
    }
    pub fn entries(&self) -> Vec<EntryOf<MetaConfig>> {
        self.entries.clone()
    }
    pub fn expected_responses(&self) -> Vec<TypedResponse> {
        self.responses.clone()
    }
    pub fn expected_state(&self) -> io::Result<LogicalState> {
        Ok(self.state.clone())
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_canonical_seed_and_independent_application_workload_oracle() {
        super::super::suite::actual_application_workload(false).await
    }
}
