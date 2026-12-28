//! Declarative generation accounting quotas driven by the protocol policy table.
use super::super::{err, ioerr, SnapshotOwner};
use meta_protocol::{
    execution::owner::ExecutionTokenHighwater,
    state::{
        self, AnchorState, OperationReceipt, ReceiptBudget, SnapshotRecordPolicy,
        ValidatedRelativeRecord,
    },
};
use meta_state_machine::ApplyLimits;
use meta_storage::ReadView;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

pub(super) struct GenerationQuota {
    pub future_records: u64,
    pub future_bytes: u64,
    pub future_hot: u64,
    pub unique_records: usize,
    pub unique_bytes: usize,
    pub budgets: BTreeMap<Vec<u8>, (ReceiptBudget, u64, u64)>,
    pub grant_slots: BTreeMap<Vec<u8>, usize>,
}

impl GenerationQuota {
    pub fn new() -> Self {
        Self {
            future_records: 0,
            future_bytes: 0,
            future_hot: 0,
            unique_records: 0,
            unique_bytes: 0,
            budgets: BTreeMap::new(),
            grant_slots: BTreeMap::new(),
        }
    }

    pub fn account_generic_future(
        &mut self,
        owner: &SnapshotOwner,
        rec: &ValidatedRelativeRecord,
        key_len: usize,
        raw: &[u8],
        policy: &SnapshotRecordPolicy,
    ) -> io::Result<()> {
        let value_bound = policy
            .future_value_bound(&rec.value, raw.len(), owner.limits.supported_features)
            .map_err(ioerr)?;
        self.future_records = self
            .future_records
            .checked_add(1)
            .ok_or_else(|| err("snapshot future record count overflow"))?;
        let stored = key_len
            .checked_add(value_bound)
            .ok_or_else(|| err("snapshot future record byte overflow"))?;
        self.future_bytes = self
            .future_bytes
            .checked_add(u64::try_from(stored).map_err(ioerr)?)
            .ok_or_else(|| err("snapshot future byte overflow"))?;
        Ok(())
    }

    pub fn account_anchor(
        &mut self,
        owner: &SnapshotOwner,
        anchor: &AnchorState,
        global_token: Option<ExecutionTokenHighwater>,
        tokens: &mut BTreeSet<i64>,
        executions: &mut BTreeSet<String>,
        parents: &mut BTreeSet<String>,
    ) -> io::Result<()> {
        // Root recovery and ordinary executions consume ONE global fence
        // sequence. Both positive range and exact uniqueness must survive
        // restart/import; a reverse index match alone does not prove token
        // uniqueness.
        let highwater = global_token
            .ok_or_else(|| err("execution anchor lacks sole selected global fencing counter"))?;
        highwater
            .require_issued(anchor.anchor.fencing_token)
            .map_err(|_| {
                err("snapshot execution fencing token exceeds sole selected global highwater")
            })?;
        self.unique_records = self
            .unique_records
            .checked_add(1)
            .ok_or_else(|| err("snapshot token uniqueness count overflow"))?;
        self.unique_bytes = self
            .unique_bytes
            .checked_add(std::mem::size_of::<u64>())
            .ok_or_else(|| err("snapshot token uniqueness bytes overflow"))?;
        if self.unique_records > owner.runtime.uniqueness_records
            || self.unique_bytes > owner.runtime.uniqueness_bytes
        {
            return Err(err(
                "snapshot exact global token uniqueness proof capacity exhausted",
            ));
        }
        highwater
            .require_unique_current(anchor.anchor.fencing_token, tokens)
            .map_err(|_| err("snapshot duplicate globally issued execution fencing token"))?;
        for (id, set) in std::iter::once((&anchor.anchor.execution_id, executions)).chain(
            anchor
                .quality_parent
                .as_ref()
                .filter(|_| !anchor.retired)
                .map(|(parent, _)| (parent, parents)),
        ) {
            self.unique_records = self
                .unique_records
                .checked_add(1)
                .ok_or_else(|| err("snapshot uniqueness count overflow"))?;
            self.unique_bytes = self
                .unique_bytes
                .checked_add(id.len())
                .ok_or_else(|| err("snapshot uniqueness byte overflow"))?;
            if self.unique_records > owner.runtime.uniqueness_records
                || self.unique_bytes > owner.runtime.uniqueness_bytes
            {
                return Err(err("snapshot exact uniqueness proof capacity exhausted"));
            }
            if !set.insert(id.clone()) {
                return Err(err("snapshot duplicate execution id or quality parent"));
            }
        }
        Ok(())
    }

    pub fn account_receipt_budget(
        &mut self,
        owner: &SnapshotOwner,
        rec: &ValidatedRelativeRecord,
        budget: &ReceiptBudget,
        generation: u64,
        apply: ApplyLimits,
    ) -> io::Result<()> {
        // Bounded count and actual scope bytes are included in the same
        // full-generation proof budget.
        self.unique_records = self
            .unique_records
            .checked_add(1)
            .ok_or_else(|| err("snapshot budget scope count overflow"))?;
        self.unique_bytes = self
            .unique_bytes
            .checked_add(rec.scope_id.len())
            .ok_or_else(|| err("snapshot budget scope byte overflow"))?;
        if self.unique_records > owner.runtime.uniqueness_records
            || self.unique_bytes > owner.runtime.uniqueness_bytes
        {
            return Err(err("snapshot budget proof capacity exhausted"));
        }
        apply.require_committed_budget(budget)?;
        self.future_hot = self
            .future_hot
            .checked_add(budget.max_count)
            .ok_or_else(|| err("committed hot proof roster overflow"))?;
        if self.future_hot > meta_protocol::receipt::archive::snapshot::MAX_HOT_PROOF_ROWS {
            return Err(err(
                "complete group hot proof roster exceeds qualification capacity",
            ));
        }
        self.future_records = self
            .future_records
            .checked_add(budget.max_count)
            .ok_or_else(|| err("committed scope quota record sum overflow"))?;
        self.future_bytes = self
            .future_bytes
            .checked_add(budget.max_bytes)
            .ok_or_else(|| err("committed scope quota byte sum overflow"))?;
        if owner.limits.supported_features & meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
            != 0
        {
            let (records, bytes) =
                meta_protocol::snapshot::grant::scope_recovery_capacity(&rec.scope_id)
                    .map_err(ioerr)?;
            self.future_records = self
                .future_records
                .checked_add(records)
                .ok_or_else(|| err("scoped admin future grant records overflow"))?;
            self.future_bytes = self
                .future_bytes
                .checked_add(bytes)
                .ok_or_else(|| err("complete future admin grant bytes overflow"))?;
            if rec.scope_id != meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE {
                let key = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
                    generation,
                    &rec.scope_id,
                )
                .map_err(ioerr)?;
                let max =
                    meta_protocol::scope::recovery::release::ScopeRecoveryQualified::max_encoded_bytes()
                        .map_err(ioerr)?;
                self.future_records = self
                    .future_records
                    .checked_add(1)
                    .ok_or_else(|| err("scope qualification future count overflow"))?;
                self.future_bytes = self
                    .future_bytes
                    .checked_add(
                        u64::try_from(
                            key.len()
                                .checked_add(max)
                                .ok_or_else(|| err("scope qualification future bytes overflow"))?,
                        )
                        .map_err(ioerr)?,
                    )
                    .ok_or_else(|| err("scope qualification future bytes overflow"))?;
            }
        }
        if self.budgets.len() >= owner.grant_scope_capacity {
            return Err(err(
                "complete scoped snapshot grant roster exceeds selector capacity",
            ));
        }
        if self
            .budgets
            .insert(rec.scope_id.clone(), (*budget, 0, 0))
            .is_some()
        {
            return Err(err("duplicate committed scope receipt budget"));
        }
        Ok(())
    }

    pub fn account_receipt(
        &mut self,
        _owner: &SnapshotOwner,
        view: &ReadView<'_>,
        generation: u64,
        rec: &ValidatedRelativeRecord,
        receipt: &OperationReceipt,
        key_len: usize,
        raw: &[u8],
    ) -> io::Result<()> {
        let (budget, count, bytes) = self
            .budgets
            .get_mut(&rec.scope_id)
            .ok_or_else(|| err("receipt has no exact committed scope budget"))?;
        // State family precedes auxiliary. Decode/encode against committed
        // limits in addition to hard local capability; exact physical storage
        // bytes.
        let actual = state::decode_operation_receipt(
            raw,
            budget.max_receipt_payload as usize,
            budget.max_roster_anchors as usize,
        )
        .map_err(ioerr)?;
        if &actual != receipt {
            return Err(err("receipt differs under committed scope policy"));
        }
        if let OperationReceipt::SourceAuthority(original) = receipt {
            crate::replica::source::snapshot::require_session_assignment(
                view, generation, original,
            )?;
        }
        if let state::OperationReceipt::Worker(r) = receipt {
            let actor = SnapshotOwner::worker_pool_actor(view, generation, &r.identity)?;
            r.require_qualified_pool(actor.qualified_worker_pool_id.as_deref())
                .map_err(|_| {
                    err("snapshot Worker receipt differs from immutable root-qualified pool")
                })?;
        }
        let amount = state::operation_receipt_storage_bytes(
            &rec.scope_id,
            receipt,
            budget.max_receipt_payload as usize,
        )
        .map_err(ioerr)?;
        if u64::try_from(
            key_len
                .checked_add(raw.len())
                .ok_or_else(|| err("receipt occupancy overflow"))?,
        )
        .map_err(ioerr)?
            != amount
        {
            return Err(err("receipt stored bytes differ from canonical occupancy"));
        }
        *count = count
            .checked_add(1)
            .ok_or_else(|| err("receipt count overflow"))?;
        *bytes = bytes
            .checked_add(amount)
            .ok_or_else(|| err("receipt bytes overflow"))?;
        if *count > budget.max_count || *bytes > budget.max_bytes {
            return Err(err("snapshot scope receipt capacity exceeded"));
        }
        Ok(())
    }
}
