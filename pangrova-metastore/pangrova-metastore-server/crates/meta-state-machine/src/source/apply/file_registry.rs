//! FILE namespace transitions and receipt replay.
use super::*;
use meta_protocol::{
    source::publication::MAX_SOURCE_CELL_BYTES, storage::max_encoded_envelope_bytes,
};

impl Transition<'_> {
    pub(super) fn file_space(
        &mut self,
        selected: &mut Selected<'_, '_>,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let clock = self.cmd.observed_at;
        Ok({
            if file::require_authority(selected, route, clock, &cmd.intent)?.is_none() {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let (changes, receipt) = if let Some(existing) = old {
                if existing.operation_id != cmd.operation_id
                    || existing.intent_sha256 != cmd.intent_sha256
                    || existing.absolute_deadline != cmd.absolute_deadline
                    || cmd.intent.require_outcome(&existing.outcome).is_err()
                {
                    return Err(PlanError::Denied);
                }
                (Vec::new(), existing.clone())
            } else {
                let planned =
                    match file::plan_new(selected, g, &cmd.operation_id, clock, &cmd.intent)? {
                        Ok(v) => v,
                        Err(reason) => {
                            return Err(PlanError::Rejected(reason));
                        }
                    };
                let file::FileRegistryPlan {
                    cells,
                    deletes,
                    outcome,
                } = planned;
                let receipt = SourceAuthorityReceipt {
                    operation_id: cmd.operation_id.clone(),
                    intent_sha256: cmd.intent_sha256,
                    applied_revision: revision,
                    absolute_deadline: cmd.absolute_deadline,
                    outcome,
                };
                // The receipt contains the same full profile as the revision
                // row plus the operation fields. Validate it before encoding
                // rows so only a well-formed size excess is a capacity refusal.
                let size = receipt.encode(u32::MAX as usize).map_err(err)?.len();
                if size > max_encoded_envelope_bytes(MAX_SOURCE_CELL_BYTES).map_err(err)? {
                    return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
                }
                let mut changes = source_rows(g, revision, cells)?;
                if matches!(
                    &receipt.outcome,
                    SourceOutcome::StorageProfile {
                        profile: Some(_),
                        changed: true,
                        ..
                    } | SourceOutcome::FileSpace {
                        space: Some(_),
                        changed: true,
                        ..
                    }
                ) && !deletes.is_empty()
                {
                    // DROP and RENAME invalidate the captured name projection.
                    // Revoke the old ACL revision on this same cut.
                    let Some(AclCell::AuthorizationRevision(current)) =
                        selected.acl(AclIdentity::AuthorizationRevision)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    let next = current
                        .checked_add(1)
                        .filter(|v| *v <= i64::MAX as u64)
                        .ok_or(PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
                    changes.push(Change::Put(
                        AclIdentity::AuthorizationRevision.key(g).map_err(err)?,
                        AclCell::AuthorizationRevision(next)
                            .encode(revision)
                            .map_err(err)?,
                    ));
                }
                for key in deletes {
                    changes.push(Change::Delete(key));
                }
                for change in &changes {
                    if let Change::Put(key, _) = change {
                        if !selected.raw.contains_key(&(Family::State, key.clone()))
                            && selected.get(key.clone())?.is_some()
                        {
                            return Err(PlanError::Denied);
                        }
                    }
                }
                (changes, receipt)
            };
            Mutation {
                changes,
                receipt,
                entered_now: false,
            }
        })
    }
}
