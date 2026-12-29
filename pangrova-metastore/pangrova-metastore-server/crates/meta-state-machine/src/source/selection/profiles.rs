// SPDX-License-Identifier: Apache-2.0
//! Bind exact profile access to the current immutable profile generation.
//! Removing the current index withdraws all its grants in the same apply.
use super::*;
use meta_protocol::source::{
    acl::Delegations,
    bootstrap::receipt::{source_bootstrap_receipt_key, SourceBootstrapReceipt},
    file::storage_profile_current_key,
};

impl Selected<'_, '_> {
    pub(in crate::source) fn inactive_profile_grants(
        &mut self,
        role: &RoleGrants,
        local: Option<&Delegations>,
    ) -> io::Result<BTreeSet<u64>> {
        let mut inactive = BTreeSet::new();
        for grant in &role.grants {
            let Some(name) = grant.bound_profile() else {
                continue;
            };
            let key = storage_profile_current_key(self.generation, name).map_err(err)?;
            let Some((revision, SourceCell::StorageProfileCurrent(index))) =
                self.table_cell::<SourceCell>(key)?
            else {
                inactive.insert(grant.id);
                continue;
            };
            let valid = if let Some(incarnation) = local.and_then(|v| v.profiles.get(&grant.id)) {
                *incarnation == index.incarnation_id
            } else {
                // An imported grant may only cover a profile in the signed
                // initial roster, never a later CREATE of the same name.
                let key = source_bootstrap_receipt_key(self.generation).map_err(err)?;
                let Some(raw) = self.get(key)? else {
                    inactive.insert(grant.id);
                    continue;
                };
                let receipt = SourceBootstrapReceipt::decode(&raw).map_err(err)?;
                receipt.admitted.at_or_before(self.applied) && revision <= receipt.admitted.index
            };
            if !valid {
                inactive.insert(grant.id);
            }
        }
        Ok(inactive)
    }
}
