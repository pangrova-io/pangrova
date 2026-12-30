// SPDX-License-Identifier: Apache-2.0
//! Retained CREATE custody is a replay witness, never permission to submit a PUT after recovery.
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::managed::iceberg::{
    table_key, table_root_key, table_uuid_key, OrdinarySeedSlot,
};
use std::io;

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_ordinary_iceberg_seed(
        &mut self,
        revision: u64,
        slot: &OrdinarySeedSlot,
    ) -> io::Result<()> {
        let last = slot
            .cuts
            .verified_cut()
            .or(slot.cuts.ack_cut())
            .or(slot.cuts.start_cut())
            .unwrap_or(slot.reserved);
        if revision != last.index
            || !slot.reserved.at_or_before(self.applied_log)
            || !last.at_or_before(self.applied_log)
        {
            return Err(err("ordinary Iceberg seed not at its original boundary"));
        }
        slot.cuts.require_at(self.applied_log).map_err(err)?;
        let g = self.generation;
        for c in slot.seed.claims().map_err(err)? {
            let row = self
                .optional_record(c.key(g).map_err(err)?)?
                .ok_or_else(|| err("missing ordinary Iceberg claim"))?;
            if row.revision != slot.reserved.index
                || !matches!(row.value, SourceRelativeValue::Source(SourceCell::IcebergCreateSeedClaim(ref actual)) if **actual==c)
            {
                return Err(err("changed ordinary Iceberg claim"));
            }
        }
        let t = slot.seed.candidate().map_err(err)?;
        for k in [
            table_key(
                g,
                &t.tenant,
                &t.catalog,
                &t.catalog_incarnation,
                &t.namespace,
                &t.table,
            ),
            table_root_key(g, &t.location),
            table_uuid_key(g, t.table_uuid),
        ] {
            if self.optional_record(k.map_err(err)?)?.is_some() {
                return Err(err(
                    "ordinary Iceberg reservation overlaps published table ownership",
                ));
            }
        }
        Ok(())
    }
}
