// SPDX-License-Identifier: Apache-2.0
//! Initial SDK declaration, schema and reservations form one closed row.
//! No declaration can stand in for a qualified external snapshot.
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::{
    managed::format::{ManagedFormat, NativeNameIndex},
    source::{paimon::PaimonCell, publication::source_head_identity_key},
};
use std::io;

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_evolution(
        &mut self,
        at: u64,
        next: &meta_protocol::source::paimon::Evolution,
    ) -> io::Result<()> {
        let key =
            meta_protocol::source::paimon::schema_key(self.generation, next.uuid).map_err(err)?;
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing Paimon predecessor"))?;
        if row.revision < at {
            if let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = row.value {
                if let PaimonCell::Schema(d, _, _) = *peer {
                    return next.require_parent(&d).map_err(err);
                }
            }
        }
        Err(err("Paimon predecessor type or revision mismatch"))
    }
    fn paimon_peer(&mut self, at: u64, key: Vec<u8>) -> io::Result<Box<PaimonCell>> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing Paimon declaration peer"))?;
        if row.revision == at {
            if let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = row.value {
                return Ok(peer);
            }
        }
        Err(err("inconsistent Paimon peer revision or type"))
    }
    pub(super) fn check_paimon(&mut self, at: u64, cell: &PaimonCell) -> io::Result<()> {
        match cell {
            PaimonCell::Declaration(d) => {
                let identity = d.identity();
                self.managed_identity(&identity, ManagedFormat::Paimon)?;
                let schema = self.paimon_peer(at, d.schema_key(self.generation).map_err(err)?)?;
                if !matches!(schema.as_ref(),PaimonCell::Schema(peer,_,_) if peer==d) {
                    return Err(err("Paimon schema differs from declaration"));
                }
                for i in NativeNameIndex::for_head(&identity, ManagedFormat::Paimon).map_err(err)? {
                    let want = PaimonCell::Reservation(i);
                    if *self.paimon_peer(at, want.key(self.generation).map_err(err)?)? != want {
                        return Err(err("Paimon reservation differs from declaration"));
                    }
                }
            }
            PaimonCell::Schema(d, _, _) => {
                if *self.paimon_peer(at, d.name_key(self.generation).map_err(err)?)?
                    != PaimonCell::Declaration(d.clone())
                {
                    return Err(err("Paimon schema has no matching declaration"));
                }
            }
            PaimonCell::Reservation(index) => {
                let i = &index.identity;
                let key =
                    source_head_identity_key(self.generation, &i.table, &i.deployment_incarnation)
                        .map_err(err)?;
                let peer = self.paimon_peer(at, key)?;
                if !matches!(peer.as_ref(),PaimonCell::Declaration(d) if &d.identity()==i) {
                    return Err(err("Paimon reservation has no matching declaration"));
                }
            }
        }
        Ok(())
    }
}
