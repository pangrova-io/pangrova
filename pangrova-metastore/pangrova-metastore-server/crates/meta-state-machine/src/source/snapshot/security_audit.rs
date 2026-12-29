// SPDX-License-Identifier: Apache-2.0
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::source::security_audit::{primary_key, AuditCell};
use std::io;
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_security_audit(&mut self, at: u64, cell: &AuditCell) -> io::Result<()> {
        let key = match cell {
            AuditCell::Event(event) => AuditCell::Order(event.header.clone()).key(self.generation),
            AuditCell::Order(header) => primary_key(self.generation, &header.id),
        }
        .map_err(err)?;
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing security audit peer"))?;
        if let SourceRelativeValue::Source(SourceCell::SecurityAudit(peer)) = &row.value {
            match (cell, peer.as_ref()) {
                (AuditCell::Event(event), AuditCell::Order(header))
                | (AuditCell::Order(header), AuditCell::Event(event))
                    if row.revision == at && &event.header == header =>
                {
                    return Ok(())
                }
                _ => (),
            }
        }
        Err(err("security audit order differs from event"))
    }
}
