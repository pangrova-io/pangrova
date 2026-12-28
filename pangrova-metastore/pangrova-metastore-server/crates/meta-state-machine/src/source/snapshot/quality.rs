// SPDX-License-Identifier: Apache-2.0
//! Recovery verifies both directions and the last table mutation. An archived table
//! root remains a valid historical witness, never an active authorization.
use super::*;
use meta_protocol::{
    managed::iceberg::{table_uuid_key, IcebergIdentity},
    source::quality::*,
};

impl SourceSnapshotContext<'_, '_> {
    fn quality_row(&mut self, key: Vec<u8>) -> io::Result<(u64, QualityCell)> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing quality record"))?;
        let SourceRelativeValue::Quality(value) = row.value else {
            return Err(err("quality record type mismatch"));
        };
        Ok((row.revision, value))
    }

    fn quality_owner(&mut self, revision: u64, owner: &QualityOwner) -> io::Result<()> {
        let g = self.generation;
        self.iceberg_catalog(
            owner.rule_id,
            &owner.tenant,
            &owner.catalog,
            &owner.catalog_incarnation,
            owner.catalog_revision,
        )?;
        let SourceCell::IcebergUuid(identity) =
            self.source(table_uuid_key(g, owner.table_uuid).map_err(err)?)?
        else {
            return Err(err("missing quality rule table UUID"));
        };
        let root_key = IcebergIdentity::Retained {
            table_uuid: owner.table_uuid,
            root_sha256: owner.root_sha256,
        }
        .root_key(g)
        .map_err(err)?;
        if identity.root_key(g).map_err(err)? != root_key {
            return Err(err("quality rule belongs to a different storage root"));
        }
        if let IcebergIdentity::Current { binding, .. } = identity.as_ref() {
            if binding.catalog != owner.catalog
                || binding.catalog_incarnation != owner.catalog_incarnation
                || binding.tenant != owner.tenant
            {
                return Err(err("quality rule belongs to a different deployment"));
            }
        }
        let (at, QualityCell::Table(latest)) =
            self.quality_row(quality_table_key(g, &owner.tenant, owner.table_uuid).map_err(err)?)?
        else {
            return Err(err("missing rule set revision"));
        };
        if at < revision || (at == revision && latest.rule_id != owner.rule_id) {
            return Err(err("stale rule set revision"));
        }
        Ok(())
    }

    pub(super) fn check_quality(&mut self, revision: u64, cell: &QualityCell) -> io::Result<()> {
        let g = self.generation;
        match cell {
            QualityCell::Rule(rule) => {
                self.quality_owner(revision, &rule.owner)?;
                if rule.created_at > self.clock
                    || self
                        .optional_record(quality_retired_key(g, rule.owner.rule_id).map_err(err)?)?
                        .is_some()
                {
                    return Err(err("quality rule is retired or postdates the clock"));
                }
                for index in rule.indexes() {
                    if self.quality_row(index.key(g).map_err(err)?)? != (revision, index) {
                        return Err(err("quality rule index mismatch"));
                    }
                }
            }
            QualityCell::Name(name) => {
                let (at, QualityCell::Rule(rule)) =
                    self.quality_row(quality_rule_key(g, name.rule_id).map_err(err)?)?
                else {
                    return Err(err("quality name lost its rule"));
                };
                if at != revision || !rule.indexes().contains(cell) {
                    return Err(err("quality name points to another definition"));
                }
            }
            QualityCell::Retired(owner) => {
                self.quality_owner(revision, owner)?;
                if self
                    .optional_record(quality_rule_key(g, owner.rule_id).map_err(err)?)?
                    .is_some()
                {
                    return Err(err("retired quality rule remains active"));
                }
            }
            QualityCell::Table(latest) => {
                let key = if latest.rule_id == revision {
                    quality_rule_key(g, latest.rule_id)
                } else {
                    quality_retired_key(g, latest.rule_id)
                }
                .map_err(err)?;
                let (at, change) = self.quality_row(key)?;
                let original = match change {
                    QualityCell::Rule(rule) => rule.owner,
                    QualityCell::Retired(owner) => owner,
                    _ => return Err(err("missing last quality mutation")),
                };
                if at != revision
                    || original.table_uuid != latest.table_uuid
                    || original.tenant != latest.tenant
                {
                    return Err(err("quality cursor references a different table"));
                }
            }
        }
        Ok(())
    }
}
