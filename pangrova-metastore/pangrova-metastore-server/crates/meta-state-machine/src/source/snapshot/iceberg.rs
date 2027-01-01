//! Check both directions of each Iceberg binding in the selected generation.
//! A retained root and UUID protect historical native files without a live name.
use super::*;
use meta_protocol::managed::iceberg::{namespace_key, table_key, IcebergIdentity};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn iceberg_catalog(
        &mut self,
        version: u64,
        tenant: &str,
        name: &str,
        incarnation: &str,
        revision: u64,
    ) -> io::Result<()> {
        let key = catalog::catalog_revision_key(self.generation, name, incarnation, revision)
            .map_err(err)?;
        let Some(source) = self.optional_record(key)? else {
            return Err(err("missing managed Iceberg catalog revision"));
        };
        let SourceRelativeValue::Catalog(CatalogCell::Revision(catalog)) = source.value else {
            return Err(err("invalid managed Iceberg catalog revision"));
        };
        if source.revision > version || !crate::source::iceberg::serving(&catalog, tenant) {
            return Err(err("invalid managed Iceberg catalog owner"));
        }
        self.require_catalog_configuration(Some(&catalog))?;
        Ok(())
    }

    fn iceberg_record(&mut self, key: Vec<u8>, version: u64) -> io::Result<SourceCell> {
        let Some(source) = self.optional_record(key)? else {
            return Err(err("missing managed Iceberg binding"));
        };
        if source.revision != version {
            return Err(err("managed Iceberg row and index revision mismatch"));
        }
        let SourceRelativeValue::Source(cell) = source.value else {
            return Err(err("invalid managed Iceberg binding"));
        };
        Ok(cell)
    }

    pub(super) fn check_iceberg(&mut self, version: u64, cell: &SourceCell) -> io::Result<()> {
        let g = self.generation;
        match cell {
            SourceCell::ManagedIcebergNamespace(n) => self.iceberg_catalog(
                version,
                &n.tenant,
                &n.catalog,
                &n.catalog_incarnation,
                n.catalog_revision,
            )?,
            SourceCell::ManagedIcebergTable(t) => {
                self.iceberg_catalog(
                    version,
                    &t.tenant,
                    &t.catalog,
                    &t.catalog_incarnation,
                    t.catalog_revision,
                )?;
                let key = namespace_key(
                    g,
                    &t.tenant,
                    &t.catalog,
                    &t.catalog_incarnation,
                    &t.namespace,
                )
                .map_err(err)?;
                if !matches!(self.source(key)?, SourceCell::ManagedIcebergNamespace(_)) {
                    return Err(err(
                        "managed Iceberg table lacks selected namespace binding",
                    ));
                }
                for index in crate::source::iceberg::identity::live_indexes(t) {
                    if self.iceberg_record(index.key(g).map_err(err)?, version)? != index {
                        return Err(err("managed Iceberg index differs from primary"));
                    }
                }
                // A live ordinary SQL table is not established by a catalog pointer alone.
                // Verify its latest retained native receipt in both directions; each
                // positive receipt independently verifies the preceding immutable link.
                if t.head_revision >= 2 && t.generated.is_none() {
                    use meta_protocol::managed::iceberg::{IcebergSnapshot, OrdinaryFirstHistory, OrdinaryPositiveHistory};
                    let first = self.optional_related(OrdinaryFirstHistory::table_key(g, t).map_err(err)?)?;
                    if let Some(first) = first {
                        let SourceRelativeValue::Source(SourceCell::OrdinaryIcebergFirstHistory(first)) = first else {
                            return Err(err("ordinary Iceberg history has the wrong record type"));
                        };
                        let (digest, at) = if t.head_revision == 2 {
                            (first.accepted_head_sha256, first.accepted_at)
                        } else {
                            let key = OrdinaryPositiveHistory::table_key(g, t, t.head_revision).map_err(err)?;
                            let SourceCell::OrdinaryIcebergPositiveHistory(latest) = self.source(key)? else {
                                return Err(err("positive Iceberg head lacks its own immutable receipt"));
                            };
                            (latest.accepted_head_sha256, latest.accepted_at)
                        };
                        let key = meta_protocol::source::publication::source_head_identity_key(
                            g, &t.table_identity(), &t.catalog_incarnation).map_err(err)?;
                        let SourceCell::IcebergHead(head) = self.iceberg_record(key, at.index)? else {
                            return Err(err("ordinary Iceberg head lacks its SDK original"));
                        };
                        let native = head.accepted.as_ref().ok_or_else(|| err("ordinary Iceberg head is not accepted"))?;
                        let selected = IcebergSnapshot { head_revision: t.head_revision,
                            snapshot_id: native.snapshot_id, head_sha256: digest };
                        selected.require_head(t, &head).map_err(err)?;
                    }
                }
                if let Some(generated) = &t.generated {
                    for binding in &generated.models {
                        let key =
                            meta_protocol::source::embedding::key(g, &t.tenant, &binding.name)
                                .map_err(err)?;
                        let SourceCell::Embedding(model) = self.source(key)? else {
                            return Err(err("missing referenced model"));
                        };
                        if model.incarnation != binding.incarnation
                            || model.dimension != binding.dimension
                            || model.version < binding.version
                            || (model.version == binding.version
                                && !binding.matches(&model).map_err(err)?)
                        {
                            return Err(err("invalid generated column model identity"));
                        }
                    }
                }
            }
            SourceCell::GeneratedWork(work) => {
                use meta_protocol::journal::{
                    acceptance::{query_acceptance_key, QueryJournalRecord},
                    provider::MAX_JOURNAL_EVENT_BYTES,
                };
                let key = query_acceptance_key(g, &work.owner.execution_id).map_err(err)?;
                let (_, record) =
                    QueryJournalRecord::decode(&self.raw(&key)?, MAX_JOURNAL_EVENT_BYTES)
                        .map_err(err)?;
                record.require_at(self.applied_log).map_err(err)?;
                let link = record
                    .write_commit()
                    .ok_or_else(|| err("missing generated commit"))?;
                if link.committed_at.index != version
                    || link.generated_work().map_err(err)?.as_ref() != Some(work.as_ref())
                {
                    return Err(err("orphan generated work index"));
                }
            }
            SourceCell::ModelReference(reference) => {
                let uuid = meta_protocol::managed::iceberg::table_uuid_key(g, reference.table_uuid)
                    .map_err(err)?;
                let SourceCell::IcebergUuid(id) = self.iceberg_record(uuid, version)? else {
                    return Err(err("generated model missing UUID"));
                };
                let IcebergIdentity::Current { binding: b, .. } = id.as_ref() else {
                    return Err(err("retained Iceberg table still references a model"));
                };
                let key = table_key(
                    g,
                    &b.tenant,
                    &b.catalog,
                    &b.catalog_incarnation,
                    &b.namespace,
                    &b.table,
                )
                .map_err(err)?;
                let SourceCell::ManagedIcebergTable(table) = self.iceberg_record(key, version)?
                else {
                    return Err(err("missing generated Iceberg table"));
                };
                if !table.model_references().any(|r| r == **reference) {
                    return Err(err("orphan generated model index"));
                }
            }
            SourceCell::IcebergUuid(id) | SourceCell::IcebergRoot(id) => {
                let peer = if matches!(cell, SourceCell::IcebergUuid(_)) {
                    SourceCell::IcebergRoot(id.clone())
                } else {
                    SourceCell::IcebergUuid(id.clone())
                };
                if self.iceberg_record(peer.key(g).map_err(err)?, version)? != peer {
                    return Err(err("managed Iceberg root and UUID differ"));
                }
                if let IcebergIdentity::Current { binding: b, .. } = id.as_ref() {
                    let key = table_key(
                        g,
                        &b.tenant,
                        &b.catalog,
                        &b.catalog_incarnation,
                        &b.namespace,
                        &b.table,
                    )
                    .map_err(err)?;
                    let SourceCell::ManagedIcebergTable(table) =
                        self.iceberg_record(key, version)?
                    else {
                        return Err(err("managed Iceberg index lacks primary"));
                    };
                    if table.identity() != **id {
                        return Err(err("managed Iceberg index points to another table"));
                    }
                }
            }
            _ => return Err(err("invalid managed Iceberg row kind")),
        }
        Ok(())
    }
}
