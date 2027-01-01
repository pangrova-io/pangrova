//! Original source/security snapshot closure. Each record links to exact
//! selected canonical records from the same inactive/pinned generation.
//! No provider IO, current ACL replay override, or compatibility row parser.
mod generation;
mod event_merge;
mod index_retirement;
mod index_text_commit;
mod compaction;
mod maintenance;
mod external;
mod file;
mod iceberg;
mod lineage;
mod materialization;
mod iceberg_seed;
mod ordinary_native;
mod private_materialization_native;
mod paimon;
mod lance_quality;
mod lance_blob_reader;
mod lance_official_btree;
mod lance_projection;
mod lance_read_control;
mod quality;
mod security_audit;
mod semantic;

mod exact;
use meta_protocol::{
    command::InstantValue,
    managed::format::{
        ManagedFormat, ManagedFormatHead, ManagedFormatIdentity, ManagedFormatJournalPhase,
        NativeNameIndex, PaimonReferenceRevision,
    },
    object::transfer::require_historical_actor,
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source::acl::{AclCell, AclIdentity},
    source::catalog::{self as catalog, CatalogCell},
    source::publication::{
        self as source, NativeWriteFinalization, SourceCell, SourceIdentity, SourceRelativeRecord,
        SourceRelativeValue, WriteState,
    },
    source::session::{self as sql, SqlSessionCell},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}
fn original_native_phase_precedes_revocation(
    active: bool,
    revision: u64,
    at: meta_protocol::storage::PersistedLogId,
) -> bool {
    active || revision > at.index
}
/// One pinned policy and independently verified provider qualification.
/// Only an already verified pair may populate the initial roster proof.
pub(super) struct VerifiedCatalog {
    provider: meta_protocol::source::policy::CatalogConfigProviderPolicy,
    capacity: meta_protocol::source::budget::SourceDomainBudget,
    acceptance: [u8; 32],
}

impl VerifiedCatalog {
    pub(super) fn verify(
        policy: &meta_protocol::source::policy::SourceScopePolicy,
        qualifier: &meta_protocol::source::qualification::InstallCatalogConfigQualification,
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<Self> {
        Ok(Self {
            provider: policy.catalog_config_provider.clone(),
            capacity: policy.domain_budget().map_err(err)?,
            acceptance: qualifier.verify(policy, provider).map_err(err)?,
        })
    }
}

/// All per-record checks are bounded independently. Global uniqueness and
/// grant-child index equality are streamed separately by the aggregate below.
pub struct SourceSnapshotContext<'a, 'b> {
    view: &'a ReadView<'b>,
    projected: &'a [(Vec<u8>, Vec<u8>)],
    generation: u64,
    applied: u64,
    applied_log: meta_protocol::storage::PersistedLogId,
    clock: InstantValue,
    provider: &'a rustls::crypto::CryptoProvider,
    remaining_records: usize,
    remaining_bytes: usize,
    catalog: Option<VerifiedCatalog>,
}
impl<'a, 'b> SourceSnapshotContext<'a, 'b> {
    pub fn new(
        view: &'a ReadView<'b>,
        generation: u64,
        applied: meta_protocol::storage::PersistedLogId,
        clock: InstantValue,
        provider: &'a rustls::crypto::CryptoProvider,
        records: usize,
        bytes: usize,
    ) -> io::Result<Self> {
        if generation == 0 || applied.index == 0 || records == 0 || bytes == 0 {
            return Err(err("source snapshot proof bounds"));
        }
        clock.validate().map_err(err)?;
        Ok(Self {
            view,
            projected: &[],
            generation,
            applied: applied.index,
            applied_log: applied,
            clock,
            provider,
            remaining_records: records,
            remaining_bytes: bytes,
            catalog: None,
        })
    }
    /// Page projection is already canonical, strictly increasing and bounded.
    /// References outside that suffix still come from the pinned database.
    pub(super) fn with_initial_roster(
        mut self,
        catalog: VerifiedCatalog,
        rows: &'a [(Vec<u8>, Vec<u8>)],
    ) -> Self {
        self.catalog = Some(catalog);
        self.projected = rows;
        self
    }
    fn historical_actor(
        &mut self,
        role: RootActorRole,
        certificate: [u8; 32],
        original: u64,
        at: PersistedLogId,
    ) -> io::Result<RootActorEnrollment> {
        let raw =
            self.raw(&directory::actor_enrollment_key(self.generation, certificate).map_err(err)?)?;
        let (rev, enrollment) = RootActorEnrollment::decode(&raw).map_err(err)?;
        let key = RootActorProcess::for_actor(&enrollment)
            .map_err(err)?
            .key(self.generation)
            .map_err(err)?;
        let (process_rev, process) = RootActorProcess::decode(&self.raw(&key)?).map_err(err)?;
        require_historical_actor(
            at,
            self.applied_log,
            original,
            role,
            certificate,
            rev,
            &enrollment,
            process_rev,
            &process,
        )
        .map_err(err)?;
        Ok(enrollment)
    }

    fn optional_raw(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.remaining_records = self
            .remaining_records
            .checked_sub(1)
            .ok_or_else(|| err("source snapshot reference count exhausted"))?;
        let raw = match self
            .projected
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
        {
            Ok(index) => Some(self.projected[index].1.clone()),
            Err(_) => self
                .view
                .read(Family::State, key)
                .map_err(io::Error::other)?,
        };
        self.remaining_bytes = self
            .remaining_bytes
            .checked_sub(key.len())
            .and_then(|n| n.checked_sub(raw.as_ref().map_or(0, Vec::len)))
            .ok_or_else(|| err("source snapshot reference bytes exhausted"))?;
        Ok(raw)
    }
    fn raw(&mut self, key: &[u8]) -> io::Result<Vec<u8>> {
        self.optional_raw(key)?
            .ok_or_else(|| err("source snapshot missing referenced primary"))
    }
    fn optional_record(&mut self, key: Vec<u8>) -> io::Result<Option<SourceRelativeRecord>> {
        let Some(raw) = self.optional_raw(&key)? else {
            return Ok(None);
        };
        let v = source::validate_source_relative_record(
            false,
            key.get(9..)
                .ok_or_else(|| err("invalid source relative key"))?,
            &raw,
        )
        .map_err(err)?;
        if v.revision > self.applied || v.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
            return Err(err(
                "source snapshot related record outside selected boundary",
            ));
        }
        Ok(Some(v))
    }
    fn optional_related(&mut self, key: Vec<u8>) -> io::Result<Option<SourceRelativeValue>> {
        Ok(self.optional_record(key)?.map(|record| record.value))
    }
    fn related(&mut self, key: Vec<u8>) -> io::Result<SourceRelativeValue> {
        self.optional_related(key)?
            .ok_or_else(|| err("source snapshot missing referenced primary"))
    }
    fn acl(&mut self, id: AclIdentity) -> io::Result<AclCell> {
        let SourceRelativeValue::Acl(v) = self.related(id.key(self.generation).map_err(err)?)?
        else {
            return Err(err("source snapshot ACL kind mismatch"));
        };
        Ok(v)
    }
    fn session(&mut self, key: Vec<u8>) -> io::Result<SqlSessionCell> {
        let SourceRelativeValue::Session(v) = self.related(key)? else {
            return Err(err("source snapshot session kind mismatch"));
        };
        Ok(v)
    }
    fn training_sources(&mut self, row: &meta_protocol::source::training::Row) -> io::Result<()> {
        use meta_protocol::source::{paimon::publication, training::Cell};
        if row.control.export_release_claimed {self.check_dataset_release(row)?;}

        for original in row.holds.iter().filter_map(|hold| hold.paimon.as_ref()) {
            let key = publication::version_key(self.generation, &original.table, original.snapshot)
                .map_err(err)?;
            let retained = self.source(key)?;
            let version = publication::version(&retained).map_err(err)?;
            if version.pointer.uuid != original.table || version.pointer.snapshot != original.snapshot
                || version.pointer.reference.0 != original.reference
                || version.fingerprint != original.fingerprint
            {
                return Err(err("Dataset Paimon hold differs from accepted publication"));
            }
        }
        let Some(media) = &row.control.publication else { return Ok(()) };
        for (index, input) in media.inputs.iter().enumerate() {
            let key = &input.key;
            if key.tenant != row.id.tenant || key == &row.id
                || index != 0 && (key.catalog != row.id.catalog || key.schema != row.id.schema
                    || key.dataset != row.id.dataset || key.version >= row.id.version)
            {
                return Err(err("invalid Dataset media ancestry"));
            }
            let SourceCell::TrainingDataset(parent) = self.source(key.key(self.generation).map_err(err)?)?
            else {
                return Err(err("orphan Dataset media source"));
            };
            let Cell::Version(original) = parent.as_ref() else {
                return Err(err("expected Dataset media primary"));
            };
            let Some(proof) = &original.control.publication else {
                return Err(err("missing Dataset media release"));
            };
            // Withdrawals must survive a restart. Verify historical membership, not current permission.
            if original.id != *key || proof.release != input.release
                || index == 0 && original.expires < row.expires
                || input.required.iter().any(|id| proof.approved.binary_search(id).is_err())
            {
                return Err(err("inconsistent Dataset media source"));
            }
        }
        Ok(())
    }

    fn source(&mut self, key: Vec<u8>) -> io::Result<SourceCell> {
        let SourceRelativeValue::Source(v) = self.related(key)? else {
            return Err(err("source snapshot publication kind mismatch"));
        };
        Ok(v)
    }
    fn require_catalog_configuration(
        &mut self,
        c: Option<&catalog::CatalogDescriptor>,
    ) -> io::Result<&VerifiedCatalog> {
        if self.catalog.is_none() {
            use meta_protocol::{
                source::policy::{source_scope_policy_key, SourceScopePolicy},
                source::qualification::{
                    catalog_config_qualification_key, InstallCatalogConfigQualification,
                },
            };
            let policy_key = source_scope_policy_key(self.generation).map_err(err)?;
            let qualifier_key = catalog_config_qualification_key(self.generation).map_err(err)?;
            let (policy_revision, policy) =
                SourceScopePolicy::decode(&self.raw(&policy_key)?).map_err(err)?;
            let (qualifier_revision, qualifier) =
                InstallCatalogConfigQualification::decode(&self.raw(&qualifier_key)?)
                    .map_err(err)?;
            if policy_revision > qualifier_revision || qualifier_revision > self.applied {
                return Err(err("catalog qualification outside selected policy"));
            }
            self.catalog = Some(VerifiedCatalog::verify(&policy, &qualifier, self.provider)?);
        }
        let catalog = self
            .catalog
            .as_ref()
            .ok_or_else(|| err("missing catalog provider"))?;
        if let Some(c) = c {
            catalog.provider.require_descriptor(c).map_err(err)?;
        }
        Ok(catalog)
    }
    fn catalog_revision(&mut self, identity: &SourceIdentity) -> io::Result<()> {
        let SourceRelativeValue::Catalog(CatalogCell::Revision(c)) = self.related(
            catalog::catalog_revision_key(
                self.generation,
                &identity.table.catalog,
                &identity.deployment_incarnation,
                identity.deployment_revision,
            )
            .map_err(err)?,
        )?
        else {
            return Err(err("source snapshot missing immutable catalog revision"));
        };
        self.require_catalog_configuration(Some(&c))?;
        c.require_lance_source(
            &identity.table,
            &identity.deployment_incarnation,
            identity.deployment_revision,
            &identity.dataset_uri,
        )
        .map_err(err)
    }
    fn native_historical_actor(
        &mut self,
        actor: &meta_protocol::managed::slots::NativeSlotActor,
        at: meta_protocol::storage::PersistedLogId,
    ) -> io::Result<RootActorEnrollment> {
        use sha2::{Digest, Sha256};
        let raw = self.raw(
            &directory::actor_enrollment_key(self.generation, actor.certificate_sha256)
                .map_err(err)?,
        )?;
        let (revision, enrollment) = RootActorEnrollment::decode(&raw).map_err(err)?;
        let expected = RootActorProcess::for_actor(&enrollment).map_err(err)?;
        let process_raw = self.raw(&expected.key(self.generation).map_err(err)?)?;
        let (process_revision, process) = RootActorProcess::decode(&process_raw).map_err(err)?;
        if revision > self.applied
            || revision < actor.enrollment_revision
            || actor.enrollment_revision > at.index
            || !original_native_phase_precedes_revocation(enrollment.active, revision, at)
            || enrollment.certificate_sha256 != actor.certificate_sha256
            || process_revision != actor.enrollment_revision
            || process_revision > revision
            || process != expected
            || <[u8; 32]>::from(Sha256::digest(&process_raw)) != actor.permanent_process_sha256
        {
            return Err(err("native historical actor/process evidence differs"));
        }
        Ok(enrollment)
    }
    fn native_slot_actor_history(
        &mut self,
        write: &meta_protocol::managed::format::ManagedFormatWrite,
        slot: &meta_protocol::managed::slots::NativeSlot,
    ) -> io::Result<()> {
        use meta_protocol::managed::slots::NativeSlotPhase;
        let (start, admission, ack, verified) = match &slot.phase {
            NativeSlotPhase::Reserved => return Ok(()),
            NativeSlotPhase::Started(v) => (v, None, None, None),
            NativeSlotPhase::Admitted(v) => (&v.start, Some(v), None, None),
            NativeSlotPhase::Acknowledged(v) => {
                (&v.admission.start, Some(&v.admission), Some(v), None)
            }
            NativeSlotPhase::Verified(v) => (
                &v.ack.admission.start,
                Some(&v.ack.admission),
                Some(&v.ack),
                Some(v),
            ),
        };
        let producer = self.native_historical_actor(&start.actor, start.at)?;
        if producer.role != RootActorRole::Coordinator
            || producer.logical_id != write.owner.owner_id
            || producer.process_incarnation != write.owner.owner_incarnation
        {
            return Err(err("native original START historical owner differs"));
        }
        let provider = if let Some(a) = admission {
            Some(self.native_historical_actor(&a.provider, a.at)?)
        } else {
            None
        };
        if let Some(a) = ack {
            self.native_historical_actor(&a.admission.provider, a.at)?;
        }
        if let Some(v) = verified {
            let observer = self.native_historical_actor(&v.observer, v.at)?;
            if observer.process_incarnation == producer.process_incarnation
                || provider
                    .as_ref()
                    .is_some_and(|p| p.process_incarnation == observer.process_incarnation)
            {
                return Err(err("native independent observer physical process differs"));
            }
        }
        Ok(())
    }
    fn managed_head(
        &mut self,
        id: &ManagedFormatIdentity,
        format: ManagedFormat,
    ) -> io::Result<ManagedFormatHead> {
        let key = source::source_head_identity_key(
            self.generation,
            &id.table,
            &id.deployment_incarnation,
        )
        .map_err(err)?;
        let head = match self.source(key)? {
            SourceCell::IcebergHead(v) => ManagedFormatHead::Iceberg(*v),
            SourceCell::PaimonHead(v) => ManagedFormatHead::Paimon(*v),
            _ => return Err(err("managed format head kind differs")),
        };
        if head.format() != format || head.identity() != id {
            return Err(err("managed format head identity differs"));
        }
        Ok(head)
    }
    fn managed_identity(
        &mut self,
        id: &ManagedFormatIdentity,
        format: ManagedFormat,
    ) -> io::Result<()> {
        let SourceRelativeValue::Catalog(CatalogCell::Revision(c)) = self.related(
            catalog::catalog_revision_key(
                self.generation,
                &id.table.catalog,
                &id.deployment_incarnation,
                id.deployment_revision,
            )
            .map_err(err)?,
        )?
        else {
            return Err(err("managed format missing immutable catalog revision"));
        };
        self.require_catalog_configuration(Some(&c))?;
        id.require_catalog_projection(format, &c).map_err(err)
    }
    fn managed_indexes(
        &mut self,
        id: &ManagedFormatIdentity,
        format: ManagedFormat,
    ) -> io::Result<()> {
        self.managed_identity(id, format)?;
        for expected in NativeNameIndex::for_head(id, format).map_err(err)? {
            let SourceCell::NativeNameIndex(actual) = self
                .source(source::native_name_index_key(self.generation, &expected).map_err(err)?)?
            else {
                return Err(err(
                    "managed format missing original native uniqueness index",
                ));
            };
            if actual != expected {
                return Err(err("native uniqueness index differs"));
            }
        }
        Ok(())
    }
    pub fn check(&mut self, record: &SourceRelativeRecord) -> io::Result<()> {
        if record.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE || record.revision > self.applied {
            return Err(err("source snapshot scope/revision mismatch"));
        }
        // A fresh enrollment can restore its original empty custody head. It cannot by itself
        // restore a published native table, journal or index without its complete issuance chain.
        if matches!(
            &record.value,
            SourceRelativeValue::Source(
                SourceCell::IcebergHead(_)
                    | SourceCell::PaimonHead(_)
                    | SourceCell::NativeNameIndex(_)
            )
        ) || matches!(&record.value, SourceRelativeValue::Source(SourceCell::ManagedFormatJournal(j)) if !matches!(j.phase, ManagedFormatJournalPhase::PendingNeverDispatched|ManagedFormatJournalPhase::Staging{..})) {
            return Err(err("managed native authority requires qualified original SDK and external recovery proof"));
        }
        match &record.value {
            SourceRelativeValue::Source(SourceCell::LanceBlobReadControl(v))=>self.check_lance_read_control(record.revision,v)?,
            SourceRelativeValue::Source(SourceCell::LanceBlobReader(cell))=>{self.check_lance_blob_reader(record.revision,cell)?}
            SourceRelativeValue::Source(SourceCell::LanceQualityReader(cell)) => self.check_lance_quality_reader(record.revision,cell)?,
            SourceRelativeValue::Source(SourceCell::PaimonQualityReader(cell)) => {
                self.check_paimon_quality_reader(record.revision, cell)?
            }
            SourceRelativeValue::Source(SourceCell::LanceOfficialBtree(cell)) => self.check_lance_official_btree(record.revision,cell)?,
            SourceRelativeValue::Source(SourceCell::PaimonReader(cell)) => {
                self.check_paimon_reader(record.revision, cell)?
            }
            SourceRelativeValue::Source(SourceCell::PaimonEvolution(e)) => {
                self.check_evolution(record.revision, e)?
            }
            SourceRelativeValue::Source(SourceCell::Paimon(cell)) => {
                self.check_paimon(record.revision, cell)?
            }
            SourceRelativeValue::Source(SourceCell::SecurityAudit(cell)) => {
                self.check_security_audit(record.revision, cell)?
            }
            SourceRelativeValue::Source(SourceCell::TableMaintenance(cell)) => {
                self.check_maintenance(cell)?
            }
            SourceRelativeValue::Source(SourceCell::PaimonPointer(pointer)) => {
                self.check_paimon_pointer(record.revision, pointer)?
            }
            SourceRelativeValue::Source(SourceCell::PaimonPublication(cell)) => {
                self.check_paimon_publication(record.revision, cell)?
            }
            SourceRelativeValue::Source(SourceCell::Generation(cell)) => {
                self.check_generation(record.revision, cell)?
            }
            SourceRelativeValue::Source(SourceCell::CompactionPage(cell)) => {
                self.check_compaction(record.revision, cell)?
            }
            SourceRelativeValue::Lineage(cell) => self.check_lineage(record.revision, cell)?,
            SourceRelativeValue::Materialization(cell) => {
                self.check_materialization(record.revision, cell)?
            }
            SourceRelativeValue::Quality(cell) => self.check_quality(record.revision, cell)?,
            SourceRelativeValue::Semantic(cell) => self.check_semantic(record.revision, cell)?,
            SourceRelativeValue::Budget(b) => {
                let expected = self.require_catalog_configuration(None)?.capacity;
                if b.max_records != expected.max_records
                    || b.max_bytes != expected.max_bytes
                    || b.max_catalog_records != expected.max_catalog_records
                    || b.max_catalog_bytes != expected.max_catalog_bytes
                {
                    return Err(err(
                        "source snapshot domain budget differs from exact committed scope policy",
                    ));
                }
            }
            SourceRelativeValue::Acl(cell) => match cell {
                AclCell::AuthorizationRevision(_)
                | AclCell::GrantChildren(_)
                | AclCell::RoleGrants(_) => {}
                AclCell::PrivilegeRecord { tenant, record, .. } => {
                    self.acl(AclIdentity::Tenant(tenant.clone()))?;
                    let AclCell::AuthorizationRevision(revision) =
                        self.acl(AclIdentity::AuthorizationRevision)?
                    else {
                        return Err(err("missing ACL revision"));
                    };
                    if record.authorization_revision > revision {
                        return Err(err("future privilege receipt"));
                    }
                }
                AclCell::Delegations(row) => {
                    self.acl(AclIdentity::Tenant(row.tenant.clone()))?;
                    let AclCell::RoleGrants(base) =
                        self.acl(AclIdentity::RoleGrants(row.role.clone()))?
                    else {
                        return Err(err("missing role"));
                    };
                    row.effective(base).map_err(err)?;
                    for g in &row.issued {
                        if let Some((id, digest)) = row.external_reads.get(&g.id) {
                            self.check_external_grant(&row.tenant, g, id, digest)?;
                        }
                        if let Some((space_type,catalog,schema,name)) = g.bound_space() {
                            let file_space_id = *row.spaces.get(&g.id)
                                .ok_or_else(||err("missing delegated file identity"))?;
                            let index = meta_protocol::source::file::FileSpaceNameIndex {
                                space_type, catalog:catalog.into(),schema:schema.into(),name:name.into(),file_space_id,
                            };
                            self.check_file_assignment(&index,record.revision)?;
                        }
                        if let Some(profile) = g.bound_profile() {
                            let id = row
                                .profiles
                                .get(&g.id)
                                .ok_or_else(|| err("missing exact profile grant incarnation"))?;
                            let key = meta_protocol::source::file::storage_profile_key(
                                self.generation,
                                profile,
                                id,
                                1,
                            )
                            .map_err(err)?;
                            let SourceCell::StorageProfile(state) = self.source(key)? else {
                                return Err(err("missing original profile grant target"));
                            };
                            if state.incarnation_id != *id || state.definition.name != profile {
                                return Err(err("profile grant target mismatch"));
                            }
                        }
                        if !matches!(self.acl(AclIdentity::GrantLocation(g.id))?,AclCell::GrantLocation{role,tenant,..} if tenant==row.tenant && role==row.role)
                        {
                            return Err(err("missing tenant grant location"));
                        }
                    }
                }
                AclCell::GrantLocation { id, tenant, role } => {
                    let AclCell::Delegations(row) =
                        self.acl(AclIdentity::Delegations(tenant.clone(), role.clone()))?
                    else {
                        return Err(err("missing tenant grant row"));
                    };
                    if row.issued.binary_search_by_key(id, |g| g.id).is_err() {
                        return Err(err("orphan tenant grant location"));
                    }
                }
                AclCell::GeneratedWrite(_) | AclCell::OrdinaryFirstWrite(_) => {
                    let (table,incarnation,subject,revision,roles,claimed)=match cell{
                        AclCell::GeneratedWrite(p)=>(&p.table,&p.catalog_incarnation,&p.principal,p.authorization_revision,&p.direct_roles,p.claimed),
                        AclCell::OrdinaryFirstWrite(p)=>(&p.table,&p.catalog_incarnation,&p.principal,p.authorization_revision,&p.direct_roles,p.claimed),
                        _=>unreachable!(),
                    };
                    let AclCell::AuthorizationRevision(current) =
                        self.acl(AclIdentity::AuthorizationRevision)?
                    else {
                        return Err(err("missing write policy authorization revision"));
                    };
                    if current < revision {
                        return Err(err("future Iceberg write policy"));
                    }
                    if current == revision {
                        self.acl(AclIdentity::Membership(
                            table.tenant.clone(),
                            subject.clone(),
                        ))?;
                        let AclCell::DirectRoles(assigned) =
                            self.acl(AclIdentity::DirectRoles(subject.clone()))?
                        else {
                            return Err(err("missing Iceberg write subject"));
                        };
                        if assigned.roles != *roles {
                            return Err(err("Iceberg write policy role mismatch"));
                        }
                    }
                    if let Some(uuid) = claimed {
                        use meta_protocol::managed::iceberg::{table_uuid_key, IcebergIdentity};
                        let SourceCell::IcebergUuid(binding) =
                            self.source(table_uuid_key(self.generation, uuid).map_err(err)?)?
                        else {
                            return Err(err("missing claimed Iceberg write UUID"));
                        };
                        if let IcebergIdentity::Current {
                            binding: address, ..
                        } = binding.as_ref()
                        {
                            if address.tenant != table.tenant
                                || address.catalog != table.catalog
                                || address.catalog_incarnation != *incarnation
                            {
                                return Err(err(
                                    "Iceberg write policy belongs to another table catalog",
                                ));
                            }
                        }
                    }
                }
                AclCell::LanceProtectedRead(p) => {
                    use meta_protocol::source::lance::{declaration_key,Slot};
                    use meta_protocol::root::genesis::{RootGenesisCommitment,ROOT_GENESIS_KEY};
                    let marker=RootGenesisCommitment::decode(&crate::preimage::need(self.view,Family::HardState,ROOT_GENESIS_KEY)?).map_err(err)?;
                    p.verify(self.provider,marker.operator_signer_sha256).map_err(err)?;
                    let AclCell::AuthorizationRevision(current)=self.acl(AclIdentity::AuthorizationRevision)? else{return Err(err("missing protected Lance ACL revision"));};
                    let key=declaration_key(self.generation,p.source.table_uuid().map_err(err)?).map_err(err)?;
                    let SourceCell::LanceDeclaration(d)=self.source(key)? else{return Err(err("missing original protected Lance declaration"));};
                    let Slot::Document(d)=*d else{return Err(err("wrong protected Lance declaration kind"));};
                    if current<=p.expected_authorization_revision || d.source!=p.source || d.schema_sha256!=p.schema_sha256
                        || d.declaration_sha256!=p.declaration_sha256 {return Err(err("protected Lance ACL differs from its immutable declaration"));}
                    let uuid=p.source.table_uuid().map_err(err)?;
                    if p.original_is_blob {
                        let SourceCell::BlobRetentionOrigin(o)=self.source(meta_protocol::source::lance::retention::Origin::key_for(
                            self.generation,uuid,p.original_version).map_err(err)?)? else{return Err(err("missing protected accepted Blob origin"));};
                        let SourceCell::Reservation(r)=self.source(source::original_reservation_key(self.generation,&o.fingerprint).map_err(err)?)? else{return Err(err("missing protected Blob acceptance"));};
                        if o.table!=uuid || o.version!=p.original_version || o.fingerprint!=p.original_fingerprint || r.source!=p.source
                            || !o.matches(&r).map_err(err)? || r.candidate.manifest.content_sha256!=p.original_manifest {return Err(err("protected Blob original changed"));}
                    }else{
                        use meta_protocol::source::ordinary;
                        let SourceCell::LanceVersion(v)=self.source(ordinary::version_key(self.generation,uuid,p.original_version).map_err(err)?)? else{return Err(err("missing protected ordinary version"));};
                        let SourceCell::LancePublication(row)=self.source(ordinary::publication_key(self.generation,&v.execution).map_err(err)?)? else{return Err(err("missing protected ordinary publication"));};
                        let native=row.root().map_err(err)?;
                        if row.source!=p.source || ordinary::Version::accepted(&row).map_err(err)?!=v || v.version!=p.original_version
                            || native.fingerprint!=p.original_fingerprint || native.manifest.content_sha256!=p.original_manifest {return Err(err("protected ordinary original changed"));}
                    }
                }
                AclCell::PrivatePaimonCatalog(slot) => {
                    let AclCell::AuthorizationRevision(rev) = self.acl(AclIdentity::AuthorizationRevision)? else { return Err(err("missing private catalog grant revision")); };
                    if slot.auth_revision > rev { return Err(err("future private catalog grant")); }
                    if slot.auth_revision == rev {
                        self.acl(AclIdentity::Membership(slot.tenant.clone(),slot.operator.clone()))?;
                        let AclCell::DirectRoles(actor) = self.acl(AclIdentity::DirectRoles(slot.operator.clone()))? else {
                            return Err(err("missing private catalog subject"));
                        };
                        if slot.roles != actor.roles { return Err(err("private catalog operator roles changed")); }
                    }
                }
                AclCell::PrivatePaimon(slot) => {
                    use meta_protocol::{journal::{acceptance::{query_acceptance_key, QueryJournalRecord},provider::MAX_JOURNAL_EVENT_BYTES},
                        source::{catalog::{catalog_revision_key, CatalogCell}, paimon::{schema_key, PaimonCell},
                        query::{admission_key, OriginalQueryAdmission}}};
                    let AclCell::AuthorizationRevision(current) = self.acl(AclIdentity::AuthorizationRevision)? else {
                        return Err(err("missing private Paimon authorization revision"));
                    };
                    if slot.authorization_revision > current { return Err(err("future private Paimon enrollment")); }
                    if slot.authorization_revision == current {
                        self.acl(AclIdentity::Membership(slot.table.tenant.clone(), slot.principal.clone()))?;
                        let AclCell::DirectRoles(roles) = self.acl(AclIdentity::DirectRoles(slot.principal.clone()))? else {
                            return Err(err("missing private Paimon enrollment subject"));
                        };
                        if roles.roles != slot.roles { return Err(err("private Paimon enrollment subject changed")); }
                    }
                    if let Some((uuid, schema, accepted)) = slot.claimed {
                        let SourceCell::Paimon(bound) = self.source(schema_key(self.generation, uuid).map_err(err)?)? else {
                            return Err(err("missing privately registered Paimon schema"));
                        };
                        let PaimonCell::Schema(d, _, _) = *bound else { return Err(err("wrong private Paimon registration")); };
                        let history = catalog_revision_key(self.generation, &slot.table.catalog, &slot.incarnation, slot.catalog_revision).map_err(err)?;
                        let (_, CatalogCell::Revision(history)) = CatalogCell::decode(&self.raw(&history)?).map_err(err)? else {
                            return Err(err("missing private Paimon descriptor history"));
                        };
                        let query = admission_key(self.generation, d.execution_id.as_bytes()).map_err(err)?;
                        let (_, original) = OriginalQueryAdmission::decode(&self.raw(&query)?).map_err(err)?;
                        let key = query_acceptance_key(self.generation, &d.execution_id).map_err(err)?;
                        let (_, journal) = QueryJournalRecord::decode(&self.raw(&key)?, MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
                        journal.require_at(self.applied_log).map_err(err)?;
                        journal.require_original_admission(&original).map_err(err)?;
                        if d.uuid != uuid || d.schema_sha256 != schema || d.fingerprint != slot.schema_fingerprint || d.table != slot.table
                            || d.incarnation != slot.incarnation || d.owner != slot.principal || d.catalog_revision != slot.catalog_revision
                            || d.identity().require_private_paimon_projection(&history, &history).is_err()
                            || original.owner.principal != slot.principal || original.owner.tenant != slot.table.tenant
                            || original.raw_request_fingerprint != slot.raw_request
                            || !journal.accepted().is_some_and(|v| v.accepted.acceptance_sha256 == accepted)
                        { return Err(err("private Paimon enrollment differs from its original statement, schema or actor")); }
                    }
                }
                AclCell::IcebergRead(_) | AclCell::PaimonRead(_) | AclCell::PaimonRestrictedRead(_) => {
                    if let AclCell::PaimonRead(p) = cell {
                        if let Some((uuid, digest)) = p.claimed {
                            let key = meta_protocol::source::paimon::schema_key(self.generation, uuid)
                                .map_err(err)?;
                            let SourceCell::Paimon(bound) = self.source(key)? else {
                                return Err(err("missing original Paimon read claim"));
                            };
                            let meta_protocol::source::paimon::PaimonCell::Schema(d, _, _) = *bound else {
                                return Err(err("missing claimed Paimon declaration"));
                            };
                            if d.uuid != uuid || d.schema_sha256 != digest || d.table != p.table
                                || d.incarnation != p.catalog_incarnation {
                                return Err(err("Paimon read claim differs from the first occupant"));
                            }
                        }
                    }
                    if let AclCell::PaimonRestrictedRead(p) = cell {
                        if let Some((uuid, digest)) = p.claimed {
                            let key = meta_protocol::source::paimon::schema_key(self.generation, uuid)
                                .map_err(err)?;
                            let SourceCell::Paimon(bound) = self.source(key)? else {
                                return Err(err("missing original restricted Paimon read claim"));
                            };
                            let meta_protocol::source::paimon::PaimonCell::Schema(d, _, _) = *bound else {
                                return Err(err("missing claimed restricted Paimon declaration"));
                            };
                            if d.uuid != uuid || d.schema_sha256 != digest || d.table != p.table
                                || d.incarnation != p.catalog_incarnation {
                                return Err(err("restricted Paimon read claim differs from the first occupant"));
                            }
                        }
                    }
                    let (tenant, principal, revision, roles) = match &cell {
                        AclCell::IcebergRead(p) => (&p.table.tenant, &p.principal, p.authorization_revision, &p.direct_roles),
                        AclCell::PaimonRead(p) => (&p.table.tenant, &p.principal, p.authorization_revision, &p.direct_roles),
                        AclCell::PaimonRestrictedRead(p) => (&p.table.tenant, &p.principal, p.authorization_revision, &p.direct_roles),
                        _ => return Err(err("missing signed read policy")),
                    };
                    // The signed roster can precede native CREATE. An older restriction
                    // remains inert after revocation and must not prevent recovery.
                    let AclCell::AuthorizationRevision(current) =
                        self.acl(AclIdentity::AuthorizationRevision)?
                    else {
                        return Err(err("missing policy authorization revision"));
                    };
                    if current < revision {
                        return Err(err("future table read policy"));
                    }
                    if current == revision {
                        self.acl(AclIdentity::Membership(
                            tenant.clone(),
                            principal.clone(),
                        ))?;
                        let AclCell::DirectRoles(r) =
                            self.acl(AclIdentity::DirectRoles(principal.clone()))?
                        else {
                            return Err(err("missing policy subject"));
                        };
                        if &r.roles != roles {
                            return Err(err("table read policy role mismatch"));
                        }
                    }
                }
                AclCell::Tenant(t) => {
                    let SqlSessionCell::TenantRoster(roster) = self.session(
                        sql::sql_tenant_roster_key(self.generation, &t.tenant).map_err(err)?,
                    )?
                    else {
                        return Err(err("source tenant missing exact SQL session roster"));
                    };
                    roster.require_tenant(&t.tenant).map_err(err)?;
                }
                AclCell::Membership(m) => {
                    self.acl(AclIdentity::Tenant(m.tenant.clone()))?;
                }
                AclCell::DirectRoles(r) => {
                    for role in &r.roles {
                        self.acl(AclIdentity::RoleGrants(role.clone()))?;
                    }
                }
            },
            SourceRelativeValue::Session(cell) => match cell {
                SqlSessionCell::Head(h) => {
                    let SqlSessionCell::Revision(r) = self.session(
                        sql::sql_revision_key(self.generation, h.session_id, h.current_revision)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("session head missing current revision"));
                    };
                    let SqlSessionCell::OpenIndex(i) = self.session(
                        sql::sql_open_index_key(self.generation, &h.owner, &h.open_key_sha256)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("session head missing exact open index"));
                    };
                    let SqlSessionCell::TenantRoster(roster) = self.session(
                        sql::sql_tenant_roster_key(self.generation, &h.owner.tenant)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("session head missing original tenant roster"));
                    };
                    self.acl(AclIdentity::Tenant(h.owner.tenant.clone()))?;
                    roster.require_tenant(&h.owner.tenant).map_err(err)?;
                    let member = roster.active.iter().find(|m| m.session_id == h.session_id);
                    if r.revision != h.current_revision
                        || i.owner != h.owner
                        || i.key_sha256 != h.open_key_sha256
                        || i.session_id != h.session_id
                        || member.is_some_and(|m| m.require_head(&h).is_err())
                        || (h.closed_at.is_none() && h.expires_at > self.clock && member.is_none())
                    {
                        return Err(err("session head/index/roster mismatch"));
                    }
                }
                SqlSessionCell::Revision(r) => {
                    let SqlSessionCell::Head(h) = self
                        .session(sql::sql_head_key(self.generation, r.session_id).map_err(err)?)?
                    else {
                        return Err(err("session revision missing head"));
                    };
                    if r.revision > h.current_revision {
                        return Err(err("session revision beyond current head"));
                    }
                    if r.revision > 0 {
                        self.session(
                            sql::sql_revision_key(self.generation, r.session_id, r.revision - 1)
                                .map_err(err)?,
                        )?;
                    }
                }
                SqlSessionCell::OpenIndex(i) => {
                    let SqlSessionCell::Head(h) = self
                        .session(sql::sql_head_key(self.generation, i.session_id).map_err(err)?)?
                    else {
                        return Err(err("session open index missing head"));
                    };
                    if h.owner != i.owner || h.open_key_sha256 != i.key_sha256 {
                        return Err(err("session open index identity mismatch"));
                    }
                }
                SqlSessionCell::TenantRoster(r) => {
                    let mut counts = BTreeMap::<[u8; 32], usize>::new();
                    for m in &r.active {
                        let SqlSessionCell::Head(h) = self.session(
                            sql::sql_head_key(self.generation, m.session_id).map_err(err)?,
                        )?
                        else {
                            return Err(err("session roster member missing head"));
                        };
                        self.acl(AclIdentity::Tenant(h.owner.tenant.clone()))?;
                        r.require_tenant(&h.owner.tenant).map_err(err)?;
                        m.require_head(&h).map_err(err)?;
                        if m.expires_at > self.clock {
                            let n = counts.entry(m.principal_sha256).or_default();
                            *n += 1;
                            if *n > 8 {
                                return Err(err("session principal quota exceeded"));
                            }
                        }
                    }
                }
            },
            SourceRelativeValue::Admission(a) => {
                if let meta_protocol::source::query::QueryOrigin::Session { id, revision } =
                    a.origin
                {
                    let SqlSessionCell::Head(h) =
                        self.session(sql::sql_head_key(self.generation, id).map_err(err)?)?
                    else {
                        return Err(err("query admission missing session head"));
                    };
                    self.session(
                        sql::sql_revision_key(self.generation, id, revision).map_err(err)?,
                    )?;
                    if h.owner != a.owner
                        || revision > h.current_revision
                        || a.admitted_at < h.opened_at
                        || a.expires_at > h.expires_at
                        || h.closed_at.is_some_and(|closed| closed < a.admitted_at)
                    {
                        return Err(err("query admission original selected session mismatch"));
                    }
                }
            }
            SourceRelativeValue::Subject(s) => {
                let admission_key = meta_protocol::source::query::admission_key(
                    self.generation,
                    &s.query_operation_id,
                )
                .map_err(err)?;
                let admission_raw = self.raw(&admission_key)?;
                let admission = source::validate_source_relative_record(
                    false,
                    &admission_key[9..],
                    &admission_raw,
                )
                .map_err(err)?;
                if admission.revision >= record.revision {
                    return Err(err("subject predates original query admission"));
                }
                let SourceRelativeValue::Admission(a) = admission.value else {
                    return Err(err("subject missing original query admission"));
                };
                let original = a.evidence().map_err(err)?;
                let raw = self.raw(
                    &directory::actor_enrollment_key(self.generation, s.issuer_certificate_sha256)
                        .map_err(err)?,
                )?;
                let (revision, issuer) = RootActorEnrollment::decode(&raw).map_err(err)?;
                let process = RootActorProcess::for_actor(&issuer).map_err(err)?;
                let (pr, index) = RootActorProcess::decode(
                    &self.raw(&process.key(self.generation).map_err(err)?)?,
                )
                .map_err(err)?;
                // Historical admitted subject remains valid evidence when the original
                // issuer is revoked; current use still rechecks the active issuer.
                if revision > self.applied
                    || revision < s.issuer_enrollment_revision
                    || pr != s.issuer_enrollment_revision
                    || pr >= record.revision
                    || index != process
                    || (if issuer.active {
                        revision != pr
                    } else {
                        revision <= record.revision
                    })
                    || issuer.certificate_sha256 != s.issuer_certificate_sha256
                    || issuer.role != RootActorRole::AuthenticationIssuer
                    || original.tenant != s.tenant
                    || original.principal != s.principal
                    || original.session_id != s.session_id
                    || original.session_revision != s.session_revision
                    || original.admitted_at != s.admitted_at
                    || s.expires_at > original.expires_at
                    || s.original_query_admission_sha256 != original.original_query_admission_sha256
                {
                    return Err(err("subject historical original admission/issuer mismatch"));
                }
            }
            SourceRelativeValue::Catalog(CatalogCell::Current(c)) => {
                self.require_catalog_configuration(Some(c))?;
                let SourceRelativeValue::Catalog(CatalogCell::Revision(r)) = self.related(
                    catalog::catalog_revision_key(
                        self.generation,
                        &c.name,
                        &c.incarnation,
                        c.revision,
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err("catalog current missing exact immutable revision"));
                };
                if &r != c {
                    return Err(err("catalog current differs from immutable revision"));
                }
            }
            SourceRelativeValue::Catalog(CatalogCell::Revision(c)) => {
                self.require_catalog_configuration(Some(c))?;
            }
            SourceRelativeValue::Catalog(CatalogCell::ConfigTransfer(p)) => {
                let catalog = self.require_catalog_configuration(None)?;
                catalog.provider.require_draft(&p.draft).map_err(err)?;
                if catalog.provider.commitment().map_err(err)? != p.provider_policy_sha256
                    || catalog.acceptance != p.provider_acceptance_sha256
                {
                    return Err(err(
                        "catalog pending original provider qualification mismatch",
                    ));
                }
                let subject_key = meta_protocol::source::subject::source_subject_key(
                    self.generation,
                    &p.query_operation_id,
                )
                .map_err(err)?;
                let subject_raw = self.raw(&subject_key)?;
                let subject =
                    source::validate_source_relative_record(false, &subject_key[9..], &subject_raw)
                        .map_err(err)?;
                if subject.revision >= p.reserved_at.index
                    || p.owner.coordinator_enrollment_revision >= p.reserved_at.index
                {
                    return Err(err("catalog reserve before original subject or owner"));
                }
                let SourceRelativeValue::Subject(s) = subject.value else {
                    return Err(err("catalog preparation missing original subject"));
                };
                let draft_intent = catalog::CatalogMutationIntent {
                    query_operation_id: p.query_operation_id.clone(),
                    owner: p.owner.clone(),
                    tenant: s.tenant.clone(),
                    actor_principal: s.principal.clone(),
                    subject_attestation_sha256: p.subject_sha256,
                    expected_previous_sha256: p.expected_previous_sha256,
                    action: catalog::CatalogMutation::Reserve(p.draft.clone()),
                };
                if s.commitment().map_err(err)? != p.subject_sha256
                    || s.statement_sha256
                        != draft_intent
                            .statement_sha256(&p.query_operation_id)
                            .map_err(err)?
                {
                    return Err(err("catalog preparation subject mismatch"));
                }
                p.owner.require_query(&p.query_operation_id).map_err(err)?;
                let raw = self.raw(
                    &directory::actor_enrollment_key(
                        self.generation,
                        p.owner.coordinator_certificate_sha256,
                    )
                    .map_err(err)?,
                )?;
                let (revision, enrollment) = RootActorEnrollment::decode(&raw).map_err(err)?;
                let process = RootActorProcess::for_actor(&enrollment).map_err(err)?;
                let raw = self.raw(&process.key(self.generation).map_err(err)?)?;
                let (process_revision, selected_process) =
                    RootActorProcess::decode(&raw).map_err(err)?;
                let live_cut = p.cuts.verified_cut().or(p.cuts.start_cut());
                let owner_effect = live_cut.map_or(record.revision, |v| v.index);
                p.require_at(self.applied_log).map_err(err)?;
                if revision > self.applied
                    || p.owner.coordinator_enrollment_revision > owner_effect
                    || process_revision != p.owner.coordinator_enrollment_revision
                    || process != selected_process
                    || enrollment.active && revision != process_revision
                    || !enrollment.active && revision <= owner_effect
                    || enrollment.certificate_sha256 != p.owner.coordinator_certificate_sha256
                    || enrollment.role != RootActorRole::Coordinator
                    || enrollment.logical_id != p.owner.owner_id
                    || enrollment.process_incarnation != p.owner.owner_incarnation
                {
                    return Err(err(
                        "catalog pending original DDL owner historical custody mismatch",
                    ));
                }
                for cut in [p.cuts.start_cut(), live_cut].into_iter().flatten() {
                    meta_protocol::object::transfer::require_historical_actor(
                        cut,
                        self.applied_log,
                        p.owner.coordinator_enrollment_revision,
                        RootActorRole::Coordinator,
                        p.owner.coordinator_certificate_sha256,
                        revision,
                        &enrollment,
                        process_revision,
                        &selected_process,
                    )
                    .map_err(err)?;
                }
                for (actor, cut) in [
                    (&p.start_actor, p.cuts.start_cut()),
                    (&p.start_actor, p.cuts.ack_cut()),
                    (&p.verified_actor, p.cuts.verified_cut()),
                ] {
                    if let Some(cut) = cut {
                        let actor = actor
                            .as_ref()
                            .ok_or_else(|| err("catalog original phase actor absent"))?;
                        let raw = self.raw(
                            &directory::actor_enrollment_key(
                                self.generation,
                                actor.certificate_sha256,
                            )
                            .map_err(err)?,
                        )?;
                        let (revision, enrollment) =
                            RootActorEnrollment::decode(&raw).map_err(err)?;
                        let process = RootActorProcess::for_actor(&enrollment).map_err(err)?;
                        let (process_revision, selected_process) = RootActorProcess::decode(
                            &self.raw(&process.key(self.generation).map_err(err)?)?,
                        )
                        .map_err(err)?;
                        meta_protocol::object::transfer::require_historical_actor(
                            cut,
                            self.applied_log,
                            actor.enrollment_revision,
                            RootActorRole::CatalogConfigProvider,
                            actor.certificate_sha256,
                            revision,
                            &enrollment,
                            process_revision,
                            &selected_process,
                        )
                        .map_err(err)?;
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::IcebergHead(h)) => {
                self.managed_indexes(&h.identity, ManagedFormat::Iceberg)?;
            }
            SourceRelativeValue::Source(SourceCell::PaimonHead(h)) => {
                self.managed_indexes(&h.identity, ManagedFormat::Paimon)?;
            }
            SourceRelativeValue::Source(SourceCell::NativeNameIndex(i)) => {
                let format = i.format();
                let h = self.managed_head(&i.identity, format)?;
                i.require_head(h.identity(), h.format()).map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::NativeNameCustody(c)) => {
                use meta_protocol::source::publication as pubn;
                let g=self.generation;
                let (r,p)=meta_protocol::managed::policy::SignedNativeProofPolicy::decode(&self.raw(
                    &meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)?)?).map_err(err)?;
                let SourceCell::NativeFreshOrigin(f)=self.source(pubn::native_fresh_origin_key(g).map_err(err)?)? else{return Err(err("missing original fresh witness"));};
                let SourceCell::NativeOriginInspection(o)=self.source(pubn::native_origin_inspection_key(g).map_err(err)?)? else{return Err(err("missing original physical witness"));};
                f.require_install(&o,&p,r,c,self.applied_log).map_err(err)?;
                if c.changed_at.index!=record.revision{return Err(err("invalid native name custody cut"));}
                self.check_native_promotion(c)?;
                if let Some(fold)=&c.active{
                    let execution=&fold.claim.execution_id;
                    let SourceCell::ManagedFormatJournal(j)=self.source(pubn::original_journal_key(g,execution).map_err(err)?)? else{return Err(err("missing native SDK original journal"));};
                    self.check_original_native_owner(&j,Some(c))?;
                }else if c.published.last_promoted.map_or(c.changed_at.index!=r,|p|p!=c.changed_at){
                    return Err(err("native global custody is not the qualified original state"));
                }
                self.historical_actor(RootActorRole::Administrator,o.original.administrator_certificate_sha256,o.original.administrator_enrollment_revision,c.changed_at)?;
                self.native_historical_actor(&p.body.writer,c.changed_at)?;
                self.native_historical_actor(&p.body.observer,c.changed_at)?;
            }
            SourceRelativeValue::Source(SourceCell::PrivateNativeAdmission(a))=>{
                let SourceCell::ManagedFormatJournal(j)=self.source(source::original_journal_key(self.generation,&a.request.original.owner.execution_id).map_err(err)?)?
                    else{return Err(err("missing original private native pending journal"))};
                self.check_private_native(a,&j,record.revision)?;
            }
            SourceRelativeValue::Source(SourceCell::OrdinaryNativeAdmission(a)) => {
                let SourceCell::ManagedFormatJournal(j)=self.source(source::original_journal_key(self.generation,&a.request.owner.write.owner.execution_id).map_err(err)?)? else{return Err(err("missing original ordinary native pending journal"));};
                self.check_pending_native(a,&j,record.revision)?;
            }
            SourceRelativeValue::Source(SourceCell::ManagedFormatJournal(j)) if matches!(j.phase,ManagedFormatJournalPhase::PendingNeverDispatched|ManagedFormatJournalPhase::Staging{..})=>{
                if j.current_applied().index!=record.revision{return Err(err("invalid native journal cut"));}
                if matches!(j.phase,ManagedFormatJournalPhase::Staging{..}){
                    let SourceCell::NativeNameCustody(c)=self.source(source::native_global_name_custody_key(self.generation).map_err(err)?)? else{return Err(err("missing physical native name custody"));};
                    self.check_original_native_owner(j,Some(&c))?;
                }else{self.check_original_native_owner(j,None)?;}
            }
            SourceRelativeValue::Source(SourceCell::ManagedFormatJournal(j)) => {
                let w = &j.write;
                self.managed_identity(&w.identity, w.format)?;
                // A private Prepared output is not a directory publication.
                // Its base is the verified original frozen SDK creation object,
                // retained by the exact same typed private REDO/owner admission.
                // No ordinary write or missing NativeHead can use this branch.
                let key=source::materialization_native_admission_key(self.generation,&w.owner.execution_id).map_err(err)?;
                let private=self.optional_record(key)?;
                let head=match (private,&j.phase){
                    (Some(row),ManagedFormatJournalPhase::Prepared(_))=>{
                        let SourceRelativeValue::Source(SourceCell::PrivateNativeAdmission(a))=row.value else{
                            return Err(err("foreign private native authority"))};
                        self.check_private_native(&a,j,row.revision)?
                    }
                    _=> self.managed_head(&w.identity,w.format)?,
                };
                if j.current_applied().index != record.revision
                    || w.base_head_revision > head.revision()
                {
                    return Err(err("managed format journal revision/head mismatch"));
                }
                if w.format == ManagedFormat::Iceberg
                    && matches!(&j.phase, ManagedFormatJournalPhase::Prepared(_)
                        | ManagedFormatJournalPhase::Accepted { .. })
                {
                    let key = meta_protocol::source::publication::iceberg_membership_archive_key(
                        self.generation, w).map_err(err)?;
                    let SourceCell::IcebergMembershipArchive(custody) = self.source(key)? else {
                        return Err(err("prepared Iceberg journal lacks original membership archive custody"));
                    };
                    custody.require_journal(j).map_err(err)?;
                }
                let SourceRelativeValue::Admission(a) = self.related(
                    meta_protocol::source::query::admission_key(
                        self.generation,
                        w.owner.execution_id.as_bytes(),
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err(
                        "managed format journal missing original query admission",
                    ));
                };
                if a.commitment().map_err(err)? != w.query_admission_sha256 {
                    return Err(err("managed format query admission mismatch"));
                }
                let SourceRelativeValue::Subject(subject) = self.related(
                    meta_protocol::source::subject::source_subject_key(
                        self.generation,
                        w.owner.execution_id.as_bytes(),
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err("managed format journal missing exact subject"));
                };
                if subject.commitment().map_err(err)? != w.subject_attestation_sha256
                    || subject.principal != w.principal
                    || subject.tenant != w.identity.table.tenant
                {
                    return Err(err("managed format historical subject mismatch"));
                }
                let raw = self.raw(
                    &directory::actor_enrollment_key(
                        self.generation,
                        w.owner.coordinator_certificate_sha256,
                    )
                    .map_err(err)?,
                )?;
                let (actor_revision, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
                let process = RootActorProcess::for_actor(&actor).map_err(err)?;
                let (process_revision, actual_process) = RootActorProcess::decode(
                    &self.raw(&process.key(self.generation).map_err(err)?)?,
                )
                .map_err(err)?;
                if actor_revision > self.applied
                    || actor_revision < w.owner.coordinator_enrollment_revision
                    || actor.certificate_sha256 != w.owner.coordinator_certificate_sha256
                    || actor.role != RootActorRole::Coordinator
                    || actor.logical_id != w.owner.owner_id
                    || actor.process_incarnation != w.owner.owner_incarnation
                    || process_revision > actor_revision
                    || actual_process != process
                {
                    return Err(err(
                        "managed format journal historical coordinator mismatch",
                    ));
                }
                if let ManagedFormatJournalPhase::Staging {
                    window,
                    fold,
                    changed_at,
                } = &j.phase
                {
                    window.validate(w).map_err(err)?;
                    if window
                        .checkpoint
                        .completed_at
                        .is_some_and(|at| !at.at_or_before(*changed_at))
                        || window
                            .active
                            .iter()
                            .any(|s| !s.current_applied().at_or_before(*changed_at))
                    {
                        return Err(err("managed active slot beyond selected applied cut"));
                    }
                    for slot in &window.active {
                        self.native_slot_actor_history(w, slot)?;
                    }
                    if let Some(fold) = fold {
                        let mut raw = Vec::new();
                        fold.append(&mut raw, w, window).map_err(err)?;
                        if !fold.begun_at.at_or_before(*changed_at)
                            || fold
                                .last_confirmed
                                .is_some_and(|at| !at.at_or_before(*changed_at))
                            || fold
                                .pending_page
                                .as_ref()
                                .is_some_and(|s| !s.current_applied().at_or_before(*changed_at))
                        {
                            return Err(err("managed fold checkpoint beyond selected applied cut"));
                        }
                        if let Some(slot) = &fold.pending_page {
                            self.native_slot_actor_history(w, slot)?;
                        }
                    }
                }
                if let ManagedFormatJournalPhase::Prepared(preparation)
                | ManagedFormatJournalPhase::Accepted { preparation, .. } = &j.phase
                {
                    let producer = self
                        .native_historical_actor(&preparation.producer, preparation.prepared_at)?;
                    let observer = self
                        .native_historical_actor(&preparation.observer, preparation.prepared_at)?;
                    if producer.role != RootActorRole::Coordinator
                        || producer.logical_id != w.owner.owner_id
                        || producer.process_incarnation != w.owner.owner_incarnation
                        || observer.process_incarnation == producer.process_incarnation
                    {
                        return Err(err(
                            "native original SDK preparation historical process differs",
                        ));
                    }
                }
                if let ManagedFormatJournalPhase::Accepted {
                    head_sha256,
                    preparation,
                    published_reference,
                    ..
                } = &j.phase
                {
                    let next = w
                        .base_head_revision
                        .checked_add(1)
                        .ok_or_else(|| err("managed head revision overflow"))?;
                    if head.revision() < next {
                        return Err(err("managed accepted journal beyond current head"));
                    }
                    if head.revision() == next {
                        if head.commitment().map_err(err)? != *head_sha256 {
                            return Err(err("managed accepted journal/current pointer mismatch"));
                        }
                        preparation
                            .require_published_head(w, &head, *published_reference)
                            .map_err(err)?;
                    }
                }
            }
            SourceRelativeValue::Source(
                cell @ (SourceCell::ManagedIcebergNamespace(_)
                | SourceCell::ManagedIcebergTable(_)
                | SourceCell::ModelReference(_)
                | SourceCell::GeneratedWork(_)
                | SourceCell::IcebergUuid(_)
                | SourceCell::IcebergRoot(_)),
            ) => self.check_iceberg(record.revision, cell)?,
            SourceRelativeValue::Source(SourceCell::EventPublication(row)) => {
                use meta_protocol::source::event::publication::{creation_key, Row};
                let g = self.generation;
                match row {
                    Row::Merge(m) => self.check_event_merge(m,record.revision)?,
                    Row::Genesis(input) => {
                        use meta_protocol::source::lance::{declaration_key,Slot};
                        let id=input.source.table_uuid().map_err(err)?;
                        let Some(d)=self.optional_record(declaration_key(g,id).map_err(err)?)? else {
                            return Err(err("missing declaration for event genesis"));
                        };
                        let SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot)) = d.value else {
                            return Err(err("invalid event genesis declaration"));
                        };
                        let Slot::Document(declaration)=slot.as_ref() else {
                            return Err(err("foreign event genesis declaration"));
                        };
                        let name=meta_protocol::source::lance::namespace::Name::for_source(&input.source);
                        let SourceCell::LanceNamespace(ns)=self.source(name.key(g).map_err(err)?)?
                            else {return Err(err("event genesis lost its namespace"));};
                        if d.revision >= record.revision || !ns.live || ns.name!=name || ns.generation>d.revision
                            || input.declaration(declaration,if ns.generation==d.revision {0} else {ns.generation},1).is_err()
                        {return Err(err("event genesis changed its signed declaration"));}
                    }
                    Row::Objects(pair) => {
                        use meta_protocol::source::lance::{declaration_key,Slot};
                        let input = &pair.input;
                        let id=input.source.table_uuid().map_err(err)?;
                        let Some(d)=self.optional_record(declaration_key(g,id).map_err(err)?)? else {
                            return Err(err("event object without its original declaration"));
                        };
                        let SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot)) = d.value else {
                            return Err(err("event object has a foreign declaration"));
                        };
                        let Slot::Document(declaration)=slot.as_ref() else {
                            return Err(err("event object has no declaration document"));
                        };
                        let name=meta_protocol::source::lance::namespace::Name::for_source(&input.source);
                        let SourceCell::LanceNamespace(ns)=self.source(name.key(g).map_err(err)?)?
                            else {return Err(err("event object lost its original namespace"));};
                        if d.revision >= record.revision || !ns.live || ns.name!=name || ns.generation>d.revision
                            || input.issuance().declaration(declaration,if ns.generation==d.revision {0} else {ns.generation},input.version).is_err()
                        {
                            return Err(err("event object changed deployment, namespace, or signed declaration"));
                        }
                        if input.version==1 {
                            let issued=input.issuance();
                            let Some(origin)=self.optional_record(issued.key(g).map_err(err)?)? else {
                                return Err(err("event object lost its genesis"));
                            };
                            if origin.revision>=record.revision || !matches!(origin.value,
                                SourceRelativeValue::Source(SourceCell::EventPublication(Row::Genesis(original))) if *original==issued)
                            {return Err(err("event object changed its original issuer"));}
                        }
                        if input.version==2 {
                            let SourceCell::EventPublication(Row::Creation(i)) =
                                self.source(creation_key(g,&input.source).map_err(err)?)? else {
                                return Err(err("v2 event object without an original prepare"));
                            };
                            if !pair.matches_creation(&i) || input.producer!=i.original.preparer
                                || input.membership==i.original.membership {
                                return Err(err("v2 event object differs from its preparation"));
                            }
                        }
                    }
                    Row::Creation(i) => {
                        use meta_protocol::source::event::publication::{Action,objects::Pair};
                        let identity = &i.original.source;
                        self.catalog_revision(identity)?;
                        let last = if matches!(i.action,Action::Prepare) {1} else {2};
                        for version in 1..=last {
                            let Some(committed)=self.optional_record(Pair::key_for(g,identity,version).map_err(err)?)?
                            else {return Err(err("missing original event object receipt"));};
                            let SourceRelativeValue::Source(SourceCell::EventPublication(Row::Objects(pair)))=committed.value
                            else {return Err(err("foreign event object receipt"));};
                            if committed.revision>=record.revision || !pair.verified(i).map_err(err)?
                                || version==1 && (pair.input.producer.worker.worker_id==i.original.preparer.worker.worker_id
                                    || pair.input.producer.worker.incarnation_id==i.original.preparer.worker.incarnation_id)
                            {
                                return Err(err("event initialization lost a committed object or independent Worker"));
                            }
                        }
                        for index in [
                            Row::Root(Box::new(identity.clone())),
                            Row::Table(Box::new(identity.clone())),
                        ] {
                            if self.source(index.key(g).map_err(err)?)?
                                != SourceCell::EventPublication(index)
                            {
                                return Err(err("event creation index mismatch"));
                            }
                        }
                        if let Some(initial) = i.head().map_err(err)? {
                            let SourceCell::EventHead(head) =
                                self.source(source::source_head_key(g, identity).map_err(err)?)?
                            else {
                                return Err(err("event creation lost published head"));
                            };
                            if head.source != *identity
                                || head.schema != initial.schema
                                || head.store_incarnation != initial.store_incarnation
                                || (head.version() == 2 && *head != initial)
                            {
                                return Err(err("event head does not descend from creation"));
                            }
                        }
                    }
                    Row::Root(identity) | Row::Table(identity) => {
                        if !matches!(self.source(creation_key(g, identity).map_err(err)?)?, SourceCell::EventPublication(Row::Creation(i)) if i.original.source == **identity)
                        {
                            return Err(err("event creation index has no matching original"));
                        }
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::GeneratedPublication(slot)) => {
                use meta_protocol::source::policy::{source_scope_policy_key, SourceScopePolicy};
                let policy_key = source_scope_policy_key(self.generation).map_err(err)?;
                let (revision, policy) = SourceScopePolicy::decode(&self.raw(&policy_key)?).map_err(err)?;
                slot.manifest.require_policy(&policy.frame_provider).map_err(err)?;
                if revision >= slot.reserved.index {
                    return Err(err("generated publication predates its frame policy"));
                }
                let key = slot.work.key(self.generation).map_err(err)?;
                let source = self
                    .optional_record(key)?
                    .ok_or_else(|| err("missing generated work"))?;
                if source.revision >= slot.reserved.index
                    || !slot.latest().at_or_before(self.applied_log)
                    || !matches!(source.value, SourceRelativeValue::Source(SourceCell::GeneratedWork(w)) if *w == slot.work)
                {
                    return Err(err("generated publication does not match original work"));
                }
            }
            SourceRelativeValue::Source(SourceCell::EventHead(h)) => {
                use meta_protocol::source::event::publication::{creation_key, Row};
                let SourceCell::EventPublication(Row::Creation(i)) =
                    self.source(creation_key(self.generation, &h.source).map_err(err)?)?
                else {
                    return Err(err("event head missing creation"));
                };
                if i.original.source != h.source || i.head().map_err(err)?.is_none() {
                    return Err(err("event head precedes adoption"));
                }
                if h.version()==3 {
                    let key=meta_protocol::source::event::merge::Command::key_for(self.generation,&h.source).map_err(err)?;
                    if !matches!(self.optional_record(key)?,Some(v) if v.revision==record.revision &&
                         matches!(v.value,SourceRelativeValue::Source(SourceCell::EventPublication(Row::Merge(ref m))) if m.command.adopted()))
                    {return Err(err("missing atomic event merge receipt"))}
                }
                self.catalog_revision(&h.source)?;
            }
            SourceRelativeValue::Source(SourceCell::LanceNamespace(namespace)) => {
                if namespace.generation != record.revision {
                    return Err(err("Lance namespace generation differs from revision"));
                }
            }
            SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot)) => {
                use meta_protocol::source::lance::{Slot, declaration_key};
                let s = match slot.as_ref() {
                    Slot::Document(d) => &d.source,
                    Slot::Physical(s) => s,
                };
                let (schema,event) = match self.source(source::source_head_key(self.generation,s).map_err(err)?)? {
                    SourceCell::Head(head) if head.source==*s => (head.schema_sha256,false),
                    SourceCell::EventHead(head) if head.source==*s => (head.schema,true),
                    _=>return Err(err("orphan Lance declaration")),
                };
                let ns = meta_protocol::source::lance::namespace::Name::for_source(s);
                if !matches!(self.source(ns.key(self.generation).map_err(err)?)?,
                    SourceCell::LanceNamespace(row) if row.live && row.name == ns)
                {
                    return Err(err("foreign Lance source or missing live namespace"));
                }
                match slot.as_ref(){
                    Slot::Document(d)=>{
                        let root=Slot::Physical(s.clone());
                        if schema!=d.schema_sha256 || event && !d.event_table() || self.source(root.key(self.generation).map_err(err)?)?!=SourceCell::LanceDeclaration(Box::new(root)){
                            return Err(err("Lance declaration lost its original schema or root"));
                        }
                    }
                    Slot::Physical(_)=>{
                        let key=declaration_key(self.generation,s.table_uuid().map_err(err)?).map_err(err)?;
                        if !matches!(self.source(key)?,SourceCell::LanceDeclaration(row) if matches!(row.as_ref(),Slot::Document(d) if d.source==*s)){
                            return Err(err("orphan Lance root"));
                        }
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::BlobRetentionCoverage(c)) => {
                use meta_protocol::source::lance::{declaration_key, Slot};
                let key = declaration_key(self.generation, c.table).map_err(err)?;
                let d = self.optional_record(key)?.ok_or_else(|| err("missing original Blob coverage declaration"))?;
                let SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot)) = d.value else {
                    return Err(err("invalid original Blob coverage declaration"));
                };
                let Slot::Document(v) = slot.as_ref() else { return Err(err("foreign original Blob coverage declaration")); };
                let matches_source = match self.source(source::source_head_key(self.generation, &v.source).map_err(err)?)? {
                    SourceCell::Head(h) => h.source==v.source && (h.accepted.is_none() || c.accepted==h.version)
                        && (h.version!=0 || c.accepted==0)
                        && (!v.event_table() || h==v.initial() && c.allocated==0),
                    SourceCell::EventHead(h) => h.source==v.source && h.schema==v.schema_sha256
                        && v.event_table() && c.allocated==0 && c.accepted==0,
                    _=>false,
                };
                if d.revision != c.declared_revision || v.declaration_sha256 != c.declaration
                    || v.source.table_uuid() != Ok(c.table) || !matches_source {
                    return Err(err("Blob coverage differs from the original declaration or accepted head"));
                }
            }
            SourceRelativeValue::Source(SourceCell::BlobMetadataCustody(custody)) => {
                let key = source::original_stage_seal_key(self.generation, &custody.fingerprint).map_err(err)?;
                let stored = self.optional_record(key)?.ok_or_else(|| err("missing original Blob custody seal"))?;
                let SourceRelativeValue::Source(SourceCell::ObservedStage(seal)) = stored.value else {
                    return Err(err("invalid original Blob custody seal"));
                };
                let key = source::original_stage_key(self.generation, &custody.fingerprint).map_err(err)?;
                let SourceCell::Stage(stage) = self.source(key)? else { return Err(err("missing original Blob custody stage")); };
                if record.revision != stored.revision || stage.observed_seal_sha256 != Some(custody.sealed)
                    || !custody.matches(&seal, &stage.issue).map_err(err)? {
                    return Err(err("metadata custody is not the original observed transaction"));
                }
            }
            SourceRelativeValue::Source(SourceCell::BlobRetentionLive(live)) => {
                let key=meta_protocol::source::lance::retention::Origin::key_for(self.generation,live.table,live.version).map_err(err)?;
                let original=self.optional_record(key)?.ok_or_else(||err("LIVE lacks original acceptance"))?;
                let SourceRelativeValue::Source(SourceCell::BlobRetentionOrigin(origin))=original.value else{return Err(err("wrong Blob LIVE origin"));};
                let SourceCell::Reservation(r)=self.source(source::original_reservation_key(self.generation,&origin.fingerprint).map_err(err)?)?
                    else{return Err(err("missing original Blob reservation"));};
                if record.revision!=original.revision || record.revision!=origin.accepted_revision || !live.matches(&origin,&r).map_err(err)? {
                    return Err(err("Blob LIVE is not the original acceptance"));
                }
            }
            SourceRelativeValue::Source(SourceCell::BlobRetentionOrigin(origin)) => {
                let key = source::original_reservation_key(self.generation, &origin.fingerprint).map_err(err)?;
                let record = self.optional_record(key)?.ok_or_else(|| err("missing accepted Blob origin"))?;
                let SourceRelativeValue::Source(SourceCell::Reservation(current)) = record.value else {
                    return Err(err("invalid accepted Blob origin"));
                };
                if !origin.matches(&current).map_err(err)? || origin.accepted_revision != record.revision {
                    return Err(err("Blob retention origin differs from original source acceptance"));
                }
                let key = source::original_journal_key(self.generation, &current.execution_id).map_err(err)?;
                let journal = self.optional_record(key)?.ok_or_else(|| err("missing original Blob acceptance"))?;
                if journal.revision != origin.accepted_revision || !matches!(journal.value,
                    SourceRelativeValue::Source(SourceCell::Journal(j))
                        if j.state == WriteState::Accepted && j.source == current.source
                        && j.execution_id == current.execution_id && j.fingerprint == origin.fingerprint
                        && j.finalization == Some(NativeWriteFinalization { published_version: origin.version,
                            manifest_sha256: current.candidate.manifest.content_sha256 })) {
                    return Err(err("Blob retention origin lost original write finalization"));
                }
                if let Some(parent) = origin.parent_fingerprint {
                    let SourceCell::Reservation(prev) = self.source(
                        source::original_reservation_key(self.generation, &parent).map_err(err)?)? else {
                        return Err(err("missing Blob retention ancestor"));
                    };
                    if prev.state != WriteState::Accepted || prev.source != current.source || prev.fingerprint != parent
                        || prev.candidate.version != current.base_version
                        || current.candidate.parent_pack_sha256 != Some(prev.candidate.extent_pack.content_sha256) {
                        return Err(err("Blob retention ancestor changed"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::LanceVersion(version)) => {
                use meta_protocol::source::ordinary::{publication_key, Version};
                let key = publication_key(self.generation, &version.execution).map_err(err)?;
                let accepted = match self.optional_related(key)? {
                    Some(SourceRelativeValue::Source(SourceCell::LancePublication(row))) => Version::accepted(&row).map_err(err)?,
                    None => self.native_projection(version.table, &version.execution, record.revision)?.0,
                    _ => return Err(err("wrong Lance version publication")),
                };
                if accepted != *version {
                    return Err(err("misbound Lance version"));
                }
            }
            SourceRelativeValue::Source(SourceCell::LancePublication(row)) => {
                use meta_protocol::source::ordinary::{key, Phase};
                let original=&row.original;
                let source_key=source::source_head_key(self.generation,&row.source).map_err(err)?;
                let SourceCell::Head(head)=self.source(source_key)? else {
                    return Err(err("ordinary publication without its source"));
                };
                if row.source != head.source || head.head_revision < original.query.expected_head_revision
                    || head.version < original.version || row.published && (head.version <= original.version
                        || head.version == original.version+1 && head.ordinary.as_deref() != Some(&row.root().map_err(err)?)) {
                    return Err(err("detached ordinary publication"));
                }
                if row.published {
                    use meta_protocol::journal::{
                        acceptance::{query_acceptance_key, QueryJournalRecord},
                        provider::MAX_JOURNAL_EVENT_BYTES,
                    };
                    let key = query_acceptance_key(self.generation, &original.query.owner.execution_id)
                        .map_err(err)?;
                    let (_, accepted) = QueryJournalRecord::decode(&self.raw(&key)?, MAX_JOURNAL_EVENT_BYTES)
                        .map_err(err)?;
                    accepted.require_at(self.applied_log).map_err(err)?;
                    let link = accepted.write_commit().ok_or_else(|| err("missing Lance commit"))?;
                    if link.committed_at.index != record.revision {
                        return Err(err("Lance publication outside its journal revision"));
                    }
                    link.require_lance_pair(row).map_err(err)?;
                    let version = meta_protocol::source::ordinary::Version::accepted(row).map_err(err)?;
                    let key = version.key(self.generation).map_err(err)?;
                    if self.source(key)? != SourceCell::LanceVersion(version) {
                        return Err(err("detached Lance version index"));
                    }
                }
                for winner in &original.winners {
                    let SourceCell::LanceOrdinarySlot(slot)=self.source(key(self.generation,&winner.seal,0).map_err(err)?)? else {
                        return Err(err("missing ordinary transaction"));
                    };
                    if !matches!(&slot.phase, Phase::Verified(t) if t.content_sha256==winner.transaction)
                        || !original.source_matches(&slot.issue.allocation).map_err(err)?
                        || row.source!=slot.issue.allocation.source || slot.issue.empty!=(winner.rows==0) {
                        return Err(err("changed ordinary winner"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::Head(h)) => {
                self.catalog_revision(&h.source)?;
                if let Some(root) = &h.ordinary {
                    let key=meta_protocol::source::ordinary::publication_key(self.generation,&root.execution).map_err(err)?;
                    let matches = match self.optional_related(key)? {
                        Some(SourceRelativeValue::Source(SourceCell::LancePublication(row))) =>
                            row.source==h.source && row.root().map_err(err)?==**root
                            && row.original.version+1==h.version && row.original.rows==h.rows
                            && row.original.query.expected_head_revision.checked_add(1)==Some(h.head_revision),
                        None => self.native_projection(h.source.table_uuid().map_err(err)?, &root.execution, record.revision)?.1 == *h,
                        _ => false,
                    };
                    if !matches { return Err(err("Lance publication differs from selected head")); }
                }
                if let Some(root) = &h.accepted {
                    let SourceCell::Reservation(r) = self.source(
                        source::original_reservation_key(self.generation, &root.membership_id)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("source head missing original accepted reservation"));
                    };
                    if r.state != WriteState::Accepted
                        || !same_source(&r.source, &h.source)
                        || &r.candidate != root
                    {
                        return Err(err("source head differs from original accepted root"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::Allocated(a)) => {
                self.catalog_revision(&a.source)?;
                let SourceCell::Head(h) =
                    self.source(source::source_head_key(self.generation, &a.source).map_err(err)?)?
                else {
                    return Err(err("allocation lacks original table head"));
                };
                let SourceCell::Journal(j) = self.source(
                    source::original_journal_key(self.generation, &a.execution_id).map_err(err)?,
                )?
                else {
                    return Err(err("allocation lacks original elected journal"));
                };
                if a.base_version == 0 {
                    use meta_protocol::source::lance::{self, Slot};
                    let SourceCell::LanceDeclaration(slot)=self.source(lance::declaration_key(self.generation,a.source.table_uuid().map_err(err)?).map_err(err)?)?
                        else {return Err(err("missing empty-source original"))};
                    if !matches!(slot.as_ref(),Slot::Document(d) if d.source==a.source && d.schema_sha256==a.base_schema_sha256
                        && d.declaration_sha256==a.base_root_sha256) {return Err(err("original genesis allocation is detached from its declaration"));}
                }
                if !same_source(&h.source, &a.source)
                    || j.source != a.source
                    || j.fingerprint != a.fingerprint
                    || j.state != WriteState::Pending
                    || j.commitment().map_err(err)? != a.exact_elected_journal_sha256
                    || a.base_head_revision > h.head_revision
                    || a.base_version > h.version
                {
                    return Err(err("allocation original source/head/journal mismatch"));
                }
            }
            SourceRelativeValue::Source(SourceCell::SourceQualification(evidence)) => {
                let key = meta_protocol::source::policy::source_scope_policy_key(self.generation)
                    .map_err(err)?;
                let raw = self.raw(&key)?;
                let (revision, policy) =
                    meta_protocol::source::policy::SourceScopePolicy::decode(&raw).map_err(err)?;
                if revision > self.applied {
                    return Err(err("source qualification policy outside selected boundary"));
                }
                evidence.verify(&policy, self.provider).map_err(err)?;
                // The immutable signed release is still not a current source grant.
            }
            SourceRelativeValue::Source(SourceCell::TaskPlan(plan)) => {
                let lance = plan
                    .source
                    .lance()
                    .map_err(|_| err("native task plan unqualified"))?;
                let SourceCell::Head(head) =
                    self.source(source::source_head_key(self.generation, lance).map_err(err)?)?
                else {
                    return Err(err("original task plan lacks source head"));
                };
                if !same_source(&head.source, lance)
                    || plan.base_head_revision > head.head_revision
                    || plan.base_version > head.version
                {
                    return Err(err("original task plan differs from selected source"));
                }
                let SourceRelativeValue::Admission(admission) = self.related(
                    meta_protocol::source::query::admission_key(
                        self.generation,
                        plan.execution.as_bytes(),
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err("original task plan lacks source query admission"));
                };
                if admission.commitment().map_err(err)? != plan.query_admission_sha256 {
                    return Err(err("original task plan lacks admitted query identity"));
                }
                let role = meta_protocol::source::task::TaskFrameRole::Logical;
                let SourceCell::TaskFrame(frame) = self.source(
                    source::original_task_frame_key(self.generation, &plan.execution, &role)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("original task plan lacks verified logical frame"));
                };
                frame
                    .require_verified(&plan.authority, &role, &plan.original_write_binding)
                    .map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::Task(task)) => {
                let SourceCell::TaskPlan(plan) = self.source(
                    source::original_task_plan_key(self.generation, &task.execution)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("original task lacks elected plan"));
                };
                task.require_plan(&plan).map_err(err)?;
                let SourceCell::TaskPartition(index) = self.source(
                    source::original_task_partition_key(
                        self.generation,
                        &task.execution,
                        task.stage,
                        task.partition,
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err("original task lacks exact partition index"));
                };
                index.require_task(task).map_err(err)?;
                let role = meta_protocol::source::task::TaskFrameRole::Request {
                    stage: task.stage,
                    partition: task.partition,
                    task: task.task_id.clone(),
                };
                let SourceCell::TaskFrame(frame) = self.source(
                    source::original_task_frame_key(self.generation, &task.execution, &role)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("original task lacks verified request frame"));
                };
                frame
                    .require_verified(&plan.authority, &role, &task.exact_request)
                    .map_err(err)?;
                if let Some(terminal) = &task.terminal {
                    let role = meta_protocol::source::task::TaskFrameRole::Winner {
                        stage: task.stage,
                        partition: task.partition,
                        task: task.task_id.clone(),
                    };
                    let SourceCell::TaskFrame(frame) = self.source(
                        source::original_task_frame_key(self.generation, &task.execution, &role)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("original terminal task lacks verified winner"));
                    };
                    frame
                        .require_verified(&plan.authority, &role, &terminal.winner)
                        .map_err(err)?;
                }
            }
            SourceRelativeValue::Source(SourceCell::TaskPartition(index)) => {
                if index.issued {
                    let SourceCell::Task(task) = self.source(
                        source::original_task_key(
                            self.generation,
                            &index.execution,
                            &index.task_id,
                        )
                        .map_err(err)?,
                    )?
                    else {
                        return Err(err("original task index lacks issued task"));
                    };
                    index.require_task(&task).map_err(err)?;
                } else {
                    if self
                        .optional_related(
                            source::original_task_key(
                                self.generation,
                                &index.execution,
                                &index.task_id,
                            )
                            .map_err(err)?,
                        )?
                        .is_some()
                    {
                        return Err(err("unissued original partition has task primary"));
                    }
                    let role = meta_protocol::source::task::TaskFrameRole::Request {
                        stage: index.stage,
                        partition: index.partition,
                        task: index.task_id.clone(),
                    };
                    let SourceCell::TaskFrame(frame) = self.source(
                        source::original_task_frame_key(self.generation, &index.execution, &role)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("reserved original task partition has no frame"));
                    };
                    if frame.owner.execution != index.execution || frame.role != role {
                        return Err(err("reserved partition/frame identity mismatch"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::TaskFrame(frame)) => {
                let lance = frame
                    .owner
                    .source
                    .lance()
                    .map_err(|_| err("native task frame unqualified"))?;
                let SourceCell::Head(head) =
                    self.source(source::source_head_key(self.generation, lance).map_err(err)?)?
                else {
                    return Err(err("original task frame lacks source head"));
                };
                if !same_source(&head.source, lance)
                    || frame.owner.base_head_revision > head.head_revision
                    || frame.owner.base_version > head.version
                {
                    return Err(err("original task frame differs from source history"));
                }
                let SourceRelativeValue::Admission(admission) = self.related(
                    meta_protocol::source::query::admission_key(
                        self.generation,
                        frame.owner.execution.as_bytes(),
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err("original task frame lacks source query admission"));
                };
                if admission.commitment().map_err(err)? != frame.owner.query_admission_sha256 {
                    return Err(err("original task frame admission mismatch"));
                }
                if let Some((stage, partition, task)) = frame.role.task() {
                    let SourceCell::TaskPartition(index) = self.source(
                        source::original_task_partition_key(
                            self.generation,
                            &frame.owner.execution,
                            stage,
                            partition,
                        )
                        .map_err(err)?,
                    )?
                    else {
                        return Err(err("original task frame lacks exact partition"));
                    };
                    let SourceCell::TaskPlan(plan) = self.source(
                        source::original_task_plan_key(self.generation, &frame.owner.execution)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("original task frame lacks exact plan"));
                    };
                    if index.task_id != task
                        || plan.authority != frame.owner
                        || index.plan_sha256 != plan.commitment().map_err(err)?
                        || plan.partitions.binary_search(&(stage, partition)).is_err()
                    {
                        return Err(err("original task frame differs from plan/index"));
                    }
                    if matches!(
                        frame.role,
                        meta_protocol::source::task::TaskFrameRole::Winner { .. }
                    ) && !index.issued
                    {
                        return Err(err("winner frame precedes original task issuance"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::FrameTransfer(transfer)) => {
                let reservation = self.source(
                    source::original_reservation_key(self.generation, &transfer.fingerprint)
                        .map_err(err)?,
                )?;
                match reservation {
                    SourceCell::Allocated(a) => transfer.require_allocation(&a).map_err(err)?,
                    SourceCell::Reservation(r)
                        if transfer.allocation_sha256 == r.original_allocation_sha256 => {}
                    _ => return Err(err("frame transfer lacks exact original allocation")),
                }
                if let meta_protocol::source::input::FrameTransferPhase::Verified {
                    revision, ..
                } = &transfer.phase
                {
                    let SourceCell::StageInputFrame(frame) = self.source(
                        source::original_stage_input_frame_key(
                            self.generation,
                            &transfer.fingerprint,
                        )
                        .map_err(err)?,
                    )?
                    else {
                        return Err(err("verified transfer lacks exact immutable stage frame"));
                    };
                    if &frame.exact_frame != revision
                        || frame.allocation_sha256 != transfer.allocation_sha256
                        || frame.cohort_sha256 != transfer.cohort_sha256
                    {
                        return Err(err("verified frame transfer differs from original frame"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::StageInputFrame(frame)) => {
                let SourceCell::FrameTransfer(transfer) = self.source(
                    source::original_frame_transfer_key(self.generation, &frame.fingerprint)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("immutable stage frame lacks original durable transfer"));
                };
                if !matches!(&transfer.phase,meta_protocol::source::input::FrameTransferPhase::Verified{revision,..} if revision==&frame.exact_frame)
                {
                    return Err(err("immutable frame transfer is not verified"));
                }
                match self.source(
                    source::original_reservation_key(self.generation, &frame.fingerprint)
                        .map_err(err)?,
                )? {
                    SourceCell::Allocated(a)
                        if frame.allocation_sha256 == a.commitment().map_err(err)?
                            && frame.cohort_sha256 == a.elected_cohort_sha256
                            && frame.rows == a.elected_rows => {}
                    SourceCell::Reservation(r)
                        if frame.allocation_sha256 == r.original_allocation_sha256 => {}
                    _ => return Err(err("immutable stage frame lacks original allocation")),
                }
            }
            SourceRelativeValue::Source(SourceCell::Stage(stage)) => {
                let SourceCell::StageInputFrame(frame) = self.source(
                    source::original_stage_input_frame_key(self.generation, &stage.fingerprint)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("stage lacks verified immutable original frame"));
                };
                if frame.allocation_sha256 != stage.issue.allocation_sha256
                    || frame.exact_frame.content_sha256 != stage.issue.request_sha256
                    || frame.producer != stage.issue.producer
                    || frame.transaction_uuid != stage.issue.transaction_uuid
                    || frame.timestamp_nanos != stage.issue.timestamp_nanos
                    || frame.stage_bytes != stage.issue.stage_bytes
                    || frame.metadata_bytes != stage.issue.metadata_bytes
                {
                    return Err(err("stage differs from verified immutable frame"));
                }
                let reservation = self.source(
                    source::original_reservation_key(self.generation, &stage.fingerprint)
                        .map_err(err)?,
                )?;
                match reservation {
                    SourceCell::Allocated(a) => {
                        if stage.issue.allocation_sha256 != a.commitment().map_err(err)? {
                            return Err(err("stage differs from original allocation"));
                        }
                        if matches!(stage.phase(), 2..=5) {
                            let initial = stage
                                .initial
                                .as_ref()
                                .ok_or_else(|| err("source stage missing initial inventory"))?;
                            let count = initial
                                .count
                                .checked_add(u16::from(stage.terminal.is_some()))
                                .ok_or_else(|| err("source stage roster overflow"))?;
                            let mut slots = Vec::with_capacity(usize::from(count));
                            for ordinal in 0..count {
                                let SourceCell::StageSlot(slot) = self.source(
                                    source::original_stage_slot_key(
                                        self.generation,
                                        &stage.fingerprint,
                                        ordinal,
                                    )
                                    .map_err(err)?,
                                )?
                                else {
                                    return Err(err("missing exact original stage slot"));
                                };
                                if slot.target != slot.member.target(&a).map_err(err)? {
                                    return Err(err(
                                        "stage slot target differs from original source",
                                    ));
                                }
                                slots.push(slot);
                            }
                            let prefix = &slots[..usize::from(initial.count)];
                            let members =
                                prefix.iter().map(|s| s.member.clone()).collect::<Vec<_>>();
                            if meta_protocol::source::stage::inventory::original_inventory_digest(
                                &members, false,
                            )
                            .map_err(err)?
                                != initial.inventory_sha256
                            {
                                return Err(err("original stage inventory differs from selected transient roster"));
                            }
                            if let Some(terminal) = &stage.terminal {
                                if meta_protocol::source::stage::inventory::verified_prefix_digest(
                                    &a, initial, prefix,
                                )
                                .map_err(err)?
                                    != terminal.verified_prefix_sha256
                                {
                                    return Err(err(
                                        "original finalized prefix receipt digest mismatch",
                                    ));
                                }
                                let mut complete = members;
                                complete.push(
                                    slots
                                        .last()
                                        .ok_or_else(|| err("missing original pack slot"))?
                                        .member
                                        .clone(),
                                );
                                if meta_protocol::source::stage::inventory::original_inventory_digest(&complete,true).map_err(err)?!=terminal.terminal_inventory_sha256{
         return Err(err("original terminal inventory differs from exact selected roster"))
        }
                                if stage.phase() >= 4 {
                                    meta_protocol::source::stage::observation::stage_verified_objects(&a,initial,terminal,&slots).map_err(err)?;
                                }
                            }
                        }
                    }
                    SourceCell::Reservation(r) => {
                        if stage.phase() != 6
                            || stage.issue.allocation_sha256 != r.original_allocation_sha256
                        {
                            return Err(err("sealed reservation differs from original stage"));
                        }
                    }
                    _ => return Err(err("stage lacks original allocation/retained reservation")),
                }
                if stage.phase() == 6 {
                    let SourceCell::ObservedStage(sealed) = self.source(
                        source::original_stage_seal_key(self.generation, &stage.fingerprint)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("observed stage lacks original independent seal"));
                    };
                    if stage.observed_seal_sha256 != Some(sealed.commitment().map_err(err)?) {
                        return Err(err("observed stage digest mismatch"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::StageSlot(slot)) => {
                let SourceCell::Allocated(a) = self.source(
                    source::original_reservation_key(self.generation, &slot.fingerprint)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("transient stage slot lacks original allocation"));
                };
                let SourceCell::Stage(stage) = self.source(
                    source::original_stage_key(self.generation, &slot.fingerprint).map_err(err)?,
                )?
                else {
                    return Err(err("transient slot lacks original stage"));
                };
                if stage.phase() < 2
                    || stage.phase() == 6
                    || slot.target != slot.member.target(&a).map_err(err)?
                {
                    return Err(err(
                        "transient stage slot differs from original typed source",
                    ));
                }
                let initial = stage
                    .initial
                    .as_ref()
                    .ok_or_else(|| err("transient slot has no original inventory"))?;
                if slot.ordinal
                    >= initial
                        .count
                        .checked_add(u16::from(stage.terminal.is_some()))
                        .ok_or_else(|| err("invalid stage roster count"))?
                {
                    return Err(err("transient slot outside original stage roster"));
                }
                if slot.ordinal == initial.count
                    && stage
                        .terminal
                        .as_ref()
                        .is_none_or(|t| t.pack != slot.member)
                {
                    return Err(err(
                        "transient pack slot differs from original terminal member",
                    ));
                }
                if stage.phase() >= 4
                    && !matches!(
                        slot.state,
                        meta_protocol::source::stage::inventory::SlotState::Verified { .. }
                    )
                {
                    return Err(err("retired stage has unverified original slot"));
                }
            }
            SourceRelativeValue::Source(SourceCell::ObservedStage(s)) => {
                let SourceCell::Stage(stage) = self.source(
                    source::original_stage_key(self.generation, &s.fingerprint).map_err(err)?,
                )?
                else {
                    return Err(err("observed seal lacks complete original stage"));
                };
                if stage.phase() != 6
                    || stage.observed_seal_sha256 != Some(s.commitment().map_err(err)?)
                {
                    return Err(err("observed stage seal not joined by original lifecycle"));
                }

                let r = self.source(
                    source::original_reservation_key(self.generation, &s.fingerprint)
                        .map_err(err)?,
                )?;
                match r {
                    SourceCell::Allocated(a) => {
                        s.prepare(&a).map_err(err)?;
                    }
                    SourceCell::Reservation(r) => {
                        if r.original_allocation_sha256 != s.allocation_sha256
                            || r.seal_receipt_sha256 != s.commitment().map_err(err)?
                            || r.candidate != s.candidate
                            || r.source != s.source
                            || r.execution_id != s.execution_id
                        {
                            return Err(err(
                                "sealed candidate differs from original independent stage",
                            ));
                        }
                    }
                    _ => return Err(err("observed stage missing original reservation")),
                }
            }
            SourceRelativeValue::Source(SourceCell::Reservation(r)) => {
                self.catalog_revision(&r.source)?;
                let SourceCell::Head(h) =
                    self.source(source::source_head_key(self.generation, &r.source).map_err(err)?)?
                else {
                    return Err(err("source reservation missing original table head"));
                };
                let SourceCell::Journal(j) = self.source(
                    source::original_journal_key(self.generation, &r.execution_id).map_err(err)?,
                )?
                else {
                    return Err(err("source reservation missing original elected journal"));
                };
                let SourceCell::ObservedStage(s) = self.source(
                    source::original_stage_seal_key(self.generation, &r.fingerprint)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("sealed reservation missing observed stage"));
                };
                if r.original_allocation_sha256 != s.allocation_sha256
                    || r.seal_receipt_sha256 != s.commitment().map_err(err)?
                    || r.candidate != s.candidate
                    || r.elected_objects_sha256 != s.elected_objects_sha256
                    || r.original_preparation_sha256 != s.original_preparation_sha256
                {
                    return Err(err("reservation independent observed stage mismatch"));
                }
                if !same_source(&h.source, &r.source)
                    || j.source != r.source
                    || j.fingerprint != r.fingerprint
                    || j.state != r.state
                    || r.base_head_revision > h.head_revision
                    || r.base_version > h.version
                    || r.original_source_hold_sha256 != j.source_hold_sha256
                    || r.state == WriteState::Accepted
                        && (r.candidate.version > h.version
                            || j.finalization
                                != Some(NativeWriteFinalization {
                                    published_version: r.candidate.version,
                                    manifest_sha256: r.candidate.manifest.content_sha256,
                                }))
                {
                    return Err(err("source reservation/head/journal relationship mismatch"));
                }
            }
            SourceRelativeValue::Source(SourceCell::Journal(j)) => {
                self.catalog_revision(&j.source)?;
                let SourceCell::TaskPlan(plan) = self.source(
                    source::original_task_plan_key(self.generation, &j.execution_id)
                        .map_err(err)?,
                )?
                else {
                    return Err(err("elected journal lacks original task plan"));
                };
                if plan.source.lance().map_err(err)? != &j.source
                    || plan.principal != j.principal
                    || plan.owner != j.owner_id
                    || plan.owner_incarnation != j.owner_incarnation
                    || plan.fence != j.fence
                    || plan.authorization_receipt_sha256 != j.authorization_receipt_sha256
                {
                    return Err(err(
                        "original elected journal differs from source task plan",
                    ));
                }
                let mut tasks = Vec::with_capacity(plan.partitions.len());
                for &(stage, partition) in &plan.partitions {
                    let SourceCell::TaskPartition(index) = self.source(
                        source::original_task_partition_key(
                            self.generation,
                            &j.execution_id,
                            stage,
                            partition,
                        )
                        .map_err(err)?,
                    )?
                    else {
                        return Err(err(
                            "elected journal lacks complete original partition index",
                        ));
                    };
                    let SourceCell::Task(task) = self.source(
                        source::original_task_key(self.generation, &j.execution_id, &index.task_id)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(err("elected journal lacks exact terminal task"));
                    };
                    index.require_task(&task).map_err(err)?;
                    tasks.push(task);
                }
                let cohort = meta_protocol::source::task::elect_original_cohort(&plan, &tasks)
                    .map_err(err)?;
                if cohort.commitment().map_err(err)? != j.elected_cohort_sha256
                    || cohort.fragments_sha256().map_err(err)? != j.elected_fragments_sha256
                    || cohort.rows().map_err(err)? != j.elected_rows
                {
                    return Err(err("elected journal digest/rows differs from complete original terminal roster"));
                }
                match self.optional_related(
                    source::original_reservation_key(self.generation, &j.fingerprint)
                        .map_err(err)?,
                )? {
                    None if j.state == WriteState::Pending && j.finalization.is_none() => {} // original journal precedes reservation
                    Some(SourceRelativeValue::Source(SourceCell::Allocated(a)))
                        if j.state == WriteState::Pending
                            && a.source == j.source
                            && a.execution_id == j.execution_id
                            && a.exact_elected_journal_sha256 == j.commitment().map_err(err)? => {}
                    Some(SourceRelativeValue::Source(SourceCell::Reservation(r)))
                        if j.source == r.source
                            && j.execution_id == r.execution_id
                            && j.state == r.state => {}
                    _ => return Err(err("source journal reservation mismatch")),
                }
            }
            // Directory decoding verifies ordering, active name uniqueness and the applied cut.
            SourceRelativeValue::Source(SourceCell::IndexHead(head)) => {
                use meta_protocol::source::indexing::publication::history_key;
                let k = history_key(self.generation, &head.id).map_err(err)?;
                let SourceCell::IndexHistory(history)=self.source(k)? else {return Err(err("orphan index head"));};
                if history.head().map_err(err)?!=*head{return Err(err("index head differs from its publication"));}
            }
            SourceRelativeValue::Source(SourceCell::IndexHistory(history)) => {
                use meta_protocol::source::indexing::publication::head_key;
                let id=&history.intent.id;
                let k=head_key(self.generation,&id.index).map_err(err)?;
                let SourceCell::IndexHead(head)=self.source(k)? else{return Err(err("missing active index head"));};
                let SourceCell::IndexBuild(build)=self.source(id.key(self.generation).map_err(err)?)? else{return Err(err("missing original index declaration"));};
                if !history.intent.matches(&build) || head.id.index!=id.index || head.id.generation<id.generation
                    || (head.id.generation>id.generation && (head.revision<=history.revision || head.at<history.at))
                    || (head.id==*id && head!=history.head().map_err(err)?) {
                    return Err(err("foreign or out-of-order index publication"));
                }
                for mapping in history.intent.files.iter().filter(|file| file.original.is_some()) {
                    let key = meta_protocol::source::indexing::custody::key(
                        self.generation, id, &history.intent.owner, mapping.sequence,
                    ).map_err(err)?;
                    let SourceCell::IndexArtifact(original) = self.source(key)? else {
                        return Err(err("missing version custody for remote scalar publication"));
                    };
                    if original.id != *id || original.owner != history.intent.owner
                        || original.sealed.as_ref() != Some(mapping)
                        || original.started.as_ref().and_then(|s| s.original.as_ref()) != mapping.original.as_ref() {
                        return Err(err("remote scalar publication differs from its original sealed receipt"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::IndexNativeRetirement(v)) => {
                self.native_retirement(v,record.revision)?;
            }
            SourceRelativeValue::Source(SourceCell::IndexNativeDropLocator(v)) => {
                self.native_drop_locator(v,record.revision)?;
            }
            SourceRelativeValue::Source(SourceCell::IndexNativeDrop(w)) => {
                use meta_protocol::{journal::{acceptance::{query_acceptance_key,QueryJournalRecord},provider::MAX_JOURNAL_EVENT_BYTES},
                    source::{indexing,query::{admission_key,OriginalQueryAdmission},subject::source_subject_key}};
                let g=self.generation;
                let i=&w.drop;
                let query=&i.owner.execution_id;
                if let Some(scope)=w.discovery_scope {
                    let id=indexing::build::Id{index:i.index_id,generation:i.generation};
                    let key=indexing::retire::discovery::Locator::point(g,&i.target.tenant,&scope,&id).map_err(err)?;
                    let l=self.optional_record(key)?.ok_or_else(||err("missing original DROP discovery sibling"))?;
                    if l.revision!=w.dropped||!matches!(l.value,SourceRelativeValue::Source(SourceCell::IndexNativeDropLocator(ref k))
                        if k.root==scope&&k.id==id&&k.dropped==w.dropped&&k.original==w.original&&k.tenant==i.target.tenant){
                        return Err(err("wrong original DROP discovery sibling"));}
                }
                let key=indexing::drop_work::DropWork::binding_key(g,i).map_err(err)?;
                let a=self.optional_record(key)?.ok_or_else(||err("missing original Native issuance for DROP"))?;
                let subject=self.optional_record(source_subject_key(g,query.as_bytes()).map_err(err)?)?
                    .ok_or_else(||err("missing signed Native DROP statement"))?;
                let SourceCell::Index(d)=self.source(indexing::key(g,&i.target).map_err(err)?)? else{return Err(err("missing dropped Native directory"));};
                let (_,original)=OriginalQueryAdmission::decode(&self.raw(&admission_key(g,query.as_bytes()).map_err(err)?)?).map_err(err)?;
                let (_,j)=QueryJournalRecord::decode(&self.raw(&query_acceptance_key(g,query).map_err(err)?)?,MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
                j.require_at(self.applied_log).map_err(err)?;
                j.require_original_admission(&original).map_err(err)?;
                if w.dropped!=record.revision || a.revision!=w.issued || subject.revision>=w.dropped
                    || !matches!(a.value,SourceRelativeValue::Source(SourceCell::IndexNativeBinding(b)) if w.matches(&b,&d))
                    || !matches!(subject.value,SourceRelativeValue::Subject(s) if s.tenant==i.target.tenant && s.principal==i.principal
                        && s.query_operation_id==query.as_bytes() && i.statement_sha256().ok()==Some(s.statement_sha256))
                    || !j.accepted().is_some_and(|x|x.accepted.acceptance_sha256==i.acceptance_sha256) {
                    return Err(err("Native DROP differs from original accepted statement, issuance or directory"));
                }
            }
            SourceRelativeValue::Source(SourceCell::IndexNativeBinding(b)) => {
                use meta_protocol::source::{generation::{self,Record},indexing,subject::source_subject_key};
                let i=&b.declaration;
                let g=self.generation;
                let k=source_subject_key(g,i.owner.execution_id.as_bytes()).map_err(err)?;
                let signed=self.optional_record(k)?.ok_or_else(||err("missing original SQL subject for Native index"))?;
                let header=self.optional_record(generation::row_key(g,&i.target.tenant,&b.job,0).map_err(err)?)?
                    .ok_or_else(||err("missing original Native Generation job"))?;
                if signed.revision>=record.revision || header.revision!=record.revision ||
                    !matches!(&signed.value,SourceRelativeValue::Subject(s) if s.tenant==i.target.tenant && s.principal==i.principal && s.statement_sha256==b.statement
                        && s.query_operation_id==i.owner.execution_id.as_bytes())
                    || !matches!(&header.value,SourceRelativeValue::Source(SourceCell::Generation(c)) if c.binding.tenant==i.target.tenant
                        && c.binding.job==b.job && c.binding.digest==b.digest && matches!(c.record,Record::Part(0,_))){
                    return Err(err("Native index binding differs from original signed DDL or same-revision Generation")); }
                let SourceCell::Index(d)=self.source(indexing::key(g,&i.target).map_err(err)?)? else{return Err(err("missing Native index declaration"));};
                if d.root_sha256!=b.root || !indexing::rebuild::Work::physical(&d.target,&i.target) || d.revision<record.revision
                    || !d.rows.iter().any(|r| r.identity.index_id==i.index_id && r.identity.generation>=b.generation() &&
                        (r.identity.generation!=b.generation() || b.definition().as_ref()==Some(&r.definition))){
                    return Err(err("original Native index no longer has its immutable declaration identity")); }
                if let Some(origin)=b.committed.as_deref(){self.original_text_successor(b,origin,record.revision)?;}
            }
            SourceRelativeValue::Source(SourceCell::IndexRebuildWork(work)) => {
                use meta_protocol::journal::{
                    acceptance::{query_acceptance_key, QueryJournalRecord},
                    provider::MAX_JOURNAL_EVENT_BYTES,
                };
                let key = query_acceptance_key(self.generation, &work.owner.execution_id).map_err(err)?;
                let (_, journal) = QueryJournalRecord::decode(&self.raw(&key)?, MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
                journal.require_at(self.applied_log).map_err(err)?;
                let link = journal.write_commit().ok_or_else(|| err("orphan committed index work"))?;
                if link.committed_at.index != record.revision
                    || !work.matches_original(link.generated_original().map_err(err)?).map_err(err)? {
                    return Err(err("index work differs from original committed table write"));
                }
                let key = meta_protocol::source::indexing::key(self.generation, &work.target).map_err(err)?;
                let SourceCell::Index(directory) = self.source(key)? else {
                    return Err(err("missing committed index work directory"));
                };
                if !meta_protocol::source::indexing::rebuild::Work::physical(&directory.target, &work.target) || directory.root_sha256 != work.directory_root
                    || directory.revision < work.directory_revision || work.directory_revision >= record.revision {
                    return Err(err("wrong committed index directory cut"));
                }
                for id in &work.indices {
                    if directory.rows.iter().any(|row|row.identity.index_id==id.index && row.definition.kind==2){
                        let binding_key=meta_protocol::source::indexing::native::Binding::key_for(self.generation,&work.target.tenant,
                            &meta_protocol::source::compaction::uuid(&id.index),&id.generation.to_string()).map_err(err)?;
                        let original=self.optional_record(binding_key)?.ok_or_else(||err("missing original BM25 declaration for committed work"))?;
                        let SourceRelativeValue::Source(SourceCell::IndexNativeBinding(b))=original.value else{return Err(err("foreign BM25 declaration"));};
                        if original.revision>work.directory_revision || b.root!=work.directory_root || b.generation()!=id.generation ||
                            b.declaration.index_id!=id.index || !meta_protocol::source::indexing::rebuild::Work::physical(&b.declaration.target,&work.target) ||
                            b.definition().is_none_or(|d|d.kind!=2 || d.snapshot.head_revision>=work.committed_head) {
                            return Err(err("inconsistent original BM25 declaration in committed work"));
                        }
                        continue;
                    }
                    let SourceCell::IndexBuild(build) = self.source(id.key(self.generation).map_err(err)?)? else {
                        return Err(err("missing committed work declaration"));
                    };
                    if build.id != *id || !meta_protocol::source::indexing::rebuild::Work::physical(&build.target, &work.target) || build.root != work.directory_root
                        || build.definition.snapshot.head_revision >= work.committed_head || !build.matches(&directory) {
                        return Err(err("foreign declaration in committed work"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::IndexReferenceAnchor(a))=>{
                use meta_protocol::source::indexing::reference;
                let k=reference::key(self.generation,&a.commit.id,&a.commit.owner,a.commit.attach).map_err(err)?;
                let SourceCell::IndexReference(v)=self.source(k)? else{return Err(err("missing ref-only native commit"))};
                if a.committed_at!=record.revision || v.published!=Some(a.commit.before+1) || !a.commit.matches(&v).map_err(err)?
                    || a.snapshot!=v.draft.snapshot || a.baseline.location!=v.draft.root {return Err(err("mismatched index reference receipt"))}
            }
            SourceRelativeValue::Source(SourceCell::IndexReference(row)) => {
                use meta_protocol::source::indexing::pin;
                let SourceCell::IndexBuild(build)=self.source(row.id.key(self.generation).map_err(err)?)?
                    else{return Err(err("missing original index reference build"))};
                let SourceCell::IndexPin(pin)=self.source(pin::key(self.generation,&row.id,&row.owner).map_err(err)?)?
                    else{return Err(err("missing original index reference pin"))};
                let draft=&row.draft;
                if build.id!=row.id || build.target.table_uuid!=draft.table_uuid
                    || build.definition.snapshot.snapshot_id!=draft.snapshot || build.definition.snapshot.head_revision>draft.head_revision
                    || pin.id!=row.id || pin.owner!=row.owner || pin.phase==pin::Phase::Reserved || pin.coverage.is_none()
                    || pin.source.authorization_revision!=draft.authorization_revision || pin.source.catalog_revision!=draft.catalog_revision
                    || row.started_at>record.revision || row.acknowledged.as_ref().is_some_and(|(cut,_)|*cut>record.revision)
                    || row.verification.as_ref().is_some_and(|(cut,w)|*cut>record.revision || !w.matches(&row).unwrap_or(false)) {
                    return Err(err("index reference candidate differs from original custody"));
                }
                if build.definition.snapshot.head_revision<draft.head_revision{
                    let k=meta_protocol::source::indexing::reference::pointer::key(self.generation,&build.target.tenant,&build.target.table_uuid,draft.head_revision).map_err(err)?;
                    let SourceCell::IndexReferenceAnchor(a)=self.source(k)? else{return Err(err("missing prior index-owned physical metadata"))};
                    if a.data_head!=build.definition.snapshot.head_sha256||a.snapshot!=draft.snapshot||a.commit.next_uri!=draft.previous_uri{
                        return Err(err("index-on-index reference lost the original data snapshot"))
                    }
                }
                if let Some(head)=row.published{
                    let k=meta_protocol::source::indexing::reference::pointer::key(self.generation,&build.target.tenant,&build.target.table_uuid,head).map_err(err)?;
                    let SourceCell::IndexReferenceAnchor(a)=self.source(k)? else{return Err(err("missing published reference anchor"))};
                    if a.committed_at!=record.revision || !a.commit.matches(&row).map_err(err)?{return Err(err("invalid reverse reference anchor"))}
                }
            }
            SourceRelativeValue::Source(SourceCell::IndexPin(row)) => {
                let key = row.id.key(self.generation).map_err(err)?;
                let SourceCell::IndexBuild(build) = self.source(key)? else {
                    return Err(err("missing original scalar pin build"));
                };
                if build.id != row.id { return Err(err("foreign scalar snapshot pin")); }
            }
            SourceRelativeValue::Source(SourceCell::IndexArtifact(row)) => {
                let key = row.id.key(self.generation).map_err(err)?;
                let SourceCell::IndexBuild(build) = self.source(key)? else {
                    return Err(err("missing scalar artifact build"));
                };
                let pin_key = meta_protocol::source::indexing::pin::key(self.generation, &row.id, &row.owner).map_err(err)?;
                let SourceCell::IndexPin(pin) = self.source(pin_key)? else { return Err(err("missing scalar source pin")); };
                if pin.phase == meta_protocol::source::indexing::pin::Phase::Reserved || pin.owner != row.owner
                    || pin.id != row.id { return Err(err("unconfirmed scalar artifact source pin")); }
                if build.id != row.id || !row.slot.in_attempt(&build, &row.owner)
                    || row.sealed.as_ref().is_some_and(|m| m.snapshot != build.definition.snapshot.snapshot_id.to_string()) {
                    return Err(err("foreign scalar artifact reservation"));
                }
            }
            SourceRelativeValue::Source(SourceCell::IndexBuild(build)) => {
                let key = meta_protocol::source::indexing::key(self.generation, &build.target).map_err(err)?;
                let SourceCell::Index(directory) = self.source(key)? else {
                    return Err(err("missing index build declaration"));
                };
                if !build.matches(&directory) {
                    return Err(err("index build disagrees with declaration"));
                }
                if let Some(grant)=&build.grant {
                    use meta_protocol::{journal::{acceptance::{query_acceptance_key,QueryJournalRecord},provider::MAX_JOURNAL_EVENT_BYTES},
                        managed::iceberg::ManagedIcebergCatalogAction,source::indexing::rebuild::Work};
                    let key=query_acceptance_key(self.generation,&grant.execution).map_err(err)?;
                    let (_,journal)=QueryJournalRecord::decode(&self.raw(&key)?,MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
                    journal.require_at(self.applied_log).map_err(err)?;
                    let original=journal.write_commit().ok_or_else(||err("missing original index build commit"))?;
                    let intent=original.generated_original().map_err(err)?;
                    let ManagedIcebergCatalogAction::CommitTable{expected_head_revision,permit:Some(permit),..}=&intent.action else {return Err(err("wrong committed index build source"));};
                    if original.committed_at.index!=grant.proof.revision || grant.proof.revision>=record.revision
                        || build.id.generation==0 || journal.query_id()!=grant.execution || permit.owner.execution_id!=grant.execution
                        || !Work::target(intent).is_some_and(|t|Work::physical(&build.target,&t))
                        || expected_head_revision.checked_add(1)!=Some(build.definition.snapshot.head_revision)
                        || Work::original_digest(intent).map_err(err)?!=grant.proof.proposal
                        || grant.holder.attempt!=meta_protocol::source::compaction::uuid(&grant.proof.attempt)
                        || build.claim.as_ref().is_some_and(|c|c.owner.coordinator!=grant.holder.coordinator
                            ||c.owner.incarnation!=grant.holder.incarnation ||c.owner.enrollment!=grant.holder.enrollment
                            ||c.owner.certificate!=grant.holder.certificate) {return Err(err("unauthorized committed index build"));}
                }
                if let Some(claim) = &build.claim {
                    let mut last = None;
                    for sequence in 0..claim.reserved {
                        let key = meta_protocol::source::indexing::custody::key(self.generation, &build.id,
                            &claim.owner, u64::from(sequence)).map_err(err)?;
                        let SourceCell::IndexArtifact(row) = self.source(key)? else {
                            return Err(err("missing original scalar write"));
                        };
                        let object = row.slot.object_id();
                        if row.id != build.id || row.owner != claim.owner || row.slot.sequence != u64::from(sequence)
                            || row.sealed.is_some() != (sequence < claim.sealed) || last.is_some_and(|p| object <= p) {
                            return Err(err("inconsistent scalar custody chain"));
                        }
                        last = Some(object);
                    }
                    if last != claim.last_object { return Err(err("wrong last scalar object")); }
                }
                if build.id.generation > 0 {
                    let previous = meta_protocol::source::indexing::build::Id {
                        index: build.id.index,
                        generation: build.id.generation - 1,
                    };
                    let SourceCell::IndexBuild(prior) = self.source(previous.key(self.generation).map_err(err)?)? else {
                        return Err(err("missing prior index build"));
                    };
                    if prior.id != previous || !prior.matches(&directory) {
                        return Err(err("foreign prior index build"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::Index(directory)) => {
                for row in &directory.rows {
                    if matches!(row.definition.kind, 2 | 11) { continue; }
                    let id = meta_protocol::source::indexing::build::Id {
                        index: row.identity.index_id,
                        generation: row.identity.generation,
                    };
                    let SourceCell::IndexBuild(build) = self.source(id.key(self.generation).map_err(err)?)? else {
                        return Err(err("missing current index build"));
                    };
                    if build.id != id || !build.matches(directory) {
                        return Err(err("wrong current index build"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::FeatureCatalog(row)) => {
                use meta_protocol::source::feature::Value;
                row.canonical().map_err(err)?;
                if !matches!(row.value,Value::Definition{..}) {
                    let reference=row.definition();
                    let SourceCell::FeatureCatalog(version)=self.source(reference.key(self.generation).map_err(err)?)?
                      else {return Err(err("orphan Feature reference"))};
                    if version.id!=reference || !matches!(version.value,Value::Definition{..}) {
                        return Err(err("mismatched Feature definition"));
                    }
                }
                if let Value::Export{job,submission,..}=&row.value {
                    let key=meta_protocol::source::generation::row_key(self.generation,&row.id.tenant,job,0).map_err(err)?;
                    let SourceCell::Generation(part)=self.source(key)? else {return Err(err("missing export submission"))};
                    if &part.binding.digest!=submission || &part.binding.job!=job || part.binding.tenant!=row.id.tenant{
                        return Err(err("mismatched export submission"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::TrainingDataset(cell)) => {
                use meta_protocol::source::training::Cell;
                match cell.as_ref() {
                    Cell::Version(row)=>{
                        row.canonical().map_err(err)?;
                        self.training_sources(row)?;
                        for member in row.holds.iter().filter(|member| member.ordinary.is_some()) {
                            use meta_protocol::source::training::ordinary::Receipt;
                            let f=Receipt::forward(self.generation,&row.id,&member.source).map_err(err)?;
                            let SourceCell::TrainingDataset(c)=self.source(f)? else{return Err(err("missing ordinary Dataset origin"));};
                            let Cell::OrdinaryIceberg(r)=*c else{return Err(err("foreign ordinary Dataset origin"));};
                            if r.dataset!=row.id || r.source!=member.source || r.identity!=member.identity || member.ordinary.as_deref()!=Some(&r.original) {
                                return Err(err("ordinary Dataset capture disagrees with definition"));
                            }
                            let reverse=self.optional_related(r.key(self.generation,true).map_err(err)?)?;
                            match (row.control.stage==6,reverse) {
                                (true,None)=>{},
                                (false,Some(SourceRelativeValue::Source(SourceCell::TrainingDataset(c)))) if matches!(c.as_ref(),Cell::OrdinaryIcebergHold(v) if v==&r)=>{},
                                _=>return Err(err("ordinary Dataset live/retired source custody mismatch")),
                            }
                        }
                        for hold in row.holds.iter().filter(|h|h.iceberg.is_some()) {
                            let key=meta_protocol::source::training::IcebergOriginal::key_for(self.generation,&row.id,&hold.source).map_err(err)?;
                            if !matches!(self.source(key)?,SourceCell::TrainingDataset(c) if matches!(*c,Cell::IcebergOriginal(ref o) if o.dataset==row.id && o.source==hold.source && o.hold==hold.identity)){
                                return Err(err("missing Dataset generated source capture"));
                            }
                            if hold.phase==3 && row.control.stage<6 {
                                let id=hold.iceberg.as_ref().ok_or_else(||err("missing generated Dataset source selection"))?;
                                for target in &id.targets {
                                    use meta_protocol::source::generation::{dataset,Record as GenerationRecord};
                                    let k=dataset::Hold::primary(self.generation,&row.id,&hold.source,target).map_err(err)?;
                                    if !matches!(self.source(k)?,SourceCell::Generation(v) if matches!(&v.record,GenerationRecord::Dataset(false,d) if d.dataset==row.id
                                        && d.source==hold.source && d.target==*target && d.source_hold==hold.identity && d.intent==meta_common::digest::sha256(&row.intent))){
                                        return Err(err("confirmed Dataset source lacks its generated publication"));
                                    }
                                }
                            }
                        }
                        for index in row.indexes(){
                            let SourceCell::TrainingDataset(actual)=self.source(index.key(self.generation).map_err(err)?)?
                                else{return Err(err("missing Training Dataset index"))};
                            if *actual!=index {return Err(err("Training Dataset index mismatch"))}
                        }
                    }
                    Cell::OrdinaryIceberg(o) | Cell::OrdinaryIcebergHold(o)=>{
                        use meta_protocol::managed::format::{ManagedFormat,ManagedFormatJournalPhase,NativePreparedCandidate};
                        let g=self.generation;
                        if record.revision<=o.accepted_revision{return Err(err("ordinary capture precedes its native publication"));}
                        let SourceCell::TrainingDataset(primary)=self.source(o.dataset.key(g).map_err(err)?)? else{return Err(err("orphan ordinary Dataset source"));};
                        let Cell::Version(row)=*primary else{return Err(err("invalid ordinary Dataset primary"));};
                        if !row.holds.iter().any(|h|h.source==o.source&&h.identity==o.identity&&h.ordinary.as_deref()==Some(&o.original))
                            || matches!(cell.as_ref(),Cell::OrdinaryIcebergHold(_))&&row.control.stage==6{return Err(err("foreign ordinary Dataset hold"));}
                        let Some(link)=self.optional_record(meta_protocol::source::publication::original_journal_key(g,&o.execution).map_err(err)?)? else{return Err(err("missing original ordinary Dataset SDK journal"));};
                        let SourceRelativeValue::Source(SourceCell::ManagedFormatJournal(j))=link.value else{return Err(err("foreign ordinary Dataset journal"));};
                        let ManagedFormatJournalPhase::Accepted{preparation,head_sha256,accepted_at,..}=&j.phase else{return Err(err("ordinary Dataset holds unaccepted version"));};
                        let NativePreparedCandidate::Iceberg{next,accepted,..}=&preparation.candidate else{return Err(err("ordinary Dataset holds another format"));};
                        if link.revision!=o.accepted_revision||accepted_at.index!=o.accepted_revision||j.commitment().map_err(err)?!=o.journal
                            || j.write.identity.table.tenant!=row.id.tenant||j.write.identity.table_uuid!=o.original.table
                            || j.write.identity.deployment_incarnation!=o.original.incarnation||j.write.identity.deployment_revision!=o.original.catalog_revision
                            || format!("{}.{}.{}",j.write.identity.table.catalog,j.write.identity.table.schema,j.write.identity.table.table)!=o.source
                            || j.write.fingerprint!=o.commit||accepted.fingerprint!=o.commit||head_sha256!=&o.original.head
                            || next.content_sha256!=o.original.metadata||accepted.snapshot_id!=o.original.snapshot
                            || accepted.sequence_number.checked_add(1)!=Some(o.original.head_revision)
                            || accepted.membership.commitment(&j.write.identity,ManagedFormat::Iceberg,accepted.fingerprint).map_err(err)?!=o.membership{
                            return Err(err("ordinary Dataset source differs from original native acceptance"));
                        }
                    }
                    Cell::IcebergOriginal(o)=>{
                        let SourceCell::TrainingDataset(primary)=self.source(o.dataset.key(self.generation).map_err(err)?)? else{return Err(err("orphan Dataset generated capture"))};
                        let Cell::Version(row)=*primary else{return Err(err("invalid Dataset source primary"))};
                        let Some(hold)=row.holds.iter().find(|h|h.source==o.source && h.identity==o.hold).and_then(|h|h.iceberg.as_ref()) else{return Err(err("unselected Dataset generated source"))};
                        let Some(original)=self.optional_record(o.work.key(self.generation).map_err(err)?)? else{return Err(err("missing Dataset source append"))};
                        if original.revision>=record.revision || hold.table!=o.work.table_uuid || !matches!(original.value,SourceRelativeValue::Source(SourceCell::GeneratedWork(w)) if *w==o.work){
                            return Err(err("foreign Dataset generated append"));
                        }
                    }
                    Cell::Job(k,_)|Cell::Read(k,_)|Cell::Pin(k,_)|Cell::Reservation(k,_)|Cell::PaimonOwner(k,_)=>{
                        if let Cell::Pin(_, digest) = cell.as_ref() {
                            let marker = meta_protocol::source::training::reservation_key(self.generation, digest)
                                .map_err(err)?;
                            if self.optional_related(marker)?.is_some() {
                                return Err(err("Training Dataset pin and reclaim handoff collide"));
                            }
                        }
                        let SourceCell::TrainingDataset(version)=self.source(k.key(self.generation).map_err(err)?)?
                            else{return Err(err("orphan Training Dataset index"))};
                        if !matches!(version.as_ref(),Cell::Version(row) if row.indexes().contains(cell.as_ref())){
                            return Err(err("invalid Training Dataset reference"))
                        }
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::Embedding(model)) => {
                model.digest().map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::AiModel(model)) => {
                model.digest().map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::IcebergMembershipArchive(custody)) => {
                let key = meta_protocol::source::publication::original_journal_key(
                    self.generation, &custody.write.owner.execution_id).map_err(err)?;
                let SourceCell::ManagedFormatJournal(journal) = self.source(key)? else {
                    return Err(err("Iceberg membership archive lacks its original SDK journal"));
                };
                if custody.current_applied().index != record.revision {
                    return Err(err("Iceberg membership archive applied cut differs"));
                }
                custody.require_journal(&journal).map_err(err)?;
                self.native_slot_actor_history(&custody.write, &custody.slot)?;
                if let Some(v)=&custody.proposal{
                    let exact=custody.slot.require_verified(&custody.write).map_err(err)?;
                    self.native_historical_actor(&exact.ack.admission.start.actor,v.at)?;
                }
            }
            SourceRelativeValue::Source(SourceCell::NativeFreshOrigin(row)) => {
                let SourceCell::NativeOriginInspection(origin) = self.source(meta_protocol::source::publication::native_origin_inspection_key(self.generation).map_err(err)?)? else {
                    return Err(err("native provider ownership lacks original observer reservation"));
                };
                if row.at.index != record.revision || !row.at.at_or_before(self.applied_log)
                    || origin.witnessed_at.is_none_or(|at|at.index>=row.at.index || !at.at_or_before(row.at)){
                    return Err(err("native provider ownership is outside its original byte read and semantic witness"));
                }
                row.witness.require_observation(&origin).map_err(err)?;
                for owner in &row.witness.sources.owners {
                    let key = meta_protocol::source::catalog::catalog_revision_key(self.generation,&owner.catalog,&owner.incarnation,owner.revision).map_err(err)?;
                    let Some(d) = self.optional_record(key)? else {return Err(err("missing original native allocation catalog"));};
                    if d.revision>row.at.index || !matches!(d.value,SourceRelativeValue::Catalog(CatalogCell::Revision(c)) if owner.matches_catalog(&c)){
                        return Err(err("original native allocation catalog differs"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::NativeOriginInspection(row)) => {
                let origin=row.original.read_original_plan().ok_or_else(||err("not an original reservation"))?;
                let plan=&row.original.qualification;
                let who=&plan.body;
                let cut=row.witnessed_at.unwrap_or(row.reserved_at);
                if row.current_revision()!=record.revision || !cut.at_or_before(self.applied_log)
                    || who.observer.certificate_sha256==row.original.administrator_certificate_sha256
                    || who.writer.certificate_sha256==row.original.administrator_certificate_sha256 {
                    return Err(err("invalid native origin observer chronology"));
                }
                let admin=self.historical_actor(RootActorRole::Administrator,row.original.administrator_certificate_sha256,
                    row.original.administrator_enrollment_revision,cut)?;
                let writer=self.native_historical_actor(&who.writer,cut)?;
                let observer=self.native_historical_actor(&who.observer,cut)?;
                if writer.process_incarnation==observer.process_incarnation || admin.process_incarnation==observer.process_incarnation
                    || admin.process_incarnation==writer.process_incarnation {return Err(err("native origin roles were not independent"))}
                let marker=meta_protocol::root::genesis::RootGenesisCommitment::decode(&crate::preimage::need(self.view,Family::HardState,
                    meta_protocol::root::genesis::ROOT_GENESIS_KEY)?).map_err(err)?;
                let key=meta_protocol::source::policy::source_scope_policy_key(self.generation).map_err(err)?;
                let (_,policy)=meta_protocol::source::policy::SourceScopePolicy::decode(&self.raw(&key)?).map_err(err)?;
                // Recheck both original signatures and physical routing; the row by itself is
                // never an installed native namespace, even after its read-only witness returns.
                plan.verify(self.provider,marker.operator_signer_sha256,&policy,&who.root_route,&who.source_route).map_err(err)?;
                origin.verify_signatures(plan,policy.maximum_records,self.provider,marker.operator_signer_sha256,policy.native_release_signer_sha256).map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::OrdinaryIcebergPositiveHistory(h)) => {
                use meta_protocol::managed::iceberg::{OrdinaryFirstHistory,OrdinaryPositiveHistory};
                let g=self.generation;
                let SourceCell::OrdinaryIcebergAppendSlot(s)=self.source(h.slot.key(g).map_err(err)?)? else{return Err(err("positive APPEND missing immutable slot"));};
                let SourceCell::ManagedFormatJournal(j)=self.source(meta_protocol::source::publication::original_journal_key(g,&h.slot.owner.write.owner.execution_id).map_err(err)?)? else{return Err(err("positive APPEND missing journal"));};
                if h.accepted_at.index!=record.revision || !h.accepted_at.at_or_before(self.applied_log){return Err(err("positive APPEND acceptance cut changed"));}
                h.project(&j,&s).map_err(err)?;
                let (sha,at)=if h.before.head_revision==2{
                    let SourceCell::OrdinaryIcebergFirstHistory(old)=self.source(OrdinaryFirstHistory::table_key(g,&h.before).map_err(err)?)? else{return Err(err("positive APPEND first parent absent"));};
                    (old.accepted_head_sha256,old.accepted_at)
                }else{
                    let SourceCell::OrdinaryIcebergPositiveHistory(old)=self.source(OrdinaryPositiveHistory::table_key(g,&h.before,h.before.head_revision).map_err(err)?)? else{return Err(err("positive APPEND predecessor absent"));};
                    (old.accepted_head_sha256,old.accepted_at)
                };
                if sha!=h.native.commitment().map_err(err)? || at.index>=h.accepted_at.index || !at.at_or_before(h.accepted_at){return Err(err("positive APPEND predecessor differs"));}
            }
            SourceRelativeValue::Source(SourceCell::OrdinaryIcebergFirstHistory(h)) => {
                let SourceCell::OrdinaryIcebergAppendSlot(s)=self.source(h.next_slot.key(self.generation).map_err(err)?)?
                    else{return Err(err("first Iceberg snapshot missing original SDK metadata slot"))};
                let SourceCell::ManagedFormatJournal(j)=self.source(meta_protocol::source::publication::original_journal_key(
                    self.generation,&h.next_slot.owner.write.owner.execution_id).map_err(err)?)?
                    else{return Err(err("first Iceberg snapshot lacks its accepted native SDK journal"))};
                if h.accepted_at.index!=record.revision || !h.accepted_at.at_or_before(self.applied_log){
                    return Err(err("ordinary Iceberg initial history outside original acceptance"));
                }
                h.require_accepted(&j,&s).map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::OrdinaryIcebergAppendSlot(slot)) => {
                self.check_ordinary_append_slot(record.revision, slot)?;
            }
            SourceRelativeValue::Source(SourceCell::OrdinaryIcebergAppendClaim(claim)) => {
                let SourceCell::OrdinaryIcebergAppendSlot(slot)=self.source(claim.key(self.generation).map_err(err)?)? else {
                    return Err(err("orphan ordinary Iceberg APPEND metadata claim"));
                };
                if slot.reserved.index != record.revision || slot.slot != **claim {
                    return Err(err("ordinary Iceberg APPEND claim differs from its original reservation"));
                }
            }
            SourceRelativeValue::Source(SourceCell::IcebergCreateSeedSlot(slot)) => {
                self.check_ordinary_iceberg_seed(record.revision, slot)?;
            }
            SourceRelativeValue::Source(SourceCell::IcebergCreateSeedClaim(claim)) => {
                let SourceCell::IcebergCreateSeedSlot(slot) = self.source(claim.slot_key(self.generation).map_err(err)?)? else {
                    return Err(err("orphan ordinary Iceberg CREATE claim"));
                };
                if slot.reserved.index != record.revision || !slot.seed.claims().map_err(err)?.contains(claim.as_ref()) {
                    return Err(err("ordinary Iceberg claim differs from reserved owner"));
                }
            }
            SourceRelativeValue::Source(SourceCell::LanceOrdinarySlot(slot)) => {
                use meta_protocol::source::ordinary::{key, Phase};
                let g = self.generation;
                let seal = slot.issue.allocation.fingerprint();
                let index = slot.issue.index;
                let first = self.optional_related(key(g, &seal, 1).map_err(err)?)?;
                if slot.issue.empty {
                    if first.is_some() {
                        return Err(err("empty transaction coexists with DATA"));
                    }
                } else {
                    let Some(SourceRelativeValue::Source(SourceCell::LanceOrdinarySlot(first))) =
                        first
                    else {
                        return Err(err("missing first DATA file"));
                    };
                    if !first.owns(slot) || index > first.tail {
                        return Err(err("ordinary slot outside its original DATA roster"));
                    }
                    // Checking the tail from #1 and the predecessor of every other row
                    // rejects gaps without materializing an unbounded recovery roster.
                    let required = if index <= 1 { first.tail } else { index - 1 };
                    let SourceCell::LanceOrdinarySlot(link) =
                        self.source(key(g, &seal, required).map_err(err)?)?
                    else {
                        return Err(err("missing DATA prefix member"));
                    };
                    if !link.owns(slot) || (index != 1 && !matches!(link.phase, Phase::Verified(_)))
                    {
                        return Err(err("ordinary slot follows an unverified DATA file"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::EventDispatch(task)) => {
                let key = meta_protocol::source::stream::checkpoint::key(
                    self.generation,
                    &task.checkpoint,
                )
                .map_err(err)?;
                let SourceCell::StreamCheckpoint(row) = self.source(key)? else {
                    return Err(err("orphan event dispatch"));
                };
                if !task.enrolled(&row) {
                    return Err(err("event dispatch and enrollment disagree"));
                }
            }
            SourceRelativeValue::Source(SourceCell::EventSlot(slot)) => {
                let (seal, _) = slot.issue.originals().map_err(err)?;
                let attempt = seal.attempt.ok_or_else(|| err("missing event attempt"))?;
                let key = meta_protocol::source::event::dispatch::key(
                    self.generation,
                    &attempt.query_or_job_id,
                )
                .map_err(err)?;
                let SourceCell::EventDispatch(task) = self.source(key)? else {
                    return Err(err("orphan event slot"));
                };
                task.owns(&slot.issue).map_err(err)?;
                let key = meta_protocol::source::stream::checkpoint::key(
                    self.generation,
                    &slot.issue.checkpoint,
                )
                .map_err(err)?;
                let SourceCell::StreamCheckpoint(row) = self.source(key)? else {
                    return Err(err("missing original realtime stream enrollment"));
                };
                let (_, f) = slot.issue.originals().map_err(err)?;
                if row.identity.subject.tenant != slot.issue.tenant
                    || row.identity.subject.principal != slot.issue.principal
                    || row.identity.name != slot.issue.stream
                    || row.provider != f.source_provider
                    || row.incarnation != f.source_incarnation
                    || !row.partitions.iter().any(|p| {
                        p.topic == f.topic
                            && p.partition == f.partition as u32
                            && p.next <= f.first_offset as u64
                    })
                {
                    return Err(err("changed original realtime stream enrollment"));
                }
            }
            SourceRelativeValue::Source(SourceCell::StreamCheckpoint(cell)) => {
                cell.validate().map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::Stream(cell)) => {
                use meta_protocol::source::stream::{self, head_key, Cell};
                cell.validate().map_err(err)?;
                match cell.as_ref() {
                    Cell::Position(index) => {
                        let key =
                            stream::receipt_key(self.generation, &index.checkpoint, index.ordinal)
                                .map_err(err)?;
                        if !matches!(self.source(key)?,SourceCell::Stream(row) if matches!(row.as_ref(),Cell::Receipt(receipt) if receipt.position==*index && receipt.applied==record.revision))
                        {
                            return Err(err("orphan stream receipt position"));
                        }
                    }
                    Cell::Receipt(receipt) => {
                        let pos = &receipt.position;
                        let g = self.generation;
                        let SourceCell::StreamCheckpoint(enrollment) =
                            self.source(stream::checkpoint::key(g, &pos.checkpoint).map_err(err)?)?
                        else {
                            return Err(err("missing receipt enrollment"));
                        };
                        let progress = stream::progress_key(g, &pos.checkpoint).map_err(err)?;
                        let locator = stream::position_key(g, &pos.query_id).map_err(err)?;
                        if receipt.applied != record.revision
                            || !matches!(self.source(progress)?,SourceCell::Stream(row) if matches!(row.as_ref(),Cell::Progress(p) if receipt.belongs(&enrollment,p)))
                            || !matches!(self.source(locator)?,SourceCell::Stream(row) if matches!(row.as_ref(),Cell::Position(found) if found==pos))
                        {
                            return Err(err(
                                "stream receipt without matching progress and execution",
                            ));
                        }
                        if pos.ordinal > 1 {
                            let prior = stream::receipt_key(g, &pos.checkpoint, pos.ordinal - 1)
                                .map_err(err)?;
                            if !matches!(self.source(prior)?,SourceCell::Stream(row) if matches!(row.as_ref(),Cell::Receipt(previous)
                                if previous.applied<receipt.applied && previous.latest_event()==receipt.previous_event && std::mem::discriminant(&previous.publication)==std::mem::discriminant(&receipt.publication)))
                            {
                                return Err(err("discontinuous committed stream history"));
                            }
                        }
                    }
                    Cell::Progress(progress) => {
                        let key = meta_protocol::source::stream::checkpoint::key(
                            self.generation,
                            &progress.identity.checkpoint,
                        )
                        .map_err(err)?;
                        let tip = stream::receipt_key(
                            self.generation,
                            &progress.identity.checkpoint,
                            progress.ordinal,
                        )
                        .map_err(err)?;
                        if record.revision != progress.applied
                            || !matches!(self.source(tip)?,SourceCell::Stream(row) if matches!(row.as_ref(),Cell::Receipt(receipt) if receipt.applied==progress.applied&&receipt.fingerprint==progress.fingerprint))
                            || !matches!(self.source(key)?,SourceCell::StreamCheckpoint(row) if progress.matches_enrollment(&row))
                        {
                            return Err(err("orphan stream progress"));
                        }
                    }
                    Cell::Running(identity) => {
                        let key =
                            head_key(self.generation, &identity.subject.tenant, &identity.name)
                                .map_err(err)?;
                        if !matches!(self.source(key)?,SourceCell::Stream(head) if matches!(&*head,Cell::Head(h) if !h.suspended&&h.identity==*identity))
                        {
                            return Err(err("orphan running stream"));
                        }
                    }
                    Cell::Head(h) if !h.suspended => {
                        let index = Cell::Running(h.identity.clone());
                        if !matches!(self.source(index.key(self.generation).map_err(err)?)?,SourceCell::Stream(active) if *active==index)
                        {
                            return Err(err("missing running stream index"));
                        }
                    }
                    _ => {}
                }
            }
            // An immutable request can outlive a source, profile or catalog. Recovery
            // validates its exact bytes and key. Live use must recheck current authority.
            SourceRelativeValue::Source(SourceCell::StageExpiration(expiry)) => {
                if !expiry.closed {
                    let key = meta_protocol::source::file::import::key(self.generation, &expiry.id)
                        .map_err(err)?;
                    let SourceCell::StageImport(job) = self.source(key)? else {
                        return Err(err("orphaned Stage intake"));
                    };
                    if job.expiration().as_ref() != Some(expiry) {
                        return Err(err("invalid Stage intake deadline"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::CopySource(row)) => {
                if let Some(id) = &row.parent {
                    let key = meta_protocol::source::file::import::copy_key(
                        self.generation,
                        &row.actor.owner.execution_id,
                        id,
                    )
                    .map_err(err)?;
                    let SourceCell::CopySource(root) = self.source(key)? else {
                        return Err(err("missing COPY source root"));
                    };
                    if !row.inherits(&root) {
                        return Err(err("frozen COPY input changed its source or scope"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::StageExact(row)) => self.require_exact(row)?,
            SourceRelativeValue::Source(SourceCell::StageChild(edge)) => {
                use meta_protocol::source::file::import;
                let key = import::key(self.generation, &edge.import_id).map_err(err)?;
                let SourceCell::StageImport(job) = self.source(key)? else {
                    return Err(err("orphan Stage child"));
                };
                if import::ChildOwner::selected(&job, edge.parent.clone()).map_err(err)? != **edge {
                    return Err(err("Stage child parent mismatch"));
                }
            }
            SourceRelativeValue::Source(SourceCell::StageImport(job)) => {
                if job.progress.lifecycle.started {
                    use meta_protocol::source::file::import;
                    let b = job.progress.lifecycle.binding.as_ref().ok_or_else(|| err("missing Stage binding"))?;
                    let key = import::child_key(self.generation, &b.child).map_err(err)?;
                    let SourceCell::StageChild(edge) = self.source(key)? else {
                        return Err(err("missing Stage child owner"));
                    };
                    if edge.import_id != job.original.import_id {
                        return Err(err("Stage child belongs to another import"));
                    }
                }
                use meta_protocol::source::file::import::CopyPage;
                if let Some(expiry) = job.expiration() {
                    if self.source(expiry.key(self.generation).map_err(err)?)?
                        != SourceCell::StageExpiration(expiry)
                    {
                        return Err(err("missing Stage intake deadline"));
                    }
                }
                if job.original.exact {
                    self.require_exact_parent(job)?;
                }
                for index in job.progress.pages().filter(|_| !job.original.exact) {
                    let key = CopyPage::empty(job.original.import_id, index)
                        .key(self.generation)
                        .map_err(err)?;
                    let SourceCell::StageCopyPage(page) = self.source(key)? else {
                        return Err(err("missing Stage copy page"));
                    };
                    page.require_job(job).map_err(err)?;
                }
                if let Some(active) = &job.progress.open {
                    let key = meta_protocol::source::file::import::preparation_key(
                        self.generation,
                        &job.original.import_id,
                        &active.task,
                    )
                    .map_err(err)?;
                    let SourceCell::StagePreparation(row) = self.source(key)? else {
                        return Err(err("orphaned Stage admission"));
                    };
                    if row.completed.is_some() {
                        return Err(err("closed Stage admission"));
                    }
                }
                if let Some(entry) = job.pending(record.revision) {
                    if self.source(entry.key(self.generation).map_err(err)?)?
                        != SourceCell::StagePending(entry)
                    {
                        return Err(err("missing Stage work entry"));
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::StageCopyPage(page)) => {
                use meta_protocol::source::file::import;
                let key = import::key(self.generation, &page.import_id).map_err(err)?;
                let SourceCell::StageImport(job) = self.source(key)? else {
                    return Err(err("orphaned Stage copy page"));
                };
                page.require_job(&job).map_err(err)?;
                for copy in &page.entries {
                    let Some(verifier) = &copy.verified_by else {
                        continue;
                    };
                    let key = import::preparation_key(self.generation, &page.import_id, verifier)
                        .map_err(err)?;
                    let SourceCell::StagePreparation(task) = self.source(key)? else {
                        return Err(err("missing Stage verification"));
                    };
                    if task.ordinal != usize::from(copy.ordinal) || task.cleanup {
                        return Err(err("changed Stage verification source"));
                    }
                    if job.progress.joined(task.ordinal) {
                        let done = task.completed.as_ref().ok_or(err("unconfirmed Stage copy"))?;
                        done.require_source(&task, &job).map_err(err)?;
                        page.require_join(&task, done).map_err(err)?;
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::StagePreparation(task)) => {
                let key =
                    meta_protocol::source::file::import::key(self.generation, &task.import_id)
                        .map_err(err)?;
                let SourceCell::StageImport(job) = self.source(key)? else {
                    return Err(err("missing Stage preparation parent"));
                };
                task.require_manifest(&job).map_err(err)?;
                if let Some(done) = &task.completed {
                    use meta_protocol::source::file::import::{CopyPage, PAGE_WIDTH};
                    let confirmed = done.require_source(task, &job).map_err(err)?;
                    if job.original.exact && confirmed && !job.progress.joined(task.ordinal) {
                        return Err(err("missing exact Stage join"));
                    }
                    if !job.original.exact && confirmed {
                        let index = (task.ordinal / PAGE_WIDTH) as u8;
                        let key = CopyPage::empty(task.import_id, index)
                            .key(self.generation)
                            .map_err(err)?;
                        let SourceCell::StageCopyPage(page) = self.source(key)? else {
                            return Err(err("missing Stage confirmation"));
                        };
                        page.require_join(task, done).map_err(err)?;
                    }
                }
                if job
                    .progress
                    .open
                    .as_ref()
                    .is_some_and(|live| live.task == task.task)
                    != task.completed.is_none()
                {
                    return Err(err("Stage admission state mismatch"));
                }
            }
            SourceRelativeValue::Source(SourceCell::StagePending(entry)) => {
                let key = meta_protocol::source::file::import::key(self.generation, &entry.id)
                    .map_err(err)?;
                let SourceCell::StageImport(job) = self.source(key)? else {
                    return Err(err("missing Stage request"));
                };
                if job.pending(record.revision).as_ref() != Some(entry) {
                    return Err(err("invalid Stage queue row"));
                }
            }
            SourceRelativeValue::Source(SourceCell::Cdc(lease)) => {
                lease.expires().map_err(err)?;
            }
            // A producer declaration has no foreign keys. The source decoder has
            // already checked the row, digest-bound URI, version and applied cut.
            SourceRelativeValue::Source(SourceCell::External(cell)) => {
                self.external(cell, record.revision)?
            }
            SourceRelativeValue::Source(SourceCell::SnapshotRegistration(_)) => {}
            SourceRelativeValue::Source(SourceCell::FileDirectory(v)) => {
                self.check_file_directory(v)?;
            }
            SourceRelativeValue::Source(SourceCell::FileIdentity(v)) => {
                self.check_file_identity(v, record.revision)?;
            }
            SourceRelativeValue::Source(SourceCell::FileSpace(v)) => {
                v.validate().map_err(err)?;
                let key = meta_protocol::source::file::file_space_name_key(
                    self.generation,
                    v.space_type,
                    &v.catalog,
                    &v.schema,
                    &v.name,
                )
                .map_err(err)?;
                let SourceCell::FileSpaceName(index) = self.source(key)? else {
                    return Err(err("file space state lacks canonical name index"));
                };
                if index.file_space_id != v.id
                    || index.space_type != v.space_type
                    || index.catalog != v.catalog
                    || index.schema != v.schema
                    || index.name != v.name
                {
                    return Err(err("file space state/name index mismatch"));
                }
            }
            SourceRelativeValue::Source(SourceCell::FileSpaceName(index)) => {
                self.check_file_assignment(index,record.revision)?;
                if index.file_space_id == [0; 16] {
                    return Err(err("file space name index lacks identity"));
                }
                let SourceCell::FileSpace(state) = self.source(
                    meta_protocol::source::file::file_space_key(
                        self.generation,
                        &index.file_space_id,
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err("file space name index lacks canonical state"));
                };
                if state.id != index.file_space_id
                    || state.space_type != index.space_type
                    || state.catalog != index.catalog
                    || state.schema != index.schema
                    || state.name != index.name
                {
                    return Err(err("file space name index/state mismatch"));
                }
            }
            SourceRelativeValue::Source(SourceCell::StorageProfile(v)) => {
                v.validate().map_err(err)?;
            }
            SourceRelativeValue::Source(SourceCell::StorageProfileCurrent(index)) => {
                let SourceCell::StorageProfile(state) = self.source(
                    meta_protocol::source::file::storage_profile_key(
                        self.generation,
                        &index.name,
                        &index.incarnation_id,
                        index.revision,
                    )
                    .map_err(err)?,
                )?
                else {
                    return Err(err("storage profile current index lacks exact revision"));
                };
                if state.definition.name != index.name
                    || state.incarnation_id != index.incarnation_id
                    || state.revision != index.revision
                {
                    return Err(err("storage profile current revision mismatch"));
                }
            }
        }
        Ok(())
    }
}
fn same_source(a: &SourceIdentity, b: &SourceIdentity) -> bool {
    a.table == b.table
        && a.table_id == b.table_id
        && a.generation == b.generation
        && a.dataset_uri == b.dataset_uri
        && a.deployment_incarnation == b.deployment_incarnation
}
/// Explicit bounded global grant identity/lineage proof. An arbitrary subset
/// cannot be accepted as a full roster: the sole snapshot generation scanner
/// must observe every canonical source ACL row before finish.
pub struct SourceSnapshotProof {
    max_records: usize,
    max_bytes: usize,
    records: usize,
    bytes: usize,
    catalog_records: usize,
    catalog_bytes: usize,
    grants: BTreeMap<u64, Option<u64>>,
    children: BTreeMap<u64, Vec<u64>>,
    authorization_revision: bool,
    budget: Option<meta_protocol::source::budget::SourceDomainBudget>,
    event_tasks: BTreeMap<[u8; 32], meta_protocol::source::event::slot::Inventory>,
    lance_identities: BTreeSet<[u8; 16]>,
    lance_roots: BTreeSet<[u8; 32]>,
    native_heads: BTreeSet<[u8; 32]>,
    native_accepted: BTreeSet<[u8; 32]>,
    native_active_sequences: BTreeSet<u64>,
    native_highwater: u64,
    native_reserved_bytes: u64,
    paimon_sequences: BTreeMap<PaimonReferenceRevision, [u8; 32]>,
    stage_counts: BTreeMap<[u8; 32], u16>,
    stage_slots: BTreeMap<[u8; 32], BTreeSet<u16>>,
    tenant_commitments: BTreeSet<[u8; 32]>,
    session_rosters: BTreeSet<[u8; 32]>,
    lineage: BTreeMap<String, (u64, Option<u64>)>,
}
impl SourceSnapshotProof {
    pub fn new(max_records: usize, max_bytes: usize) -> io::Result<Self> {
        if max_records == 0 || max_bytes == 0 {
            return Err(err("source snapshot aggregate bounds"));
        }
        Ok(Self {
            max_records,
            max_bytes,
            records: 0,
            bytes: 0,
            catalog_records: 0,
            catalog_bytes: 0,
            grants: BTreeMap::new(),
            children: BTreeMap::new(),
            authorization_revision: false,
            budget: None,
            event_tasks: BTreeMap::new(),
            lance_identities: BTreeSet::new(),
            lance_roots: BTreeSet::new(),
            native_heads: BTreeSet::new(),
            native_accepted: BTreeSet::new(),
            native_active_sequences: BTreeSet::new(),
            native_highwater: 0,
            native_reserved_bytes: 0,
            paimon_sequences: BTreeMap::new(),
            stage_counts: BTreeMap::new(),
            stage_slots: BTreeMap::new(),
            tenant_commitments: BTreeSet::new(),
            session_rosters: BTreeSet::new(),
            lineage: BTreeMap::new(),
        })
    }
    fn observe_reference(
        &mut self,
        reference: PaimonReferenceRevision,
        identity: [u8; 32],
    ) -> io::Result<()> {
        reference.sequence().map_err(err)?;
        if self
            .paimon_sequences
            .insert(reference, identity)
            .is_some_and(|old| old != identity)
        {
            return Err(err("duplicate original Paimon reference revision"));
        }
        Ok(())
    }
    pub fn observe(&mut self, r: &SourceRelativeRecord, encoded_bytes: usize) -> io::Result<()> {
        if let SourceRelativeValue::Lineage(cell) = &r.value {
            self.observe_lineage(cell)?;
        }
        if r.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
            return Err(err("source snapshot aggregate foreign scope"));
        }
        if let SourceRelativeValue::Budget(v) = r.value {
            v.validate().map_err(err)?;
            if self.budget.replace(v).is_some() {
                return Err(err("duplicate source-domain budget"));
            }
            return Ok(());
        }
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| err("source aggregate record overflow"))?;
        self.bytes = self
            .bytes
            .checked_add(encoded_bytes)
            .ok_or_else(|| err("source aggregate byte overflow"))?;
        if self.records > self.max_records || self.bytes > self.max_bytes {
            return Err(err("source aggregate capacity exhausted"));
        }
        if matches!(
            &r.value,
            SourceRelativeValue::Catalog(CatalogCell::Current(_))
        ) {
            self.catalog_records = self
                .catalog_records
                .checked_add(1)
                .ok_or_else(|| err("source catalog count overflow"))?;
            self.catalog_bytes = self
                .catalog_bytes
                .checked_add(encoded_bytes)
                .ok_or_else(|| err("source catalog byte overflow"))?;
        }
        match &r.value {
            SourceRelativeValue::Source(SourceCell::EventSlot(slot)) => {
                self.event_tasks
                    .entry(slot.issue.fingerprint())
                    .or_default()
                    .include(&slot.issue)
                    .map_err(err)?;
            }
            SourceRelativeValue::Source(
                cell @ (SourceCell::Head(_) | SourceCell::EventHead(_)),
            ) => {
                let source = cell
                    .lance_identity()
                    .ok_or_else(|| err("unexpected Lance head"))?;
                if !self
                    .lance_identities
                    .insert(source.table_uuid().map_err(err)?)
                    || !self
                        .lance_roots
                        .insert(source.table_root_sha256().map_err(err)?)
                {
                    return Err(err("duplicate Lance source identity or storage root"));
                }
            }
            SourceRelativeValue::Acl(AclCell::Tenant(t)) => {
                let commitment = sql::sql_roster_tenant_commitment(&t.tenant).map_err(err)?;
                if !self.tenant_commitments.insert(commitment) {
                    return Err(err("duplicate original tenant roster commitment"));
                }
            }
            SourceRelativeValue::Session(SqlSessionCell::TenantRoster(r)) => {
                if !self.session_rosters.insert(r.tenant_sha256) {
                    return Err(err("duplicate original SQL session roster"));
                }
            }
            SourceRelativeValue::Acl(
                AclCell::RoleGrants(meta_protocol::source::acl::RoleGrants { grants, .. })
                | AclCell::Delegations(meta_protocol::source::acl::Delegations {
                    issued: grants,
                    ..
                }),
            ) => {
                for grant in grants {
                    if grant
                        .parent_grant_id
                        .is_some_and(|parent| parent >= grant.id)
                    {
                        return Err(err("non-forward original grant lineage"));
                    }
                    if self
                        .grants
                        .insert(grant.id, grant.parent_grant_id)
                        .is_some()
                    {
                        return Err(err("duplicate original grant identity"));
                    }
                }
            }
            SourceRelativeValue::Acl(AclCell::GrantChildren(v)) => {
                if self.children.insert(v.parent, v.children.clone()).is_some() {
                    return Err(err("duplicate original grant children row"));
                }
            }
            SourceRelativeValue::Source(SourceCell::IcebergHead(h)) => {
                if h.accepted.is_some() {
                    self.native_heads.insert(h.commitment().map_err(err)?);
                }
            }
            SourceRelativeValue::Source(SourceCell::Paimon(cell)) => {
                if let meta_protocol::source::paimon::PaimonCell::Schema(d, _, reference) =
                    cell.as_ref()
                {
                    self.observe_reference(*reference, d.commitment().map_err(err)?)?;
                }
            }
            SourceRelativeValue::Source(SourceCell::CompactionPage(cell)) => {
                use meta_protocol::source::compaction::{Cell,paimon::Evidence};
                if let Cell::Paimon(record)=cell.as_ref(){
                    if let Evidence::Accepted(_,reference)=&record.value{
                        self.observe_reference(*reference,record.digest().map_err(err)?)?;
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::PaimonPublication(cell)) => {
                if let Some(reference) = cell.published {
                    self.observe_reference(reference, cell.original.digest().map_err(err)?)?;
                }
            }
            SourceRelativeValue::Source(SourceCell::PaimonHead(h)) => {
                let sha = h.commitment().map_err(err)?;
                if h.accepted.is_some() {
                    self.native_heads.insert(sha);
                }
                self.observe_reference(h.reference_revision, sha)?;
            }
            SourceRelativeValue::Source(SourceCell::NativeNameCustody(v)) => {
                self.native_highwater = self
                    .native_highwater
                    .max(v.issued_highwater().map_err(err)?);
                self.native_reserved_bytes = self
                    .native_reserved_bytes
                    .checked_add(v.future_domain_reserve().map_err(err)?)
                    .ok_or_else(|| err("native global reserve overflow"))?;
                if let Some(f) = &v.active {
                    for slot in f.first_verified_slot.iter().chain(f.pending_page.iter()) {
                        let seq = slot
                            .plan
                            .reservation
                            .sequence()
                            .map_err(err)?
                            .ok_or_else(|| err("global native page lacks original sequence"))?;
                        if !self.native_active_sequences.insert(seq) {
                            return Err(err("duplicate active global native page identity"));
                        }
                        self.native_highwater = self.native_highwater.max(seq);
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::IcebergMembershipArchive(custody)) => {
                self.native_reserved_bytes=self.native_reserved_bytes.checked_add(custody.remaining_bytes().map_err(err)?).ok_or_else(||err("native archive remaining capacity overflow"))?;
                let sequence = custody.slot.plan.reservation.sequence().map_err(err)?
                    .ok_or_else(|| err("membership archive lacks its issued sequence"))?;
                if !self.native_active_sequences.insert(sequence) {
                    return Err(err("duplicate private membership archive sequence"));
                }
                self.native_highwater = self.native_highwater.max(sequence);
            }
            SourceRelativeValue::Source(SourceCell::ManagedFormatJournal(j)) => {
                self.native_highwater = self
                    .native_highwater
                    .max(j.native_issued_highwater().map_err(err)?);
                self.native_reserved_bytes = self
                    .native_reserved_bytes
                    .checked_add(j.future_domain_reserve().map_err(err)?)
                    .ok_or_else(|| err("native future reserve overflow"))?;
                if let ManagedFormatJournalPhase::Staging { window, fold, .. } = &j.phase {
                    for slot in window
                        .active
                        .iter()
                        .chain(fold.iter().flat_map(|f| f.pending_page.iter()))
                    {
                        let seq =
                            slot.plan
                                .reservation
                                .sequence()
                                .map_err(err)?
                                .ok_or_else(|| {
                                    err("native active slot lacks original issued sequence")
                                })?;
                        if !self.native_active_sequences.insert(seq) {
                            return Err(err("duplicate active original native identity sequence"));
                        }
                    }
                }
                if let ManagedFormatJournalPhase::Accepted {
                    head_sha256,
                    published_reference,
                    ..
                } = j.phase
                {
                    if !self.native_accepted.insert(head_sha256) {
                        return Err(err("duplicate original accepted format journal"));
                    }
                    if let Some(reference) = published_reference {
                        self.observe_reference(reference, head_sha256)?;
                    }
                }
            }
            SourceRelativeValue::Source(SourceCell::Stage(s)) => {
                let count = if matches!(s.phase(), 1 | 6) {
                    0
                } else {
                    s.initial
                        .as_ref()
                        .ok_or_else(|| err("stage missing initial count"))?
                        .count
                        .checked_add(u16::from(s.terminal.is_some()))
                        .ok_or_else(|| err("source stage slot count overflow"))?
                };
                if self.stage_counts.insert(s.fingerprint, count).is_some() {
                    return Err(err("duplicate source stage control"));
                }
            }
            SourceRelativeValue::Source(SourceCell::StageSlot(s)) => {
                if !self
                    .stage_slots
                    .entry(s.fingerprint)
                    .or_default()
                    .insert(s.ordinal)
                {
                    return Err(err("duplicate original transient ordinal"));
                }
            }
            SourceRelativeValue::Acl(AclCell::AuthorizationRevision(_)) => {
                if self.authorization_revision {
                    return Err(err("duplicate original authorization revision"));
                }
                self.authorization_revision = true;
            }
            _ => {}
        }
        Ok(())
    }
    pub fn finish(self) -> io::Result<Option<(u64, u64)>> {
        if self.lineage.values().any(|(n, stored)| Some(*n) != *stored) {
            return Err(err("lineage pending count differs from active deliveries"));
        }
        if self.records == 0 && self.budget.is_none() {
            return Ok(None);
        }
        let budget = self
            .budget
            .ok_or_else(|| err("missing committed source-domain budget"))?;
        if budget.used_records != u64::try_from(self.records).map_err(err)?
            || budget.used_bytes != u64::try_from(self.bytes).map_err(err)?
            || budget.used_catalog_records != u64::try_from(self.catalog_records).map_err(err)?
            || budget.used_catalog_bytes != u64::try_from(self.catalog_bytes).map_err(err)?
        {
            return Err(err(
                "source-domain budget differs from exact selected primary occupancy",
            ));
        }
        if !self.native_heads.is_subset(&self.native_accepted) {
            return Err(err(
                "managed format current accepted head missing original journal",
            ));
        }
        if self.native_highwater > budget.native_identity_highwater
            || self.native_reserved_bytes != budget.reserved_native_bytes
        {
            return Err(err("native checkpoint issued highwater/future-byte reserve differs from selected source budget"));
        }
        for reference in self.paimon_sequences.keys() {
            if reference.sequence().map_err(err)?.is_some_and(|seq| {
                seq > budget.native_identity_highwater
                    || self.native_active_sequences.contains(&seq)
            }) {
                return Err(err(
                    "Paimon reference conflicts with original global native identity sequence",
                ));
            }
        }
        if !self.authorization_revision {
            return Err(err("missing original authorization revision"));
        }
        if self.tenant_commitments != self.session_rosters {
            return Err(err("source tenant/SQL session roster set mismatch"));
        }
        let mut derived = BTreeMap::<u64, BTreeSet<u64>>::new();
        for (&id, &parent) in &self.grants {
            derived.entry(id).or_default();
            if let Some(parent) = parent {
                if !self.grants.contains_key(&parent) {
                    return Err(err("orphan original grant parent"));
                }
                derived.entry(parent).or_default().insert(id);
            }
        }
        if self.children.len() != derived.len() {
            return Err(err("incomplete original grant child roster"));
        }
        for (parent, expected) in derived {
            let Some(actual) = self.children.get(&parent) else {
                return Err(err("missing original grant child row"));
            };
            if !actual.iter().copied().eq(expected) {
                return Err(err(
                    "original grant child roster differs from complete grants",
                ));
            }
        }
        let mut slots = self.stage_slots;
        for (fingerprint, count) in self.stage_counts {
            let actual = slots.remove(&fingerprint).unwrap_or_default();
            if actual.len() != usize::from(count) || !actual.into_iter().eq(0..count) {
                return Err(err("original transient stage roster incomplete or extra"));
            }
        }
        if !slots.is_empty() {
            return Err(err("orphan original transient stage slots"));
        }
        Ok(Some((budget.max_records, budget.max_bytes)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::source::acl::{GrantChildren, OriginalGrant, RoleGrants};
    fn row(value: AclCell) -> SourceRelativeRecord {
        SourceRelativeRecord {
            revision: 5,
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            value: SourceRelativeValue::Acl(value),
        }
    }
    fn grant(id: u64, parent: Option<u64>) -> OriginalGrant {
        OriginalGrant {
            id,
            privilege: "INSERT".into(),
            object_type: "TABLE".into(),
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            table: Some("events".into()),
            column: None,
            with_grant_option: true,
            cascade_revoke: false,
            granted_by: Some("owner".into()),
            granted_at: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            parent_grant_id: parent,
        }
    }
    #[test]
    fn every_exact_selected_tenant_requires_one_positive_roster_even_when_empty() {
        let tenant = row(AclCell::Tenant(
            meta_protocol::source::acl::TenantAuthority {
                tenant: "tenant-a".into(),
                active: true,
                allowed_catalogs: vec![],
                allowed_schemas: vec![],
                query_limits: meta_protocol::source::acl::TenantQueryLimits {
                    max_concurrent_queries: 32,
                    max_queued_queries: 64,
                    max_daily_query_count: 10_000,
                    max_daily_scan_bytes: 1_099_511_627_776,
                },
            },
        ));
        let auth = row(AclCell::AuthorizationRevision(9));
        let make_roster = |name: &str| SourceRelativeRecord {
            revision: 5,
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            value: SourceRelativeValue::Session(SqlSessionCell::TenantRoster(
                sql::SqlTenantRoster::empty(name).unwrap(),
            )),
        };
        let roster = make_roster("tenant-a");
        let foreign = make_roster("tenant-b");
        let check = |rows: &[&SourceRelativeRecord]| -> io::Result<_> {
            let budget = SourceRelativeRecord {
                revision: 5,
                scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                value: SourceRelativeValue::Budget(
                    meta_protocol::source::budget::SourceDomainBudget {
                        max_records: 10,
                        max_bytes: 8192,
                        used_records: rows.len() as u64,
                        used_bytes: 64 * rows.len() as u64,
                        max_catalog_records: 5,
                        max_catalog_bytes: 4096,
                        used_catalog_records: 0,
                        used_catalog_bytes: 0,
                        native_identity_highwater: 0,
                        reserved_native_bytes: 0,
                    },
                ),
            };
            let mut proof = SourceSnapshotProof::new(10, 8192)?;
            proof.observe(&budget, 64)?;
            for r in rows {
                proof.observe(r, 64)?
            }
            proof.finish()
        };
        assert!(check(&[&auth, &tenant, &roster]).is_ok());
        assert!(check(&[&auth, &tenant]).is_err());
        assert!(check(&[&auth, &tenant, &foreign]).is_err());
        assert!(check(&[&auth, &tenant, &roster, &foreign]).is_err());
        assert!(check(&[&auth, &tenant, &tenant, &roster]).is_err());
        assert!(check(&[&auth, &tenant, &roster, &roster]).is_err());
    }
    #[test]
    fn exact_complete_grant_children_and_global_identity() {
        let rows = [
            row(AclCell::AuthorizationRevision(9)),
            row(AclCell::RoleGrants(RoleGrants {
                role: "parent".into(),
                grants: vec![grant(1, None)],
            })),
            row(AclCell::RoleGrants(RoleGrants {
                role: "child".into(),
                grants: vec![grant(2, Some(1))],
            })),
            row(AclCell::GrantChildren(GrantChildren {
                parent: 1,
                children: vec![2],
            })),
            row(AclCell::GrantChildren(GrantChildren {
                parent: 2,
                children: vec![],
            })),
        ];
        let budget = SourceRelativeRecord {
            revision: 5,
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            value: SourceRelativeValue::Budget(meta_protocol::source::budget::SourceDomainBudget {
                max_records: 10,
                max_bytes: 8192,
                used_records: 5,
                used_bytes: 320,
                max_catalog_records: 5,
                max_catalog_bytes: 4096,
                used_catalog_records: 0,
                used_catalog_bytes: 0,
                native_identity_highwater: 0,
                reserved_native_bytes: 0,
            }),
        };
        let mut proof = SourceSnapshotProof::new(5, 4096).unwrap();
        proof.observe(&budget, 100).unwrap();
        for r in &rows {
            proof.observe(r, 64).unwrap()
        }
        assert_eq!(proof.finish().unwrap(), Some((10, 8192)));
        let mut missing = SourceSnapshotProof::new(5, 4096).unwrap();
        missing.observe(&budget, 100).unwrap();
        for r in &rows[..4] {
            missing.observe(r, 64).unwrap()
        }
        assert!(missing.finish().is_err());
        let mut duplicate = SourceSnapshotProof::new(5, 4096).unwrap();
        duplicate.observe(&rows[1], 64).unwrap();
        assert!(duplicate.observe(&rows[1], 64).is_err());
        let mut cyclic = SourceSnapshotProof::new(5, 4096).unwrap();
        assert!(cyclic
            .observe(
                &row(AclCell::RoleGrants(RoleGrants {
                    role: "cycle".into(),
                    grants: vec![grant(1, Some(2))]
                })),
                64
            )
            .is_err());
        let mut capacity = SourceSnapshotProof::new(1, 4096).unwrap();
        capacity.observe(&rows[0], 64).unwrap();
        assert!(capacity.observe(&rows[1], 64).is_err());
    }
}

#[cfg(test)]
#[test]
fn historical_native_phase_cannot_follow_exact_revocation() {
    let at = meta_protocol::storage::PersistedLogId {
        term: 1,
        node_id: 1,
        index: 12,
    };
    assert!(original_native_phase_precedes_revocation(true, 12, at));
    assert!(!original_native_phase_precedes_revocation(false, 11, at));
    assert!(!original_native_phase_precedes_revocation(false, 12, at));
    assert!(original_native_phase_precedes_revocation(false, 13, at));
}
