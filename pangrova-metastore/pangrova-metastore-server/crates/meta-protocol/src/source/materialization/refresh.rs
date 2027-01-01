// SPDX-License-Identifier: Apache-2.0
//! First refresh binds a specific declaration and native source vector to one execution.
//! The result may become readable only together with the original native table CAS.
use super::*;
use crate::{
    index::Hash,
    managed::iceberg::ManagedIcebergTable,
    source::definition::{Decode, Parameters},
    source::session::hash,
    storage::PersistedLogId,
};
use sha2::{Digest, Sha256};

pub const CANDIDATE_SCHEMA: &str = "__pangrova_materializations";
pub const CANDIDATE_PREFIX: &str = "__pangrova_mat_";

/// Inputs signed for a private CTAS distinct from a literal INSERT.
#[derive(Clone, Debug)]
pub struct TaskSelection {
    pub table_uuid: [u8; 16],
    pub reservation: Hash,
    pub output: Hash,
    pub authorization: Hash,
    pub dependency:Option<DependencyTaskSelection>,
    pub interval:Option<IntervalTaskSelection>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refresh {
    pub metadata: ImmutableObjectRef,
    pub prepared: Box<ManagedIcebergTable>,
    pub request: Request,
    pub definition_sha256: Hash,
    pub source_heads: Vec<u64>,
    pub bootstrap_create_sha256: Option<Hash>,
    pub interval:Option<Interval>,
    pub dependency:Option<DependencySeedBinding>,
    pub mode_change:Option<ModeChangeBinding>,
    pub first_snapshot: Option<FirstSnapshot>,
}

pub fn refresh_key(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, REFRESH)?;
    framed(&mut p, execution.as_bytes())?;
    Ok(p)
}

pub(super) fn execution_generation(execution: &str) -> [u8; 16] {
    let h = Sha256::digest(execution.as_bytes());
    let mut id = [0; 16];
    id.copy_from_slice(&h[..16]);
    id
}

impl Request {
    fn generation(&self) -> [u8; 16] {
        execution_generation(&self.owner.execution_id)
    }

    fn candidate(&self) -> String {
        format!(
            "{CANDIDATE_PREFIX}{:032x}",
            u128::from_be_bytes(self.generation())
        )
    }

    fn publication(&self) -> PublicationId {
        let id = &self.identity;
        PublicationId {
            name: id.name.clone(),
            catalog_incarnation: id.catalog_incarnation.clone(),
            generation_id: self.generation(),
        }
    }

    fn current(&self, definition_sha256: Hash, row: &Declaration) -> bool {
        !row.suspended
            && self.identity == row.identity
            && row.epoch.checked_add(1) == Some(self.epoch)
            && row.original.content_sha256 == definition_sha256
    }
}

fn prepared_key(g: u64, row: &ManagedIcebergTable) -> Result<Vec<u8>, CodecError> {
    crate::managed::iceberg::table_key(
        g,
        &row.tenant,
        &row.catalog,
        &row.catalog_incarnation,
        &row.namespace,
        &row.table,
    )
}

fn owns_metadata(row: &ManagedIcebergTable, location: &str) -> bool {
    let prefix = format!("{}/metadata/", row.location.trim_end_matches('/'));
    location.strip_prefix(&prefix).is_some_and(|tail| {
        !tail.is_empty()
            && !tail.ends_with('/')
            && crate::managed::iceberg::table_root_key(1, location).is_ok()
    })
}

impl Seed {
    pub fn generation(&self) -> [u8; 16] {
        self.request.generation()
    }
    pub fn candidate(&self) -> String {
        self.request.candidate()
    }
    pub fn publication(&self) -> PublicationId {
        self.request.publication()
    }
    pub fn current(&self, row: &Declaration) -> bool {
        if let Some(mode)=&self.mode_change{
            !row.suspended&&self.request.identity==row.identity&&row.epoch.checked_add(1)==Some(self.request.epoch)
                &&mode.fence.matches(row)
        }else{self.request.current(self.definition_sha256,row)}
    }
    pub fn prepared_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        prepared_key(g, &self.prepared)
    }
}

impl Refresh {
    pub fn generation(&self) -> [u8; 16] {
        self.request.generation()
    }
    pub fn candidate(&self) -> String {
        self.request.candidate()
    }
    pub fn publication(&self) -> PublicationId {
        self.request.publication()
    }
    pub fn current(&self, row: &Declaration) -> bool {
        if let Some(mode)=&self.mode_change{
            !row.suspended&&self.request.identity==row.identity&&row.epoch.checked_add(1)==Some(self.request.epoch)
                &&mode.fence.matches(row)
        }else{self.request.current(self.definition_sha256,row)}
    }
    pub fn prepared_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        prepared_key(g, &self.prepared)
    }

    pub fn seed(&self) -> Seed {
        let reference = &self.metadata;
        Seed {
            request: self.request.clone(),
            definition_sha256: self.definition_sha256,
            bootstrap_create_sha256: self.bootstrap_create_sha256,
            interval:self.interval.clone(),dependency:self.dependency.clone(),mode_change:self.mode_change.clone(),first_snapshot:self.first_snapshot.clone(),
            source_heads: self.source_heads.clone(),
            prepared: self.prepared.clone(),
            target: crate::object::ImmutableObjectTarget {
                provider: reference.provider,
                scope_sha256: reference.scope_sha256,
                object_key: reference.object_key.clone(),
                size_bytes: reference.size_bytes,
                content_sha256: reference.content_sha256,
            },
        }
    }

    /// The private seed reuses its original subject. It cannot be a different writer's
    /// target or a second quality statement under the same execution.
    pub fn owns_write_target(&self, query: &crate::source::quality::WriteQualityQuery) -> bool {
        let scope = &query.scope;
        let target = &scope.target;
        let id = &self.request.identity;
        let row = &self.prepared;
        query.owner == self.request.owner
            && query.acceptance_sha256 == self.request.acceptance
            && scope.principal == id.subject.principal
            && scope.authorization_revision == self.request.revision
            && scope.catalog_revision == id.catalog_revision
            && target.tenant == id.subject.tenant
            && target.catalog == id.name.catalog
            && target.catalog_incarnation == id.catalog_incarnation
            && target.schema == CANDIDATE_SCHEMA
            && target.table == self.candidate()
            && target.table_uuid == row.table_uuid
            && query.expected_head_revision == 1
            && query.expected_head_revision == row.head_revision
    }

    pub fn owns_metadata(&self, location: &str) -> bool {
        owns_metadata(&self.prepared, location)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        append_prepared(
            p,
            &self.request,
            &self.definition_sha256,
            &self.source_heads,
            &self.prepared,
            self.metadata.provider,
            &self.metadata.object_key,
        )?;
        self.metadata.append(p, MAX_BODY)?;
        append_bootstrap(p, &self.request, self.bootstrap_create_sha256)?;
        interval::append_interval(p,&self.request,self.bootstrap_create_sha256,self.interval.as_ref())?;
        dependency_reader::append_seed(p,&self.request,self.bootstrap_create_sha256,self.interval.as_ref(),self.dependency.as_ref())?;
        mode_change::append_binding(p,&self.request,self.bootstrap_create_sha256,self.interval.as_ref(),self.dependency.as_ref(),self.mode_change.as_ref())?;
        if let Some(first) = &self.first_snapshot {
            first.append(p, &self.request, &self.source_heads, self.bootstrap_create_sha256.is_none()
                && self.interval.is_none() && self.dependency.is_none() && self.mode_change.is_none())?;
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let request = Request::read(r)?;
        let definition_sha256 = hash(r)?;
        let source_heads: Vec<u64> = (0..request.identity.sources.len())
            .map(|_| r.u64())
            .collect::<Result<_, _>>()?;
        let prepared = Box::new(ManagedIcebergTable::read(r)?);
        let metadata = ImmutableObjectRef::read(r, MAX_BODY)?;
        let bootstrap_create_sha256 = read_bootstrap(r, &request)?;
        let interval=interval::read_interval(r,&request,bootstrap_create_sha256)?;
        let dependency=dependency_reader::read_seed(r,&request,bootstrap_create_sha256,interval.as_ref())?;
        let mode_change=mode_change::read_binding(r,&request,bootstrap_create_sha256,interval.as_ref(),dependency.as_ref())?;
        let first_snapshot = FirstSnapshot::read(r, &request, &source_heads, bootstrap_create_sha256.is_none()
            && interval.is_none() && dependency.is_none() && mode_change.is_none())?;
        Ok(Self {
            request,
            definition_sha256,
            source_heads,
            prepared,
            metadata,
            bootstrap_create_sha256,interval,dependency,mode_change,first_snapshot,
        })
    }

    pub fn metadata_reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = Vec::new();
        self.metadata.append(&mut bytes, MAX_BODY)?;
        Ok(bytes)
    }

    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut body = b"PANGROVA-META-MATERIALIZATION-REFRESH-V17\0".to_vec();
        self.append(&mut body)?;
        Ok(Sha256::digest(body).to_vec())
    }
}

/// The private generation and the final refresh must commit exactly the same
/// request, source vector and physical target, up to the assigned object version.
pub(super) fn append_prepared(
    p: &mut Vec<u8>,
    request: &Request,
    definition: &Hash,
    heads: &[u64],
    row: &ManagedIcebergTable,
    provider: crate::object::ObjectProvider,
    key: &str,
) -> Result<(), CodecError> {
    request.append(p)?;
    let id = &request.identity;
    if request.epoch == 0 || id.sources.len() != heads.len() || request.generation() == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    require_hash(definition)?;
    p.extend(definition);
    for revision in heads {
        if !(1..=i64::MAX as u64).contains(revision) {
            return Err(CodecError::Bounds);
        }
        p.extend(revision.to_be_bytes());
    }
    if row.tenant != id.name.tenant
        || row.catalog != id.name.catalog
        || row.catalog_incarnation != id.catalog_incarnation
        || row.catalog_revision != id.catalog_revision
        || row.namespace != CANDIDATE_SCHEMA
        || row.table != request.candidate()
        || row.previous_metadata_location.is_some()
        || row.head_revision != 1
        || row.column_tags != Default::default()
        || row.generated.is_some()
        || id.sources.iter().any(|s| s.ordinary().is_some_and(|t|t.table_uuid==row.table_uuid))
        || !owns_metadata(row, &row.metadata_location)
        || provider != crate::object::ObjectProvider::S3
        || !row
            .metadata_location
            .split_once("://")
            .and_then(|(_, path)| path.split_once('/'))
            .is_some_and(|(_, path)| path == key)
    {
        return Err(CodecError::Inconsistent);
    }
    row.append(p)
}

/// Kept independently of the query history retention horizon.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Capture {
    pub refresh: Refresh,
    pub declaration: Declaration,
    pub table_uuid: [u8; 16],
    pub head_revision: u64,
    pub metadata_location_sha256: Hash,
    pub commit_fingerprint: Hash,
    pub applied: PersistedLogId,
    /// The original Meta freeze acceptance, not SQL submission or declaration creation.
    pub accepted_at: InstantValue,
    pub history_origin:Option<history::AttemptOrigin>,
    pub retained_target_sha256:Option<Hash>,
    pub retained_interval_sha256:Option<Hash>,
    pub published_at: InstantValue,
    pub redo: ImmutableObjectRef,
    pub proposal: ImmutableObjectRef,
}
impl Capture {
    pub fn table_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.refresh.prepared_key(generation)
    }

    pub fn matches_table(&self, row: &crate::managed::iceberg::ManagedIcebergTable) -> bool {
        let id = &self.declaration.identity;
        row.tenant == id.name.tenant
            && row.catalog == id.name.catalog
            && row.catalog_incarnation == id.catalog_incarnation
            && row.catalog_revision == id.catalog_revision
            && row.namespace == CANDIDATE_SCHEMA
            && row.table == self.refresh.candidate()
            && row.format_version == self.refresh.prepared.format_version
            && self.refresh.owns_metadata(&row.metadata_location)
            && row.location == self.refresh.prepared.location
            && row.previous_metadata_location.as_ref()
                == Some(&self.refresh.prepared.metadata_location)
            && row.table_uuid == self.table_uuid
            && row.head_revision == self.head_revision
            && Sha256::digest(row.metadata_location.as_bytes())[..] == self.metadata_location_sha256
    }
    pub fn matches(&self, row: &Declaration, revision: u64) -> bool {
        row.active.as_ref().is_some_and(|active| {
            active.id == self.refresh.generation()
                && active.revision == revision
                && self.applied.index == revision
                && active.published_at == self.published_at
        }) && self.declaration.identity == row.identity
            && self.declaration.original == row.original
            && self.declaration.reserved == row.reserved
            && self.declaration.cuts == row.cuts
            && self.declaration.created == row.created
            && self.refresh.request.epoch <= row.epoch
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        capture_key(g, &self.refresh.generation())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.table_uuid != self.refresh.prepared.table_uuid
            || self.head_revision != 2
            || !(if self.refresh.mode_change.is_some(){
                self.declaration.active.is_none()&&!self.declaration.suspended
                    &&self.declaration.identity==self.refresh.request.identity
                    &&self.declaration.epoch.checked_add(1)==Some(self.refresh.request.epoch)
                    &&self.declaration.original.content_sha256==self.refresh.definition_sha256
            }else{self.refresh.current(&self.declaration)})
            || self.published_at < self.declaration.updated
            || self.published_at < self.accepted_at
            || self
                .declaration
                .active
                .as_ref()
                .is_some_and(|previous| previous.revision >= self.applied.index)
            || self.redo == self.proposal
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(origin)=self.history_origin {origin.require_refresh(&self.refresh,self.applied.index)?;}
        self.refresh.append(p)?;
        self.declaration.append(p)?;
        p.extend(self.table_uuid);
        p.extend(self.head_revision.to_be_bytes());
        require_hash(&self.metadata_location_sha256)?;
        require_hash(&self.commit_fingerprint)?;
        p.extend(self.metadata_location_sha256);
        p.extend(self.commit_fingerprint);
        self.applied.append_payload(p);
        self.accepted_at.validate()?;
        self.accepted_at.append(p);
        self.published_at.validate()?;
        self.published_at.append(p);
        self.redo.append(p, MAX_BODY)?;
        self.proposal.append(p, MAX_BODY)?;
        history::AttemptOrigin::append_optional(self.history_origin,p)?;
        super::retained::append_commitment(self.retained_target_sha256,self.history_origin,p)?;
        if self.retained_interval_sha256.is_some()&&self.retained_target_sha256.is_none(){return Err(CodecError::Inconsistent);}
        interval::append_roster(self.retained_interval_sha256,self.refresh.interval.as_ref(),p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            refresh: Refresh::read(r)?,
            declaration: Declaration::read(r)?,
            table_uuid: id(r)?,
            head_revision: r.u64()?,
            metadata_location_sha256: hash(r)?,
            commit_fingerprint: hash(r)?,
            applied: PersistedLogId::read_payload(r)?,
            accepted_at: InstantValue::read(r)?,
            published_at: InstantValue::read(r)?,
            redo: ImmutableObjectRef::read(r, MAX_BODY)?,
            proposal: ImmutableObjectRef::read(r, MAX_BODY)?,
            history_origin:history::AttemptOrigin::read_optional(r)?,
            retained_target_sha256:super::retained::read_commitment(r)?,
            retained_interval_sha256:interval::read_roster(r)?,
        })
    }
}
pub fn capture_key(g: u64, generation: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, CAPTURE)?;
    p.extend(generation);
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{publication::DdlExecutionOwner, session::SqlOwner};

    fn uuid(most: u64, least: u64) -> [u8; 16] {
        ((u128::from(most) << 64) | u128::from(least)).to_be_bytes()
    }

    /// Exact connector-shaped grouped membership bound to these test endpoints.
    fn grouped(kind: IntervalKind, request: &Request, base: [u8; 16], before: u64,
            target: u64) -> GroupedMembership {
        let source = request.identity.sources[0].ordinary().unwrap();
        let fields = vec![GroupedField { id: 1, name: "region".into(), scalar: GroupedScalar::String }];
        let keys = vec![vec![None], vec![Some("eu".into())]];
        let membership_sha256 = GroupedMembership::digest(kind, base, before, target, source, &fields, &keys).unwrap();
        GroupedMembership { fields, keys, membership_sha256 }
    }

    fn refresh() -> Refresh {
        Refresh {
            bootstrap_create_sha256: None,
            mode_change:None,first_snapshot:None,
            interval:None,dependency:None,
            request: Request {
                owner: DdlExecutionOwner {
                    execution_id: "refresh".into(),
                    owner_id: "coord".into(),
                    owner_incarnation: "inc".into(),
                    fence: 3,
                    coordinator_certificate_sha256: [0x19; 32],
                    coordinator_enrollment_revision: 1,
                },
                acceptance: [0x21; 32],
                revision: 1,
                epoch: 1,
                initial_lag_ms: None,
                identity: Identity {
                    subject: SqlOwner {
                        tenant: "tenant".into(),
                        principal: "alice".into(),
                    },
                    name: TableIdentity {
                        tenant: "tenant".into(),
                        catalog: "lake".into(),
                        schema: "sales".into(),
                        table: "totals".into(),
                    },
                    catalog_incarnation: "lake-1".into(),
                    catalog_revision: 2,
                    incarnation: uuid(1, 2),
                    dynamic_table: true,
                    sources: vec![ManagedTableTarget {
                        tenant: "tenant".into(),
                        catalog: "lake".into(),
                        catalog_incarnation: "lake-1".into(),
                        schema: "raw".into(),
                        table: "items".into(),
                        table_uuid: uuid(3, 4),
                    }.into()],
                },
            },
            definition_sha256: [0x26; 32],
            metadata: ImmutableObjectRef {
                provider: crate::object::ObjectProvider::S3,
                scope_sha256: [0x12; 32],
                object_key: "root/gen/metadata/v1.json".into(),
                version_id: "exact-v1".into(),
                size_bytes: 64,
                content_sha256: [0x34; 32],
            },
            prepared: Box::new(ManagedIcebergTable {
                ordinary: None,
                generated: None,
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "lake-1".into(),
                catalog_revision: 2,
                namespace: CANDIDATE_SCHEMA.into(),
                table: "__pangrova_mat_d6cc0a088c07683c65cd266860cab8d9".into(),
                table_uuid: uuid(5, 9),
                location: "s3://bucket/root/gen".into(),
                metadata_location: "s3://bucket/root/gen/metadata/v1.json".into(),
                previous_metadata_location: None,
                format_version: 2,
                head_revision: 1,
                column_tags: Default::default(),
            }),
            source_heads: vec![7],
        }
    }
    #[test]
    fn first_positive_snapshot_requires_one_native_input_and_the_retained_empty_parent() {
        use crate::object::transfer::OriginalAction;
        let mut original = refresh();
        original.source_heads = vec![2];
        original.request.epoch = 2;
        let full = original.operation_id().unwrap();
        let now = InstantValue { epoch_second: 110, nano: 0 };
        for kind in [IntervalKind::AppendOnly, IntervalKind::AffectedKey, IntervalKind::Cdc] {
            let mut next = original.clone();
            next.first_snapshot = Some(FirstSnapshot {
                kind,
                base_generation: uuid(7, 9),
                before_retained_use_sha256: [0x53; 32],
                target_snapshot: 73,
                target_head_sha256: [0x54; 32],
            });
            assert_ne!(full, next.operation_id().unwrap());
            let mut bytes = Vec::new();
            next.append(&mut bytes).unwrap();
            let mut expected = vec![0x74, kind as u8];
            expected.extend(7u64.to_be_bytes());
            expected.extend(9u64.to_be_bytes());
            expected.extend([0x53; 32]);
            expected.extend(73u64.to_be_bytes());
            expected.extend([0x54; 32]);
            assert!(bytes.ends_with(&expected));
            let mut cursor = Cursor::new(&bytes);
            assert_eq!(Refresh::read(&mut cursor).unwrap(), next);
            cursor.finish().unwrap();
            let intent = SeedIntent { seed: next.seed(), action: OriginalAction::Reserve };
            assert_ne!(intent.statement_sha256().unwrap(), original.seed().statement_sha256().unwrap());
            let mut encoded = Vec::new();
            intent.append(&mut encoded).unwrap();
            let mut cursor = Cursor::new(&encoded);
            assert_eq!(SeedIntent::read(&mut cursor).unwrap(), intent);
            cursor.finish().unwrap();
            assert_eq!(Attempt::selected_origin(&next, now, None, None).fact.kind, history::RefreshKind::Full);
            let mut stale = next.clone();
            stale.source_heads = vec![3];
            assert!(stale.operation_id().is_err());
            let mut wrong = next.clone();
            wrong.first_snapshot.as_mut().unwrap().kind = IntervalKind::PartitionReplace;
            assert!(wrong.operation_id().is_err());
            let mut changed = next.clone();
            changed.first_snapshot.as_mut().unwrap().before_retained_use_sha256 = [0x43; 32];
            assert_ne!(changed.operation_id().unwrap(), next.operation_id().unwrap());
            next.first_snapshot.as_mut().unwrap().target_snapshot = 0;
            assert!(next.operation_id().is_err());
        }
    }

    #[test]
    fn first_generation_keeps_the_original_create_subject_without_reusing_seed_hash() {
        let mut generation = refresh();
        generation.request.identity.incarnation =
            execution_generation(&generation.request.owner.execution_id);
        let mut create = generation.request.clone();
        create.epoch = 0;
        create.initial_lag_ms = Some(1_000);
        let claim = BootstrapClaim {
            original_create: create,
            create_statement_sha256: [0x72; 32],
            definition_sha256: generation.definition_sha256,
            definition_revision: 10,
        };
        generation.bootstrap_create_sha256 = Some(claim.create_statement_sha256);
        let seed = generation.seed();
        assert_eq!(
            seed.subject_statement_sha256().unwrap(),
            claim.create_statement_sha256
        );
        assert_ne!(
            seed.statement_sha256().unwrap(),
            claim.create_statement_sha256
        );
        let cell = MaterializationCell::Bootstrap(Box::new(claim.clone()));
        let encoded = cell.encode(10).unwrap();
        assert_eq!(MaterializationCell::decode(&encoded).unwrap(), (10, cell));
        assert!(
            MaterializationCell::Bootstrap(Box::new(claim))
                .encode(11)
                .is_err()
        );
        let at = InstantValue {
            epoch_second: 101,
            nano: 123_456_000,
        };
        let frozen = MaterializationCell::Refresh {
            original: Box::new(generation.clone()),
            accepted_at: at,
            history_origin: None,
            retained_target_sha256:None,
            retained_interval_sha256:None,
        };
        assert_eq!(
            MaterializationCell::decode(&frozen.encode(11).unwrap()).unwrap(),
            (11, frozen)
        );
        generation.request.epoch = 2;
        assert!(
            generation.operation_id().is_err(),
            "cannot reuse CREATE authority on a later generation"
        );
    }

    #[test]
    fn mode_change_has_exact_original_statement_and_full_seed_not_an_incremental_claim(){
        use crate::object::transfer::OriginalAction;
        let mut full=refresh();full.request.epoch=2;
        let prior=ModeChangeFence{previous_definition_sha256:[0x54;32],previous_definition_revision:4,base_generation:[0x55;16],replacement:false};
        let draft=crate::source::definition::Draft{target:crate::object::ImmutableObjectTarget{
            provider:crate::object::ObjectProvider::S3,scope_sha256:[0x12;32],object_key:"root/new-definition.json".into(),
            size_bytes:64,content_sha256:full.definition_sha256},provider:[0x29;32],enrollment:3};
        let request=ModeChangeIntent{fence:prior.clone(),original:Intent{request:full.request.clone(),
            action:Action::Define(Box::new(draft),OriginalAction::Reserve)}};
        let mut body=Vec::new();request.append(&mut body).unwrap();let mut cursor=Cursor::new(&body);
        assert_eq!(ModeChangeIntent::read(&mut cursor).unwrap(),request);cursor.finish().unwrap();
        let full_id=full.operation_id().unwrap();
        full.mode_change=Some(ModeChangeBinding{fence:prior,original_statement_sha256:request.statement_sha256().unwrap()});
        assert_ne!(full.operation_id().unwrap(),full_id);
        assert_eq!(full.seed().subject_statement_sha256().unwrap(),request.statement_sha256().unwrap());
        let at=InstantValue{epoch_second:100,nano:0};
        assert_eq!(Attempt::selected_origin(&full,at,None,None).fact.kind,history::RefreshKind::Full);
        let mut body=Vec::new();full.append(&mut body).unwrap();let mut cursor=Cursor::new(&body);
        assert_eq!(Refresh::read(&mut cursor).unwrap(),full);cursor.finish().unwrap();
        let mut wrong=full.clone();wrong.request.epoch=1;assert!(wrong.operation_id().is_err());
        let mut wrong=full.clone();wrong.mode_change.as_mut().unwrap().original_statement_sha256=[0;32];assert!(wrong.operation_id().is_err());
        // Definition replacement is separately signed even with identical
        // source, physical output and previous definition fence.
        let mut replace=request.clone();replace.original.request.identity.dynamic_table=false;replace.fence.replacement=true;
        let mut same_mode=replace.clone();same_mode.fence.replacement=false;
        assert_ne!(replace.statement_sha256().unwrap(),same_mode.statement_sha256().unwrap());
        assert_ne!(replace.operation_id().unwrap(),same_mode.operation_id().unwrap());
        let mut replacement_body=Vec::new();replace.append(&mut replacement_body).unwrap();
        let mut replacement_cursor=Cursor::new(&replacement_body);
        assert_eq!(ModeChangeIntent::read(&mut replacement_cursor).unwrap(),replace);replacement_cursor.finish().unwrap();
        let mut changed=full.clone();changed.request.identity.dynamic_table=false;
        changed.mode_change=Some(ModeChangeBinding{fence:replace.fence.clone(),original_statement_sha256:replace.statement_sha256().unwrap()});
        let mut changed_bytes=Vec::new();changed.append(&mut changed_bytes).unwrap();let mut cursor=Cursor::new(&changed_bytes);
        assert_eq!(Refresh::read(&mut cursor).unwrap(),changed);cursor.finish().unwrap();
        changed.request.identity.dynamic_table=true;assert!(changed.operation_id().is_err());
        let mut wrong=full;wrong.interval=Some(Interval{kind:IntervalKind::AppendOnly,base_generation:[0x66;16],
            before_retained_use_sha256:[0x31;32],before_snapshot:17,target_snapshot:23,exact_sdk_interval_sha256:[0x32;32],preparation_sha256:[0x67;32],grouped:None});
        assert!(wrong.operation_id().is_err());
    }

    #[test]
    fn interval_is_distinct_from_full_and_requires_original_three_role_seal(){
        let mut refresh=refresh();refresh.request.epoch=2;
        let full=refresh.operation_id().unwrap();
        refresh.interval=Some(Interval{kind:IntervalKind::AppendOnly,base_generation:[0x66;16],before_retained_use_sha256:[0x31;32],
            before_snapshot:17,target_snapshot:23,exact_sdk_interval_sha256:[0x32;32],preparation_sha256:[0x67;32],grouped:None});
        assert_ne!(refresh.operation_id().unwrap(),full);
        let bytes={let mut out=Vec::new();refresh.append(&mut out).unwrap();out};
        let mut cursor=Cursor::new(&bytes);assert_eq!(Refresh::read(&mut cursor).unwrap(),refresh);cursor.finish().unwrap();
        let origin=history::AttemptOrigin{definition_revision:4,trigger:history::Trigger::Manual};
        let accepted_at=InstantValue{epoch_second:100,nano:0};
        let cell=|interval_seal|MaterializationCell::Refresh{original:Box::new(refresh.clone()),accepted_at,history_origin:Some(origin),
            retained_target_sha256:Some([0x41;32]),retained_interval_sha256:interval_seal};
        assert!(cell(None).encode(10).is_err());
        let complete=cell(Some([0x42;32]));assert_eq!(MaterializationCell::decode(&complete.encode(10).unwrap()).unwrap(),(10,complete));
        assert_eq!(Attempt::selected_origin(&refresh,accepted_at,None,Some(origin)).fact.kind,history::RefreshKind::AppendOnly);
        let mut wrong=refresh.clone();wrong.request.epoch=1;assert!(wrong.operation_id().is_err());
        let mut wrong=refresh.clone();wrong.interval.as_mut().unwrap().target_snapshot=17;assert!(wrong.operation_id().is_err());
    }

    #[test]
    fn original_interval_preparation_is_single_owner_and_seed_consumes_its_exact_subject(){
        let mut refresh=refresh();refresh.request.epoch=2;
        refresh.source_heads=vec![8];
        let intent=IntervalPreparationIntent{request:refresh.request.clone(),publication_revision:7,definition_revision:4,
            definition_sha256:refresh.definition_sha256,kind:IntervalKind::AppendOnly,base_generation:[0x66;16],
            before_retained_use_sha256:[0x31;32],before_snapshot:17,target_snapshot:23,target_head_revision:8,target_head_sha256:[0x51;32],grouped:None};
        assert_eq!(IntervalPreparationIntent::decode(&intent.body().unwrap()).unwrap(),intent);
        refresh.interval=Some(Interval{kind:intent.kind,base_generation:intent.base_generation,before_retained_use_sha256:intent.before_retained_use_sha256,
            before_snapshot:intent.before_snapshot,target_snapshot:intent.target_snapshot,exact_sdk_interval_sha256:[0x32;32],preparation_sha256:intent.digest().unwrap(),grouped:None});
        assert!(intent.matches_seed(&refresh.seed()));
        assert_eq!(refresh.seed().subject_statement_sha256().unwrap(),intent.digest().unwrap());
        let mut changed=intent.clone();changed.target_snapshot+=1;
        assert_eq!(changed.operation_id().unwrap(),intent.operation_id().unwrap());
        assert_ne!(changed.digest().unwrap(),intent.digest().unwrap());assert!(!changed.matches_seed(&refresh.seed()));
        let held=PersistedLogId{term:1,node_id:1,index:9};
        let mut prepared=IntervalPreparation{original:intent,held_at:held,roster_sha256:[0x42;32],consumed_at:None};
        let row=MaterializationCell::IntervalPreparation(Box::new(prepared.clone()));
        assert_eq!(MaterializationCell::decode(&row.encode(9).unwrap()).unwrap(),(9,row.clone()));
        assert!(row.encode(10).is_err());
        prepared.consumed_at=Some(PersistedLogId{term:1,node_id:1,index:11});
        let frozen=MaterializationCell::IntervalPreparation(Box::new(prepared));
        assert_eq!(MaterializationCell::decode(&frozen.encode(11).unwrap()).unwrap(),(11,frozen));
    }

    #[test]
    fn keyed_and_cdc_interval_preparation_preserve_original_kind_and_receipt() {
        for kind in [IntervalKind::AffectedKey, IntervalKind::Cdc] {
            let mut refresh = refresh();
            refresh.request.epoch = 2;
            refresh.source_heads = vec![8];
            let intent = IntervalPreparationIntent {
                request: refresh.request.clone(),
                publication_revision: 7,
                definition_revision: 4,
                definition_sha256: refresh.definition_sha256,
                kind,
                base_generation: [0x66; 16],
                before_retained_use_sha256: [0x31; 32],
                before_snapshot: 17,
                target_snapshot: 23,
                target_head_revision: 8,
                target_head_sha256: [0x51; 32],
                grouped: Some(grouped(kind, &refresh.request, [0x66; 16], 17, 23)),
            };
            let body = intent.body().unwrap();
            assert_eq!(IntervalPreparationIntent::decode(&body).unwrap(), intent);
            assert_eq!(body, intent.body().unwrap());
            refresh.interval = Some(Interval {
                kind,
                base_generation: intent.base_generation,
                before_retained_use_sha256: intent.before_retained_use_sha256,
                before_snapshot: intent.before_snapshot,
                target_snapshot: intent.target_snapshot,
                exact_sdk_interval_sha256: [0x32; 32],
                preparation_sha256: intent.digest().unwrap(),
                grouped: intent.grouped.clone(),
            });
            assert!(intent.matches_seed(&refresh.seed()));
            assert_eq!(refresh.seed().subject_statement_sha256().unwrap(), intent.digest().unwrap());
            let encoded = { let mut out = Vec::new(); refresh.append(&mut out).unwrap(); out };
            let mut cursor = Cursor::new(&encoded);
            assert_eq!(Refresh::read(&mut cursor).unwrap(), refresh);
            cursor.finish().unwrap();
            let accepted_at = InstantValue { epoch_second: 100, nano: 0 };
            let origin = history::AttemptOrigin { definition_revision: 4, trigger: history::Trigger::Manual };
            for published in [None, Some(InstantValue { epoch_second: 101, nano: 0 })] {
                let attempt = Attempt::selected_origin(&refresh, accepted_at, published, Some(origin));
                assert_eq!(attempt.fact.kind, kind.history());
                assert_eq!(attempt.fact.attempt_id, refresh.generation());
                let revision = if published.is_some() { 11 } else { 10 };
                let cell = MaterializationCell::Attempt(Box::new(attempt));
                assert_eq!(MaterializationCell::decode(&cell.encode(revision).unwrap()).unwrap(), (revision, cell));
            }
            let mut other = intent.clone();
            other.kind = if kind == IntervalKind::AffectedKey { IntervalKind::Cdc } else { IntervalKind::AffectedKey };
            other.grouped = Some(grouped(other.kind, &refresh.request, [0x66; 16], 17, 23));
            assert_ne!(other.digest().unwrap(), intent.digest().unwrap());
            assert!(!other.matches_seed(&refresh.seed()));
            // A grouped kind without exact membership, a substituted tuple,
            // and a kind relabel that keeps the original tuples all fail.
            let mut absent = intent.clone();
            absent.grouped = None;
            assert!(absent.body().is_err());
            let mut substituted = intent.grouped.clone().unwrap();
            substituted.keys[0][0] = Some("us".into());
            let mut relabelled = intent.clone();
            relabelled.grouped = Some(substituted);
            assert!(relabelled.body().is_err());
            let mut cross_kind = refresh.clone();
            cross_kind.interval.as_mut().unwrap().grouped = Some(grouped(
                other.kind, &refresh.request, [0x66; 16], 17, 23));
            assert!(cross_kind.operation_id().is_err());
        }
    }

    #[test]
    fn history_preserves_original_full_and_incremental_kind_at_both_attempt_cuts() {
        use history::{AttemptState, RefreshKind, Trigger};
        let accepted_at = InstantValue { epoch_second: 100, nano: 0 };
        let published_at = InstantValue { epoch_second: 101, nano: 0 };
        let origin = history::AttemptOrigin {
            definition_revision: 4,
            trigger: Trigger::Manual,
        };
        for (interval_kind, expected) in [
            (None, RefreshKind::Full),
            (Some(IntervalKind::AppendOnly), RefreshKind::AppendOnly),
            (Some(IntervalKind::PartitionReplace), RefreshKind::PartitionReplace),
            (Some(IntervalKind::AffectedKey), RefreshKind::AffectedKey),
            (Some(IntervalKind::Cdc), RefreshKind::Cdc),
        ] {
            let mut original = refresh();
            if let Some(kind) = interval_kind {
                original.request.epoch = 2;
                original.interval = Some(Interval {
                    kind,
                    base_generation: [0x66; 16],
                    before_retained_use_sha256: [0x31; 32],
                    before_snapshot: 17,
                    target_snapshot: 23,
                    exact_sdk_interval_sha256: [0x32; 32],
                    preparation_sha256: [0x67; 32],
                    grouped: if kind.grouped() {
                        Some(grouped(kind, &original.request, [0x66; 16], 17, 23))
                    } else {
                        None
                    },
                });
            }
            // Derive the history from an actual canonical original business
            // payload after its durable round trip, not a free-form kind label.
            let frozen = MaterializationCell::Refresh {
                original: Box::new(original.clone()),
                accepted_at,
                history_origin: Some(origin),
                retained_target_sha256: Some([0x41; 32]),
                retained_interval_sha256: interval_kind.map(|_| [0x42; 32]),
            };
            let (_, selected) = MaterializationCell::decode(&frozen.encode(10).unwrap()).unwrap();
            assert_eq!(selected, frozen);
            let MaterializationCell::Refresh { original: selected, accepted_at, history_origin, .. } = selected
            else { panic!("expected the original refresh"); };
            for published in [None, Some(published_at)] {
                let attempt = Attempt::selected_origin(&selected, accepted_at, published, history_origin);
                assert_eq!(attempt.fact.kind, expected);
                assert_eq!(attempt.fact.attempt_id, original.generation());
                assert_eq!(attempt.execution, original.request.owner.execution_id);
                assert_eq!(attempt.fact.object.name, original.request.identity.name);
                assert_eq!(attempt.fact.object.incarnation, original.request.identity.incarnation);
                assert_eq!(attempt.fact.definition_revision, origin.definition_revision);
                assert_eq!(attempt.fact.trigger, origin.trigger);
                assert_eq!(attempt.fact.time.created, accepted_at);
                assert_eq!(attempt.fact.time.updated, published.unwrap_or(accepted_at));
                assert_eq!(attempt.fact.state,
                    if published.is_some() { AttemptState::Published } else { AttemptState::Building });
                let revision = if published.is_some() { 11 } else { 10 };
                let row = MaterializationCell::Attempt(Box::new(attempt.clone()));
                assert_eq!(MaterializationCell::decode(&row.encode(revision).unwrap()).unwrap(), (revision, row));

                // A kind that does not match the original interval origin is never
                // reconstructable from the persisted accepted Refresh/Capture.
                // Snapshot validation derives this exact Attempt and requires equality.
                let selected_origin = Attempt::selected_origin(&selected, accepted_at, published, history_origin);
                for wrong in RefreshKind::ALL.into_iter().filter(|kind| *kind != expected) {
                    let mut mismatched = attempt.clone();
                    mismatched.fact.kind = wrong;
                    assert_ne!(mismatched, selected_origin);
                }
                if interval_kind.is_some() {
                    let mut wrong_trigger = attempt;
                    wrong_trigger.fact.trigger = Trigger::Creation;
                    assert!(MaterializationCell::Attempt(Box::new(wrong_trigger)).encode(revision).is_err());
                }
            }
        }
    }

    #[test]
    fn history_keeps_actual_scheduled_definition_cut() {
        let refresh=refresh();
        let selected=history::AttemptOrigin{definition_revision:7,trigger:history::Trigger::Scheduled};
        let now=InstantValue{epoch_second:101,nano:0};
        let cell=MaterializationCell::Refresh{original:Box::new(refresh.clone()),accepted_at:now,
            history_origin:Some(selected),retained_target_sha256:Some([11;32]),retained_interval_sha256:None};
        assert_eq!(MaterializationCell::decode(&cell.encode(9).unwrap()).unwrap(),(9,cell));
        let attempt=Attempt::selected_origin(&refresh,now,None,Some(selected));
        assert_eq!(attempt.fact.definition_revision,7);
        assert_eq!(attempt.fact.trigger,history::Trigger::Scheduled);
        let row=MaterializationCell::Attempt(Box::new(attempt));
        assert_eq!(MaterializationCell::decode(&row.encode(9).unwrap()).unwrap(),(9,row));
    }

    #[test]
    fn target_lag_is_part_of_the_signed_control() {
        let change = |millis| Intent {
            request: refresh().request,
            action: Action::SetTargetLag(millis),
        };
        let first = change(1);
        let next = change(31_536_000_000);
        assert_eq!(first.number(), 9);
        assert_eq!(first.operation_id().unwrap(), next.operation_id().unwrap());
        assert_ne!(
            first.statement_sha256().unwrap(),
            next.statement_sha256().unwrap()
        );
        let mut bytes = Vec::new();
        next.append(&mut bytes).unwrap();
        let mut reader = Cursor::new(&bytes);
        assert_eq!(Intent::read(&mut reader).unwrap(), next);
        reader.finish().unwrap();
        for millis in [0_u64, 31_536_000_001] {
            assert!(change(millis).statement_sha256().is_err());
            let offset = bytes.len() - 8;
            bytes[offset..].copy_from_slice(&millis.to_be_bytes());
            assert!(Intent::read(&mut Cursor::new(&bytes)).is_err());
        }
    }

    #[test]
    fn explicit_cascade_control_is_not_an_ordinary_drop(){
        let restrict=Intent{request:refresh().request,action:Action::Drop};
        let cascade=Intent{request:restrict.request.clone(),action:Action::DropCascade};
        assert_eq!(cascade.number(),10);
        assert_ne!(restrict.statement_sha256().unwrap(),cascade.statement_sha256().unwrap());
        assert_ne!(restrict.operation_id().unwrap(),cascade.operation_id().unwrap());
        let mut bytes=Vec::new();cascade.append(&mut bytes).unwrap();
        let mut cursor=Cursor::new(&bytes);assert_eq!(Intent::read(&mut cursor).unwrap(),cascade);cursor.finish().unwrap();
        let mut invalid=cascade;invalid.request.epoch=0;assert!(invalid.statement_sha256().is_err());
    }

    #[test]
    fn only_the_reserved_writer_and_seed_can_share_the_original_subject() {
        use crate::source::quality::{QualityScope, WriteQualityQuery};
        let r = refresh();
        let table = &r.prepared;
        let original = WriteQualityQuery {
            scope: QualityScope {
                target: ManagedTableTarget {
                    tenant: table.tenant.clone(),
                    catalog: table.catalog.clone(),
                    catalog_incarnation: table.catalog_incarnation.clone(),
                    schema: table.namespace.clone(),
                    table: table.table.clone(),
                    table_uuid: table.table_uuid,
                },
                principal: r.request.identity.subject.principal.clone(),
                authorization_revision: r.request.revision,
                catalog_revision: table.catalog_revision,
            },
            owner: r.request.owner.clone(),
            expected_head_revision: 1,
            commit_fingerprint: [25; 32],
            acceptance_sha256: r.request.acceptance,
        };
        assert_ne!(
            original.statement_sha256().unwrap().as_slice(),
            r.operation_id().unwrap()
        );
        assert!(r.owns_write_target(&original));
        let reject = |alter: fn(&mut WriteQualityQuery)| {
            let mut changed = original.clone();
            alter(&mut changed);
            assert!(!r.owns_write_target(&changed));
        };
        reject(|q| q.owner.fence += 1);
        reject(|q| q.owner.execution_id.push('2'));
        reject(|q| q.acceptance_sha256[0] ^= 1);
        reject(|q| q.scope.principal.push('b'));
        reject(|q| q.scope.authorization_revision += 1);
        reject(|q| q.scope.catalog_revision += 1);
        reject(|q| q.scope.target.tenant.push('b'));
        reject(|q| q.scope.target.catalog.push('b'));
        reject(|q| q.scope.target.catalog_incarnation.push('b'));
        reject(|q| q.scope.target.schema.push('b'));
        reject(|q| q.scope.target.table.push('b'));
        reject(|q| q.scope.target.table_uuid[0] ^= 1);
        reject(|q| q.expected_head_revision += 1);
    }

    #[test]
    fn original_matches_java_and_rejects_inconsistent_cuts() {
        let mut original = refresh();
        let id = original.operation_id().unwrap();
        assert_eq!(
            crate::source::publication::hex(&id.as_slice().try_into().unwrap()),
            "36d7f04baf3656fdd7af6345190bf5f27e8779debf6389fe719775a7518ca9df"
        );
        let accepted_at = InstantValue {
            epoch_second: 101,
            nano: 123_456_000,
        };
        let cell = MaterializationCell::Refresh {
            original: Box::new(original.clone()),
            accepted_at,
            history_origin:None,
            retained_target_sha256:None,
            retained_interval_sha256:None,
        };
        assert_eq!(
            cell.key(1).unwrap(),
            refresh_key(1, &original.request.owner.execution_id).unwrap()
        );
        let bytes = cell.encode(13).unwrap();
        assert_eq!(MaterializationCell::decode(&bytes).unwrap(), (13, cell));
        assert!(MaterializationCell::decode(&bytes[..bytes.len() - 1]).is_err());
        // The original persisted key remains the same, but old cells did not
        // carry the authoritative acceptance time and must fail explicitly.
        let mut legacy = vec![REFRESH];
        original.append(&mut legacy).unwrap();
        let legacy = storage::encode(
            Kind::SourceMaterialization,
            13,
            FEATURE_SOURCE_PUBLICATION,
            &legacy,
            MAX_CELL,
        )
        .unwrap();
        assert_eq!(
            MaterializationCell::decode(&legacy),
            Err(CodecError::Schema)
        );
        assert!(original.owns_metadata("s3://bucket/root/gen/metadata/v2.json"));
        assert!(!original.owns_metadata("s3://bucket/root/gen/metadata/../../other.json"));
        assert!(!original.owns_metadata("s3://bucket/root/other/metadata/v2.json"));
        let mut substituted = original.clone();
        substituted.prepared.table = "wrong".into();
        assert!(substituted.operation_id().is_err());
        substituted = original.clone();
        substituted.prepared.head_revision = 2;
        assert!(substituted.operation_id().is_err());
        substituted = original.clone();
        substituted.prepared.table_uuid = uuid(3, 4);
        assert!(substituted.operation_id().is_err());
        original.request.epoch = 2;
        assert_ne!(original.operation_id().unwrap(), id);
        original.request.epoch = 1;
        original.source_heads[0] = 8;
        assert_ne!(original.operation_id().unwrap(), id);
        for cut in [vec![], vec![0], vec![u64::MAX], vec![1, 2]] {
            original.source_heads = cut;
            assert!(original.operation_id().is_err());
        }
    }
    #[test]
    fn accepted_index_keeps_original_identity_and_latest_first_order() {
        let r = refresh();
        let at = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let accepted = Attempt::selected(&r, at(10), None);
        let published = Attempt::selected(&r, at(10), Some(at(11)));
        let key = accepted.key(1).unwrap();
        assert_eq!(key, published.key(1).unwrap());
        assert_ne!(key, published.key(2).unwrap());
        assert!(Attempt::selected(&r, at(11), None).key(1).unwrap() < key);
        let mut other = r.clone();
        other.request.identity.incarnation[0] ^= 1;
        assert_ne!(Attempt::selected(&other, at(10), None).key(1).unwrap(), key);
        for entry in [accepted.clone(), published] {
            let cell = MaterializationCell::Attempt(Box::new(entry));
            assert_eq!(
                MaterializationCell::decode(&cell.encode(12).unwrap()).unwrap(),
                (12, cell)
            );
        }
        let reject = |mutate: fn(&mut Attempt)| {
            let mut changed = accepted.clone();
            mutate(&mut changed);
            assert!(
                MaterializationCell::Attempt(Box::new(changed))
                    .encode(12)
                    .is_err()
            );
        };
        reject(|v| v.execution.push('x'));
        reject(|v| v.fact.attempt_id[0] ^= 1);
        reject(|v| v.fact.definition_revision = 0);
        reject(|v| v.fact.definer.push('x'));
        reject(|v| v.fact.time.updated.epoch_second += 1);
        reject(|v| v.fact.error_code = Some("error".into()));
        reject(|v| v.fact.trigger = history::Trigger::Repair);
        reject(|v| v.fact.object.incarnation = [0; 16]);
        let mut query = HistoryQuery {
            kind: HistoryKind::Refresh,
            object: Some(r.request.identity.name.clone()),
            limit: 1000,
        };
        assert!(query.validate("tenant").is_ok());
        assert!(query.validate("other").is_err());
        for limit in [0, 1001] {
            query.limit = limit;
            assert!(query.validate("tenant").is_err());
        }
    }

    #[test]
    fn capture_binds_declaration_and_commit_but_survives_suspend() {
        use crate::object::{ObjectProvider, transfer::OriginalTransferCuts};
        let at = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let cut = |index| PersistedLogId {
            term: 5,
            node_id: 1,
            index,
        };
        let reference = |name: &str, digest| ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            object_key: format!("private/{name}"),
            version_id: format!("exact-{name}"),
            size_bytes: 77,
            content_sha256: [digest; 32],
        };
        let request = refresh();
        let mut row = Declaration {
            active: None,
            identity: request.request.identity.clone(),
            epoch: 0,
            suspended: false,
            target_lag_override_ms: None,
            created: at(100),
            updated: at(100),
            original: reference("definition", 0x26),
            reserved: cut(1),
            cuts: OriginalTransferCuts::reserved()
                .started(cut(2))
                .unwrap()
                .acknowledged(cut(3))
                .unwrap()
                .verified(cut(4))
                .unwrap(),
        };
        let accepted = MaterializationCell::Refresh {
            original: Box::new(request.clone()),
            accepted_at: at(103),
            history_origin:None,
            retained_target_sha256:None,
            retained_interval_sha256:None,
        };
        let accepted_key = accepted.key(1).unwrap();
        let accepted_bytes = accepted.encode(11).unwrap();
        let (revision, decoded) = MaterializationCell::decode(&accepted_bytes).unwrap();
        assert_eq!(revision, 11);
        assert_eq!(decoded.key(1).unwrap(), accepted_key);
        let MaterializationCell::Refresh {
            original,
            accepted_at,
            ..
        } = decoded
        else {
            panic!("stored record is not the accepted refresh");
        };
        let capture = Capture {
            refresh: *original,
            declaration: row.clone(),
            table_uuid: uuid(5, 9),
            head_revision: 2,
            metadata_location_sha256: [9; 32],
            commit_fingerprint: [8; 32],
            applied: cut(12),
            accepted_at,
            history_origin:None,
            retained_target_sha256:None,
            retained_interval_sha256:None,
            published_at: at(109),
            redo: reference("redo", 7),
            proposal: reference("proposal", 6),
        };
        assert!(request.current(&row));
        row.epoch = 1;
        row.active = Some(ActiveGeneration {
            id: request.generation(),
            revision: 12,
            published_at: at(109),
        });
        row.updated = at(109);
        assert!(!request.current(&row));
        assert!(capture.matches(&row, 12));
        assert!(!capture.matches(&row, 13));
        row.epoch = 2;
        row.target_lag_override_ms = Some(10_000);
        for invalid in [0, 31_536_000_001, u64::MAX] {
            let mut wrong = row.clone();
            wrong.target_lag_override_ms = Some(invalid);
            assert!(
                MaterializationCell::Declared(Box::new(wrong))
                    .encode(13)
                    .is_err()
            );
        }
        row.suspended = true;
        row.updated = at(110);
        assert!(capture.matches(&row, 12));
        for (n, cell) in [
            (12, MaterializationCell::Capture(Box::new(capture.clone()))),
            (13, MaterializationCell::Declared(Box::new(row.clone()))),
        ] {
            let bytes = cell.encode(n).unwrap();
            assert_eq!(MaterializationCell::decode(&bytes).unwrap(), (n, cell));
        }
        assert_eq!(capture.accepted_at, at(103));
        assert_eq!(capture.published_at, at(109));
        assert_ne!(capture.accepted_at, capture.declaration.created);
        // A historical capture without an acceptance clock has the retired
        // payload tag. Neither successful decoding nor a silent miss is valid.
        let mut legacy = vec![CAPTURE];
        capture.refresh.append(&mut legacy).unwrap();
        capture.declaration.append(&mut legacy).unwrap();
        legacy.extend(capture.table_uuid);
        legacy.extend(capture.head_revision.to_be_bytes());
        legacy.extend(capture.metadata_location_sha256);
        legacy.extend(capture.commit_fingerprint);
        capture.applied.append_payload(&mut legacy);
        capture.published_at.append(&mut legacy);
        capture.redo.append(&mut legacy, MAX_BODY).unwrap();
        capture.proposal.append(&mut legacy, MAX_BODY).unwrap();
        let legacy = storage::encode(
            Kind::SourceMaterialization,
            12,
            FEATURE_SOURCE_PUBLICATION,
            &legacy,
            MAX_CELL,
        )
        .unwrap();
        assert_eq!(
            MaterializationCell::decode(&legacy),
            Err(CodecError::Schema)
        );
        let mut impossible = capture.clone();
        impossible.accepted_at = at(110);
        assert_eq!(
            MaterializationCell::Capture(Box::new(impossible)).encode(12),
            Err(CodecError::Inconsistent)
        );

        assert!(Deferral::retiring(&capture.declaration, None, at(120)).is_none());
        for successor in [None, Some(uuid(9, 10))] {
            let pending = Deferral::retiring(&row, successor, at(120)).unwrap();
            assert_eq!(pending.fact.generation_id, request.generation());
            assert_eq!(pending.fact.decision, history::GcDecision::Defer);
            let cell = MaterializationCell::Deferral(Box::new(pending.clone()));
            assert_eq!(
                MaterializationCell::decode(&cell.encode(15).unwrap()).unwrap(),
                (15, cell)
            );
            let mut tampered = pending.clone();
            tampered.fact.state = history::GcState::Applied;
            assert!(
                MaterializationCell::Deferral(Box::new(tampered))
                    .encode(15)
                    .is_err()
            );
            let mut forged = pending;
            forged.successor = Some(request.generation());
            assert!(
                MaterializationCell::Deferral(Box::new(forged))
                    .encode(15)
                    .is_err()
            );
        }
        row.identity.incarnation = uuid(5, 6);
        assert!(!capture.matches(&row, 12));
        let mut torn = capture.clone();
        torn.proposal = torn.redo.clone();
        assert!(
            MaterializationCell::Capture(Box::new(torn))
                .encode(12)
                .is_err()
        );
        let mut stale = capture;
        stale.declaration.suspended = true;
        assert!(
            MaterializationCell::Capture(Box::new(stale))
                .encode(12)
                .is_err()
        );
    }
}
