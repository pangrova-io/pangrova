//! Reopen the two exact versioned outputs of a previously joined ordinary
//! schema mutation. This observer never builds or serializes another
//! candidate, writes a file, or advances the governing catalog.
use super::*;
use lance_file::datatypes::Fields;
use lance_table::{format::pb, transaction::{Operation, Transaction}};
use prost::Message;

use crate::canonical::pangrova::protocol::v2::{
    checksum::Algorithm, prepare_schema_evolution_request::Change as RequestedChange,
    observe_schema_mutation_result::Change as ObservedChange,
    Checksum, LanceObservedMutationManifest, LanceObservedMutationMember, LanceObservedSchemaField,
    LanceReadObjectReceipt, LanceMutationIntent, PrepareSchemaEvolutionRequest,
};

const FIELD_CODEC: &[u8] = b"pangrova.lance.observed-semantic-field.v1\0";
const MAX_OBSERVED_FIELDS: usize = 4096;

fn checksum(digest: [u8; 32]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() }
}

fn hash_part(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

/// The official Lance field protobuf supplies logical type, encoding,
/// nullability, extension and key semantics, and semantic metadata. Prove
/// the field's identity/order/ancestry separately, and sort map metadata
/// explicitly. Dictionary value/offset equivalence needs its own codec.
fn field_evidence(manifest: &Manifest) -> Result<Vec<LanceObservedSchemaField>> {
    let fields = Fields::from(&manifest.schema);
    if fields.0.is_empty() || fields.0.len() > MAX_OBSERVED_FIELDS {
        return Err(invalid("Observed mutation field tree exceeds its admitted count"));
    }
    let mut ids = HashSet::new();
    let mut out = Vec::with_capacity(fields.0.len());
    for field in fields.0 {
        if field.id < 0 || field.parent_id < -1 || field.name.trim().is_empty()
            || field.name.len() > 1024 || field.dictionary.is_some()
            || (field.parent_id != -1 && !ids.contains(&field.parent_id))
            || !ids.insert(field.id)
        {
            return Err(invalid("Observed mutation field tree requires qualified persistent field semantics"));
        }
        let mut semantic = field.clone();
        // Only identity, ancestry and the field's logical name are compared
        // through distinct typed evidence. No semantic key or encoding is lost.
        semantic.id = 0;
        semantic.parent_id = 0;
        semantic.name.clear();
        let mut metadata = std::mem::take(&mut semantic.metadata).into_iter().collect::<Vec<_>>();
        metadata.sort_by(|left, right| left.0.cmp(&right.0));
        let mut hash = Sha256::new();
        hash.update(FIELD_CODEC);
        hash_part(&mut hash, &semantic.encode_to_vec());
        hash.update((metadata.len() as u64).to_be_bytes());
        for (key, value) in metadata {
            hash_part(&mut hash, key.as_bytes());
            hash_part(&mut hash, &value);
        }
        out.push(LanceObservedSchemaField {
            field_id: field.id, parent_field_id: field.parent_id, name: field.name,
            semantic_sha256: Some(checksum(hash.finalize().into())),
        });
    }
    Ok(out)
}

async fn read_exact_bytes(object: &ExactObject, budget: u64, digest: [u8; 32]) -> Result<Vec<u8>> {
    if object.size() == 0 || object.size() > budget {
        return Err(invalid("Mutation observation object exceeds its metadata grant"));
    }
    let size = usize::try_from(object.size()).map_err(|_| invalid("Mutation metadata size"))?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(size).map_err(|_| invalid("Mutation metadata allocation"))?;
    let mut stream = object.stream_range(0..object.size(), 64 * 1024).await?;
    while let Some(chunk) = stream.try_next().await? {
        if bytes.len().checked_add(chunk.len()).is_none_or(|length| length > size) {
            return Err(invalid("Mutation observation differs from its admitted exact size"));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != size || <[u8; 32]>::from(Sha256::digest(&bytes)) != digest {
        return Err(invalid("Mutation observation differs from its admitted exact digest"));
    }
    Ok(bytes)
}

impl SnapshotReadSession {
    /// Independently enumerate actual dependencies selected by this admitted
    /// manifest and exact receipt cohort. Format stores unknown sizes for
    /// some historical files, so represent those as unknown after rechecking
    /// the same exact revision rather than inventing a format declaration.
    pub(super) async fn observed_mutation_manifest(
        &self, receipt: LanceReadObjectReceipt,
    ) -> Result<LanceObservedMutationManifest> {
        self.require_complete_mutation_scope()?;
        let root = self.objects.root(None)?;
        let mut selected = BTreeMap::<String, i64>::new();
        // Resolve the official physical file and deletion paths from this
        // manifest, not the caller's wire list. Receipt closure equality
        // above includes spilled row lineage carried by data files.
        for fragment in self.manifest.fragments.iter() {
            let mut objects = Vec::new();
            for file in &fragment.files {
                objects.push((self.objects.file(&self.manifest, file)?,
                    file.file_size_bytes.get().map(|size| size.get())));
            }
            if let Some(deletion) = fragment.deletion_file.as_ref().filter(|file| !file.is_inline()) {
                let path = self.objects.deletion_path(&self.manifest, fragment.id, deletion)?;
                objects.push((self.objects.require(deletion.base_id, &path)?.clone(), None));
            }
            for (object, declared_size) in objects {
                let relative = object.location().as_ref()
                    .strip_prefix(root.as_ref()).and_then(|rest| rest.strip_prefix('/'))
                    .filter(|relative| !relative.is_empty())
                    .ok_or_else(|| invalid("Observed data object lies outside its original root"))?;
                if !selected.contains_key(relative) {
                    let stat = object.verify().await?;
                    if declared_size.is_some_and(|size| size != stat.size) {
                        return Err(invalid("Observed file length differs from format declaration"));
                    }
                    let bytes = declared_size.map(i64::try_from).transpose()
                        .map_err(|_| invalid("Observed object size exceeds its bound"))?.unwrap_or(-1);
                    selected.insert(relative.to_owned(), bytes);
                }
            }
        }
        let rows = self.stable_scope().await?.visible_rows();
        Ok(LanceObservedMutationManifest {
            version: self.manifest.version, rows,
            schema_sha256: Some(checksum(legacy_digest(&self.schema())?)),
            manifest: Some(receipt),
            field_codec_sha256: Some(checksum(Sha256::digest(FIELD_CODEC).into())),
            fields: field_evidence(&self.manifest)?,
            members: selected.into_iter().map(|(relative_path, bytes)| LanceObservedMutationMember { relative_path, bytes }).collect(),
        })
    }

    /// Independently reopen the actual immutable SDK candidate and original sidecar.
    /// The operation-specific observer compares the permitted schema/visibility changes.
    pub(super) async fn reopen_mutation_candidate(
        &self,
        intent: &LanceMutationIntent,
        candidate_object: &ExactObject,
        candidate_receipt: &LanceReadObjectReceipt,
        transaction_object: &ExactObject,
        transaction_receipt: &LanceReadObjectReceipt,
        candidate_version: u64,
        expected_field_mark: Option<i32>,
    ) -> Result<(Manifest, Transaction, [u8; 32])> {
        use crate::modern_mutation_source::digest32;
        let digest = |value: Option<&Checksum>| digest32(value).map_err(invalid);
        let total = candidate_object.size().checked_add(transaction_object.size())
            .filter(|size| *size <= self.metadata_budget)
            .ok_or_else(|| invalid("Observed candidate artifacts exceed their original byte grant"))?;
        let candidate_hash = digest(candidate_receipt.content_sha256.as_ref())?;
        let transaction_hash = digest(transaction_receipt.content_sha256.as_ref())?;
        let transaction_bytes = read_exact_bytes(transaction_object,
            total, transaction_hash).await?;
        let sidecar = pb::Transaction::decode(transaction_bytes.as_slice())
            .map_err(|error| invalid(error.to_string()))?;
        let transaction = Transaction::try_from(sidecar.clone())?;
        let expected_relative = format!("_transactions/{}-{}.txn", self.manifest.version, intent.transaction_uuid);
        if transaction_receipt.relative_path != expected_relative
            || transaction.read_version != self.manifest.version
            || transaction.uuid != intent.transaction_uuid
            || transaction.tag.as_deref() != Some(intent.publication_intent_id.as_str())
        {
            return Err(invalid("Observed transaction differs from original mutation intent"));
        }

        // Decode at the actual accepted candidate location (never _versions).
        // The candidate's original provider version and full content hash
        // are independently retained by SnapshotReadSession::open.
        let mut hash = Sha256::new();
        let mut chunks = candidate_object.stream_range(0..candidate_object.size(), 64 * 1024).await?;
        while let Some(chunk) = chunks.try_next().await? {
            hash.update(chunk);
        }
        if <[u8; 32]>::from(hash.finalize()) != candidate_hash {
            return Err(invalid("Observed candidate differs from its exact immutable digest"));
        }
        let sdk = crate::storage_sdk::scoped_lance_store(Arc::new(
            ExactReadOnlyStore::new(candidate_object.clone(), self.metadata_budget)));
        let actual = read_manifest(&sdk, candidate_object.location(), Some(candidate_object.size())).await?;
        let position = actual.transaction_section
            .filter(|position| (*position as u64) < candidate_object.size())
            .ok_or_else(|| invalid("Observed candidate lacks its original inline SDK transaction"))?;
        let reader = sdk.open_with_size(candidate_object.location(),
            usize::try_from(candidate_object.size()).map_err(|_| invalid("Observed candidate size"))?).await?;
        let embedded: pb::Transaction = lance_io::utils::read_message(reader.as_ref(), position).await?;
        if embedded != sidecar {
            return Err(invalid("Observed embedded transaction differs from original exact sidecar"));
        }
        let candidate_name = format!("_pangrova/prepared/{}.manifest", intent.publication_intent_id);
        if candidate_receipt.relative_path != candidate_name
            || candidate_version != self.manifest.version.checked_add(1).ok_or_else(|| invalid("Mutation version overflow"))?
            || actual.version != candidate_version
            || actual.timestamp_nanos != u128::from(intent.timestamp_epoch_nanos)
            || actual.tag.as_deref() != Some(intent.publication_intent_id.as_str())
            || actual.transaction_file.as_deref() != expected_relative.strip_prefix("_transactions/")
            || actual.schema.metadata != self.manifest.schema.metadata
            || actual.max_allocated_field_id != expected_field_mark
            || actual.next_row_id != self.manifest.next_row_id
            || actual.max_fragment_id != self.manifest.max_fragment_id
            || actual.base_paths != self.manifest.base_paths
            || actual.branch != self.manifest.branch
            || actual.config != self.manifest.config
            || actual.table_metadata != self.manifest.table_metadata
            || actual.data_storage_format != self.manifest.data_storage_format
            || actual.clustering != self.manifest.clustering
            || actual.max_clustering_id != self.manifest.max_clustering_id
            || actual.index_section.is_some()
        {
            return Err(invalid("Observed mutation candidate changed unrelated retained snapshot facts"));
        }
        Ok((actual, transaction, candidate_hash))
    }

    /// Re-open candidate manifest and matching external+embedded transaction
    /// using their original versioned objects. Independently derive the actual
    /// metadata-only operation and retained dependency closure.
    pub(crate) async fn observe_schema_mutation(
        &self,
        request: &PrepareSchemaEvolutionRequest,
        base_receipt: LanceReadObjectReceipt,
        candidate_object: ExactObject,
        candidate_receipt: LanceReadObjectReceipt,
        transaction_object: ExactObject,
        transaction_receipt: LanceReadObjectReceipt,
        candidate_version: u64,
    ) -> Result<(LanceObservedMutationManifest, LanceObservedMutationManifest, ObservedChange)> {
        let intent = request.source.as_ref().and_then(|source| source.intent.as_ref())
            .ok_or_else(|| invalid("Schema observation requires the original typed operation intent"))?;
        let addition = match request.change.as_ref() {
            Some(RequestedChange::AddNullableField(change)) => {
                let field = crate::modern_schema_evolution_ffi::decode_nullable_change(request, change)
                    .map_err(invalid)?;
                let schema = crate::modern_snapshot_change::plan_nullable_field(
                    &self.manifest, field.as_ref(), change.allocated_field_id)?;
                Some((change, schema))
            }
            _ => None,
        };
        let field_mark = addition.as_ref().map(|(change, _)| change.allocated_field_id)
            .or(self.manifest.max_allocated_field_id);
        let (actual, transaction, candidate_hash) = self.reopen_mutation_candidate(
            intent, &candidate_object, &candidate_receipt, &transaction_object, &transaction_receipt,
            candidate_version, field_mark,
        ).await?;
        if actual.fragments != self.manifest.fragments
            || actual.reader_feature_flags != self.manifest.reader_feature_flags
            || actual.writer_feature_flags != self.manifest.writer_feature_flags
        {
            return Err(invalid("Observed schema candidate changed unrelated retained fragment state"));
        }
        match (&transaction.operation, &addition) {
            (Operation::Project { schema, preserves_nullability }, None)
                if *preserves_nullability && schema.fields == actual.schema.fields
                    && schema.metadata == actual.schema.metadata => (),
            (Operation::Merge { fragments, schema, preserves_nullability }, Some((_, expected)))
                if *preserves_nullability && fragments.as_slice() == actual.fragments.as_slice()
                    && schema.fields == expected.fields && schema.metadata == expected.metadata => (),
            _ => return Err(invalid("Observed SDK transaction differs from its exact typed metadata operation")),
        }
        // Compare the actual reopened field tree against the requested typed
        // transition. No new SDK transaction or candidate is generated.
        let mut expected = self.manifest.schema.clone();
        let observed_change = match request.change.as_ref() {
            Some(RequestedChange::RenameField(change)) => {
                let field = expected.fields.iter_mut().find(|field|
                    field.id == change.field_id && field.name == change.source_name)
                    .ok_or_else(|| invalid("Observed rename original field differs"))?;
                field.name = change.target_name.clone();
                ObservedChange::RenameField(change.clone())
            }
            Some(RequestedChange::DropField(change)) => {
                let original = expected.fields.len();
                expected.fields.retain(|field| !(field.id == change.field_id && field.name == change.source_name));
                if expected.fields.len() + 1 != original || expected.fields.is_empty() {
                    return Err(invalid("Observed drop original field differs"));
                }
                ObservedChange::DropField(change.clone())
            }
            Some(RequestedChange::AddNullableField(_)) => {
                let (change, schema) = addition.ok_or_else(|| invalid("Observed addition is absent"))?;
                expected = schema;
                ObservedChange::AddNullableField(change.clone())
            }
            _ => return Err(invalid("Observed mutation operation is outside the qualified cohort")),
        };
        if actual.schema.fields != expected.fields {
            return Err(invalid("Observed mutation field semantics differ from requested operation"));
        }
        let candidate = SnapshotReadSession::open(
            SnapshotReadInput {
                membership: ReadMembership::CatalogV1 {
                    id: intent.publication_intent_id.clone(),
                    schema_sha256: legacy_digest(&Schema::from(&actual.schema))?,
                },
                version: candidate_version, manifest_sha256: candidate_hash,
                manifest: candidate_object, dataset_root: self.objects.root(None)?.clone(),
                bases: HashMap::new(), objects: self.objects.receipts.clone(),
            },
            self.row_budget, self.metadata_budget, self.decoded_budget,
        ).await?;
        let base = self.observed_mutation_manifest(base_receipt).await?;
        let target = candidate.observed_mutation_manifest(candidate_receipt).await?;
        if base.rows != target.rows || base.members != target.members {
            return Err(invalid("Observed metadata-only candidate changed retained rows or object closure"));
        }
        Ok((base, target, observed_change))
    }
}
