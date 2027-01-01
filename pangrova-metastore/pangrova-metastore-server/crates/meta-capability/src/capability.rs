//! Exact original generated v2 capability inventory validation for the sole
//! Meta registry ingress. Not an actor or credential authority; the actual
//! scoped service authenticates the Worker before admission. The original
//! local contract is build-pinned and no requester provides expected digests.
use crate::original_v2::pangrova::protocol::v2::*;
use crate::original_v2::substrait::{self, r#type as type_};
use prost::Message;
use prost_types::{
    field_descriptor_proto::{Label, Type as FieldType},
    DescriptorProto, FieldDescriptorProto, FileDescriptorSet,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};

pub const MAX_INVENTORY_BYTES: usize = 3 * 1024 * 1024;
const MAX_CATALOG_ENTRIES: usize = 4096;
const RELATION_URL: &str = "type.googleapis.com/pangrova.protocol.v2.RelationDetailEnvelope";
const EMBEDDING_ID: &str = "pangrova.ai.invoke.embedding";
type Result<T> = std::result::Result<T, &'static str>;
fn check(ok: bool, reason: &'static str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(reason)
    }
}
fn blank(s: &str) -> bool {
    s.chars().all(|c|matches!(c,'\u{0009}'..='\u{000d}'|'\u{001c}'..='\u{0020}'|'\u{1680}'|'\u{2000}'..='\u{2006}'|'\u{2008}'..='\u{200a}'|'\u{2028}'|'\u{2029}'|'\u{205f}'|'\u{3000}'))
}
fn hash(v: &[u8]) -> Result<()> {
    check(v.len() == 32, "invalid exact SHA-256")
}
fn digest(m: &impl Message) -> [u8; 32] {
    Sha256::digest(m.encode_to_vec()).into()
}
fn bounded(n: usize, max: usize) -> Result<()> {
    check(n > 0 && n <= max, "unbounded function contract roster")
}
fn name(s: &str) -> Result<()> {
    check(
        !blank(s) && s.encode_utf16().count() <= 512,
        "invalid function name",
    )
}
fn kind(v: i32) -> Result<FunctionKind> {
    let k = FunctionKind::try_from(v).map_err(|_| "unknown function kind")?;
    check(k != FunctionKind::Unspecified, "unknown function kind")?;
    Ok(k)
}
fn cap_ref_key(r: &CapabilityRef) -> (&str, &str, &[u8], &str) {
    (
        &r.capability_id,
        &r.semantic_version,
        &r.signature_sha256,
        &r.implementation_build_id,
    )
}
fn cap_exact_key(r: &CapabilityRef) -> Result<(&str, &str, &str)> {
    check(
        !blank(&r.capability_id)
            && !blank(&r.semantic_version)
            && !blank(&r.implementation_build_id),
        "incomplete exact capability identity",
    )?;
    Ok((
        &r.capability_id,
        &r.semantic_version,
        &r.implementation_build_id,
    ))
}
fn capability_matches(actual: &CapabilityRef, required: &CapabilityRef) -> bool {
    actual.capability_id == required.capability_id
        && actual.semantic_version == required.semantic_version
        && actual.signature_sha256 == required.signature_sha256
        && (blank(&required.implementation_build_id)
            || actual.implementation_build_id == required.implementation_build_id)
}
fn positive_u64(n: u64) -> bool {
    n > 0 && n <= i64::MAX as u64
}
fn positive_u32(n: u32) -> bool {
    n > 0 && n <= i32::MAX as u32
}
#[derive(Clone)]
struct LocalContract {
    descriptor_sha256: [u8; 32],
    binding_declaration_sha256: [u8; 32],
    execution_selection_sha256: [u8; 32],
    overlay_refs: [CapabilityRef; 2],
}
/// One descriptor generated from the actual existing source. Constructor
/// validates matching local canonical identity; actor must not provide it.
mod local_generated {
    include!("local_contract_generated.rs");
}
pub struct OriginalInventoryValidator {
    local: LocalContract,
    descriptors: FileDescriptorSet,
}
impl OriginalInventoryValidator {
    pub fn from_pinned_source() -> Result<Self> {
        Self::from_local_build_descriptor(include_bytes!(concat!(
            env!("OUT_DIR"),
            "/canonical-v2.descriptor"
        )))
    }
    fn from_local_build_descriptor(descriptor: &[u8]) -> Result<Self> {
        let raw_sha: [u8; 32] = Sha256::digest(descriptor).into();
        check(
            raw_sha == local_generated::RAW_DESCRIPTOR_SHA256,
            "local original raw descriptor digest mismatch",
        )?;
        let mut descriptors = FileDescriptorSet::decode(descriptor)
            .map_err(|_| "original descriptor decode failed")?;
        let all = BTreeMap::<_, _>::from_iter(
            descriptors
                .file
                .iter()
                .map(|f| (f.name.clone().unwrap_or_default(), f.dependency.clone())),
        );
        let mut used = BTreeSet::new();
        let mut pending = vec!["pangrova/protocol/v2/runtime.proto".to_owned()];
        while let Some(name) = pending.pop() {
            if used.insert(name.clone()) {
                pending.extend(
                    all.get(&name)
                        .ok_or("descriptor dependency missing")?
                        .iter()
                        .cloned(),
                );
            }
        }
        descriptors
            .file
            .retain(|f| used.contains(f.name.as_deref().unwrap_or("")));
        descriptors.file.sort_by(|a, b| a.name.cmp(&b.name));
        check(
            descriptors.file.len() == used.len(),
            "descriptor closure differs",
        )?;
        for file in &mut descriptors.file {
            for m in &mut file.message_type {
                normalize(m)
            }
            for f in &mut file.extension {
                f.json_name = None
            }
        }
        let descriptor_sha256 = digest(&descriptors);
        let build_ref = |version: &str, signature: [u8; 32]| CapabilityRef {
            capability_id: local_generated::OVERLAY_ID.to_owned(),
            semantic_version: version.to_owned(),
            signature_sha256: signature.to_vec(),
            implementation_build_id: String::new(),
        };
        let local = LocalContract {
            descriptor_sha256,
            binding_declaration_sha256: local_generated::BINDING_SHA256,
            execution_selection_sha256: local_generated::SELECTION_SHA256,
            overlay_refs: [
                build_ref(
                    local_generated::OVERLAY_VERSION,
                    local_generated::OVERLAY_SIGNATURE,
                ),
                build_ref(
                    local_generated::HISTORICAL_OVERLAY_VERSION,
                    local_generated::HISTORICAL_OVERLAY_SIGNATURE,
                ),
            ],
        };
        Ok(Self { local, descriptors })
    }
    pub fn local_identities(&self) -> ([u8; 32], [u8; 32], [u8; 32], &[CapabilityRef; 2]) {
        (
            self.local.descriptor_sha256,
            self.local.binding_declaration_sha256,
            self.local.execution_selection_sha256,
            &self.local.overlay_refs,
        )
    }
    pub fn validate(&self, bytes: &[u8]) -> Result<ValidatedCapabilityInventory> {
        check(
            !bytes.is_empty() && bytes.len() <= MAX_INVENTORY_BYTES,
            "inventory outside original encoded size",
        )?;
        let inv = CapabilityInventory::decode(bytes)
            .map_err(|_| "invalid original capability inventory protobuf")?;
        // V17 new exact canonical ingress: reject unknown, duplicate or noncanonical
        // raw fields, rather than allowing Prost to discard them silently.
        check(
            inv.encode_to_vec() == bytes,
            "noncanonical original capability inventory bytes",
        )?;
        self.validate_capabilities(&inv)?;
        self.validate_function_catalog(&inv)?;
        Ok(ValidatedCapabilityInventory {
            exact_bytes: bytes.to_vec(),
            decoded: inv,
        })
    }
    fn validate_capabilities(&self, inv: &CapabilityInventory) -> Result<()> {
        let p = inv.protocol.as_ref().ok_or("inventory has no protocol")?;
        check(
            p.major == 2
                && p.minor == 0
                && !blank(&p.rollout_epoch)
                && p.descriptor_set_sha256 == self.local.descriptor_sha256,
            "invalid original protocol identity",
        )?;
        check(
            inv.result_envelope_version != 0 && !blank(&inv.native_engine_version),
            "invalid Native result envelope identity",
        )?;
        let mut identities = HashSet::new();
        let mut refs = HashSet::new();
        let mut retrieval = false;
        let mut materializer = false;
        for d in &inv.capabilities {
            let r = d.r#ref.as_ref().ok_or("capability has no identity")?;
            let exact = cap_exact_key(r)?;
            hash(&r.signature_sha256)?;
            check(
                identities.insert(exact),
                "duplicate exact capability identity",
            )?;
            refs.insert(cap_ref_key(r));
            let k = CapabilityKind::try_from(d.kind).map_err(|_| "unknown capability kind")?;
            // V17 deliberately requires concrete generated enum values, unlike the historical Java codec.
            let placement = ExecutionPlacement::try_from(d.placement)
                .map_err(|_| "unknown execution placement")?;
            check(
                k != CapabilityKind::Unspecified
                    && placement != ExecutionPlacement::Unspecified
                    && !d.execution_modes.is_empty()
                    && !blank(&d.required_privilege),
                "incomplete capability execution contract",
            )?;
            for mode in &d.execution_modes {
                let mode = ExecutionMode::try_from(*mode).map_err(|_| "unknown execution mode")?;
                check(
                    mode != ExecutionMode::Unspecified,
                    "unspecified execution mode",
                )?;
            }
            if matches!(k, CapabilityKind::ModelInvocation | CapabilityKind::Rerank) {
                check(
                    d.required_privilege == "AI_MODEL_USAGE",
                    "governed model capability privilege differs",
                )?;
            }
            let mut formats = HashSet::new();
            for format in &d.supported_artifact_formats {
                check(
                    !blank(&format.format_id)
                        && format.major_version != 0
                        && !blank(&format.writer_build_id),
                    "incomplete artifact format identity",
                )?;
                hash(&format.schema_sha256)?;
                // Original Java identity includes signed int32 textual versions.
                check(
                    formats.insert((
                        &format.format_id,
                        format.major_version,
                        format.minor_version,
                        &format.writer_build_id,
                    )),
                    "duplicate artifact format identity",
                )?;
            }
            if matches!(
                k,
                CapabilityKind::RetrievalSource
                    | CapabilityKind::RetrievalMerge
                    | CapabilityKind::Rerank
            ) {
                retrieval = true;
                check(
                    d.limits
                        .as_ref()
                        .is_some_and(|l| positive_u64(l.max_candidate_rows)),
                    "retrieval capability has no original candidate bound",
                )?;
            }
            if k == CapabilityKind::Materializer {
                materializer = true;
                check(
                    d.limits.as_ref().is_some_and(|l| {
                        positive_u64(l.max_input_bytes)
                            && positive_u64(l.max_output_bytes)
                            && l.max_candidate_rows == 0
                            && l.max_candidate_bytes == 0
                    }),
                    "materializer capability invalid original limits",
                )?;
            }
        }
        if retrieval || materializer {
            check(
                inv.supported_relation_type_urls
                    .iter()
                    .any(|s| s == RELATION_URL),
                "missing typed relation contract",
            )?;
        }
        if retrieval {
            check(
                inv.candidate_schema_version == 2,
                "invalid retrieval candidate schema version",
            )?;
        }
        check(
            inv.immutable_artifact_cache_capacity_bytes <= i64::MAX as u64,
            "immutable cache accounting overflow",
        )?;
        if inv.immutable_artifact_cache_capacity_bytes > 0 {
            check(
                inv.capabilities.iter().any(|d| {
                    d.r#ref.as_ref().is_some_and(|r| {
                        self.local
                            .overlay_refs
                            .iter()
                            .any(|expected| capability_matches(r, expected))
                    })
                }),
                "cache lacks exact overlay readiness capability",
            )?;
        }
        let mut models = HashSet::new();
        for availability in &inv.models {
            let model = availability
                .model
                .as_ref()
                .ok_or("model identity missing")?;
            check(
                !blank(&model.id)
                    && !blank(&model.version)
                    && model.signature_sha256.len() == 32
                    && !availability.capability_contracts.is_empty(),
                "invalid model identity",
            )?;
            check(
                models.insert((&model.id, &model.version, &model.signature_sha256)),
                "duplicate model identity",
            )?;
            let l = availability.limits.as_ref().ok_or("model limits missing")?;
            validate_model_limits(l)?;
            let mut model_refs = HashSet::new();
            for contract in &availability.capability_contracts {
                let r = contract
                    .capability
                    .as_ref()
                    .ok_or("model capability identity missing")?;
                let ty = contract
                    .output_type
                    .as_ref()
                    .ok_or("model output type missing")?;
                check(
                    !blank(&ty.canonical_sql)
                        && ty.substrait_type.is_some()
                        && contract.binding_contract_sha256.len() == 32,
                    "incomplete model capability output",
                )?;
                check(
                    contract.binding_contract_sha256 != model.signature_sha256,
                    "model serving binding repeats the model signature",
                )?;
                let identity = cap_ref_key(r);
                check(
                    model_refs.insert(identity) && refs.contains(&identity),
                    "model capability absent or duplicated in original inventory",
                )?;
                if r.capability_id == EMBEDDING_ID {
                    validate_embedding(ty)?;
                }
            }
        }
        Ok(())
    }
    fn validate_function_catalog(&self, inv: &CapabilityInventory) -> Result<()> {
        let m = inv
            .function_catalog
            .as_ref()
            .ok_or("original function catalogue absent")?;
        check(
            m.schema_version == 1 && !blank(&m.implementation_build_id),
            "unknown function catalogue identity",
        )?;
        check(
            m.canonical_descriptor_sha256 == self.local.descriptor_sha256
                && m.binding_declaration_sha256 == self.local.binding_declaration_sha256
                && m.execution_selection_sha256 == self.local.execution_selection_sha256
                && m.implementation_build_id
                    == format!("pangrova-native-{}", inv.native_engine_version),
            "function catalogue detached from original local build or descriptor",
        )?;
        let mut cleared = m.clone();
        cleared.manifest_sha256.clear();
        check(
            m.manifest_sha256 == digest(&cleared),
            "function catalogue digest mismatch",
        )?;
        let pool = DescriptorPool::new(&self.descriptors)?;
        validate_projections(m, &pool)?;
        let regs = validate_registrations(m)?;
        let defs = validate_definitions(m)?;
        validate_availability(inv, m, &defs, &regs)
    }
}
/// Cannot be constructed from an arbitrary claim. The original exact
/// payload is retained byte-for-byte after full generated/semantic validation;
/// downstream scoped ingress consumes these existing bytes into its one typed
/// proposal. This is not a signed role proof or a second registry.
pub struct ValidatedCapabilityInventory {
    exact_bytes: Vec<u8>,
    decoded: CapabilityInventory,
}
impl ValidatedCapabilityInventory {
    pub fn as_bytes(&self) -> &[u8] {
        &self.exact_bytes
    }
    pub fn decoded(&self) -> &CapabilityInventory {
        &self.decoded
    }
    pub fn into_exact_bytes(self) -> Vec<u8> {
        self.exact_bytes
    }
}
fn normalize(m: &mut DescriptorProto) {
    for f in m.field.iter_mut().chain(m.extension.iter_mut()) {
        f.json_name = None
    }
    for n in &mut m.nested_type {
        normalize(n)
    }
}
fn validate_model_limits(l: &CapabilityLimits) -> Result<()> {
    check(
        positive_u32(l.max_batch_items)
            && positive_u32(l.max_concurrency)
            && positive_u64(l.max_input_tokens)
            && positive_u64(l.max_request_bytes)
            && positive_u64(l.max_response_bytes)
            && positive_u64(l.max_provider_items_per_task)
            && positive_u64(l.max_provider_attempts_per_task)
            && l.max_output_tokens <= i64::MAX as u64
            && l.max_media_bytes <= i64::MAX as u64,
        "model serving limits outside original signed accounting",
    )
}
fn validate_embedding(ty: &LogicalType) -> Result<()> {
    let n = ty
        .canonical_sql
        .strip_prefix("VECTOR(")
        .and_then(|s| s.strip_suffix(')'))
        .ok_or("embedding type not canonical VECTOR")?;
    check(
        !n.is_empty() && !n.starts_with('0') && n.bytes().all(|b| b.is_ascii_digit()),
        "noncanonical VECTOR dimension",
    )?;
    let dimension = n.parse::<i32>().map_err(|_| "invalid VECTOR dimension")?;
    check(
        (1..=65535).contains(&dimension),
        "VECTOR dimension outside original domain",
    )?;
    let element = substrait::Type {
        kind: Some(type_::Kind::Fp32(type_::Fp32 {
            type_variation_reference: 0,
            nullability: type_::Nullability::Required as i32,
        })),
    };
    let expected = LogicalType {
        canonical_sql: format!("VECTOR({dimension})"),
        substrait_type: Some(substrait::Type {
            kind: Some(type_::Kind::List(Box::new(type_::List {
                r#type: Some(Box::new(element)),
                type_variation_reference: 0,
                nullability: type_::Nullability::Nullable as i32,
            }))),
        }),
        constraints: vec![
            TypeConstraint {
                name: "dimension".into(),
                integer_value: i64::from(dimension),
                string_value: String::new(),
            },
            TypeConstraint {
                name: "element_type".into(),
                integer_value: 0,
                string_value: "FLOAT32".into(),
            },
        ],
    };
    check(
        *ty == expected,
        "embedding logical type differs from exact original FLOAT32 canonical contract",
    )
}
type Registrations<'a> = BTreeMap<(i32, String), &'a RegisteredFunctionContract>;
type Definitions<'a> = BTreeMap<(i32, String, String), &'a SubstraitFunctionDefinition>;
fn reg_key(k: i32, name: &str) -> (i32, String) {
    (k, name.to_owned())
}
fn ref_key(r: &FunctionReferenceContract) -> (i32, String, String) {
    (r.kind, r.urn.clone(), r.name.clone())
}
fn validate_registrations(m: &FunctionCatalogManifest) -> Result<Registrations<'_>> {
    bounded(m.registered_functions.len(), MAX_CATALOG_ENTRIES)?;
    let mut regs = BTreeMap::new();
    for actual in &m.registered_functions {
        name(&actual.implementation_name)?;
        let k = kind(actual.kind)?;
        check(
            regs.insert(reg_key(actual.kind, &actual.implementation_name), actual)
                .is_none(),
            "duplicate actual registration",
        )?;
        let mut cleared = actual.clone();
        cleared.contract_sha256.clear();
        check(
            actual.contract_sha256 == digest(&cleared),
            "actual registration digest mismatch",
        )?;
        if k != FunctionKind::Scalar {
            bounded(actual.signatures.len(), MAX_CATALOG_ENTRIES)?;
            check(
                actual.implementations.is_empty(),
                "ordered registry has invented scalar entries",
            )?;
        } else {
            bounded(actual.implementations.len(), MAX_CATALOG_ENTRIES)?;
            check(
                actual.signatures.is_empty(),
                "scalar signatures lost original actual entries",
            )?;
            for (ordinal, e) in actual.implementations.iter().enumerate() {
                check(
                    e.traversal_ordinal as usize == ordinal,
                    "invalid actual scalar traversal",
                )?;
                let mut cleared = e.clone();
                cleared.contract_sha256.clear();
                check(
                    e.contract_sha256 == digest(&cleared),
                    "actual scalar entry digest mismatch",
                )?;
                let family = FunctionImplementationFamily::try_from(e.family)
                    .map_err(|_| "unknown scalar family")?;
                check(
                    family != FunctionImplementationFamily::Unspecified,
                    "unknown scalar family",
                )?;
                if family != FunctionImplementationFamily::SpecialForm {
                    check(
                        e.signature.is_some()
                            && e.metadata.as_ref().is_some_and(|m| {
                                m.deterministic.is_some() && m.default_null_behavior.is_some()
                            }),
                        "actual scalar signature/metadata absent",
                    )?;
                }
            }
        }
    }
    let projected = FunctionCatalogManifest {
        registered_functions: m.registered_functions.clone(),
        vector_companions: m.vector_companions.clone(),
        ..Default::default()
    };
    check(
        m.registration_sha256 == digest(&projected),
        "full actual registry identity mismatch",
    )?;
    check(
        m.vector_companions.len() <= MAX_CATALOG_ENTRIES,
        "vector companions exceed original bound",
    )?;
    let mut names = HashSet::new();
    for c in &m.vector_companions {
        name(&c.implementation_name)?;
        check(
            names.insert(c.implementation_name.as_str()),
            "duplicate vector companion",
        )?;
        check(
            c.metadata
                .as_ref()
                .is_some_and(|m| m.deterministic.is_some() && m.default_null_behavior.is_some()),
            "companion metadata missing",
        )?;
        let mut cleared = c.clone();
        cleared.contract_sha256.clear();
        check(
            c.contract_sha256 == digest(&cleared),
            "vector companion digest mismatch",
        )?;
    }
    Ok(regs)
}
fn target<'a>(
    r: &FunctionReferenceContract,
    defs: &Definitions<'a>,
) -> Result<&'a SubstraitFunctionDefinition> {
    check(
        r.kind == FunctionKind::Scalar as i32 && r.contract_sha256.is_empty(),
        "rewrite does not refer to exact direct scalar declaration",
    )?;
    let d = *defs.get(&ref_key(r)).ok_or("rewrite target absent")?;
    check(
        !blank(&d.implementation_name) && d.rewrite.is_none() && d.structural_lowering.is_empty(),
        "rewrite target not sole direct declaration",
    )?;
    Ok(d)
}
fn validate_dependencies(d: &SubstraitFunctionDefinition, defs: &Definitions<'_>) -> Result<()> {
    let paths = usize::from(!d.implementation_name.is_empty())
        + usize::from(d.rewrite.is_some())
        + usize::from(!d.structural_lowering.is_empty());
    check(
        paths == 1,
        "SQL definition must own exactly one execution path",
    )?;
    if let Some(r) = &d.rewrite {
        bounded(r.nodes.len(), 64)?;
        check(
            (r.result_node_ordinal as usize) < r.nodes.len(),
            "invalid rewrite result node",
        )?;
        for (ordinal, node) in r.nodes.iter().enumerate() {
            let dep = node.target.as_ref().ok_or("rewrite has no target")?;
            check(
                node.implementation_name.is_empty() && node.arguments.len() <= 256,
                "ambiguous rewrite actual dependency",
            )?;
            target(dep, defs)?;
            for arg in &node.arguments {
                use function_rewrite_argument::Source;
                match arg.source.as_ref() {
                    Some(Source::InputOrdinal(i)) => {
                        check(*i <= 65535, "rewrite input ordinal unbounded")?
                    }
                    Some(Source::NodeOrdinal(i)) => {
                        check((*i as usize) < ordinal, "rewrite forward/cyclic node")?
                    }
                    _ => return Err("rewrite argument has no declared actual source"),
                }
            }
        }
    }
    Ok(())
}
fn definition_digest(
    d: &SubstraitFunctionDefinition,
    m: &FunctionCatalogManifest,
    defs: &Definitions<'_>,
) -> Result<[u8; 32]> {
    let mut cleared = d.clone();
    cleared
        .r#ref
        .as_mut()
        .ok_or("definition lacks ref")?
        .contract_sha256
        .clear();
    let mut dependencies = HashSet::new();
    if let Some(rewrite) = &d.rewrite {
        for n in &rewrite.nodes {
            let t = target(n.target.as_ref().ok_or("rewrite target missing")?, defs)?;
            dependencies.insert(reg_key(FunctionKind::Scalar as i32, &t.implementation_name));
        }
    } else {
        dependencies.insert(reg_key(
            d.r#ref.as_ref().ok_or("definition ref missing")?.kind,
            &d.implementation_name,
        ));
    }
    let mut actual: Vec<_> = m
        .registered_functions
        .iter()
        .filter(|r| dependencies.contains(&reg_key(r.kind, &r.implementation_name)))
        .cloned()
        .collect();
    actual.sort_by(|a, b| {
        a.kind.cmp(&b.kind).then_with(|| {
            a.implementation_name
                .encode_utf16()
                .cmp(b.implementation_name.encode_utf16())
        })
    });
    Ok(digest(&FunctionCatalogManifest {
        definitions: vec![cleared],
        registered_functions: actual,
        ..Default::default()
    }))
}
fn validate_definitions(m: &FunctionCatalogManifest) -> Result<Definitions<'_>> {
    bounded(m.definitions.len(), MAX_CATALOG_ENTRIES)?;
    let mut defs = BTreeMap::new();
    for d in &m.definitions {
        let r = d.r#ref.as_ref().ok_or("SQL definition reference absent")?;
        name(&r.urn)?;
        name(&r.name)?;
        kind(r.kind)?;
        check(
            defs.insert(ref_key(r), d).is_none(),
            "duplicate SQL definition",
        )?;
        check(
            d.nullability == FunctionNullability::CanonicalDeclaredOutput as i32,
            "SQL output has no canonical semantic authority",
        )?;
        hash(&d.semantics_sha256)?;
    }
    for d in &m.definitions {
        validate_dependencies(d, &defs)?;
        check(
            d.r#ref.as_ref().unwrap().contract_sha256 == definition_digest(d, m, &defs)?,
            "SQL reference detached from actual dependency",
        )?;
    }
    Ok(defs)
}
fn canonical_type(v: &FunctionTypeTemplate, depth: usize) -> bool {
    if depth > 100 {
        return false;
    }
    matches!(
        v.root,
        Some(
            function_type_template::Root::Skeleton(_)
                | function_type_template::Root::TypeVariable(_)
                | function_type_template::Root::AnyType(_)
        )
    ) && v.slots.iter().all(|slot| match &slot.replacement {
        Some(function_type_slot::Replacement::Type(child)) => canonical_type(child, depth + 1),
        _ => true,
    })
}
fn canonical_signature(s: &FunctionSignatureContract) -> bool {
    s.output.as_ref().is_some_and(|v| canonical_type(v, 0))
        && s.intermediate.as_ref().is_none_or(|v| canonical_type(v, 0))
        && s.arguments.iter().all(|v| canonical_type(v, 0))
}
fn executable_reg(reg: Option<&&RegisteredFunctionContract>) -> bool {
    reg.is_some_and(|r| {
        if r.kind != FunctionKind::Scalar as i32 {
            r.signatures.iter().any(canonical_signature)
        } else {
            r.implementations.iter().any(|e| {
                e.signature.as_ref().is_some_and(canonical_signature)
                    || !e.special_type_program.is_empty()
            })
        }
    })
}
fn executable(
    d: &SubstraitFunctionDefinition,
    regs: &Registrations<'_>,
    defs: &Definitions<'_>,
) -> Result<bool> {
    if !d.structural_lowering.is_empty() {
        return Ok(false);
    }
    if let Some(rewrite) = &d.rewrite {
        for n in &rewrite.nodes {
            let t = target(n.target.as_ref().ok_or("rewrite target missing")?, defs)?;
            if !executable_reg(regs.get(&reg_key(
                FunctionKind::Scalar as i32,
                &t.implementation_name,
            ))) {
                return Ok(false);
            }
        }
        Ok(true)
    } else {
        Ok(executable_reg(regs.get(&reg_key(
            d.r#ref.as_ref().ok_or("definition reference missing")?.kind,
            &d.implementation_name,
        ))))
    }
}
fn validate_availability(
    inv: &CapabilityInventory,
    m: &FunctionCatalogManifest,
    defs: &Definitions<'_>,
    regs: &Registrations<'_>,
) -> Result<()> {
    check(
        inv.functions.len() <= defs.len(),
        "availability exceeds complete definitions",
    )?;
    let mut seen = HashSet::new();
    for a in &inv.functions {
        let r = a.r#ref.as_ref().ok_or("availability reference missing")?;
        let id = ref_key(r);
        check(
            seen.insert(id.clone()),
            "duplicate actual function availability",
        )?;
        let d = *defs.get(&id).ok_or("availability lacks exact definition")?;
        check(
            d.r#ref.as_ref() == Some(r) && a.implementation_build_id == m.implementation_build_id,
            "availability detached from exact original definition/build",
        )?;
        check(
            executable(d, regs, defs)?,
            "unavailable function advertised executable",
        )?;
    }
    for (id, d) in defs {
        check(
            executable(d, regs, defs)? == seen.contains(id),
            "complete executable availability differs from actual registry",
        )?;
    }
    Ok(())
}

/// Descriptor-authorized exact original Substrait Type paths. The descriptors
/// are generated from the same validated canonical set; no new SQL-kind table.
struct DescriptorPool<'a> {
    messages: BTreeMap<String, &'a DescriptorProto>,
}
impl<'a> DescriptorPool<'a> {
    fn new(set: &'a FileDescriptorSet) -> Result<Self> {
        let mut messages = BTreeMap::new();
        fn add<'a>(
            out: &mut BTreeMap<String, &'a DescriptorProto>,
            prefix: &str,
            m: &'a DescriptorProto,
            depth: usize,
        ) -> Result<()> {
            check(depth <= 64, "descriptor nesting too deep")?;
            let name = m.name.as_deref().ok_or("descriptor has no exact name")?;
            let path = format!("{prefix}.{name}");
            check(
                out.insert(path.clone(), m).is_none(),
                "duplicate canonical descriptor message",
            )?;
            for n in &m.nested_type {
                add(out, &path, n, depth + 1)?;
            }
            Ok(())
        }
        for file in &set.file {
            let prefix = format!(".{}", file.package.as_deref().unwrap_or(""));
            for message in &file.message_type {
                add(&mut messages, &prefix, message, 0)?
            }
        }
        Ok(Self { messages })
    }
    fn field(&self, message: &str, number: u32) -> Result<&'a FieldDescriptorProto> {
        check(
            number > 0 && number <= i32::MAX as u32,
            "invalid field number",
        )?;
        self.messages
            .get(message)
            .ok_or("descriptor message absent")?
            .field
            .iter()
            .find(|f| f.number == Some(number as i32))
            .ok_or("canonical type path contains unknown field")
    }
    fn leaf_type(
        &self,
        root: &substrait::Type,
        path: &[FunctionTypePathStep],
    ) -> Result<FieldType> {
        bounded(path.len(), 64)?;
        let encoded = root.encode_to_vec();
        let mut current = encoded.as_slice();
        let mut descriptor = ".substrait.Type";
        for (ordinal, step) in path.iter().enumerate() {
            let field = self.field(descriptor, step.field_number)?;
            let field_type =
                FieldType::try_from(field.r#type.ok_or("typed descriptor has no field type")?)
                    .map_err(|_| "descriptor field type unknown")?;
            let repeated = field.label == Some(Label::Repeated as i32);
            check(
                repeated == step.repeated_index.is_some(),
                "canonical type path cardinality differs",
            )?;
            let occurrences = wire_occurrences(current, step.field_number)?;
            if repeated {
                let index = step.repeated_index.unwrap() as usize;
                if ordinal + 1 == path.len() && field_type == FieldType::Int32 {
                    let mut count = 0usize;
                    for (wire, value) in &occurrences {
                        match wire {
                            0 => count = count.checked_add(1).ok_or("packed count overflow")?,
                            2 => {
                                let mut packed = *value;
                                while !packed.is_empty() {
                                    varint(&mut packed)?;
                                    count = count.checked_add(1).ok_or("packed count overflow")?;
                                }
                            }
                            _ => return Err("int32 repeated field has unexpected wire type"),
                        }
                    }
                    check(index < count, "canonical repeated int32 index out of range")?;
                    return Ok(field_type);
                }
                check(
                    index < occurrences.len(),
                    "canonical repeated path index out of range",
                )?;
                if ordinal + 1 == path.len() {
                    return Ok(field_type);
                }
                check(
                    field_type == FieldType::Message && occurrences[index].0 == 2,
                    "type path traverses scalar",
                )?;
                current = occurrences[index].1;
            } else {
                if ordinal + 1 == path.len() {
                    if field_type == FieldType::Message {
                        check(
                            occurrences.len() == 1 && occurrences[0].0 == 2,
                            "canonical type path traverses absent message",
                        )?;
                    }
                    return Ok(field_type);
                }
                check(
                    field_type == FieldType::Message
                        && occurrences.len() == 1
                        && occurrences[0].0 == 2,
                    "canonical type path traverses absent message or scalar",
                )?;
                current = occurrences[0].1;
            }
            descriptor = field
                .type_name
                .as_deref()
                .ok_or("descriptor message field lacks type name")?;
        }
        Err("empty canonical type path")
    }
    fn child_path(&self, path: &FunctionTypeProjectionChildPath) -> Result<()> {
        bounded(path.field_numbers.len(), 64)?;
        let mut descriptor = ".substrait.Type";
        for (ordinal, number) in path.field_numbers.iter().enumerate() {
            let f = self.field(descriptor, *number)?;
            let terminal = ordinal + 1 == path.field_numbers.len();
            check(
                f.r#type == Some(FieldType::Message as i32)
                    && (terminal || f.label != Some(Label::Repeated as i32)),
                "recursive projection path not exact Type child",
            )?;
            descriptor = f
                .type_name
                .as_deref()
                .ok_or("descriptor recursive type name absent")?;
            if terminal {
                check(
                    descriptor == ".substrait.Type",
                    "recursive projection terminal not exact canonical Type",
                )?
            }
        }
        Ok(())
    }
}
fn varint(raw: &mut &[u8]) -> Result<u64> {
    let mut result = 0u64;
    for shift in (0..=63).step_by(7) {
        let Some((&b, more)) = raw.split_first() else {
            return Err("truncated canonical wire field");
        };
        *raw = more;
        if shift == 63 && b > 1 {
            return Err("canonical varint overflow");
        }
        result |= u64::from(b & 127) << shift;
        if b & 128 == 0 {
            return Ok(result);
        }
    }
    Err("canonical varint overflow")
}
fn take<'a>(raw: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (a, b) = raw.split_at_checked(n).ok_or("truncated canonical field")?;
    *raw = b;
    Ok(a)
}
fn wire_occurrences(mut raw: &[u8], field: u32) -> Result<Vec<(u8, &[u8])>> {
    let mut out = Vec::new();
    while !raw.is_empty() {
        let tag = varint(&mut raw)?;
        let number = u32::try_from(tag >> 3).map_err(|_| "field tag overflow")?;
        let wire = (tag & 7) as u8;
        let value = match wire {
            0 => {
                let old = raw;
                varint(&mut raw)?;
                &old[..old.len() - raw.len()]
            }
            1 => take(&mut raw, 8)?,
            2 => {
                let n = usize::try_from(varint(&mut raw)?).map_err(|_| "field length overflow")?;
                take(&mut raw, n)?
            }
            5 => take(&mut raw, 4)?,
            _ => return Err("unexpected wire group in canonical Type"),
        };
        if number == field {
            out.push((wire, value))
        }
    }
    Ok(out)
}
type PathKey = Vec<(u32, Option<u32>)>;
fn path_key(path: &[FunctionTypePathStep]) -> PathKey {
    path.iter()
        .map(|p| (p.field_number, p.repeated_index))
        .collect()
}
fn skeleton(template: &FunctionTypeTemplate) -> Result<&substrait::Type> {
    match template.root.as_ref() {
        Some(function_type_template::Root::Skeleton(v)) => Ok(v),
        _ => Err("original bridge template lacks skeleton"),
    }
}
fn formula(
    formula: &FunctionTypeFormula,
    names: &HashSet<&str>,
    remaining: &mut usize,
    depth: usize,
) -> Result<()> {
    check(
        depth <= 64 && *remaining > 0,
        "bridge formula exceeds original bound",
    )?;
    *remaining -= 1;
    let op = FunctionFormulaOperation::try_from(formula.operation)
        .map_err(|_| "unknown bridge formula operation")?;
    match op {
        FunctionFormulaOperation::Variable => check(
            names.contains(formula.variable_name.as_str())
                && formula.integer_value == 0
                && formula.operands.is_empty(),
            "malformed/unbound bridge variable",
        ),
        FunctionFormulaOperation::Integer => check(
            formula.variable_name.is_empty() && formula.operands.is_empty(),
            "malformed bridge integer",
        ),
        FunctionFormulaOperation::Unspecified => Err("unspecified bridge formula operation"),
        _ => {
            let arity = if op == FunctionFormulaOperation::Negate {
                1
            } else if op == FunctionFormulaOperation::Conditional {
                3
            } else {
                2
            };
            check(
                formula.variable_name.is_empty()
                    && formula.integer_value == 0
                    && formula.operands.len() == arity,
                "bridge formula has wrong original arity",
            )?;
            for v in &formula.operands {
                self_formula(v, names, remaining, depth + 1)?
            }
            Ok(())
        }
    }
}
fn self_formula(
    v: &FunctionTypeFormula,
    names: &HashSet<&str>,
    remaining: &mut usize,
    depth: usize,
) -> Result<()> {
    formula(v, names, remaining, depth)
}
fn validate_projection_template<'a>(
    template: &'a FunctionTypeTemplate,
    names: &HashSet<&str>,
    input: bool,
    pool: &DescriptorPool<'_>,
) -> Result<HashSet<&'a str>> {
    let root = skeleton(template)?;
    check(
        !template.homogeneous_row
            && template.field_name_constraints.is_empty()
            && template.slots.len() <= 256,
        "bridge template not bounded exact skeleton",
    )?;
    let mut bound = HashSet::new();
    let mut paths = HashSet::new();
    for slot in &template.slots {
        check(
            paths.insert(path_key(&slot.path))
                && pool.leaf_type(root, &slot.path)? == FieldType::Int32,
            "bridge substitution not unique exact int32 field",
        )?;
        let f = match slot.replacement.as_ref() {
            Some(function_type_slot::Replacement::Integer(v)) => v,
            _ => return Err("bridge substitution not integer"),
        };
        formula(f, names, &mut 2048, 0)?;
        if input {
            check(
                f.operation == FunctionFormulaOperation::Variable as i32
                    && bound.insert(f.variable_name.as_str()),
                "bridge input variable not exact unique field",
            )?;
        }
    }
    Ok(bound)
}
fn validate_projections(m: &FunctionCatalogManifest, pool: &DescriptorPool<'_>) -> Result<()> {
    bounded(m.physical_type_projections.len(), 256)?;
    for p in &m.physical_type_projections {
        let logical = p
            .logical_type
            .as_ref()
            .ok_or("bridge logical type absent")?;
        let binding = p
            .binding_type
            .as_ref()
            .ok_or("bridge binding type absent")?;
        let physical = p
            .physical_type
            .as_ref()
            .ok_or("bridge physical type absent")?;
        check(
            !blank(&p.native_type_name)
                && !blank(&physical.runtime_tag)
                && physical.children.is_empty(),
            "malformed actual canonical projection",
        )?;
        check(
            skeleton(logical)?.kind.is_some() && skeleton(binding)?.kind.is_some(),
            "canonical bridge type kind absent",
        )?;
        let mut names = HashSet::new();
        for v in &p.variables {
            check(
                !blank(&v.name)
                    && names.insert(v.name.as_str())
                    && v.kind == FunctionVariableKind::Integer as i32
                    && v.formula.is_none()
                    && v.input_integer_constant.is_none()
                    && !v.known_types_only
                    && !v.orderable_types_only
                    && !v.comparable_types_only
                    && v.enum_constraint.is_empty(),
                "bridge parameter not a unique exact input integer",
            )?;
        }
        check(
            validate_projection_template(logical, &names, true, pool)? == names,
            "bridge parameter declaration not bound once",
        )?;
        validate_projection_template(binding, &names, false, pool)?;
        for f in &p.predicates {
            formula(f, &names, &mut 2048, 0)?;
        }
        let mut children = HashSet::new();
        for child in &p.recursive_children {
            check(
                children.insert(child.field_numbers.clone()),
                "repeated recursive child projection",
            )?;
            pool.child_path(child)?;
        }
        for rule in [p.known_type, p.orderable, p.comparable] {
            check(
                matches!(
                    FunctionTypeTraitRule::try_from(rule),
                    Ok(FunctionTypeTraitRule::Always
                        | FunctionTypeTraitRule::Never
                        | FunctionTypeTraitRule::AllChildren)
                ),
                "unknown actual native type trait",
            )?;
        }
        check(
            p.native_integer_parameter_paths.len() <= 256,
            "native integer parameter paths exceed bound",
        )?;
        let mut native_paths = HashSet::new();
        for parameter in &p.native_integer_parameter_paths {
            check(native_paths.insert(path_key(&parameter.path))&&pool.leaf_type(skeleton(binding)?,&parameter.path)?==FieldType::Int32
    &&binding.slots.iter().any(|slot|slot.path==parameter.path&&matches!(&slot.replacement,Some(function_type_slot::Replacement::Integer(f)) if f.operation==FunctionFormulaOperation::Variable as i32)),"native parameter not exact generated integer binding slot")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_local_contract_is_self_consistent() {
        let validator = OriginalInventoryValidator::from_pinned_source().unwrap();
        let (descriptor, binding, selection, refs) = validator.local_identities();
        assert_eq!(
            local_generated::RAW_DESCRIPTOR_SHA256,
            <[u8; 32]>::from(Sha256::digest(include_bytes!(
                "../contracts/canonical-v2.descriptor"
            )))
        );
        assert_ne!(descriptor, [0; 32]);
        assert_eq!(crate::runtime_descriptor_sha256().unwrap(), descriptor);
        assert_ne!(descriptor, local_generated::RAW_DESCRIPTOR_SHA256);
        assert_eq!(binding, local_generated::BINDING_SHA256);
        assert_eq!(selection, local_generated::SELECTION_SHA256);
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0].capability_id, local_generated::OVERLAY_ID);
        assert_eq!(refs[0].semantic_version, local_generated::OVERLAY_VERSION);
        assert_eq!(refs[0].signature_sha256, local_generated::OVERLAY_SIGNATURE);
        assert_eq!(
            refs[1].semantic_version,
            local_generated::HISTORICAL_OVERLAY_VERSION
        );
        assert_eq!(
            refs[1].signature_sha256,
            local_generated::HISTORICAL_OVERLAY_SIGNATURE
        );
    }

    #[test]
    fn rejects_empty_and_malformed_inventory_bytes() {
        let validator = OriginalInventoryValidator::from_pinned_source().unwrap();
        assert_eq!(
            validator.validate(&[]).err(),
            Some("inventory outside original encoded size")
        );
        assert!(validator.validate(&[0x80]).is_err());
        assert!(crate::validate_capability(&[]).is_err());
    }
}
