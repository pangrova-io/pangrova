// SPDX-License-Identifier: Apache-2.0
//! Bind a VECTOR_INDEX job to the immutable generated producer and the same physical source.
use crate::source::acl::TableIdentity;
use crate::source::generation::{reader::Request, Hash, Submission};
use crate::source::publication::hex;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

type Roles<'a> = BTreeMap<&'a str, (&'a str, &'a str)>;

fn roles<'a>(document: &'a Value, expected: &Hash) -> Option<Roles<'a>> {
    let set = document.get("dependencySet")?;
    let items = set.get("dependencies")?.as_array()?;
    if !matches!(items.len(), 3 | 10) || set.get("sha256")?.as_str()? != hex(expected) {
        return None;
    }
    let mut out = Roles::new();
    let mut digest = Sha256::new();
    for item in items {
        let kind = item.get("kind")?.as_str()?;
        let id = item.get("id")?.as_str()?;
        let version = item.get("version")?.as_str()?;
        if out.keys().next_back().is_some_and(|last| *last >= kind) {
            return None;
        }
        for field in [kind, id, version] {
            if field.trim().is_empty() {
                return None;
            }
            digest.update((field.len() as u32).to_be_bytes());
            digest.update(field.as_bytes());
        }
        out.insert(kind, (id, version));
    }
    let actual: Hash = digest.finalize().into();
    (&actual == expected).then_some(out)
}

fn digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A composite index must not be reinterpreted as a plain physical index after a source change.
pub fn physical(job: &Submission) -> bool {
    let Ok(doc) = serde_json::from_slice::<Value>(&job.document) else {
        return false;
    };
    let Some(rows) = doc["dependencySet"]["dependencies"].as_array() else {
        return false;
    };
    !rows.is_empty()
        && rows.iter().all(|r| {
            r["kind"]
                .as_str()
                .is_some_and(|kind| !kind.starts_with("GENERATED_VECTOR_"))
        })
}

pub fn projection(read: &super::Request, declaration: Hash) -> Request {
    let t = &read.table;
    Request {
        owner: read.owner.clone(),
        acceptance: read.acceptance,
        subject: read.subject.clone(),
        authorization_revision: read.authorization,
        table: TableIdentity {
            tenant: t.tenant.clone(),
            catalog: t.catalog.clone(),
            schema: t.schema.clone(),
            table: t.table.clone(),
        },
        incarnation: t.catalog_incarnation.clone(),
        catalog_revision: read.catalog_revision,
        uuid: t.table_uuid,
        snapshot: read.snapshot.snapshot_id,
        declaration,
        target: read.column.clone(),
    }
}

fn hash(text: &str) -> Option<Hash> {
    if !digest(text) {
        return None;
    }
    let mut value = [0; 32];
    for (i, byte) in value.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    (value != [0; 32]).then_some(value)
}

/// Recovery must use the frozen dependency set, since a newer table head can coexist with the read.
pub fn retained(read: &super::Request, job: &Submission) -> Option<(Request, Hash)> {
    let doc = serde_json::from_slice::<Value>(&job.document).ok()?;
    let deps = roles(&doc, &job.dependency)?;
    let t = &read.table;
    let source = format!("{}.{}.{}", t.catalog, t.schema, t.table);
    let (name, declaration) = *deps.get("GENERATED_VECTOR_DECLARATION")?;
    let (id, manifest) = *deps.get("GENERATED_VECTOR_MANIFEST")?;
    if deps.len() != 10
        || name != source
        || deps.get("GENERATED_VECTOR_ARTIFACT")?.0 != id
        || deps.get("GENERATED_VECTOR_TARGET") != Some(&(source.as_str(), read.column.as_str()))
    {
        return None;
    }
    Some((projection(read, hash(declaration)?), hash(manifest)?))
}

/// Both original documents are already authenticated by their immutable submission digests.
pub fn matches(
    index: &Submission,
    producer: &Submission,
    request: &Request,
    manifest: &Hash,
    signatures: &[Hash],
) -> bool {
    let Ok(left) = serde_json::from_slice::<Value>(&index.document) else {
        return false;
    };
    let Ok(right) = serde_json::from_slice::<Value>(&producer.document) else {
        return false;
    };
    let table = &request.table;
    let source = format!("{}.{}.{}", table.catalog, table.schema, table.table);
    let snapshot = request.snapshot.to_string();
    if producer.artifact_type != "GENERATED_COLUMN_VALUES"
        || producer.execution_kind != "BUILD"
        || index.artifact_type != "VECTOR_INDEX"
        || producer.tenant != table.tenant
        || index.tenant != table.tenant
        || !digest(&producer.generation)
        || [&left, &right]
            .iter()
            .any(|j| j["sourceId"] != source || j["sourceSnapshot"] != snapshot)
    {
        return false;
    }
    let Some(mut index_roles) = roles(&left, &index.dependency) else {
        return false;
    };
    let Some(input) = roles(&right, &producer.dependency) else {
        return false;
    };
    let source = source.as_str();
    let id = producer.artifact.as_str();
    let scope = |role: (&str, &str)| role.0 == source && digest(role.1);
    input.len() == 3
        && input.get("SOURCE_SNAPSHOT") == Some(&(source, snapshot.as_str()))
        && input.get("SOURCE_SELECTION").is_some_and(|v| v.0 == source)
        && input.get("SOURCE_OWNER").copied().is_some_and(scope)
        && index_roles.remove("GENERATED_VECTOR_TARGET") == Some((source, request.target.as_str()))
        && index_roles.remove("GENERATED_VECTOR_ARTIFACT")
            == Some((id, producer.generation.as_str()))
        && index_roles.remove("GENERATED_VECTOR_MANIFEST") == Some((id, hex(manifest).as_str()))
        && index_roles.remove("GENERATED_VECTOR_DECLARATION")
            == Some((source, hex(&request.declaration).as_str()))
        && index_roles
            .remove("GENERATED_VECTOR_SCHEMA")
            .is_some_and(scope)
        && index_roles
            .remove("GENERATED_VECTOR_MODEL_ARTIFACT")
            .is_some_and(|v| v.0 == id && digest(v.1))
        && index_roles
            .remove("GENERATED_VECTOR_MODEL_SIGNATURE")
            .is_some_and(|v| v.0 == id && signatures.iter().any(|s| hex(s) == v.1))
        && index_roles == input
}
