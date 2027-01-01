// SPDX-License-Identifier: Apache-2.0
//! Reproduce an original Native vector publication from all immutable Worker receipts.
//! A generic Generation candidate, manifest string, or the presence of an output is not a proof.
use super::super::publication::hex;
use crate::source::generation::{
    evidence::{Evidence, Publication},
    Submission,
};
use meta_capability::original_v2::pangrova::protocol::v2::{ArtifactObject, TaskReport};
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

fn field(h: &mut Sha256, s: &str) {
    h.update((s.len() as u32).to_be_bytes());
    h.update(s.as_bytes());
}
pub(super) fn text<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k)?.as_str()
}
fn digest(v: &str) -> bool {
    v.len() == 64
        && v.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(super) fn original(s: &Submission, j: &Value) -> bool {
    let prefix = format!(
        "index-build:tenant-{}:{}:generation:{}:attempt:",
        &hex(&Sha256::digest(s.tenant.as_bytes()))[..32],
        s.artifact,
        s.generation
    );
    let Some(attempt) = s.job.strip_prefix(&prefix) else {
        return false;
    };
    if !digest(attempt) {
        return false;
    }
    let Some(snapshot) = text(j, "sourceSnapshot") else {
        return false;
    };
    s.idempotency
        == format!(
            "{}:snapshot:{}",
            s.job,
            hex(&Sha256::digest(snapshot.as_bytes()))
        )
        && [
            ("tenantId", &s.tenant),
            ("jobId", &s.job),
            ("artifactId", &s.artifact),
            ("artifactType", &s.artifact_type),
            ("stagingGeneration", &s.generation),
            ("executionKind", &s.execution_kind),
            ("idempotencyKey", &s.idempotency),
        ]
        .iter()
        .all(|(k, v)| text(j, k) == Some(v.as_str()))
}
fn header(s: &Submission, j: &Value, h: &mut Sha256) -> Option<()> {
    for v in [&s.tenant, &s.artifact, &s.artifact_type, &s.generation] {
        field(h, v)
    }
    for k in ["sourceId", "sourceSnapshot", "executionKind"] {
        field(h, text(j, k)?)
    }
    field(h, &hex(&s.dependency));
    for k in ["emptyPartitionPolicy", "formatId"] {
        field(h, text(j, k)?)
    }
    for k in ["formatMajor", "formatMinor"] {
        field(h, &j.get(k)?.as_u64()?.to_string())
    }
    field(h, &text(j, "schemaSha256")?.to_ascii_lowercase());
    field(h, text(j, "writerBuildId")?);
    Some(())
}
fn scope_kind(x: i32) -> Option<&'static str> {
    match x {
        1 => Some("SOURCE_OBJECT"),
        2 => Some("WORK_UNIT"),
        3 => Some("GENERATION"),
        _ => None,
    }
}
fn scheme(x: i32) -> Option<&'static str> {
    match x {
        1 => Some("s3"),
        2 => Some("oss"),
        _ => None,
    }
}
pub(super) fn receipt(job: &Value, page: &str, fence: u64, o: &ArtifactObject) -> Option<()> {
    let r = o.exact_revision.as_ref()?;
    let uri = &o.opaque_uri;
    let route = uri.strip_prefix(&format!("{}://", scheme(r.provider)?))?;
    let (bucket, key) = route.split_once('/')?;
    let path = format!(
        "{}/attempt-{}/",
        text(job, "stagingUri")?,
        hex(&Sha256::digest(format!("{page}:{fence}").as_bytes()))
    );
    if bucket.is_empty()
        || key != r.object_key
        || crate::object::require_object_key(key).is_err()
        || !uri.starts_with(&path)
        || uri.len() == path.len()
        || o.object_id.is_empty()
        || o.size_bytes == 0
        || o.size_bytes > 64 * 1024 * 1024
        || o.checksum.as_ref()?.algorithm != 1
        || o.checksum.as_ref()?.digest.len() != 32
        || o.encryption_key_ref != text(job, "encryptionKeyRef")?
        || r.scope_sha256.len() != 32
        || r.scope_sha256.iter().all(|x| *x == 0)
        || r.size_bytes != Some(o.size_bytes)
        || crate::object::require_object_version(&r.version_id).is_err()
        || !match r.provider {
            1 => o.s3_version_id == r.version_id,
            2 => o.s3_version_id.is_empty(),
            _ => false,
        }
    {
        return None;
    }
    Some(())
}
pub(super) fn manifest(
    j: &Value,
    s: &Submission,
    mut members: Vec<ArtifactObject>,
) -> Option<[u8; 32]> {
    let mut h = Sha256::new();
    header(s, j, &mut h)?;
    // Java String.compareTo (UTF-16 code units) is the stored public contract.
    members.sort_by(|a, b| {
        a.source_object_id
            .encode_utf16()
            .cmp(b.source_object_id.encode_utf16())
            .then(a.ordinal.cmp(&b.ordinal))
            .then_with(|| a.object_id.encode_utf16().cmp(b.object_id.encode_utf16()))
    });
    for o in &members {
        for v in [
            &o.source_object_id,
            &o.object_role,
            &o.object_id,
            &o.opaque_uri,
        ] {
            field(&mut h, v)
        }
        field(&mut h, &hex(&o.checksum.as_ref()?.digest));
        field(&mut h, &o.size_bytes.to_string());
        field(&mut h, &o.row_count.to_string());
        field(&mut h, &o.ordinal.to_string());
        field(&mut h, scope_kind(o.scope)?);
        field(&mut h, &o.encryption_key_ref);
    }
    if members.iter().any(|o| !o.s3_version_id.is_empty()) {
        field(&mut h, "artifact-storage-receipts-v1");
        for o in &members {
            field(&mut h, &o.object_id);
            field(&mut h, &o.s3_version_id);
        }
    }
    field(&mut h, "artifact-storage-receipts-v2");
    field(&mut h, &members.len().to_string());
    for o in &members {
        let r = o.exact_revision.as_ref()?;
        field(&mut h, &o.object_id);
        field(&mut h, &scheme(r.provider)?.to_ascii_uppercase());
        field(&mut h, &hex(&r.scope_sha256));
        field(&mut h, &r.object_key);
        field(&mut h, &r.version_id);
        field(&mut h, &o.size_bytes.to_string());
    }
    Some(h.finalize().into())
}
pub fn verify(
    s: &Submission,
    p: &Publication,
    mut select: impl FnMut(u16) -> std::io::Result<Option<Evidence>>,
) -> std::io::Result<bool> {
    let Ok(j) = serde_json::from_slice::<Value>(&s.document) else {
        return Ok(false);
    };
    let pages = s.initial_pages();
    if s.execution_kind != "BUILD"
        || s.artifact_type != "VECTOR_INDEX"
        || !original(s, &j)
        || pages.is_empty()
        || pages.len() != s.pages.len()
    {
        return Ok(false);
    }
    let Some(format) = text(&j, "formatId") else {
        return Ok(false);
    };
    let role = match format {
        "pangrova.diskann.segment" => "DISKANN_GRAPH",
        "pangrova.hnsw.segment" => "HNSW_GRAPH",
        "pangrova.ivfpq.segment" => "IVF_PQ_INDEX",
        _ => return Ok(false),
    };
    let mut transcript = Sha256::new();
    transcript.update(b"PANGROVA-GENERATION-NATIVE-REPORTS-V1\0");
    let mut members = Vec::new();
    let mut sources = BTreeSet::new();
    let mut locations = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut scope = None;
    for (rank, page) in pages.iter().enumerate() {
        let Ok(doc) = serde_json::from_slice::<Value>(&page.document) else {
            return Ok(false);
        };
        let Some(splits) = doc["splits"].as_array() else {
            return Ok(false);
        };
        let Some(expected) = splits.first().and_then(|v| text(v, "dataObjectId")) else {
            return Ok(false);
        };
        if splits.len() != 1
            || page.stage != 0
            || page.partition != rank as u32
            || page.ordinal != rank as u32
            || page.id != format!("{}:map:{rank}", s.job)
            || text(&doc, "jobId") != Some(s.job.as_str())
            || text(&doc, "pageId") != Some(page.id.as_str())
            || text(&doc, "kind") != Some("SOURCE_MAP")
            || !doc["dependencyPageIds"]
                .as_array()
                .is_some_and(|v| v.is_empty())
            || !sources.insert(expected.to_owned())
        {
            return Ok(false);
        }
        let Some(ev) = select(rank as u16)? else {
            return Ok(false);
        };
        let Some((at, bytes)) = ev.completed else {
            return Ok(false);
        };
        let Ok(report) = TaskReport::decode(bytes.as_slice()) else {
            return Ok(false);
        };
        if report.encode_to_vec() != bytes {
            return Ok(false);
        }
        let Some(w) = report.artifact_work else {
            return Ok(false);
        };
        if ev.position as usize != rank
            || at > p.at
            || report.state != 4
            || report.report_origin != 1
            || report.execution_drain_state != 1
            || report.attempt.is_none_or(|a| {
                a.encode_to_vec() != ev.issue.attempt
                    || a.fencing_token != w.fencing_token
                    || a.stage_id != page.stage as i32
                    || a.partition_id != page.partition as i32
            })
            || report.error.is_some()
            || w.error.is_some()
            || w.fencing_token == 0
            || w.page_id != page.id
            || w.staging_generation != s.generation
            || Some(w.source_id.as_str()) != text(&j, "sourceId")
            || Some(w.source_snapshot.as_str()) != text(&j, "sourceSnapshot")
            || w.outputs.len() != 3
        {
            return Ok(false);
        }
        let Some(rows) = w.outputs.first().map(|o| o.row_count) else {
            return Ok(false);
        };
        let mut positions = BTreeSet::new();
        for o in w.outputs {
            let roles = [role, "RAW_VECTORS", "ROW_LOCATORS"];
            if roles.get(o.ordinal as usize) != Some(&o.object_role.as_str())
                || o.row_count != rows
                || o.scope != 1
                || o.source_object_id != expected
                || !positions.insert(o.ordinal)
                || !locations.insert(o.opaque_uri.clone())
                || !ids.insert(o.object_id.clone())
                || receipt(&j, &page.id, w.fencing_token, &o).is_none()
            {
                return Ok(false);
            }
            let Some(r) = o.exact_revision.as_ref() else {
                return Ok(false);
            };
            let actual = (r.provider, r.scope_sha256.clone());
            if scope.as_ref().is_some_and(|v| v != &actual) {
                return Ok(false);
            }
            scope = Some(actual);
            members.push(o);
        }
        transcript.update(Sha256::digest(&bytes));
    }
    Ok(<[u8; 32]>::from(transcript.finalize()) == p.reports
        && manifest(&j, s, members) == Some(p.manifest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        source::generation::{evidence::Issue, Page},
        worker::WorkerEndpoint,
    };
    use meta_capability::original_v2::pangrova::protocol::v2::{
        ArtifactWorkReport, Checksum, ExactObjectRevisionRef, TaskAttemptId,
    };
    use serde_json::json;
    #[test]
    fn original_vector_manifest_matches_java_and_rejects_foreign_receipt_or_partial_graph() {
        let artifact = "10000000-0000-4000-8000-000000000001";
        let job = format!(
            "index-build:tenant-{}:{artifact}:generation:1:attempt:{}",
            &hex(&Sha256::digest(b"tenant"))[..32],
            "0b".repeat(32)
        );
        let page = format!("{job}:map:0");
        let dedup = format!("{job}:snapshot:{}", hex(&Sha256::digest(b"42")));
        let doc = json!({"tenantId":"tenant","jobId":job,"artifactId":artifact,"artifactType":"VECTOR_INDEX","stagingGeneration":"1","sourceId":"lake.db.t","sourceSnapshot":"42","executionKind":"BUILD","idempotencyKey":dedup,"emptyPartitionPolicy":"FORBID","formatId":"pangrova.hnsw.segment","formatMajor":1,"formatMinor":2,"schemaSha256":"02".repeat(32),"writerBuildId":"fixed-worker","encryptionKeyRef":"","stagingUri":"s3://test-bucket/output"});
        let mut s=Submission{tenant:"tenant".into(),principal:"alice".into(),job:job.clone(),artifact:artifact.into(),generation:"1".into(),artifact_type:"VECTOR_INDEX".into(),execution_kind:"BUILD".into(),idempotency:dedup,dependency:[1;32],created:1,memory:4096,permissions:vec![],document:doc.to_string().into_bytes(),dispatch:vec![1],
            pages:vec![Page{id:page.clone(),stage:0,partition:0,ordinal:0,attempts:5,document:json!({"jobId":job,"pageId":page,"kind":"SOURCE_MAP","dependencyPageIds":[],"splits":[{"dataObjectId":"split-A"}]}).to_string().into_bytes()}]};
        let fence = 13;
        let mut outputs = vec![];
        for (n, role) in ["HNSW_GRAPH", "RAW_VECTORS", "ROW_LOCATORS"]
            .into_iter()
            .enumerate()
        {
            let key = format!(
                "output/attempt-{}/object-{n}",
                hex(&Sha256::digest(format!("{page}:{fence}").as_bytes()))
            );
            outputs.push(ArtifactObject {
                object_id: format!("id-{n}"),
                opaque_uri: format!("s3://test-bucket/{key}"),
                size_bytes: 8,
                checksum: Some(Checksum {
                    algorithm: 1,
                    digest: vec![3; 32],
                }),
                object_role: role.into(),
                source_object_id: "split-A".into(),
                row_count: 3,
                ordinal: n as u32,
                scope: 1,
                s3_version_id: format!("v{n}"),
                exact_revision: Some(ExactObjectRevisionRef {
                    provider: 1,
                    scope_sha256: vec![4; 32],
                    object_key: key,
                    version_id: format!("v{n}"),
                    size_bytes: Some(8),
                }),
                ..Default::default()
            });
        }
        let attempt = TaskAttemptId {
            stage_id: 0,
            partition_id: 0,
            fencing_token: fence,
            ..Default::default()
        };
        let report = TaskReport {
            state: 4,
            report_origin: 1,
            execution_drain_state: 1,
            attempt: Some(attempt.clone()),
            artifact_work: Some(ArtifactWorkReport {
                page_id: page.clone(),
                fencing_token: fence,
                staging_generation: "1".into(),
                source_id: "lake.db.t".into(),
                source_snapshot: "42".into(),
                outputs,
                ..Default::default()
            }),
            ..Default::default()
        };
        let at = InstantValue {
            epoch_second: 10,
            nano: 0,
        };
        let check = |s: &Submission, r: TaskReport, wrong: bool| {
            let bytes = r.encode_to_vec();
            let mut h = Sha256::new();
            h.update(b"PANGROVA-GENERATION-NATIVE-REPORTS-V1\0");
            h.update(Sha256::digest(&bytes));
            let expected = "8b54595fd49cec28d0446eca66c54626bc7c4aeb5fcbb59aa9bddea5a7503808";
            let mut manifest = [0; 32];
            for (i, v) in manifest.iter_mut().enumerate() {
                *v = u8::from_str_radix(&expected[i * 2..i * 2 + 2], 16).unwrap()
            }
            if wrong {
                manifest[0] ^= 1;
            }
            let p = Publication {
                manifest,
                reports: h.finalize().into(),
                at,
            };
            verify(s, &p, |n| {
                Ok((n == 0).then(|| Evidence {
                    position: n,
                    acquired: at,
                    issued: at,
                    issue: Issue {
                        worker: WorkerEndpoint {
                            worker_id: "w".into(),
                            host: "worker".into(),
                            http_port: 2443,
                        },
                        attempt: attempt.encode_to_vec(),
                        request_sha256: [1; 32],
                        seal_sha256: [2; 32],
                        deadline_ms: 21_000,
                    },
                    completed: Some((at, bytes.clone())),
                }))
            })
            .unwrap()
        };
        assert!(check(&s, report.clone(), false));
        assert!(!check(&s, report.clone(), true));
        let mut fake = report.clone();
        fake.artifact_work.as_mut().unwrap().outputs[1]
            .exact_revision
            .as_mut()
            .unwrap()
            .version_id = "substituted".into();
        assert!(!check(&s, fake, false));
        let mut missing = report.clone();
        missing.artifact_work.as_mut().unwrap().outputs.pop();
        assert!(!check(&s, missing, false));
        let mut noop = report.clone();
        noop.artifact_work.as_mut().unwrap().outputs[0].scope = 2;
        assert!(!check(&s, noop, false));
        s.pages[0].stage = 1;
        assert!(!check(&s, report, false));
    }
}
