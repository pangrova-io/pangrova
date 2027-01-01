// SPDX-License-Identifier: Apache-2.0
//! Exact graph emitted by the original BM25 index DDL. This model grants no lease and creates no output.
use super::vector::{original, receipt, text};
use crate::source::generation::{evidence::Evidence, Page, Submission};
use meta_capability::original_v2::pangrova::protocol::v2::{ArtifactObject, TaskReport};
use prost::Message;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FrozenPage {
    job_id: String,
    page_id: String,
    stage_id: u32,
    partition_id: u32,
    page_ordinal: u32,
    kind: String,
    splits: Vec<FrozenSplit>,
    dependency_page_ids: Vec<String>,
    max_attempts: u32,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FrozenSplit {
    data_object_id: String,
    canonical_split_base64: String,
    split_sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    Map(String),
    Reduce(Vec<u16>),
    Finalize(Vec<u16>),
}
/// Canonical digest of the complete original typed Worker output, including provider, scope,
/// object ID, generation role, version, bytes and checksum. It is not a physical authority.
pub fn object_commitment(o:&ArtifactObject)->[u8;32]{
    use sha2::{Digest,Sha256};
    Sha256::digest(o.encode_to_vec()).into()
}
pub struct Graph<'a> {
    pub pages: Vec<&'a Page>,
    pub kinds: Vec<Kind>,
    job: Value,
}
/// A global BM25 replacement must account for every signed physical Data object exactly once.
/// The old publication, a matching count, or a nonempty source-map is not a current corpus.
mod input;
pub use input::owns_complete_input;

impl<'a> Graph<'a> {
    pub fn parse(s: &'a Submission) -> Option<Self> {
        if s.artifact_type != "TEXT_INDEX"
            || s.execution_kind != "BUILD"
            || s.pages.len() < 2
            || s.pages.len() > 4096
        {
            return None;
        }
        let j = serde_json::from_slice(&s.document).ok()?;
        if !original(s, &j) || text(&j, "formatId") != Some("pangrova.bm25.segment") {
            return None;
        }
        let mut pages = s.pages.iter().collect::<Vec<_>>();
        pages.sort_by_key(|p| p.ordinal);
        let sources = pages.iter().take_while(|p| p.stage == 0).count();
        if sources == 0 || sources >= pages.len() {
            return None;
        }
        let mut kinds = Vec::new();
        let mut ids = BTreeSet::new();
        for (n, p) in pages.iter().take(sources).enumerate() {
            let d = Self::check(s, p, 0, n, n, &format!("{}:map:{n}", s.job), "SOURCE_MAP")?;
            if d.splits.len() != 1 || !d.dependency_page_ids.is_empty() {
                return None;
            }
            let sp = d.splits.into_iter().next()?;
            if sp.data_object_id.trim().is_empty()
                || sp.canonical_split_base64.is_empty()
                || sp.split_sha256.len() != 64
                || !ids.insert(sp.data_object_id.clone())
            {
                return None;
            }
            kinds.push(Kind::Map(sp.data_object_id));
        }
        let mut stage = 1;
        let mut level = (0..sources as u16).collect::<Vec<_>>();
        while level.len() > 64 {
            let mut next = vec![];
            for (part, children) in level.chunks(64).enumerate() {
                let n = kinds.len();
                let p = pages.get(n)?;
                let d = Self::check(
                    s,
                    p,
                    stage,
                    part,
                    n,
                    &format!("{}:reduce:{stage}:{part}", s.job),
                    "DEPENDENCY_REDUCE",
                )?;
                if !d.splits.is_empty()
                    || d.dependency_page_ids
                        .iter()
                        .map(String::as_str)
                        .ne(children.iter().map(|i| pages[*i as usize].id.as_str()))
                {
                    return None;
                }
                kinds.push(Kind::Reduce(children.to_vec()));
                next.push(n as u16);
            }
            level = next;
            stage += 1;
        }
        let n = kinds.len();
        if pages.len() != n + 1 {
            return None;
        }
        let d = Self::check(
            s,
            pages[n],
            stage,
            0,
            n,
            &format!("{}:finalize", s.job),
            "GENERATION_FINALIZE",
        )?;
        if !d.splits.is_empty()
            || d.dependency_page_ids
                .iter()
                .map(String::as_str)
                .ne(level.iter().map(|i| pages[*i as usize].id.as_str()))
        {
            return None;
        }
        kinds.push(Kind::Finalize(level));
        Some(Self {
            pages,
            kinds,
            job: j,
        })
    }
    fn check(
        s: &Submission,
        p: &Page,
        stage: usize,
        part: usize,
        n: usize,
        id: &str,
        kind: &str,
    ) -> Option<FrozenPage> {
        let d: FrozenPage = serde_json::from_slice(&p.document).ok()?;
        (p.id == id
            && d.job_id == s.job
            && d.page_id == p.id
            && d.kind == kind
            && p.stage == stage as u32
            && p.partition == part as u32
            && p.ordinal == n as u32
            && d.stage_id == p.stage
            && d.partition_id == p.partition
            && d.page_ordinal == p.ordinal
            && p.attempts == d.max_attempts
            && p.attempts > 0)
            .then_some(d)
    }
    pub fn dependencies(&self, n: u16) -> Option<&[u16]> {
        Some(match self.kinds.get(n as usize)? {
            Kind::Map(_) => &[],
            Kind::Reduce(v) | Kind::Finalize(v) => v.as_slice(),
        })
    }
    /// Check a genuinely committed Native report before exposing any dependency
    /// object. The caller must also select its exact issuance and lease under the same Meta cut.
    pub fn outputs(&self, s: &Submission, n: u16, v: &Evidence) -> Option<Vec<ArtifactObject>> {
        let p = self.pages.get(n as usize)?;
        let bytes = &v.completed.as_ref()?.1;
        let r = TaskReport::decode(bytes.as_slice()).ok()?;
        let a = r.attempt.as_ref()?;
        let w = r.artifact_work.as_ref()?;
        if n != v.position
            || r.encode_to_vec() != *bytes
            || r.state != 4
            || r.report_origin != 1
            || r.execution_drain_state != 1
            || r.error.is_some()
            || w.error.is_some()
            || a.encode_to_vec() != v.issue.attempt
            || a.fencing_token == 0
            || a.fencing_token != w.fencing_token
            || a.stage_id != p.stage as i32
            || a.partition_id != p.partition as i32
            || w.page_id != p.id
            || w.staging_generation != s.generation
            || Some(w.source_id.as_str()) != text(&self.job, "sourceId")
            || Some(w.source_snapshot.as_str()) != text(&self.job, "sourceSnapshot")
        {
            return None;
        }
        let kind = &self.kinds[n as usize];
        let mut seen = BTreeSet::new();
        let rows = w.outputs.first()?.row_count;
        for o in &w.outputs {
            if !seen.insert(o.ordinal) || o.row_count != rows {
                return None;
            }
            let (role, scope, source) = match (kind, o.ordinal) {
                (Kind::Map(source), 0) => ("BM25_POSTINGS", 1, source.as_str()),
                (Kind::Map(source), 1) => ("ROW_LOCATORS", 1, source.as_str()),
                (Kind::Map(_), 2) | (Kind::Reduce(_), 0) => ("BM25_STATS_SHARD", 2, p.id.as_str()),
                (Kind::Finalize(_), 0) => ("BM25_CORPUS_STATS", 3, s.generation.as_str()),
                _ => return None,
            };
            if o.object_role != role || o.scope != scope || o.source_object_id != source {
                return None;
            }
            receipt(&self.job, &p.id, w.fencing_token, o)?;
        }
        if w.outputs.len() != if matches!(kind, Kind::Map(_)) { 3 } else { 1 } {
            return None;
        }
        Some(w.outputs.clone())
    }
}

/// Check the complete original source maps, bounded reductions and exactly one
/// final corpus. The manifest excludes intermediate objects, but the independent
/// Worker receipt transcript and all dependency checks include them.
pub fn verify(
    s: &Submission,
    p: &crate::source::generation::evidence::Publication,
    mut select: impl FnMut(u16) -> std::io::Result<Option<Evidence>>,
) -> std::io::Result<bool> {
    use sha2::{Digest, Sha256};
    let Some(graph) = Graph::parse(s) else {
        return Ok(false);
    };
    let mut transcript = Sha256::new();
    transcript.update(b"PANGROVA-GENERATION-NATIVE-REPORTS-V1\0");
    let mut members = vec![];
    let mut ids = BTreeSet::new();
    let mut uris = BTreeSet::new();
    let mut rows: Vec<u64> = vec![];
    let mut scope = None;
    for n in 0..graph.pages.len() {
        let Some(v) = select(n as u16)? else {
            return Ok(false);
        };
        let Some((at, bytes)) = &v.completed else {
            return Ok(false);
        };
        if *at > p.at {
            return Ok(false);
        }
        let Some(objects) = graph.outputs(s, n as u16, &v) else {
            return Ok(false);
        };
        let count = objects[0].row_count;
        if let Kind::Finalize(parents) | Kind::Reduce(parents) = &graph.kinds[n] {
            if parents
                .iter()
                .try_fold(0u64, |a, k| a.checked_add(*rows.get(*k as usize)?))
                != Some(count)
            {
                return Ok(false);
            }
        }
        rows.push(count);
        for o in objects {
            let Some(r) = &o.exact_revision else {
                return Ok(false);
            };
            let key = (r.provider, r.scope_sha256.clone());
            if scope.as_ref().is_some_and(|g| g != &key)
                || !ids.insert(o.object_id.clone())
                || !uris.insert(o.opaque_uri.clone())
            {
                return Ok(false);
            }
            scope = Some(key);
            if o.scope != 2 {
                members.push(o);
            }
        }
        transcript.update(Sha256::digest(bytes));
    }
    Ok(<[u8; 32]>::from(transcript.finalize()) == p.reports
        && super::vector::manifest(&graph.job, s, members) == Some(p.manifest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        source::generation::evidence::{Issue, Publication},
        worker::WorkerEndpoint,
    };
    use meta_capability::original_v2::pangrova::protocol::v2::{
        ArtifactWorkReport, Checksum, ExactObjectRevisionRef, TaskAttemptId,
    };
    use serde_json::json;
    use sha2::{Digest, Sha256};
    fn hex(v: &[u8]) -> String {
        v.iter().map(|b| format!("{b:02x}")).collect()
    }
    pub(super) fn make() -> (Submission, Vec<Evidence>, Publication) {
        let id = "10000000-0000-4000-8000-000000000002";
        let job = format!(
            "index-build:tenant-{}:{id}:generation:2:attempt:{}",
            &hex(&Sha256::digest(b"tenant"))[..32],
            "0b".repeat(32)
        );
        let dedup = format!("{job}:snapshot:{}", hex(&Sha256::digest(b"52")));
        let doc = json!({"tenantId":"tenant","jobId":job,"artifactId":id,"artifactType":"TEXT_INDEX","stagingGeneration":"2","sourceId":"lake.db.docs","sourceSnapshot":"52","executionKind":"BUILD","idempotencyKey":dedup,"emptyPartitionPolicy":"FORBID","formatId":"pangrova.bm25.segment","formatMajor":1,"formatMinor":2,"schemaSha256":"02".repeat(32),"writerBuildId":"worker","encryptionKeyRef":"","stagingUri":"s3://fixture/output"});
        let mut s = Submission {
            tenant: "tenant".into(),
            principal: "user".into(),
            job: job.clone(),
            artifact: id.into(),
            generation: "2".into(),
            artifact_type: "TEXT_INDEX".into(),
            execution_kind: "BUILD".into(),
            idempotency: dedup,
            dependency: [2; 32],
            created: 10,
            memory: 100,
            permissions: vec![],
            document: doc.to_string().into_bytes(),
            dispatch: vec![1],
            pages: vec![],
        };
        let now = InstantValue {
            epoch_second: 20,
            nano: 0,
        };
        let mut reports = vec![];
        let mut members = vec![];
        let mut transcript = Sha256::new();
        transcript.update(b"PANGROVA-GENERATION-NATIVE-REPORTS-V1\0");
        for rank in 0..3 {
            let final_page = rank == 2;
            let name = if final_page {
                format!("{job}:finalize")
            } else {
                format!("{job}:map:{rank}")
            };
            let part = if final_page { 0 } else { rank };
            let stage = u32::from(final_page);
            let source = format!("split-{rank}");
            let deps = if final_page {
                vec![format!("{job}:map:0"), format!("{job}:map:1")]
            } else {
                vec![]
            };
            let splits = if final_page {
                vec![]
            } else {
                vec![
                    json!({"dataObjectId":source,"canonicalSplitBase64":"YQ==","splitSha256":hex(&Sha256::digest(b"a"))}),
                ]
            };
            s.pages.push(Page{id:name.clone(),stage,partition:part,ordinal:rank,attempts:5,document:json!({"jobId":job,"pageId":name,"stageId":stage,"partitionId":part,"pageOrdinal":rank,"maxAttempts":5,"kind":if final_page{"GENERATION_FINALIZE"}else{"SOURCE_MAP"},"splits":splits,"dependencyPageIds":deps}).to_string().into_bytes()});
            let fence = 17 + u64::from(rank);
            let mut out = vec![];
            for (n, role) in (if final_page {
                vec!["BM25_CORPUS_STATS"]
            } else {
                vec!["BM25_POSTINGS", "ROW_LOCATORS", "BM25_STATS_SHARD"]
            })
            .into_iter()
            .enumerate()
            {
                let scope = if final_page {
                    3
                } else if n == 2 {
                    2
                } else {
                    1
                };
                let key = format!(
                    "output/attempt-{}/o{n}",
                    hex(&Sha256::digest(format!("{name}:{fence}").as_bytes()))
                );
                let o = ArtifactObject {
                    object_id: format!("o-{rank}-{n}"),
                    opaque_uri: format!("s3://fixture/{key}"),
                    size_bytes: 7,
                    checksum: Some(Checksum {
                        algorithm: 1,
                        digest: vec![9; 32],
                    }),
                    object_role: role.into(),
                    source_object_id: if final_page {
                        "2".into()
                    } else if n == 2 {
                        name.clone()
                    } else {
                        source.clone()
                    },
                    row_count: if final_page { 5 } else { u64::from(rank + 2) },
                    ordinal: n as u32,
                    scope,
                    s3_version_id: "orig".into(),
                    exact_revision: Some(ExactObjectRevisionRef {
                        provider: 1,
                        scope_sha256: vec![3; 32],
                        object_key: key,
                        version_id: "orig".into(),
                        size_bytes: Some(7),
                    }),
                    ..Default::default()
                };
                if scope != 2 {
                    members.push(o.clone())
                }
                out.push(o);
            }
            let attempt = TaskAttemptId {
                stage_id: stage as i32,
                partition_id: part as i32,
                fencing_token: fence,
                ..Default::default()
            };
            let raw = TaskReport {
                attempt: Some(attempt.clone()),
                state: 4,
                report_origin: 1,
                execution_drain_state: 1,
                artifact_work: Some(ArtifactWorkReport {
                    page_id: name,
                    fencing_token: fence,
                    source_id: "lake.db.docs".into(),
                    source_snapshot: "52".into(),
                    staging_generation: "2".into(),
                    outputs: out,
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec();
            transcript.update(Sha256::digest(&raw));
            reports.push(Evidence {
                position: rank as u16,
                acquired: now,
                issued: now,
                issue: Issue {
                    worker: WorkerEndpoint {
                        worker_id: "w".into(),
                        host: "work".into(),
                        http_port: 4443,
                    },
                    attempt: attempt.encode_to_vec(),
                    request_sha256: [1; 32],
                    seal_sha256: [2; 32],
                    deadline_ms: 11_000,
                },
                completed: Some((now, raw)),
            });
        }
        let p = Publication {
            manifest: super::super::vector::manifest(&doc, &s, members).unwrap(),
            reports: transcript.finalize().into(),
            at: now,
        };
        (s, reports, p)
    }
    #[test]
    fn only_a_complete_original_graph_can_publish_its_global_corpus() {
        let (mut s, mut e, p) = make();
        let inspect = |s: &Submission, e: &[Evidence]| {
            verify(s, &p, |n| Ok(e.get(n as usize).cloned())).unwrap()
        };
        assert!(inspect(&s, &e));
        assert!(!inspect(&s, &e[..2]));
        let orig = e[2].clone();
        let mut wrong = TaskReport::decode(e[2].completed.as_ref().unwrap().1.as_slice()).unwrap();
        wrong.artifact_work.as_mut().unwrap().outputs[0].row_count = 4;
        e[2].completed.as_mut().unwrap().1 = wrong.encode_to_vec();
        assert!(!inspect(&s, &e));
        e[2] = orig;
        let mut doc: Value = serde_json::from_slice(&s.pages[2].document).unwrap();
        doc["dependencyPageIds"] = json!([s.pages[1].id, s.pages[1].id]);
        s.pages[2].document = doc.to_string().into_bytes();
        assert!(Graph::parse(&s).is_none());
        assert!(!inspect(&s, &e));
    }
}
