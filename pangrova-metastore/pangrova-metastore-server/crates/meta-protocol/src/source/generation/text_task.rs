// SPDX-License-Identifier: Apache-2.0
//! A MATCH task consumes the original map pair and exactly one separately completed
//! global corpus. An intermediate shard, including one from the same job, grants nothing.
use super::ann_task::Task;
use meta_capability::original_v2::pangrova::protocol::v2::{
    ArtifactObject, ArtifactWorkReport, TaskReport,
};
use meta_common::digest::sha256;
use prost::Message;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Corpus {
    pub column: String,
    pub rank: u16,
    pub object: [u8; 32],
}
impl Corpus {
    pub fn valid(&self, rank: u16) -> bool {
        super::native_reader::text::identifier(&self.column)
            && rank < self.rank
            && self.rank < 4096
            && self.object != [0; 32]
    }
}
fn original(
    raw: &[u8],
    job: &str,
    table: &str,
    snapshot: u64,
    generation: u32,
) -> Option<ArtifactWorkReport> {
    let r = TaskReport::decode(raw).ok()?;
    if r.encode_to_vec() != raw
        || r.state != 4
        || r.report_origin != 1
        || r.execution_drain_state != 1
        || r.error.is_some()
    {
        return None;
    }
    let w = r.artifact_work?;
    (w.job_id == job
        && w.source_id == table
        && w.source_snapshot == snapshot.to_string()
        && w.staging_generation == generation.to_string()
        && w.error.is_none())
    .then_some(w)
}
fn real(o: &ArtifactObject) -> bool {
    !o.object_id.is_empty()
        && !o.opaque_uri.is_empty()
        && o.exact_revision.is_some()
        && o.size_bytes > 0
        && o.checksum
            .as_ref()
            .is_some_and(|v| v.algorithm == 1 && v.digest.len() == 32)
}
pub fn matches(
    a: &Task,
    map: &[u8],
    last: &[u8],
    job: &str,
    table: &str,
    snapshot: u64,
    map_page: &str,
    final_page: &str,
) -> bool {
    let Some(c) = &a.text else { return false };
    if !a.valid() || !c.valid(a.rank) {
        return false;
    }
    let Some(m) = original(map, job, table, snapshot, a.generation) else {
        return false;
    };
    let Some(f) = original(last, job, table, snapshot, a.generation) else {
        return false;
    };
    if m.page_id != map_page
        || f.page_id != final_page
        || m.page_id == f.page_id
        || m.outputs.len() != 3
        || f.outputs.len() != 1
    {
        return false;
    }
    let mut rows = m.outputs;
    rows.sort_by_key(|o| o.ordinal);
    if !rows.iter().all(real)
        || rows[0].scope != 1
        || rows[0].ordinal != 0
        || rows[0].object_role != "BM25_POSTINGS"
        || sha256(rows[0].source_object_id.as_bytes()) != a.source
        || rows[1].scope != 1
        || rows[1].ordinal != 1
        || rows[1].object_role != "ROW_LOCATORS"
        || rows[1].source_object_id != rows[0].source_object_id
        || rows[0].row_count != rows[1].row_count
        || rows[2].scope != 2
        || rows[2].ordinal != 2
        || rows[2].object_role != "BM25_STATS_SHARD"
        || rows[2].source_object_id != map_page
        || rows[2].row_count != rows[0].row_count
    {
        return false;
    }
    let o = &f.outputs[0];
    if !real(o)
        || o.scope != 3
        || o.object_role != "BM25_CORPUS_STATS"
        || o.ordinal != 0
        || o.row_count < rows[0].row_count
        || o.source_object_id != a.generation.to_string()
    {
        return false;
    }
    let mut out = b"PANGROVA-TEXT-SOURCE-OUTPUTS-V1\0".to_vec();
    for item in &rows[..2] {
        let b = item.encode_to_vec();
        out.extend((b.len() as u32).to_be_bytes());
        out.extend(b);
    }
    sha256(&out) == a.outputs && sha256(&o.encode_to_vec()) == c.object
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_capability::original_v2::pangrova::protocol::v2::{Checksum, ExactObjectRevisionRef};
    fn object(role: &str, source: &str, ordinal: u32, scope: i32) -> ArtifactObject {
        ArtifactObject {
            object_id: role.into(),
            opaque_uri: format!("s3://actual/{role}"),
            size_bytes: 8,
            checksum: Some(Checksum {
                algorithm: 1,
                digest: vec![8; 32],
            }),
            object_role: role.into(),
            source_object_id: source.into(),
            row_count: 5,
            ordinal,
            scope,
            s3_version_id: "object-v1".into(),
            exact_revision: Some(ExactObjectRevisionRef {
                provider: 1,
                scope_sha256: vec![7; 32],
                object_key: role.into(),
                version_id: "object-v1".into(),
                size_bytes: Some(8),
            }),
            ..Default::default()
        }
    }
    fn bytes(job: &str, page: &str, objects: Vec<ArtifactObject>) -> Vec<u8> {
        TaskReport {
            state: 4,
            report_origin: 1,
            execution_drain_state: 1,
            artifact_work: Some(ArtifactWorkReport {
                job_id: job.into(),
                page_id: page.into(),
                source_id: "c.s.t".into(),
                source_snapshot: "31".into(),
                staging_generation: "3".into(),
                outputs: objects,
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec()
    }
    #[test]
    fn bound_text_reader_requires_both_its_original_source_pair_and_its_true_final_corpus() {
        let rows = vec![
            object("BM25_POSTINGS", "source", 0, 1),
            object("ROW_LOCATORS", "source", 1, 1),
            object("BM25_STATS_SHARD", "map", 2, 2),
        ];
        let corpus = object("BM25_CORPUS_STATS", "3", 0, 3);
        let mut buf = b"PANGROVA-TEXT-SOURCE-OUTPUTS-V1\0".to_vec();
        for o in &rows[..2] {
            let b = o.encode_to_vec();
            buf.extend((b.len() as u32).to_be_bytes());
            buf.extend(b);
        }
        let a = Task {
            index: [7; 16],
            generation: 3,
            plan: [2; 32],
            split: [3; 32],
            source: sha256(b"source"),
            outputs: sha256(&buf),
            manifest: [5; 32],
            query: [6; 32],
            hold: [7; 32],
            rank: 0,
            text: Some(Corpus {
                rank: 2,
                column: "content".into(),
                object: sha256(&corpus.encode_to_vec()),
            }),
        };
        let check = |a: &Task, m: Vec<u8>, c: Vec<u8>| {
            matches(a, &m, &c, "job", "c.s.t", 31, "map", "final")
        };
        let map = bytes("job", "map", rows.clone());
        let fin = bytes("job", "final", vec![corpus.clone()]);
        assert!(check(&a, map.clone(), fin.clone()));
        assert!(!a.matches_original(&map, "c.s.t", 31));
        for mode in 0..7 {
            let mut r = rows.clone();
            let mut f = corpus.clone();
            let mut t = a.clone();
            match mode {
                0 => {
                    r.swap(0, 1);
                    r[1].ordinal = 1;
                }
                1 => r[0].source_object_id = "other".into(),
                2 => f.exact_revision.as_mut().unwrap().version_id = "replacement".into(),
                3 => f = rows[2].clone(),
                4 => f.source_object_id = "2".into(),
                5 => t.text.as_mut().unwrap().rank = 0,
                _ => t.text = None,
            }
            assert!(
                !check(&t, bytes("job", "map", r), bytes("job", "final", vec![f])),
                "{mode}"
            );
        }
        assert!(!check(&a, bytes("other", "map", rows), fin));
        assert!(!check(&a, map, bytes("job", "not-final", vec![corpus])));
    }
}
