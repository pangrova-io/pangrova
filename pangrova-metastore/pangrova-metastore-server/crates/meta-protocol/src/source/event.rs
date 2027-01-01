// SPDX-License-Identifier: Apache-2.0
//! The native event store has a prepared manifest and a transaction, never a blob extent pack.
use crate::{
    command::{canonical_uuid, framed, read_frame, text},
    index::Hash,
    object::{ImmutableObjectRef, ObjectProvider},
    source::publication::{hex, SourceIdentity},
    storage::{CodecError, Cursor},
};

pub mod dispatch;
pub mod merge;
pub mod publication;
pub mod posting;
pub mod slot;
const MAX_METADATA_BYTES: u64 = 8 * 1024 * 1024;
const MAX_DATA_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Head {
    pub source: SourceIdentity,
    pub store_incarnation: String,
    pub membership: Hash,
    pub schema: Hash,
    pub manifest: ImmutableObjectRef,
    pub transaction: ImmutableObjectRef,
    pub rows: u64,
    pub data: Option<ImmutableObjectRef>,
}

impl Head {
    pub fn version(&self) -> u64 {
        if self.data.is_some() {
            3
        } else {
            2
        }
    }

    fn relative<'a>(
        &self,
        object: &'a ImmutableObjectRef,
        prefix: &str,
    ) -> Result<&'a str, CodecError> {
        let start = self.source.source_object_key(prefix)?;
        let leaf = object
            .object_key
            .strip_prefix(&start)
            .and_then(|v| v.strip_prefix('/'))
            .ok_or(CodecError::Inconsistent)?;
        if leaf.is_empty()
            || leaf.contains('/')
            || self.source.source_object_key(&format!("{prefix}/{leaf}"))? != object.object_key
            || object.provider != self.source.provider()
            || object.scope_sha256 != self.source.exact_storage_scope_sha256
            || object.content_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(leaf)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        text(&self.store_incarnation)?;
        if self.store_incarnation.len() > 1024
            || self.store_incarnation.contains('\0')
            || self.membership == [0; 32]
            || self.schema == [0; 32]
            || self.rows > i64::MAX as u64
            || self.data.is_some() != (self.rows != 0)
            || self.relative(&self.manifest, "_pangrova/prepared")?
                != format!("{}.manifest", hex(&self.membership))
            || !self
                .relative(&self.transaction, "_transactions")?
                .strip_prefix(&format!("{}-", self.version() - 1))
                .and_then(|suffix| suffix.strip_suffix(".txn"))
                .is_some_and(canonical_uuid)
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, self.store_incarnation.as_bytes())?;
        p.extend(self.membership);
        p.extend(self.schema);
        self.manifest.append(p, MAX_METADATA_BYTES)?;
        self.transaction
            .append(p, MAX_METADATA_BYTES - self.manifest.size_bytes as u64)?;
        p.extend(self.rows.to_be_bytes());
        if let Some(data) = &self.data {
            if self.source.provider() != ObjectProvider::S3
                || !self
                    .relative(data, "data")?
                    .strip_suffix(".lance")
                    .is_some_and(|stem| !stem.is_empty())
            {
                return Err(CodecError::Inconsistent);
            }
            data.append(p, MAX_DATA_BYTES)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let store_incarnation =
            String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?;
        let membership = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let schema = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let manifest = ImmutableObjectRef::read(r, MAX_METADATA_BYTES)?;
        let transaction =
            ImmutableObjectRef::read(r, MAX_METADATA_BYTES - manifest.size_bytes as u64)?;
        let rows = r.u64()?;
        let data = (rows > 0)
            .then(|| ImmutableObjectRef::read(r, MAX_DATA_BYTES))
            .transpose()?;
        let head = Self {
            source,
            store_incarnation,
            membership,
            schema,
            manifest,
            transaction,
            rows,
            data,
        };
        head.append(&mut Vec::new())?;
        Ok(head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{
        acl::TableIdentity,
        publication::{source_head_key, SourceCell},
    };

    pub(super) fn head(merged: bool) -> Head {
        let source = SourceIdentity {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "sales".into(),
                table: "items".into(),
            },
            table_id: "stable".into(),
            generation: 7,
            deployment_incarnation: "deploy".into(),
            deployment_revision: 3,
            dataset_uri: "s3://lake/tables/items".into(),
            exact_storage_scope_sha256: [3; 32],
        };
        let object = |path: &str| ImmutableObjectRef {
            object_key: source.source_object_key(path).unwrap(),
            provider: ObjectProvider::S3,
            version_id: "version_1".into(),
            scope_sha256: source.exact_storage_scope_sha256,
            content_sha256: [7; 32],
            size_bytes: 64,
        };
        let membership = [2; 32];
        let manifest = object(&format!("_pangrova/prepared/{}.manifest", hex(&membership)));
        let transaction = object(&format!(
            "_transactions/{}-12345678-1234-5678-9abc-def123456789.txn",
            if merged { 2 } else { 1 }
        ));
        let data = merged.then(|| object("data/part.lance"));
        Head {
            source,
            store_incarnation: "generation-1".into(),
            membership,
            schema: [9; 32],
            manifest,
            transaction,
            rows: if merged { 7 } else { 0 },
            data,
        }
    }

    #[test]
    fn event_heads_occupy_the_same_native_name_and_preserve_original_versions() {
        let key = source_head_key(4, &head(false).source).unwrap();
        for merged in [false, true] {
            let h = head(merged);
            assert_eq!(h.version(), if merged { 3 } else { 2 });
            let c = SourceCell::EventHead(Box::new(h));
            assert_eq!(c.key(4).unwrap(), key);
            assert_eq!(SourceCell::decode(&c.encode(3).unwrap()).unwrap(), (3, c));
        }
    }

    #[test]
    fn reject_cross_scope_unpinned_or_partial_event_bases() {
        let reject = |h: Head| assert!(SourceCell::EventHead(Box::new(h)).encode(3).is_err());
        let mut other = head(false);
        other.manifest.scope_sha256 = [5; 32];
        reject(other);
        let mut stale = head(true);
        stale.transaction = head(false).transaction;
        reject(stale);
        let mut empty = head(false);
        empty.rows = 3;
        reject(empty);
        let mut unpinned = head(true);
        unpinned.data.as_mut().unwrap().version_id = "null".into();
        reject(unpinned);
        let mut indirect = head(true);
        indirect.data.as_mut().unwrap().object_key = "tables/items/data/nested/part.lance".into();
        reject(indirect);
        let mut oversize = head(false);
        oversize.manifest.size_bytes = MAX_METADATA_BYTES as i64;
        reject(oversize);
    }
}

#[cfg(test)]
mod publication_tests {
    use super::{
        publication::{Action, Empty, Intent, Issuer, Observation, Row},
        tests::head,
        *,
    };
    use crate::{
        source::publication::{DdlExecutionOwner, SourceCell},
        worker::WorkerIdentity,
    };

    fn worker(id: u8) -> Issuer {
        Issuer {
            worker: WorkerIdentity {
                worker_id: format!("worker-{id}"),
                admission_domain_id: "11111111-1111-4111-8111-111111111111".into(),
                incarnation_id: format!("22222222-2222-4222-8222-22222222222{id}"),
            },
            request: [id; 32],
        }
    }

    fn phases() -> (Intent, Intent, Intent) {
        let h = head(false);
        let mut manifest = h.manifest.clone();
        let membership = [8; 32];
        manifest.object_key = h
            .source
            .source_object_key(&format!("_pangrova/prepared/{}.manifest", hex(&membership)))
            .unwrap();
        manifest.content_sha256 = [8; 32];
        let mut transaction = h.transaction.clone();
        transaction.object_key = transaction
            .object_key
            .replace("_transactions/1-", "_transactions/0-");
        transaction.content_sha256 = [9; 32];
        let first = Intent {
            owner: DdlExecutionOwner {
                execution_id: "event-test".into(),
                owner_id: "coordinator".into(),
                owner_incarnation: "instance".into(),
                fence: 2,
                coordinator_certificate_sha256: [10; 32],
                coordinator_enrollment_revision: 3,
            },
            acceptance: [1; 32],
            revision: 5,
            principal: "alice".into(),
            original: Empty {
                source: h.source,
                schema: h.schema,
                membership,
                manifest,
                transaction,
                release: [11; 32],
                preparer: worker(1),
            },
            action: Action::Prepare,
        };
        let observation = Box::new(Observation {
            observer: worker(2),
            prepared: [3; 32],
            membership: h.membership,
            manifest: h.manifest,
            transaction: h.transaction,
        });
        let observed = Intent {
            action: Action::Observe(observation.clone()),
            ..first.clone()
        };
        let adopted = Intent {
            action: Action::Adopt(observation, h.store_incarnation, [4; 32]),
            ..first.clone()
        };
        (first, observed, adopted)
    }

    #[test]
    fn object_issuance_is_exclusive_and_preserves_both_exact_versions() {
        use publication::{Command,objects::{Candidate,Pair,Phase}};
        let (mut original, _, _) = phases();
        let tx = "08080808-0808-8808-8808-080808080808";
        let base=&mut original.original;
        base.transaction.object_key=base.source.source_object_key(&format!("_transactions/0-{tx}.txn")).unwrap();
        let pair=Pair{
            input:Candidate{
                owner:original.owner.clone(),acceptance:original.acceptance,revision:original.revision,
                principal:original.principal.clone(),source:base.source.clone(),schema:base.schema,
                release:base.release,version:1,membership:base.membership,producer:worker(3),prepared:[42;32],
                transaction:tx.into(),transaction_size:base.transaction.size_bytes as u64,
                transaction_sha256:base.transaction.content_sha256,manifest_size:base.manifest.size_bytes as u64,
                manifest_sha256:base.manifest.content_sha256,
            },
            phase:Phase::IssueTransaction,
        };
        let confirm = Pair {phase:Phase::ConfirmTransaction("version_1".into()),..pair.clone()};
        let manifest = Pair {phase:Phase::IssueManifest("version_1".into()),..pair.clone()};
        let committed = Pair {phase:Phase::ConfirmManifest("version_1".into(),"version_1".into()),..pair.clone()};
        assert!(pair.advances(None) && pair.entered() && !pair.advances(Some(&pair)));
        assert!(confirm.advances(Some(&pair)) && !confirm.entered());
        assert!(manifest.advances(Some(&confirm)) && manifest.entered() && !manifest.advances(Some(&pair)));
        assert!(committed.advances(Some(&manifest)) && !committed.entered());
        assert!(committed.verified(&original).unwrap());
        assert!(!manifest.verified(&original).unwrap());
        let changed = Pair {phase:Phase::IssueManifest("version_2".into()),..pair.clone()};
        assert!(!changed.advances(Some(&confirm)));
        let command = Command::Objects(Box::new(committed.clone()));
        assert!(command.contains(&Command::Objects(Box::new(pair.clone()))));
        assert!(!command.contains(&Command::Objects(Box::new(changed))));
        let mut body=command.canonical().unwrap();
        assert_eq!(Command::decode(&body).unwrap(),command);
        body.push(0);
        assert!(Command::decode(&body).is_err());
        let mut foreign=committed.clone();
        foreign.input.transaction="18080808-0808-8808-8808-080808080808".into();
        assert!(Command::Objects(Box::new(foreign)).canonical().is_err());
        let cell=SourceCell::EventPublication(Row::Objects(Box::new(committed)));
        let bytes=cell.encode(8).unwrap();
        assert_eq!(SourceCell::decode(&bytes).unwrap(),(8,cell));
    }

    #[test]
    fn publish_only_after_reopening_original_pair_on_another_worker() {
        let (first, observed, adopted) = phases();
        assert!(first.advances(None));
        assert!(!first.advances(Some(&first)));
        assert!(observed.advances(Some(&first)));
        assert!(!adopted.advances(Some(&first)));
        assert!(adopted.advances(Some(&observed)));
        assert_eq!(first.head().unwrap(), None);
        assert_eq!(observed.head().unwrap(), None);
        assert_eq!(adopted.head().unwrap(), Some(head(false)));
        assert_eq!(
            first.statement_sha256().unwrap(),
            adopted.statement_sha256().unwrap()
        );
        assert_ne!(
            first.operation_id().unwrap(),
            observed.operation_id().unwrap()
        );
        assert_ne!(
            observed.operation_id().unwrap(),
            adopted.operation_id().unwrap()
        );
        let original = &first.original.source;
        let mut keys = std::collections::BTreeSet::new();
        for row in [
            Row::Creation(Box::new(adopted)),
            Row::Root(Box::new(original.clone())),
            Row::Table(Box::new(original.clone())),
        ] {
            let cell = SourceCell::EventPublication(row);
            assert!(keys.insert(cell.key(7).unwrap()));
            let bytes = cell.encode(6).unwrap();
            assert_eq!(SourceCell::decode(&bytes).unwrap(), (6, cell));
        }
    }

    #[test]
    fn reject_changed_execution_unverified_scope_or_same_worker() {
        let (first, mut observed, mut adopted) = phases();
        observed.owner.fence += 1;
        assert!(!observed.advances(Some(&first)));
        let Action::Observe(ref mut v) = observed.action else {
            panic!()
        };
        v.observer.worker.worker_id = first.original.preparer.worker.worker_id.clone();
        assert!(observed.operation_id().is_err());
        let Action::Adopt(ref mut v, _, _) = adopted.action else {
            panic!()
        };
        v.transaction.scope_sha256 = [99; 32];
        assert!(adopted.operation_id().is_err());
        let mut invalid = first;
        invalid.original.transaction = head(false).transaction;
        assert!(invalid.operation_id().is_err());
    }
}
