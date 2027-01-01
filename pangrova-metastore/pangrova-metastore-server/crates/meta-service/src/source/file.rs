//! Coordinator-level FILE metadata. A registry entry is not a user grant.
use super::codec::{failure, wire_file_space, wire_storage_profile};
use super::SourceAuthorityService;
use crate::codec::{invalid, required, route, time, wire_route, wire_time};
use meta_protocol::command::InstantValue;
use meta_protocol::rpc as wire;
use meta_protocol::source::file::{FileRegistryObservation, FileRegistryQuery, FileSpaceType};
use meta_raft::replica::ReadDeadline;
use tonic::{Response, Status};

fn wire_cut(
    applied: meta_protocol::storage::PersistedLogId,
    observed: InstantValue,
) -> wire::FileRegistryCut {
    wire::FileRegistryCut {
        applied: Some(crate::codec::wire_log(applied)),
        observed_at: Some(wire_time(observed)),
    }
}
fn wire_head(head: meta_protocol::source::file::import::Head) -> wire::StageImportHead {
    wire::StageImportHead {
        immutable_version: head.version,
        etag: head.etag,
        size_bytes: Some(head.size),
    }
}
fn wire_import(
    cut: wire::FileRegistryCut,
    revision: u64,
    job: meta_protocol::source::file::import::Job,
    copies: Option<wire::StageImportCopies>,
    state: Option<meta_protocol::source::file::import::Child>,
    progress: Vec<wire::StageImportCopyProgress>,
) -> wire::StageImportObservation {
    use meta_protocol::source::file::import::Child;
    let life = &job.progress.lifecycle;
    let child = life.binding.as_ref().map(|b| {
        let receipt = match state.as_ref() {
            Some(Child::Accepted(a)) => Some(a),
            _ => life.published.as_ref(),
        };
        wire::StageImportChild {
            execution_id: b.child.clone(),
            base_version: Some(b.base),
            rows_sha256: b.rows.to_vec(),
            sql_sha256: b.sql.to_vec(),
            started: Some(life.started),
            published: life.published.is_some(),
            original_native_claim: Vec::new(),
            inspected_table_version: None,
            native_dispatch_authorized: false,
            observed_native_projection_sha256: Vec::new(),
            write_state: state.as_ref().map(|s| match s {
                Child::Missing => 0,
                Child::Pending => 1,
                Child::Accepted(_) => 2,
                Child::Aborted => 3,
            }),
            commit_fingerprint: receipt.map_or_else(Vec::new, |v| v.fingerprint.to_vec()),
            snapshot_manifest_sha256: receipt.map_or_else(Vec::new, |v| v.snapshot.to_vec()),
        }
    });
    let original_frozen_read = if copies.is_some() {
        job.progress.frozen_read.as_ref().map_or_else(Vec::new, |r| r.wire())
    } else { Vec::new() };
    wire::StageImportObservation {
        original_frozen_read,
        original_frozen_read_live: false,
        child,
        stopped: Some(life.stopped),
        intake: job.progress.intake.map(|v| wire::StageImportIntake {
            source_count: u32::from(v.total),
            selection_sha256: v.digest.to_vec(),
            expires_at: Some(wire_time(v.expires)),
        }),
        progress,
        cut: Some(cut),
        canonical_submission: job.original.bytes().to_vec(),
        revision,
        cancel_requested: Some(job.cancelled),
        discovery_count: None,
        exact_ordinal: None,
        exact_publication: vec![],
        original_joined_result: vec![],
        discovered: job.progress.discovered.into_iter().map(wire_head).collect(),
        rejected: job.progress.rejected.map(wire_head),
        sealed_at: job.progress.sealed.map(wire_time),
        aborted: job.progress.aborted,
        original_preparation: vec![],
        open_preparation: job.progress.open.map(|v| v.task),
        joined_sources: job.progress.joined,
        copies,
    }
}
fn decode_file_query(
    query: wire::read_file_registry_request::Query,
) -> Result<FileRegistryQuery, Status> {
    use wire::read_file_registry_request::Query as Q;
    let space_type = |value: u32| match value {
        1 => Ok(FileSpaceType::Volume),
        2 => Ok(FileSpaceType::Stage),
        _ => Err(invalid("exact file space type")),
    };
    Ok(match query {
        Q::FileSpaceById(v) => {
            let id: [u8; 16] = v
                .file_space_id
                .try_into()
                .map_err(|_| invalid("exact file space identity"))?;
            if id == [0; 16] {
                return Err(invalid("zero file space identity"));
            }
            FileRegistryQuery::FileSpaceById { file_space_id: id }
        }
        Q::FileSpaceByName(v) => {
            let t = space_type(v.space_type)?;
            meta_protocol::source::file::file_space_name_key(1, t, &v.catalog, &v.schema, &v.name)
                .map_err(|_| invalid("exact file space name"))?;
            FileRegistryQuery::FileSpaceByName {
                space_type: t,
                catalog: v.catalog,
                schema: v.schema,
                name: v.name,
            }
        }
        Q::ListFileSpaces(v) => {
            let t = space_type(v.space_type)?;
            for value in [&v.catalog, &v.schema].into_iter().flatten() {
                if value.is_empty()
                    || value.chars().count()
                        > meta_protocol::source::file::MAX_FILE_SPACE_NAME_CHARS
                    || value.chars().any(|c| c == '\0' || c.is_control())
                {
                    return Err(invalid("exact file space list filter"));
                }
            }
            FileRegistryQuery::ListFileSpaces {
                space_type: t,
                catalog: v.catalog,
                schema: v.schema,
            }
        }
        Q::RetainedStage(body) => {
            use meta_protocol::source::file::import::{retained::Selection, Work};
            let q = Selection::decode(&body).map_err(|_| invalid("retained Stage selection"))?;
            FileRegistryQuery::StageWork(Box::new(Work::Retained(Box::new(q))))
        }
        Q::StageDirectory(body) => {
            use meta_protocol::source::file::import::{directory::Query, Work};
            let q =
                Query::decode(&body).map_err(|_| invalid("invalid Stage directory selection"))?;
            FileRegistryQuery::StageWork(Box::new(Work::Directory(Box::new(q))))
        }
        Q::CopySource(body) => {
            use meta_protocol::source::file::import::{CopyOwner, CopyRequest, Work};
            let bad = || invalid("COPY source selection");
            let work = match body.split_first() {
                Some((1, request)) => {
                    Work::Copy(Box::new(CopyRequest::decode(request).map_err(|_| bad())?))
                }
                Some((2, request)) => Work::CopyRecovery(Box::new(
                    CopyOwner::decode_recovery(request).map_err(|_| bad())?,
                )),
                _ => return Err(bad()),
            };
            FileRegistryQuery::StageWork(Box::new(work))
        }
        Q::StageWork(v) => {
            use meta_protocol::source::file::import::{Work, MAX_POLL};
            use wire::stage_import_work::Selection;
            let bad = || invalid("invalid Stage work selection");
            let work = match v.selection.ok_or_else(bad)? {
                Selection::Poll(p)
                    if (!p.include_frozen_writes || p.exact)
                        && p.after <= i64::MAX as u64
                        && (1..=MAX_POLL).contains(&(p.limit as usize)) =>
                {
                    Work::List {
                        exact: p.exact,
                        include_frozen_writes: p.include_frozen_writes,
                        after: p.after,
                        limit: p.limit as usize,
                    }
                }
                Selection::ExpiredLimit(n) => Work::Expired(n as usize),
                Selection::Lookup(t) => Work::Lookup {
                    tenant: t.tenant,
                    principal: t.principal,
                    acl: t.authorization_revision,
                    id: t.table_uuid.try_into().map_err(|_| bad())?,
                },
                Selection::Target(t) => {
                    use meta_protocol::source::{
                        acl::TableIdentity,
                        file::import::{Capture, Target},
                    };
                    let request = Capture {
                        principal: t.principal,
                        acl: t.authorization_revision,
                        dataset_uri: t.dataset_uri,
                        target: Target {
                            table: TableIdentity {
                                tenant: t.tenant,
                                catalog: t.catalog,
                                schema: t.schema,
                                table: t.table,
                            },
                            table_id: t.table_uuid.try_into().map_err(|_| bad())?,
                            catalog_incarnation: t.incarnation,
                            catalog_revision: t.catalog_revision,
                            physical_table_id: t.physical_id,
                        },
                    };
                    if !request.valid() {
                        return Err(bad());
                    }
                    Work::Base(Box::new(request))
                }
                Selection::Owned(o)
                    if o.fence > 0 && !o.owner_id.is_empty() && !o.owner_incarnation.is_empty() =>
                {
                    Work::Owned {
                        id: o.import_id.try_into().map_err(|_| bad())?,
                        coordinator: o.owner_id,
                        incarnation: o.owner_incarnation,
                        fence: o.fence,
                        task: o.preparation_task_id,
                        discovery_only: o.discovery_only,
                        joined_result_only: o.joined_result_only,
                        candidate: o
                            .exact_candidate
                            .map(|id| id.try_into().map_err(|_| bad()))
                            .transpose()?,
                        exact: match (o.exact_ordinal, o.exact_after_part) {
                            (None, None) => None,
                            (Some(n), after) if n < 4096 && after.is_none_or(|i| i < 10000) => {
                                Some((n as u16, after.map(|i| i as u16)))
                            }
                            _ => return Err(bad()),
                        },
                        nonce: o
                            .redeemed_nonce_sha256
                            .map(|v| v.try_into().map_err(|_| bad()))
                            .transpose()?,
                    }
                }
                _ => return Err(bad()),
            };
            FileRegistryQuery::StageWork(Box::new(work))
        }
        Q::StageImport(v) => {
            let bad = || invalid("exact Stage import identity");
            let q = meta_protocol::source::file::import::Query {
                tenant: v.tenant,
                principal: v.principal,
                import_id: v.import_id.try_into().map_err(|_| bad())?,
            };
            q.validate().map_err(|_| bad())?;
            FileRegistryQuery::StageImport(Box::new(q))
        }
        Q::ExternalRegistration(v) => {
            use meta_protocol::source::{
                acl::TableIdentity,
                external::{Purpose, Query, Target},
            };
            let bad = || invalid("exact external registration");
            let request = Query {
                target: Target {
                    table: TableIdentity {
                        tenant: v.tenant,
                        catalog: v.catalog,
                        schema: v.schema,
                        table: v.table,
                    },
                    incarnation: v.incarnation,
                    revision: v.catalog_revision,
                },
                principal: v.principal,
                authorization_revision: v.expected_authorization_revision,
                page: v.page.try_into().map_err(|_| bad())?,
                id: if v.registration_id.is_empty() {
                    None
                } else {
                    Some(v.registration_id.try_into().map_err(|_| bad())?)
                },
                purpose: match v.purpose {
                    1 => Purpose::Select,
                    2 => Purpose::Register,
                    3 => Purpose::Unregister,
                    _ => return Err(bad()),
                },
            };
            request.validate().map_err(|_| bad())?;
            FileRegistryQuery::ExternalRegistration(Box::new(request))
        }
        Q::ExternalSnapshots(v) => {
            if v.principal.trim().is_empty()
                || v.principal.len() > 1024
                || v.principal.contains('\0')
            {
                return Err(invalid("invalid snapshot producer"));
            }
            meta_protocol::source::file::declaration::declaration_key(
                1,
                &v.tenant,
                &v.dataset_uri,
                v.version.unwrap_or(1),
            )
            .map_err(|_| invalid("exact dataset and positive snapshot version"))?;
            FileRegistryQuery::ExternalSnapshots {
                tenant: v.tenant,
                principal: v.principal,
                dataset: v.dataset_uri,
                version: v.version,
            }
        }
        Q::StorageProfileCurrent(v) => {
            meta_protocol::source::file::storage_profile_current_key(1, &v.name)
                .map_err(|_| invalid("exact storage profile name"))?;
            FileRegistryQuery::StorageProfileCurrent { name: v.name }
        }
        Q::StorageProfileRevision(v) => {
            let id: [u8; 16] = v
                .incarnation_id
                .try_into()
                .map_err(|_| invalid("exact storage profile incarnation"))?;
            if id == [0; 16] || v.revision == 0 {
                return Err(invalid("exact storage profile revision"));
            }
            meta_protocol::source::file::storage_profile_key(1, &v.name, &id, v.revision)
                .map_err(|_| invalid("exact storage profile revision key"))?;
            FileRegistryQuery::StorageProfileRevision {
                name: v.name,
                incarnation_id: id,
                revision: v.revision,
            }
        }
        Q::ListStorageProfiles(_) => FileRegistryQuery::ListStorageProfiles,
    })
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadFileRegistryRequest,
) -> Result<Response<wire::ReadFileRegistryResponse>, Status> {
    use wire::read_file_registry_response::Result as R;

    let w = request;
    let target = route(required(w.route, "exact file registry route")?)?;
    let absolute = time(required(w.absolute_deadline, "file registry deadline")?)?;
    let query = decode_file_query(required(w.query, "exact file registry query")?)?;
    let route_for_response = wire_route(target.clone());
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_file_registry(target, query, certificate, d, service.clock.clone())
            .await?;
        let cut = wire_cut(v.applied, v.observed);
        let result = match v.value {
            FileRegistryObservation::Directory(v, digest, entries) => {
                R::StageDirectory(wire::StageDirectoryObservation {
                    cut: Some(cut),
                    request_sha256: digest.to_vec(),
                    generation: v.generation.to_vec(),
                    complete: v.complete,
                    observed_count: v.changed,
                    entries,
                })
            }
            FileRegistryObservation::CopySource(row, digest, expiry) => {
                let t = row.target;
                R::CopySource(wire::CopySourceObservation {
                    cut: Some(cut),
                    request_sha256: digest.to_vec(),
                    profile: t.name,
                    profile_incarnation: t.incarnation.to_vec(),
                    profile_revision: t.revision,
                    source_url: t.url,
                    managed_root: t.root,
                    backend_sha256: t.backend.to_vec(),
                    source_version: row.proof.as_ref().map(|p| p.version.clone()),
                    content_sha256: row
                        .proof
                        .as_ref()
                        .map(|p| p.content.to_vec())
                        .unwrap_or_default(),
                    size: row.proof.map(|p| p.size),
                    expires_at: Some(wire_time(expiry)),
                })
            }
            FileRegistryObservation::FileSpace(Some(space)) => {
                R::FileSpace(wire::FileRegistryFileSpaceObservation {
                    space: Some(wire_file_space(&space)),
                    cut: Some(cut),
                })
            }
            FileRegistryObservation::FileSpace(None) => {
                R::Missing(wire::FileRegistryMissing { cut: Some(cut) })
            }
            FileRegistryObservation::FileSpaces(spaces) => {
                R::FileSpaces(wire::FileRegistryFileSpaceListObservation {
                    spaces: spaces.iter().map(wire_file_space).collect(),
                    cut: Some(cut),
                })
            }
            FileRegistryObservation::StorageProfile(Some(profile)) => {
                R::StorageProfile(wire::FileRegistryStorageProfileObservation {
                    profile: Some(wire_storage_profile(&profile)),
                    cut: Some(cut),
                })
            }
            FileRegistryObservation::StorageProfile(None) => {
                R::Missing(wire::FileRegistryMissing { cut: Some(cut) })
            }
            FileRegistryObservation::StageBase(capture, base) => {
                let t = capture.target;
                let target = wire::StageImportTarget {
                    tenant: t.table.tenant,
                    principal: capture.principal,
                    authorization_revision: capture.acl,
                    catalog: t.table.catalog,
                    incarnation: t.catalog_incarnation,
                    catalog_revision: t.catalog_revision,
                    schema: t.table.schema,
                    table: t.table.table,
                    table_uuid: t.table_id.to_vec(),
                    physical_id: t.physical_table_id,
                    dataset_uri: capture.dataset_uri,
                };
                R::StageBase(wire::StageImportBase {
                    cut: Some(cut),
                    target: Some(target),
                    current_version: Some(base),
                })
            }
            FileRegistryObservation::RetainedStage(root, digest) => {
                R::RetainedStage(wire::RetainedStageObservation {
                    cut: Some(cut),
                    request_sha256: digest.to_vec(),
                    locator: root.locator,
                    provider: u32::from(root.winner.target.provider),
                    backend_sha256: root.backend.to_vec(),
                    object_key: root.winner.target.key,
                    version_id: root.winner.version,
                    size_bytes: Some(root.bytes),
                    content_sha256: root.winner.target.content.to_vec(),
                    mime_type: root.mime,
                })
            }
            FileRegistryObservation::StageWork(page) => R::StageQueue(wire::StageImportQueue {
                cut: Some(cut),
                import_id: page.ids.into_iter().map(|id| id.to_vec()).collect(),
                next: page.next,
            }),
            FileRegistryObservation::StageImport(Some((revision, job))) => {
                R::StageImport(wire_import(cut, revision, *job, None, None, vec![]))
            }
            FileRegistryObservation::StageProgress(revision, job, rows) => {
                let progress = rows
                    .into_iter()
                    .map(|(ordinal, content)| wire::StageImportCopyProgress {
                        ordinal: Some(u32::from(ordinal)),
                        verified_content_sha256: content.map(|digest| digest.to_vec()),
                    })
                    .collect();
                R::StageImport(wire_import(cut, revision, *job, None, None, progress))
            }
            FileRegistryObservation::StageCandidate(revision, n) => {
                R::StageImport(wire::StageImportObservation {
                    cut: Some(cut),
                    revision,
                    exact_ordinal: n.map(u32::from),
                    ..Default::default()
                })
            }
            FileRegistryObservation::StageExact(revision, ordinal, body) => {
                R::StageImport(wire::StageImportObservation {
                    cut: Some(cut),
                    revision,
                    exact_ordinal: Some(u32::from(ordinal)),
                    exact_publication: body,
                    ..Default::default()
                })
            }
            FileRegistryObservation::StageDiscovery(revision, job) => {
                R::StageImport(wire::StageImportObservation {
                    cut: Some(cut),
                    canonical_submission: job.original.bytes().to_vec(),
                    revision,
                    cancel_requested: Some(job.cancelled),
                    discovery_count: Some(job.progress.discovered.len() as u32),
                    sealed_at: job.progress.sealed.map(wire_time),
                    aborted: job.progress.aborted,
                    ..Default::default()
                })
            }
            FileRegistryObservation::StageOwned(revision, job, rows, child, frozen_exact_rows, live, version, projection) => {
                let dispatch_authorized = job.progress.dispatch_authorized == Some(true);
                let placement = job.progress.native.as_ref().map(|claim| claim.bytes()).transpose()
                    .map_err(|_| meta_raft::replica::ReadFailure::Unavailable)?.unwrap_or_default();
                let pending = job.progress.lifecycle.pending();
                let pending_ordinal = pending.map(|u| u32::from(u.ordinal));
                let pending_upload = pending.map(|u| u.id.clone());
                let entries = rows
                    .into_iter()
                    .map(|entry| wire::StageImportCopy {
                        ordinal: Some(u32::from(entry.ordinal)),
                        content_sha256: entry.evidence.content.to_vec(),
                        capability_sha256: entry.evidence.capability.map(|v| v.to_vec()),
                    })
                    .collect();
                let mut observed = wire_import(
                    cut,
                    revision,
                    *job,
                    Some(wire::StageImportCopies {
                        entries,
                        pending_ordinal,
                        pending_upload,
                        frozen_exact_rows,
                    }),
                    child,
                    vec![],
                );
                observed.original_frozen_read_live = live;
                if let Some(child) = &mut observed.child {
                    child.original_native_claim = placement;
                    child.observed_native_projection_sha256 = projection.map_or_else(Vec::new, |value| value.to_vec());
                    child.native_dispatch_authorized = dispatch_authorized;
                    child.inspected_table_version = Some(version);
                }
                R::StageImport(observed)
            }
            FileRegistryObservation::Preparation(
                revision,
                job,
                original,
                original_joined_result,
            ) => R::StageImport(wire::StageImportObservation {
                cut: Some(cut),
                canonical_submission: job.original.bytes().to_vec(),
                revision,
                cancel_requested: Some(job.cancelled),
                original_preparation: original,
                original_joined_result,
                ..Default::default()
            }),
            FileRegistryObservation::StageImport(None) => {
                R::Missing(wire::FileRegistryMissing { cut: Some(cut) })
            }
            FileRegistryObservation::ExternalRegistration(Some(item)) => {
                R::ExternalRegistration(wire::ExternalRegistrationObservation {
                    cut: Some(cut),
                    canonical_original: item.original,
                    committed_revision: item.revision,
                    page: item.page.bytes,
                    next_page_sha256: item.page.next.to_vec(),
                })
            }
            FileRegistryObservation::ExternalRegistration(None) => {
                R::Missing(wire::FileRegistryMissing { cut: Some(cut) })
            }
            FileRegistryObservation::ExternalSnapshots(values) => {
                R::ExternalSnapshots(wire::FileRegistrySnapshotListObservation {
                    registrations: values.iter().map(super::codec::wire_registration).collect(),
                    cut: Some(cut),
                })
            }
            FileRegistryObservation::StorageProfiles(profiles) => {
                R::StorageProfiles(wire::FileRegistryStorageProfileListObservation {
                    profiles: profiles.iter().map(wire_storage_profile).collect(),
                    cut: Some(cut),
                })
            }
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(result)
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadFileRegistryResponse {
        result: Some(result),
        route: Some(route_for_response),
    }))
}
