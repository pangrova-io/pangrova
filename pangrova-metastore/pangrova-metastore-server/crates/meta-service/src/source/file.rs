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
        Q::StageWork(v) => {
            use meta_protocol::source::file::import::{Work, MAX_POLL};
            use wire::stage_import_work::Selection;
            let bad = || invalid("invalid Stage work selection");
            let work = match v.selection.ok_or_else(bad)? {
                Selection::Poll(p)
                    if p.after <= i64::MAX as u64
                        && (1..=MAX_POLL).contains(&(p.limit as usize)) =>
                {
                    Work::List {
                        exact: p.exact,
                        after: p.after,
                        limit: p.limit as usize,
                    }
                }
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
            FileRegistryObservation::StageWork(page) => R::StageQueue(wire::StageImportQueue {
                cut: Some(cut),
                import_id: page.ids.into_iter().map(|id| id.to_vec()).collect(),
                next: page.next,
            }),
            FileRegistryObservation::StageImport(Some((revision, job))) => {
                R::StageImport(wire::StageImportObservation {
                    cut: Some(cut),
                    canonical_submission: job.original.bytes().to_vec(),
                    revision,
                    cancel_requested: Some(job.cancelled),
                    discovered: job.progress.discovered.into_iter().map(wire_head).collect(),
                    rejected: job.progress.rejected.map(wire_head),
                    sealed_at: job.progress.sealed.map(wire_time),
                    aborted: job.progress.aborted,
                    original_preparation: vec![],
                })
            }
            FileRegistryObservation::Preparation(revision, job, original) => {
                R::StageImport(wire::StageImportObservation {
                    cut: Some(cut),
                    canonical_submission: job.original.bytes().to_vec(),
                    revision,
                    cancel_requested: Some(job.cancelled),
                    original_preparation: original,
                    ..Default::default()
                })
            }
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
