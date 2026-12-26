//! One-use list sessions and backpressured watches share a bounded response budget.
use super::{SavedList, WIRE_MAX, WIRE_OVERHEAD, WorkerRegistryService, c, watch};
use crate::codec::{invalid, required, route, time};
use meta_protocol::{rpc as wire, watch_model::WatchChange};
use meta_raft::state_machine::{
    ReadFailure, WorkerListLimits, WorkerListRequest, WorkerWatchRequest,
    read_deadline::ReadDeadline,
};
use prost::Message;
use std::sync::Arc;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
fn page_limit(n: Option<u32>, max: usize) -> Result<usize, Status> {
    let n = required(n, "page limit")? as usize;
    if n == 0 || n > max {
        return Err(invalid("page limit bounds"));
    }
    Ok(n)
}
fn bytes_limit(n: Option<u32>) -> Result<usize, Status> {
    let n = page_limit(n, WIRE_MAX)?;
    if n <= WIRE_OVERHEAD {
        return Err(invalid("page response capacity"));
    }
    Ok(n)
}
fn list_error(e: ReadFailure) -> wire::ListWorkersResponse {
    use wire::list_workers_response::Result as R;
    wire::ListWorkersResponse {
        result: Some(if e == ReadFailure::StaleRoute {
            R::ResyncRequired(wire::WorkerResyncRequired {})
        } else {
            R::Unavailable(crate::codec::worker_unavailable(e))
        }),
    }
}
fn watch_error(e: ReadFailure) -> wire::WatchWorkersResponse {
    use wire::watch_workers_response::Result as R;
    wire::WatchWorkersResponse {
        result: Some(if e == ReadFailure::StaleRoute {
            R::ResyncRequired(wire::WorkerResyncRequired {})
        } else {
            R::Unavailable(crate::codec::worker_unavailable(e))
        }),
    }
}
impl WorkerRegistryService {
    pub(super) async fn list_page(
        &self,
        request: Request<wire::ListWorkersRequest>,
    ) -> Result<Response<wire::ListWorkersResponse>, Status> {
        use wire::{
            list_workers_request::Start as S, list_workers_response::Result as R,
            worker_list_page::Continuation as C,
        };
        let cert = crate::transport::tls::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "route")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline")?)?;
        let max_members = page_limit(w.max_members, 128)?;
        let max_bytes = bytes_limit(w.max_response_bytes)?;
        let minimum = w.minimum_applied.map(crate::codec::log).transpose()?;
        let start = required(w.start, "list start")?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let target = self.target(&r)?;
            let (mut saved, coordinator) = match start {
                S::Fresh(_) => {
                    let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
                    {
                        let mut lists = self.lists.lock().map_err(|_| ReadFailure::Unavailable)?;
                        self.clean_lists(&mut lists)?;
                    }
                    let pin = self
                        .list_slots
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| ReadFailure::Unavailable)?;
                    let coordinator = self.coordinator(d).await?;
                    let session = target
                        .open_worker_list(
                            &self.root,
                            &coordinator,
                            WorkerListRequest {
                                route: r,
                                minimum,
                                limits: WorkerListLimits {
                                    max_members,
                                    max_response_bytes: max_bytes - WIRE_OVERHEAD,
                                    scan_bytes: self.scan_bytes,
                                },
                            },
                            cert,
                            d,
                            self.clock.clone(),
                            pin,
                        )
                        .await?;
                    (
                        SavedList {
                            session,
                            certificate: cert,
                            requested_deadline: absolute,
                            max_members,
                            max_bytes,
                        },
                        coordinator,
                    )
                }
                S::PageToken(token) => {
                    if minimum.is_some() {
                        return Err(ReadFailure::StaleRoute);
                    }
                    let token = <[u8; 32]>::try_from(token).map_err(|_| ReadFailure::StaleRoute)?;
                    let saved = {
                        let mut lists = self.lists.lock().map_err(|_| ReadFailure::Unavailable)?;
                        self.clean_lists(&mut lists)?;
                        let Some(v) = lists.get(&token) else {
                            return Err(ReadFailure::StaleRoute);
                        };
                        if v.certificate != cert {
                            return Err(ReadFailure::PermissionDenied);
                        }
                        lists.remove(&token).ok_or(ReadFailure::StaleRoute)?
                    };
                    if saved.session.route() != &r
                        || saved.requested_deadline != absolute
                        || saved.max_bytes != max_bytes
                        || saved.max_members != max_members
                    {
                        return Err(ReadFailure::StaleRoute);
                    }
                    let coordinator = self.coordinator(saved.session.cursor_deadline()).await?;
                    (saved, coordinator)
                }
            };
            let v = target
                .next_worker_list(
                    &self.root,
                    &coordinator,
                    cert,
                    &mut saved.session,
                    self.clock.clone(),
                )
                .await?;
            let rev = v.page.revision.clone();
            let members = v
                .page
                .members
                .into_iter()
                .map(|o| c::member(o.member, o.transport_fenced))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| ReadFailure::Unavailable)?;
            let mut pending = None;
            let continuation = match v.completed_watch {
                Some(cursor) => C::CompleteWatchCursor(self.seal_cursor(
                    c::cursor(cursor, rev.activation_version),
                    &saved.session.identity(),
                    rev.observed_at,
                    rev.expires_at,
                    saved.session.cursor_deadline(),
                )?),
                None => {
                    if !v.page.has_more {
                        return Err(ReadFailure::Unavailable);
                    }
                    let token = self
                        .seal
                        .random_token()
                        .map_err(|_| ReadFailure::Unavailable)?;
                    pending = Some(token);
                    C::NextPageToken(token.to_vec())
                }
            };
            let response = wire::ListWorkersResponse {
                result: Some(R::Page(wire::WorkerListPage {
                    cut: Some(watch::cut(rev)),
                    members,
                    continuation: Some(continuation),
                })),
            };
            if response.encoded_len() > max_bytes {
                return Err(ReadFailure::Unavailable);
            }
            if let Some(token) = pending {
                let mut lists = self.lists.lock().map_err(|_| ReadFailure::Unavailable)?;
                self.clean_lists(&mut lists)?;
                if lists.len() >= self.list_max || lists.contains_key(&token) {
                    return Err(ReadFailure::Unavailable);
                }
                // Hold the table lock across the final check and token insertion.
                // No expired page can leave an orphan continuation in the table.
                v.publication.check(self.clock.as_ref())?;
                lists.insert(token, saved);
            } else {
                v.publication.check(self.clock.as_ref())?;
            }
            Ok(response)
        }
        .await
        .unwrap_or_else(list_error);
        Ok(Response::new(result))
    }
    pub(super) async fn watch_pages(
        &self,
        request: Request<wire::WatchWorkersRequest>,
    ) -> Result<
        Response<
            tokio_stream::wrappers::ReceiverStream<Result<wire::WatchWorkersResponse, Status>>,
        >,
        Status,
    > {
        use wire::watch_workers_response::Result as R;
        let cert = crate::transport::tls::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "route")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline")?)?;
        let original = required(w.cursor, "watch cursor")?;
        let (cursor, activation_version) = c::parse_cursor(&original)?;
        let max_events = page_limit(w.max_events, 128)?;
        let max_bytes = bytes_limit(w.max_response_bytes)?;
        let (tx, rx) = mpsc::channel(1);
        let prepared = async {
            let permit = self
                .admission
                .clone()
                .try_acquire_owned()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let target = self.target(&r)?;
            Ok((permit, d, target))
        }
        .await;
        let (permit, d, target) = match prepared {
            Ok(v) => v,
            Err(e) => {
                tx.try_send(Ok(watch_error(e)))
                    .map_err(|_| Status::unavailable("watch response capacity"))?;
                return Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
                    rx,
                )));
            }
        };
        // Watch tasks share the immutable host roster; each page still resolves the current coordinator route.
        let root = self.root.clone();
        let groups = Arc::clone(&self.groups);
        let clock = self.clock.clone();
        let seal = self.seal.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let mut current = original;
            let mut parsed = cursor;
            loop {
                // Bounded transport backpressure before opening another actual read.
                let Ok(Ok(slot)) = tokio::time::timeout_at(d.monotonic_end(), tx.reserve()).await
                else {
                    break;
                };
                let result = async {
                    let directory = root
                        .read_directory_scope(
                            meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE.to_vec(),
                            d,
                            clock.clone(),
                        )
                        .await?;
                    let coordinator = groups
                        .get(&directory.home_group_id)
                        .ok_or(ReadFailure::Unavailable)?;
                    let v = target
                        .read_worker_watch(
                            &root,
                            coordinator,
                            WorkerWatchRequest {
                                route: r.clone(),
                                cursor: parsed.clone(),
                                activation_version,
                                max_events,
                                max_bytes: max_bytes - WIRE_OVERHEAD,
                            },
                            cert,
                            d,
                            clock.clone(),
                            |actor| {
                                clock
                                    .now()
                                    .is_ok_and(|now| seal.verify(&current, actor, now))
                            },
                        )
                        .await?;
                    let next_model = v.page.next;
                    let mut next = c::cursor(next_model.clone(), v.revision.activation_version);
                    next.sealed_token = seal
                        .issue(
                            &next,
                            &v.actor,
                            v.revision.observed_at,
                            v.revision.expires_at,
                            clock.now().map_err(|_| ReadFailure::Unavailable)?,
                            v.deadline,
                        )
                        .map_err(|_| ReadFailure::DeadlineExceeded)?;
                    let events = v
                        .page
                        .events
                        .into_iter()
                        .map(|event| match event.change {
                            WatchChange::Worker {
                                lease,
                                static_changed,
                            } => Ok(wire::WorkerWatchEvent {
                                position: Some(watch::position(event.position)),
                                lease: Some(c::lease(lease)),
                                registration_changed: Some(static_changed),
                                transport_fenced: Some(false),
                            }),
                            WatchChange::WorkerTransportFenced { lease, .. } => {
                                Ok(wire::WorkerWatchEvent {
                                    position: Some(watch::position(event.position)),
                                    lease: Some(c::lease(lease)),
                                    registration_changed: Some(false),
                                    transport_fenced: Some(true),
                                })
                            }
                            _ => Err(ReadFailure::Unavailable),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let response = wire::WatchWorkersResponse {
                        result: Some(R::Page(wire::WorkerWatchPage {
                            cut: Some(watch::cut(v.revision)),
                            events,
                            next: Some(next.clone()),
                            has_more: Some(v.page.has_more),
                        })),
                    };
                    if response.encoded_len() > max_bytes {
                        return Err(ReadFailure::Unavailable);
                    }
                    v.publication.check(clock.as_ref())?;
                    Ok((response, next, next_model, v.page.has_more))
                }
                .await;
                match result {
                    Ok((response, next, next_model, more)) => {
                        slot.send(Ok(response));
                        if !more {
                            break;
                        }
                        current = next;
                        parsed = next_model;
                    }
                    Err(e) => {
                        slot.send(Ok(watch_error(e)));
                        break;
                    }
                }
            }
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            rx,
        )))
    }
}
