// SPDX-License-Identifier: Apache-2.0
//! Directory refresh is a fenced sequence of Worker LIST receipts. A partial
//! attempt never changes the last complete publication.
use super::*;
use import::directory::{self as d, Action, Cell, Entry, Head, Page, Published, Reader, Scan};
use meta_protocol::source::file::FileSpaceState;
use std::collections::BTreeMap;
type Stage = [u8; 16];
type Profile = Option<(Stage, u64)>;
type Rows = BTreeMap<String, Entry>;

fn denied() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
fn capacity() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Capacity)
}
fn matches(path: &str, prefix: &str) -> bool {
    prefix.is_empty()
        || path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|tail| tail.starts_with('/'))
}
fn grant(
    s: &mut Selected<'_, '_>,
    r: &Reader,
    manage: bool,
) -> io::Result<Option<(FileSpaceState, Profile)>> {
    let Some(stage) = file::registry::by_id(s.generation, &r.stage, |k| s.source(k))? else {
        return Ok(None);
    };
    if stage.space_type != FileSpaceType::Stage || !stage.directory_enabled {
        return Ok(None);
    }
    let Some(owned) = load_acl(s, &r.tenant, &r.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    for p in ["USAGE_STAGE", "READ_STAGE", "OWNER"] {
        if p == "OWNER" && !manage {
            continue;
        }
        if acl
            .require_file_acl(
                &r.principal,
                &r.tenant,
                &FileAclCheck {
                    object: FileAclObject::Stage,
                    privilege: p.into(),
                    catalog: Some(stage.catalog.clone()),
                    schema: Some(stage.schema.clone()),
                    name: Some(stage.name.clone()),
                },
            )
            .is_err()
        {
            return Ok(None);
        }
    }
    let profile = if stage.storage_profile.is_empty() {
        None
    } else {
        let Some(v) =
            file::registry::current_profile(s.generation, &stage.storage_profile, |k| s.source(k))?
        else {
            return Ok(None);
        };
        Some((v.incarnation_id, v.revision))
    };
    Ok((!s.exhausted).then_some((stage, profile)))
}
pub(super) fn authorize(
    s: &mut Selected<'_, '_>,
    q: &d::Command,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let expires = s.coordinator_owner_purpose(
        q.certificate,
        q.enrollment,
        &q.coordinator,
        &q.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?;
    if expires.is_none() || grant(s, &q.reader, true)?.is_none() {
        return Ok(None);
    }
    Ok(expires)
}

fn head(s: &mut Selected<'_, '_>, stage: Stage) -> io::Result<Head> {
    match s.source(d::key(s.generation, &stage, None).map_err(err)?)? {
        None => Ok(Head {
            stage,
            scan: None,
            ready: None,
        }),
        Some(SourceCell::FileDirectory(c)) => match *c {
            Cell::Head(h) => Ok(*h),
            _ => Err(err("invalid file directory head")),
        },
        _ => Err(err("wrong file directory head")),
    }
}

fn collect(
    s: &mut Selected<'_, '_>,
    stage: Stage,
    generation: Stage,
    pending: bool,
    pages: u16,
) -> io::Result<Rows> {
    let mut rows = Rows::new();
    for index in 0..pages {
        let key = d::key(s.generation, &stage, Some((pending, index))).map_err(err)?;
        let Some(SourceCell::FileDirectory(c)) = s.source(key)? else {
            if s.exhausted {
                return Ok(Rows::new());
            }
            return Err(err("missing directory page"));
        };
        let Cell::Page(page) = *c else {
            return Err(err("wrong directory page"));
        };
        if page.generation != generation {
            return Err(err("mixed directory generation"));
        }
        for e in page.entries {
            if rows.last_key_value().is_some_and(|(p, _)| p >= &e.path)
                || rows.len() >= d::MAX_ENTRIES
            {
                return Err(err("unordered directory pages"));
            }
            rows.insert(e.path.clone(), e);
        }
    }
    Ok(rows)
}
pub(super) fn read(
    s: &mut Selected<'_, '_>,
    q: &d::Query,
) -> io::Result<Option<FileRegistryObservation>> {
    let Some((stage, profile)) = grant(s, &q.reader, false)? else {
        return Ok(None);
    };
    let receipt_only = q.expected.is_some()
        && q.limit == 0
        && q.revision.epoch_second == 0
        && q.revision.nano == 0;
    if !receipt_only && stage.updated_at != q.revision {
        return Ok(None);
    }
    let Some(v) = head(s, stage.id)?.ready else {
        return Ok(None);
    };
    if v.profile != profile || q.expected.is_some_and(|id| id != v.generation) {
        return Ok(None);
    }
    let entries = if q.limit == 0 {
        Vec::new()
    } else {
        collect(s, stage.id, v.generation, false, v.pages)?
            .into_values()
            .filter(|e| e.path > q.after)
            .take(q.limit as usize)
            .map(|e| e.encode().map_err(err))
            .collect::<io::Result<_>>()?
    };
    Ok((!s.exhausted).then(|| FileRegistryObservation::Directory(Box::new(v), q.digest, entries)))
}

fn pages(
    stage: Stage,
    generation: Stage,
    pending: bool,
    rows: Rows,
) -> Result<Vec<Cell>, PlanError> {
    if rows.len() > d::MAX_ENTRIES {
        return Err(capacity());
    }
    let mut pages = Vec::new();
    let mut entries = Vec::new();
    let mut bytes = 2;
    let push = |pages: &mut Vec<Cell>, entries| -> Result<(), PlanError> {
        if pages.len() >= usize::from(d::MAX_PAGES) {
            return Err(capacity());
        }
        pages.push(Cell::Page(Page {
            stage,
            generation,
            pending,
            ordinal: pages.len() as u16,
            entries,
        }));
        Ok(())
    };
    for e in rows.into_values() {
        let n = e.encode().map_err(err)?.len();
        if bytes + n > d::PAGE_BYTES {
            push(&mut pages, std::mem::take(&mut entries))?;
            bytes = 2;
        }
        bytes += n;
        entries.push(e);
    }
    if !entries.is_empty() {
        push(&mut pages, entries)?;
    }
    Ok(pages)
}
struct Delta {
    put: Vec<Cell>,
    remove: Vec<Vec<u8>>,
}
impl Delta {
    fn replace(
        &mut self,
        s: &mut Selected<'_, '_>,
        stage: Stage,
        pending: bool,
        old: u16,
        rows: Vec<Cell>,
    ) -> Result<u16, PlanError> {
        let n = rows.len() as u16;
        for i in 0..n.max(old) {
            let k = d::key(s.generation, &stage, Some((pending, i))).map_err(err)?;
            let prior = s.source(k.clone())?;
            if s.exhausted {
                return Err(capacity());
            }
            if prior.is_some() != (i < old) {
                return Err(err("invalid directory page count").into());
            }
            if i >= n {
                self.remove.push(k);
            }
        }
        self.put.extend(rows);
        Ok(n)
    }
}

fn plan(
    s: &mut Selected<'_, '_>,
    q: &d::Command,
    stage: FileSpaceState,
    profile: Profile,
) -> Result<Delta, PlanError> {
    let id = stage.id;
    let mut h = head(s, id)?;
    let mut delta = Delta {
        put: vec![],
        remove: vec![],
    };
    let old = h.scan.as_ref().map_or(0, |v| v.pages);
    let next = match &q.action {
        Action::Begin(revision, prefix) => {
            if *revision != stage.updated_at
                || h.ready.as_ref().is_some_and(|v| v.generation == q.attempt)
                || h.scan.as_ref().is_some_and(|v| v.attempt == q.attempt)
            {
                return Err(denied());
            }
            h.scan = Some(Scan {
                attempt: q.attempt,
                reader: q.reader.clone(),
                revision: *revision,
                certificate: q.certificate,
                enrollment: q.enrollment,
                prefix: prefix.clone(),
                started: false,
                next: None,
                pages: 0,
                profile,
            });
            vec![]
        }
        action => {
            let Some(mut scan) = h.scan.take() else {
                return Err(denied());
            };
            if scan.attempt != q.attempt
                || scan.reader != q.reader
                || scan.revision != stage.updated_at
                || scan.certificate != q.certificate
                || scan.enrollment != q.enrollment
                || scan.profile != profile
            {
                return Err(denied());
            }
            let mut rows = collect(s, id, scan.attempt, true, scan.pages)?;
            if s.exhausted {
                return Err(capacity());
            }
            match action {
                Action::Append(expected, next, values) => {
                    if scan.next != *expected || scan.started && expected.is_none() {
                        return Err(denied());
                    }
                    for e in values {
                        if !matches(&e.path, &scan.prefix)
                            || rows.insert(e.path.clone(), e.clone()).is_some()
                        {
                            return Err(denied());
                        }
                    }
                    let parts = pages(id, scan.attempt, true, rows)?;
                    scan.started = true;
                    scan.next = *next;
                    scan.pages = parts.len() as u16;
                    h.scan = Some(scan);
                    parts
                }
                Action::Publish => {
                    if !scan.started || scan.next.is_some() {
                        return Err(denied());
                    }
                    let changed = rows.len() as u64;
                    let prior = h.ready.as_ref();
                    let mut complete = scan.prefix.is_empty();
                    if let Some(last) = prior.filter(|v| !complete && v.profile == profile) {
                        complete = last.complete;
                        for (path, e) in collect(s, id, last.generation, false, last.pages)? {
                            if !matches(&path, &scan.prefix) {
                                rows.insert(path, e);
                            }
                        }
                    }
                    let chunks = pages(id, scan.attempt, false, rows)?;
                    let count =
                        delta.replace(s, id, false, prior.map_or(0, |v| v.pages), chunks)?;
                    h.ready = Some(Published {
                        generation: scan.attempt,
                        pages: count,
                        complete,
                        changed,
                        profile,
                    });
                    vec![]
                }
                Action::Abort => vec![],
                Action::Begin(..) => return Err(denied()),
            }
        }
    };
    delta.replace(s, id, true, old, next)?;
    delta.put.push(Cell::Head(Box::new(h)));
    Ok(delta)
}
impl Transition<'_> {
    pub(super) fn directory(
        &mut self,
        s: &mut Selected<'_, '_>,
        q: &d::Command,
        request: &import::Request,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        s.coordinator_owner_purpose(
            q.certificate,
            q.enrollment,
            &q.coordinator,
            &q.incarnation,
            &cmd.route,
            cmd.observed_at,
            CoordinatorPurpose::NewQuery,
        )?
        .ok_or(PlanError::Denied)?;
        let (stage, profile) = grant(s, &q.reader, true)?.ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let delta = plan(s, q, stage, profile)?;
        let applied_revision = self.applied.index;
        let mut changes = source_rows(
            s.generation,
            applied_revision,
            delta
                .put
                .into_iter()
                .map(|v| SourceCell::FileDirectory(Box::new(v)))
                .collect(),
        )?;
        changes.extend(delta.remove.into_iter().map(Change::Delete));
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::StageImport(request.digest().map_err(err)?),
            },
        })
    }
}
